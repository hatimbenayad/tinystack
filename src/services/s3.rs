use crate::state::AppState;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::Router;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Component, Path as FsPath, PathBuf};
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3ObjectMeta {
    pub key: String,
    pub size: usize,
    pub etag: String,
    pub content_type: String,
    pub last_modified: DateTime<Utc>,
}

#[derive(Debug, Clone)]
struct StoredObject {
    meta: S3ObjectMeta,
    data: Option<Vec<u8>>, // Always populated in ephemeral mode; disk-backed otherwise
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BucketSummary {
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub object_count: usize,
    pub total_bytes: usize,
}

#[derive(Debug)]
struct BucketData {
    created_at: DateTime<Utc>,
    objects: BTreeMap<String, StoredObject>,
}

#[derive(Debug)]
pub struct S3Store {
    root_dir: Option<PathBuf>,
    buckets: RwLock<BTreeMap<String, BucketData>>,
}

fn sanitize_key(key: &str) -> Result<PathBuf, StatusCode> {
    let mut out = PathBuf::new();
    for comp in FsPath::new(key).components() {
        match comp {
            Component::Normal(p) => out.push(p),
            Component::CurDir => {}
            _ => return Err(StatusCode::BAD_REQUEST),
        }
    }
    if out.as_os_str().is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(out)
}

fn valid_bucket_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.chars().all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '.' || c == '_'
        })
}

fn compute_etag(bytes: &[u8]) -> String {
    format!("\"{:x}\"", md5::compute(bytes))
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

impl S3Store {
    pub fn new(root_dir: Option<PathBuf>, initial_buckets: &[String]) -> anyhow::Result<Self> {
        let mut map = BTreeMap::new();
        if let Some(ref dir) = root_dir {
            fs::create_dir_all(dir)?;
            // Reload existing persisted buckets and objects from disk
            if let Ok(entries) = fs::read_dir(dir) {
                for entry in entries.flatten() {
                    if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                        let bname = entry.file_name().to_string_lossy().to_string();
                        if !valid_bucket_name(&bname) {
                            continue;
                        }
                        let mut objects = BTreeMap::new();
                        collect_disk_objects(&entry.path(), &entry.path(), &mut objects);
                        map.insert(
                            bname,
                            BucketData {
                                created_at: Utc::now(),
                                objects,
                            },
                        );
                    }
                }
            }
        }

        for b in initial_buckets {
            if valid_bucket_name(b) && !map.contains_key(b) {
                if let Some(ref dir) = root_dir {
                    fs::create_dir_all(dir.join(b))?;
                }
                map.insert(
                    b.clone(),
                    BucketData {
                        created_at: Utc::now(),
                        objects: BTreeMap::new(),
                    },
                );
            }
        }

        Ok(Self {
            root_dir,
            buckets: RwLock::new(map),
        })
    }

    pub async fn list_buckets(&self) -> Vec<BucketSummary> {
        let guard = self.buckets.read().await;
        guard
            .iter()
            .map(|(name, b)| BucketSummary {
                name: name.clone(),
                created_at: b.created_at,
                object_count: b.objects.len(),
                total_bytes: b.objects.values().map(|o| o.meta.size).sum(),
            })
            .collect()
    }

    pub async fn create_bucket(&self, bucket: &str) -> Result<(), StatusCode> {
        if !valid_bucket_name(bucket) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let mut guard = self.buckets.write().await;
        if let Some(ref dir) = self.root_dir {
            fs::create_dir_all(dir.join(bucket)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        }
        guard
            .entry(bucket.to_string())
            .or_insert_with(|| BucketData {
                created_at: Utc::now(),
                objects: BTreeMap::new(),
            });
        Ok(())
    }

    pub async fn delete_bucket(&self, bucket: &str) -> Result<(), StatusCode> {
        let mut guard = self.buckets.write().await;
        let Some(b) = guard.get(bucket) else {
            return Err(StatusCode::NOT_FOUND);
        };
        if !b.objects.is_empty() {
            return Err(StatusCode::CONFLICT);
        }
        guard.remove(bucket);
        if let Some(ref dir) = self.root_dir {
            let _ = fs::remove_dir_all(dir.join(bucket));
        }
        Ok(())
    }

    pub async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        content_type: String,
        bytes: Vec<u8>,
    ) -> Result<S3ObjectMeta, StatusCode> {
        let rel = sanitize_key(key)?;
        let etag = compute_etag(&bytes);
        let meta = S3ObjectMeta {
            key: key.to_string(),
            size: bytes.len(),
            etag,
            content_type,
            last_modified: Utc::now(),
        };

        let mut guard = self.buckets.write().await;
        let b = guard.get_mut(bucket).ok_or(StatusCode::NOT_FOUND)?;

        let stored_data = if let Some(ref dir) = self.root_dir {
            let full_path = dir.join(bucket).join(&rel);
            if let Some(parent) = full_path.parent() {
                fs::create_dir_all(parent).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            }
            fs::write(&full_path, &bytes).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            None
        } else {
            Some(bytes)
        };

        b.objects.insert(
            key.to_string(),
            StoredObject {
                meta: meta.clone(),
                data: stored_data,
            },
        );
        Ok(meta)
    }

    pub async fn get_object(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<(S3ObjectMeta, Vec<u8>), StatusCode> {
        let rel = sanitize_key(key)?;
        let guard = self.buckets.read().await;
        let b = guard.get(bucket).ok_or(StatusCode::NOT_FOUND)?;
        let obj = b.objects.get(key).ok_or(StatusCode::NOT_FOUND)?;
        let bytes = if let Some(ref mem) = obj.data {
            mem.clone()
        } else if let Some(ref dir) = self.root_dir {
            fs::read(dir.join(bucket).join(rel)).map_err(|_| StatusCode::NOT_FOUND)?
        } else {
            return Err(StatusCode::NOT_FOUND);
        };
        Ok((obj.meta.clone(), bytes))
    }

    pub async fn head_object(&self, bucket: &str, key: &str) -> Result<S3ObjectMeta, StatusCode> {
        let guard = self.buckets.read().await;
        let b = guard.get(bucket).ok_or(StatusCode::NOT_FOUND)?;
        let obj = b.objects.get(key).ok_or(StatusCode::NOT_FOUND)?;
        Ok(obj.meta.clone())
    }

    pub async fn delete_object(&self, bucket: &str, key: &str) -> Result<(), StatusCode> {
        let rel = sanitize_key(key)?;
        let mut guard = self.buckets.write().await;
        let b = guard.get_mut(bucket).ok_or(StatusCode::NOT_FOUND)?;
        b.objects.remove(key);
        if let Some(ref dir) = self.root_dir {
            let _ = fs::remove_file(dir.join(bucket).join(rel));
        }
        Ok(())
    }

    pub async fn list_objects(
        &self,
        bucket: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<S3ObjectMeta>, StatusCode> {
        let guard = self.buckets.read().await;
        let b = guard.get(bucket).ok_or(StatusCode::NOT_FOUND)?;
        let pref = prefix.unwrap_or("");
        Ok(b.objects
            .values()
            .filter(|o| o.meta.key.starts_with(pref))
            .map(|o| o.meta.clone())
            .collect())
    }
}

fn collect_disk_objects(
    bucket_root: &FsPath,
    dir: &FsPath,
    out: &mut BTreeMap<String, StoredObject>,
) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_disk_objects(bucket_root, &path, out);
        } else if path.is_file() {
            let Ok(rel) = path.strip_prefix(bucket_root) else {
                continue;
            };
            let key = rel.to_string_lossy().replace('\\', "/");
            if let Ok(bytes) = fs::read(&path) {
                let meta = S3ObjectMeta {
                    key: key.clone(),
                    size: bytes.len(),
                    etag: compute_etag(&bytes),
                    content_type: guess_content_type(&key).to_string(),
                    last_modified: Utc::now(),
                };
                out.insert(key, StoredObject { meta, data: None });
            }
        }
    }
}

pub fn guess_content_type(key: &str) -> &'static str {
    let lower = key.to_ascii_lowercase();
    if lower.ends_with(".json") {
        "application/json"
    } else if lower.ends_with(".txt") || lower.ends_with(".log") {
        "text/plain; charset=utf-8"
    } else if lower.ends_with(".html") {
        "text/html; charset=utf-8"
    } else if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".svg") {
        "image/svg+xml"
    } else if lower.ends_with(".xml") {
        "application/xml"
    } else {
        "application/octet-stream"
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(handle_list_buckets))
        .route(
            "/{bucket}",
            put(handle_create_bucket)
                .delete(handle_delete_bucket)
                .get(handle_list_objects)
                .head(handle_head_bucket),
        )
        .route(
            "/{bucket}/{*key}",
            put(handle_put_object)
                .get(handle_get_object)
                .head(handle_head_object)
                .delete(handle_delete_object),
        )
        .with_state(state)
}

async fn handle_list_buckets(State(state): State<Arc<AppState>>) -> Response {
    state.inc_s3();
    let buckets = state.s3.list_buckets().await;
    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>tinystack</ID><DisplayName>tinystack</DisplayName></Owner><Buckets>"#,
    );
    for b in buckets {
        xml.push_str(&format!(
            "<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>",
            xml_escape(&b.name),
            b.created_at.to_rfc3339()
        ));
    }
    xml.push_str("</Buckets></ListAllMyBucketsResult>");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        xml,
    )
        .into_response()
}

async fn handle_create_bucket(
    State(state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
) -> StatusCode {
    state.inc_s3();
    match state.s3.create_bucket(&bucket).await {
        Ok(()) => StatusCode::OK,
        Err(code) => code,
    }
}

async fn handle_head_bucket(
    State(state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
) -> StatusCode {
    state.inc_s3();
    match state.s3.list_objects(&bucket, None).await {
        Ok(_) => StatusCode::OK,
        Err(code) => code,
    }
}

async fn handle_delete_bucket(
    State(state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
) -> StatusCode {
    state.inc_s3();
    match state.s3.delete_bucket(&bucket).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(code) => code,
    }
}

async fn handle_list_objects(
    State(state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    state.inc_s3();
    let prefix = params.get("prefix").map(String::as_str);
    let max_keys: usize = params
        .get("max-keys")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);

    match state.s3.list_objects(&bucket, prefix).await {
        Ok(objects) => {
            let sliced: Vec<S3ObjectMeta> = objects.into_iter().take(max_keys).collect();
            let mut xml = format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{}</MaxKeys><IsTruncated>false</IsTruncated>"#,
                xml_escape(&bucket),
                xml_escape(prefix.unwrap_or("")),
                sliced.len(),
                max_keys
            );
            for o in sliced {
                xml.push_str(&format!(
                    "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                    xml_escape(&o.key),
                    o.last_modified.to_rfc3339(),
                    xml_escape(&o.etag),
                    o.size
                ));
            }
            xml.push_str("</ListBucketResult>");
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/xml")],
                xml,
            )
                .into_response()
        }
        Err(code) => code.into_response(),
    }
}

async fn handle_put_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state.inc_s3();
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(String::from)
        .unwrap_or_else(|| guess_content_type(&key).to_string());

    match state.s3.put_object(&bucket, &key, ct, body.to_vec()).await {
        Ok(meta) => {
            let mut resp_headers = HeaderMap::new();
            if let Ok(val) = HeaderValue::from_str(&meta.etag) {
                resp_headers.insert(header::ETAG, val);
            }
            (StatusCode::OK, resp_headers).into_response()
        }
        Err(code) => code.into_response(),
    }
}

fn parse_byte_range(range_hdr: &str, total: usize) -> Option<(usize, usize)> {
    let spec = range_hdr.strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    if total == 0 {
        return None;
    }
    let start = if start_s.is_empty() {
        let suffix: usize = end_s.parse().ok()?;
        total.saturating_sub(suffix)
    } else {
        start_s.parse().ok()?
    };
    let end = if end_s.is_empty() {
        total - 1
    } else {
        end_s.parse::<usize>().ok()?.min(total - 1)
    };
    if start <= end && end < total {
        Some((start, end))
    } else {
        None
    }
}

async fn handle_get_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    state.inc_s3();
    match state.s3.get_object(&bucket, &key).await {
        Ok((meta, bytes)) => {
            let mut resp_headers = HeaderMap::new();
            if let Ok(v) = HeaderValue::from_str(&meta.content_type) {
                resp_headers.insert(header::CONTENT_TYPE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&meta.etag) {
                resp_headers.insert(header::ETAG, v);
            }
            resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));

            if let Some(range_str) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                if let Some((start, end)) = parse_byte_range(range_str, bytes.len()) {
                    let slice = bytes[start..=end].to_vec();
                    let cr = format!("bytes {start}-{end}/{}", bytes.len());
                    if let Ok(v) = HeaderValue::from_str(&cr) {
                        resp_headers.insert(header::CONTENT_RANGE, v);
                    }
                    return (StatusCode::PARTIAL_CONTENT, resp_headers, slice).into_response();
                }
                return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
            }

            (StatusCode::OK, resp_headers, bytes).into_response()
        }
        Err(code) => code.into_response(),
    }
}

async fn handle_head_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    state.inc_s3();
    match state.s3.head_object(&bucket, &key).await {
        Ok(meta) => {
            let mut resp_headers = HeaderMap::new();
            if let Ok(v) = HeaderValue::from_str(&meta.content_type) {
                resp_headers.insert(header::CONTENT_TYPE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&meta.etag) {
                resp_headers.insert(header::ETAG, v);
            }
            if let Ok(v) = HeaderValue::from_str(&meta.size.to_string()) {
                resp_headers.insert(header::CONTENT_LENGTH, v);
            }
            (StatusCode::OK, resp_headers).into_response()
        }
        Err(code) => code.into_response(),
    }
}

async fn handle_delete_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> StatusCode {
    state.inc_s3();
    match state.s3.delete_object(&bucket, &key).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(code) => code,
    }
}
