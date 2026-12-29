use crate::services::cron::execute_job;
use crate::services::redis::RespValue;
use crate::state::AppState;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const INDEX_HTML: &str = include_str!("../../web/index.html");
const STYLE_CSS: &str = include_str!("../../web/style.css");
const APP_JS: &str = include_str!("../../web/app.js");

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/style.css", get(serve_css))
        .route("/app.js", get(serve_js))
        .route("/api/status", get(api_status))
        .route("/api/s3", get(api_s3_list_buckets))
        .route("/api/s3/buckets/{bucket}", post(api_s3_create_bucket))
        .route("/api/s3/{bucket}", get(api_s3_list_objects))
        .route(
            "/api/s3/{bucket}/{*key}",
            get(api_s3_get_object)
                .put(api_s3_put_object)
                .delete(api_s3_delete_object),
        )
        .route("/api/redis", get(api_redis_keys))
        .route("/api/redis/exec", post(api_redis_exec))
        .route("/api/redis/{key}", delete(api_redis_delete))
        .route("/api/mail", get(api_mail_list).delete(api_mail_clear))
        .route("/api/mail/{id}", get(api_mail_get).delete(api_mail_delete))
        .route("/api/cron", get(api_cron_list))
        .route("/api/cron/{name}/trigger", post(api_cron_trigger))
        .with_state(state)
}

async fn serve_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn serve_css() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        STYLE_CSS,
    )
        .into_response()
}

async fn serve_js() -> Response {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        APP_JS,
    )
        .into_response()
}

async fn api_status(State(state): State<Arc<AppState>>) -> Json<Value> {
    let buckets = state.s3.list_buckets().await;
    let redis_keys = state.redis.list_keys_info("*").await;
    let emails = state.mail.list().await;
    let cron_logs = state.cron_logs.read().await;
    let uptime_secs = (chrono::Utc::now() - state.started_at).num_seconds().max(0);

    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "ephemeral": state.ephemeral,
        "data_dir": state.data_dir.display().to_string(),
        "uptime_secs": uptime_secs,
        "host": state.config.host,
        "env_snippet": state.config.render_env(),
        "services": {
            "dashboard": { "enabled": state.config.dashboard.enabled, "port": state.config.dashboard.port },
            "s3": {
                "enabled": state.config.s3.enabled,
                "port": state.config.s3.port,
                "buckets": buckets.len(),
                "requests": state.s3_requests.load(Ordering::Relaxed)
            },
            "redis": {
                "enabled": state.config.redis.enabled,
                "port": state.config.redis.port,
                "keys": redis_keys.len(),
                "commands": state.redis_commands.load(Ordering::Relaxed)
            },
            "smtp": {
                "enabled": state.config.smtp.enabled,
                "port": state.config.smtp.port,
                "emails": emails.len(),
                "messages_received": state.smtp_messages.load(Ordering::Relaxed)
            },
            "cron": {
                "enabled": state.config.cron.enabled,
                "jobs": state.config.cron.jobs.len(),
                "runs": cron_logs.len()
            }
        }
    }))
}

async fn api_s3_list_buckets(State(state): State<Arc<AppState>>) -> Json<Value> {
    let buckets = state.s3.list_buckets().await;
    Json(json!({ "buckets": buckets }))
}

async fn api_s3_create_bucket(
    State(state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
) -> StatusCode {
    match state.s3.create_bucket(&bucket).await {
        Ok(()) => StatusCode::CREATED,
        Err(c) => c,
    }
}

async fn api_s3_list_objects(
    State(state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let prefix = q.get("prefix").map(String::as_str);
    match state.s3.list_objects(&bucket, prefix).await {
        Ok(objects) => Json(json!({ "bucket": bucket, "objects": objects })).into_response(),
        Err(code) => code.into_response(),
    }
}

async fn api_s3_get_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    match state.s3.get_object(&bucket, &key).await {
        Ok((meta, bytes)) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, meta.content_type)],
            bytes,
        )
            .into_response(),
        Err(code) => code.into_response(),
    }
}

async fn api_s3_put_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    let ct = crate::services::s3::guess_content_type(&key).to_string();
    match state.s3.put_object(&bucket, &key, ct, body.to_vec()).await {
        Ok(meta) => (StatusCode::CREATED, Json(json!(meta))).into_response(),
        Err(code) => code.into_response(),
    }
}

async fn api_s3_delete_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> StatusCode {
    match state.s3.delete_object(&bucket, &key).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(code) => code,
    }
}

async fn api_redis_keys(
    State(state): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Json<Value> {
    let pat = q.get("pattern").map(String::as_str).unwrap_or("*");
    let keys = state.redis.list_keys_info(pat).await;
    Json(json!({ "pattern": pat, "keys": keys }))
}

#[derive(Debug, Deserialize)]
struct RedisExecReq {
    command: String,
}

fn resp_to_json(val: RespValue) -> Value {
    match val {
        RespValue::SimpleString(s) => json!({ "type": "simple", "value": s }),
        RespValue::Error(e) => json!({ "type": "error", "value": e }),
        RespValue::Integer(n) => json!({ "type": "integer", "value": n }),
        RespValue::BulkString(s) => json!({ "type": "bulk", "value": s }),
        RespValue::Array(items) => json!({
            "type": "array",
            "value": items.into_iter().map(resp_to_json).collect::<Vec<_>>()
        }),
    }
}

async fn api_redis_exec(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RedisExecReq>,
) -> Json<Value> {
    let parts: Vec<String> = req.command.split_whitespace().map(String::from).collect();
    state.inc_redis();
    let (resp, _) = state.redis.execute(&parts).await;
    Json(json!({ "result": resp_to_json(resp) }))
}

async fn api_redis_delete(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
) -> Json<Value> {
    let (resp, _) = state.redis.execute(&["DEL".into(), key]).await;
    Json(json!({ "result": resp_to_json(resp) }))
}

async fn api_mail_list(State(state): State<Arc<AppState>>) -> Json<Value> {
    let emails = state.mail.list().await;
    Json(json!({ "emails": emails }))
}

async fn api_mail_get(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    match state.mail.get(&id).await {
        Some(email) => Json(json!(email)).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn api_mail_delete(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> StatusCode {
    if state.mail.delete(&id).await {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn api_mail_clear(State(state): State<Arc<AppState>>) -> StatusCode {
    state.mail.clear().await;
    StatusCode::NO_CONTENT
}

async fn api_cron_list(State(state): State<Arc<AppState>>) -> Json<Value> {
    let logs = state.cron_logs.read().await.clone();
    Json(json!({
        "jobs": state.config.cron.jobs,
        "logs": logs
    }))
}

async fn api_cron_trigger(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Response {
    let Some(job) = state
        .config
        .cron
        .jobs
        .iter()
        .find(|j| j.name == name)
        .cloned()
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let log = execute_job(&job, "manual", &state).await;
    Json(json!(log)).into_response()
}
