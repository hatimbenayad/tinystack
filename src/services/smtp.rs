use crate::state::AppState;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, RwLock};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapturedEmail {
    pub id: String,
    pub received_at: DateTime<Utc>,
    pub envelope_from: String,
    pub envelope_to: Vec<String>,
    pub from: String,
    pub to: String,
    pub subject: String,
    pub date: String,
    pub content_type: String,
    pub text_body: String,
    pub html_body: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub raw: String,
}

#[derive(Debug)]
pub struct MailStore {
    mail_dir: Option<PathBuf>,
    next_id: AtomicU64,
    emails: RwLock<Vec<CapturedEmail>>,
}

impl MailStore {
    pub fn new(mail_dir: Option<PathBuf>) -> anyhow::Result<Self> {
        let mut loaded = Vec::new();
        if let Some(ref dir) = mail_dir {
            fs::create_dir_all(dir)?;
            if let Ok(entries) = fs::read_dir(dir) {
                for entry in entries.flatten() {
                    if entry.path().extension().and_then(|e| e.to_str()) == Some("json") {
                        if let Ok(raw) = fs::read_to_string(entry.path()) {
                            if let Ok(email) = serde_json::from_str::<CapturedEmail>(&raw) {
                                loaded.push(email);
                            }
                        }
                    }
                }
            }
            loaded.sort_by_key(|a| std::cmp::Reverse(a.received_at));
        }
        let next = loaded.len() as u64 + 1;
        Ok(Self {
            mail_dir,
            next_id: AtomicU64::new(next),
            emails: RwLock::new(loaded),
        })
    }

    pub async fn record(
        &self,
        envelope_from: String,
        envelope_to: Vec<String>,
        raw: String,
    ) -> CapturedEmail {
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        let id = format!("msg-{seq:05}");
        let email = parse_email(id.clone(), envelope_from, envelope_to, raw);

        if let Some(ref dir) = self.mail_dir {
            if let Ok(json) = serde_json::to_string_pretty(&email) {
                let _ = fs::write(dir.join(format!("{id}.json")), json);
            }
        }

        let mut guard = self.emails.write().await;
        guard.insert(0, email.clone());
        email
    }

    pub async fn list(&self) -> Vec<CapturedEmail> {
        self.emails.read().await.clone()
    }

    pub async fn get(&self, id: &str) -> Option<CapturedEmail> {
        self.emails
            .read()
            .await
            .iter()
            .find(|e| e.id == id)
            .cloned()
    }

    pub async fn delete(&self, id: &str) -> bool {
        let mut guard = self.emails.write().await;
        let before = guard.len();
        guard.retain(|e| e.id != id);
        if let Some(ref dir) = self.mail_dir {
            let _ = fs::remove_file(dir.join(format!("{id}.json")));
        }
        guard.len() < before
    }

    pub async fn clear(&self) {
        self.emails.write().await.clear();
        if let Some(ref dir) = self.mail_dir {
            if let Ok(entries) = fs::read_dir(dir) {
                for entry in entries.flatten() {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
    }
}

fn parse_email(
    id: String,
    envelope_from: String,
    envelope_to: Vec<String>,
    raw: String,
) -> CapturedEmail {
    let normalized = raw.replace("\r\n", "\n");
    let (hdr_block, body_block) = match normalized.split_once("\n\n") {
        Some((h, b)) => (h, b.to_string()),
        None => ("", normalized.clone()),
    };

    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    let mut last_key: Option<String> = None;
    for line in hdr_block.lines() {
        if (line.starts_with(' ') || line.starts_with('\t')) && last_key.is_some() {
            if let Some(ref k) = last_key {
                if let Some(val) = headers.get_mut(k) {
                    val.push(' ');
                    val.push_str(line.trim());
                }
            }
        } else if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_string();
            headers.insert(key.clone(), v.trim().to_string());
            last_key = Some(key);
        }
    }

    let get_hdr = |needle: &str| -> Option<String> {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(needle))
            .map(|(_, v)| v.clone())
    };

    let from = get_hdr("From").unwrap_or_else(|| envelope_from.clone());
    let to = get_hdr("To").unwrap_or_else(|| envelope_to.join(", "));
    let subject = get_hdr("Subject").unwrap_or_else(|| "(no subject)".to_string());
    let date = get_hdr("Date").unwrap_or_else(|| Utc::now().to_rfc2822());
    let content_type =
        get_hdr("Content-Type").unwrap_or_else(|| "text/plain; charset=utf-8".to_string());

    let (text_body, html_body) = extract_bodies(&content_type, &body_block);

    CapturedEmail {
        id,
        received_at: Utc::now(),
        envelope_from,
        envelope_to,
        from,
        to,
        subject,
        date,
        content_type,
        text_body,
        html_body,
        headers,
        raw,
    }
}

fn extract_bodies(content_type: &str, body: &str) -> (String, Option<String>) {
    let lower = content_type.to_ascii_lowercase();
    if lower.contains("multipart/") {
        if let Some(boundary) = extract_boundary(content_type) {
            let delim = format!("--{boundary}");
            let mut plain = String::new();
            let mut html: Option<String> = None;
            for part in body.split(&delim).skip(1) {
                if part.starts_with("--") {
                    break;
                }
                let trimmed = part.trim_start_matches(['\r', '\n']);
                if let Some((ph, pb)) = trimmed.split_once("\n\n") {
                    let ph_low = ph.to_ascii_lowercase();
                    let content = pb.trim_end_matches(['\r', '\n']).to_string();
                    if ph_low.contains("text/html") {
                        html = Some(content);
                    } else if ph_low.contains("text/plain") || plain.is_empty() {
                        plain = content;
                    }
                }
            }
            return (plain, html);
        }
    }

    if lower.contains("text/html") {
        (String::new(), Some(body.to_string()))
    } else {
        (body.to_string(), None)
    }
}

fn extract_boundary(content_type: &str) -> Option<String> {
    for part in content_type.split(';') {
        let t = part.trim();
        if let Some(rest) = t
            .strip_prefix("boundary=")
            .or_else(|| t.strip_prefix("BOUNDARY="))
        {
            return Some(rest.trim_matches('"').to_string());
        }
    }
    None
}

fn extract_angle_addr(line: &str) -> String {
    if let (Some(a), Some(b)) = (line.find('<'), line.rfind('>')) {
        if b > a {
            return line[a + 1..b].trim().to_string();
        }
    }
    line.split_once(':')
        .map(|(_, v)| v.trim().to_string())
        .unwrap_or_default()
}

pub async fn serve(
    listener: TcpListener,
    state: Arc<AppState>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            res = listener.accept() => {
                let Ok((stream, _)) = res else { break; };
                let st = state.clone();
                tokio::spawn(async move {
                    let _ = handle_session(stream, st).await;
                });
            }
        }
    }
}

async fn handle_session(stream: TcpStream, state: Arc<AppState>) -> std::io::Result<()> {
    let (read_half, mut writer) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    writer
        .write_all(b"220 tinystack.local ESMTP Ready\r\n")
        .await?;
    writer.flush().await?;

    let mut mail_from = String::new();
    let mut rcpt_to: Vec<String> = Vec::new();
    let mut in_auth_login_step: u8 = 0;

    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);

        if in_auth_login_step == 1 {
            in_auth_login_step = 2;
            writer.write_all(b"334 UGFzc3dvcmQ6\r\n").await?;
            writer.flush().await?;
            continue;
        } else if in_auth_login_step == 2 {
            in_auth_login_step = 0;
            writer
                .write_all(b"235 2.7.0 Authentication successful\r\n")
                .await?;
            writer.flush().await?;
            continue;
        }

        let upper = trimmed.to_ascii_uppercase();
        if upper.starts_with("EHLO") {
            writer
                .write_all(b"250-tinystack.local\r\n250-SIZE 26214400\r\n250-8BITMIME\r\n250 AUTH PLAIN LOGIN\r\n")
                .await?;
        } else if upper.starts_with("HELO") {
            writer.write_all(b"250 tinystack.local\r\n").await?;
        } else if upper.starts_with("AUTH PLAIN") {
            writer
                .write_all(b"235 2.7.0 Authentication successful\r\n")
                .await?;
        } else if upper.starts_with("AUTH LOGIN") {
            in_auth_login_step = 1;
            writer.write_all(b"334 VXNlcm5hbWU6\r\n").await?;
        } else if upper.starts_with("MAIL FROM:") {
            mail_from = extract_angle_addr(trimmed);
            rcpt_to.clear();
            writer.write_all(b"250 2.1.0 OK\r\n").await?;
        } else if upper.starts_with("RCPT TO:") {
            rcpt_to.push(extract_angle_addr(trimmed));
            writer.write_all(b"250 2.1.5 OK\r\n").await?;
        } else if upper == "DATA" {
            writer
                .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
                .await?;
            writer.flush().await?;

            let mut raw_msg = String::new();
            let mut data_line = String::new();
            loop {
                data_line.clear();
                let dn = reader.read_line(&mut data_line).await?;
                if dn == 0 {
                    break;
                }
                let stripped = data_line.trim_end_matches(['\r', '\n']);
                if stripped == "." {
                    break;
                }
                // RFC 5321 dot-unstuffing
                if let Some(unstuffed) = stripped.strip_prefix("..") {
                    raw_msg.push('.');
                    raw_msg.push_str(unstuffed);
                } else {
                    raw_msg.push_str(stripped);
                }
                raw_msg.push_str("\r\n");
            }
            state
                .mail
                .record(mail_from.clone(), rcpt_to.clone(), raw_msg)
                .await;
            state.inc_smtp();
            mail_from.clear();
            rcpt_to.clear();
            writer
                .write_all(b"250 2.0.0 Message accepted by tinystack\r\n")
                .await?;
        } else if upper == "RSET" {
            mail_from.clear();
            rcpt_to.clear();
            writer.write_all(b"250 2.0.0 Reset OK\r\n").await?;
        } else if upper == "NOOP" {
            writer.write_all(b"250 2.0.0 OK\r\n").await?;
        } else if upper == "QUIT" {
            writer.write_all(b"221 2.0.0 Bye\r\n").await?;
            writer.flush().await?;
            break;
        } else {
            writer
                .write_all(b"500 5.5.1 Unrecognized command\r\n")
                .await?;
        }
        writer.flush().await?;
    }

    Ok(())
}
