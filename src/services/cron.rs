use crate::config::CronJobConfig;
use crate::state::AppState;
use chrono::{DateTime, Utc};
use cron::Schedule;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;
use tokio::process::Command;
use tokio::sync::watch;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronRunLog {
    pub job_name: String,
    pub trigger: String,
    pub ran_at: DateTime<Utc>,
    pub success: bool,
    pub status: String,
    pub latency_ms: u64,
    pub output_snippet: String,
}

/// Normalizes standard 5-field cron expressions (`*/5 * * * *`) to the 6-field
/// format expected by the `cron` crate (`0 */5 * * * *`).
pub fn normalize_cron_expr(raw: &str) -> String {
    let trimmed = raw.trim();
    let fields: Vec<&str> = trimmed.split_whitespace().collect();
    if fields.len() == 5 {
        format!("0 {trimmed}")
    } else {
        trimmed.to_string()
    }
}

pub fn parse_schedule(raw: &str) -> anyhow::Result<Schedule> {
    let normalized = normalize_cron_expr(raw);
    Schedule::from_str(&normalized)
        .map_err(|e| anyhow::anyhow!("Invalid cron expression '{raw}': {e}"))
}

pub async fn execute_job(job: &CronJobConfig, trigger: &str, state: &AppState) -> CronRunLog {
    let t0 = Instant::now();
    let (success, status, snippet) = if let Some(ref url) = job.url {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .build();
        match client {
            Err(e) => (false, "client_error".into(), e.to_string()),
            Ok(c) => {
                let mut req = match job.method.to_ascii_uppercase().as_str() {
                    "GET" => c.get(url),
                    "PUT" => c.put(url),
                    "DELETE" => c.delete(url),
                    _ => c.post(url),
                };
                if let Some(ref body) = job.body {
                    req = req
                        .header("Content-Type", "application/json")
                        .body(body.clone());
                }
                match req.send().await {
                    Ok(resp) => {
                        let code = resp.status();
                        let text = resp.text().await.unwrap_or_default();
                        (
                            code.is_success(),
                            format!("HTTP {}", code.as_u16()),
                            text.chars().take(240).collect(),
                        )
                    }
                    Err(e) => (false, "http_error".into(), e.to_string()),
                }
            }
        }
    } else if let Some(ref cmd_str) = job.command {
        let output = if cfg!(target_os = "windows") {
            Command::new("cmd").args(["/C", cmd_str]).output().await
        } else {
            Command::new("sh").args(["-c", cmd_str]).output().await
        };
        match output {
            Ok(out) => {
                let code = out.status.code().unwrap_or(-1);
                let combined = if out.stdout.is_empty() {
                    String::from_utf8_lossy(&out.stderr).to_string()
                } else {
                    String::from_utf8_lossy(&out.stdout).to_string()
                };
                (
                    out.status.success(),
                    format!("exit {code}"),
                    combined.trim().chars().take(240).collect(),
                )
            }
            Err(e) => (false, "spawn_error".into(), e.to_string()),
        }
    } else {
        (
            false,
            "misconfigured".into(),
            "Job has neither 'url' nor 'command' configured".into(),
        )
    };

    let log = CronRunLog {
        job_name: job.name.clone(),
        trigger: trigger.to_string(),
        ran_at: Utc::now(),
        success,
        status,
        latency_ms: t0.elapsed().as_millis() as u64,
        output_snippet: snippet,
    };

    let mut logs = state.cron_logs.write().await;
    logs.insert(0, log.clone());
    if logs.len() > 200 {
        logs.truncate(200);
    }
    log
}

pub async fn run_scheduler(state: Arc<AppState>, mut shutdown: watch::Receiver<bool>) {
    let jobs = state.config.cron.jobs.clone();
    if jobs.is_empty() {
        let _ = shutdown.changed().await;
        return;
    }

    let mut parsed: Vec<(CronJobConfig, Schedule, Option<DateTime<Utc>>)> = Vec::new();
    let now = Utc::now();
    for job in jobs {
        if let Ok(sched) = parse_schedule(&job.schedule) {
            let next = sched.after(&now).next();
            parsed.push((job, sched, next));
        }
    }

    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = interval.tick() => {
                let tick_now = Utc::now();
                for (job, sched, next_due) in &mut parsed {
                    if let Some(due) = *next_due {
                        if tick_now >= due {
                            *next_due = sched.after(&tick_now).next();
                            let j = job.clone();
                            let st = state.clone();
                            tokio::spawn(async move {
                                execute_job(&j, "schedule", &st).await;
                            });
                        }
                    }
                }
            }
        }
    }
}
