use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default)]
    pub dashboard: DashboardConfig,
    #[serde(default)]
    pub s3: S3Config,
    #[serde(default)]
    pub redis: RedisConfig,
    #[serde(default)]
    pub smtp: SmtpConfig,
    #[serde(default)]
    pub cron: CronConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_dashboard_port")]
    pub port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_s3_port")]
    pub port: u16,
    #[serde(default = "default_buckets")]
    pub buckets: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedisConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_redis_port")]
    pub port: u16,
    #[serde(default = "default_snapshot_secs")]
    pub snapshot_interval_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmtpConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_smtp_port")]
    pub port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub jobs: Vec<CronJobConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronJobConfig {
    pub name: String,
    /// Standard 5-field (`*/5 * * * *`) or 6-field (`0 */5 * * * *`) cron expression.
    pub schedule: String,
    /// Optional HTTP webhook URL to call (`GET` or `POST`).
    #[serde(default)]
    pub url: Option<String>,
    /// HTTP method when `url` is specified (default: `POST`).
    #[serde(default = "default_http_method")]
    pub method: String,
    /// Optional JSON/text body for HTTP webhooks.
    #[serde(default)]
    pub body: Option<String>,
    /// Optional local shell command to execute.
    #[serde(default)]
    pub command: Option<String>,
}

fn default_host() -> String {
    "127.0.0.1".to_string()
}

fn default_data_dir() -> PathBuf {
    PathBuf::from(".tinystack")
}

fn default_true() -> bool {
    true
}

fn default_dashboard_port() -> u16 {
    4000
}

fn default_s3_port() -> u16 {
    4566
}

fn default_buckets() -> Vec<String> {
    vec!["uploads".to_string()]
}

fn default_redis_port() -> u16 {
    6379
}

fn default_snapshot_secs() -> u64 {
    15
}

fn default_smtp_port() -> u16 {
    1025
}

fn default_http_method() -> String {
    "POST".to_string()
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: default_dashboard_port(),
        }
    }
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            enabled: true,
            port: default_s3_port(),
            buckets: default_buckets(),
        }
    }
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: default_redis_port(),
            snapshot_interval_secs: default_snapshot_secs(),
        }
    }
}

impl Default for SmtpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: default_smtp_port(),
        }
    }
}

impl Default for CronConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            jobs: Vec::new(),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: default_host(),
            data_dir: default_data_dir(),
            dashboard: DashboardConfig::default(),
            s3: S3Config::default(),
            redis: RedisConfig::default(),
            smtp: SmtpConfig::default(),
            cron: CronConfig::default(),
        }
    }
}

impl Config {
    pub fn load_or_default(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file {}", path.display()))?;
        let cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("Failed to parse TOML in {}", path.display()))?;
        Ok(cfg)
    }

    pub fn apply_only_filter(&mut self, only: &[String]) {
        let wanted: HashSet<String> = only
            .iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        if wanted.is_empty() {
            return;
        }
        self.s3.enabled = wanted.contains("s3");
        self.redis.enabled = wanted.contains("redis");
        self.smtp.enabled = wanted.contains("smtp") || wanted.contains("mail");
        self.cron.enabled = wanted.contains("cron");
        if wanted.contains("dashboard") {
            self.dashboard.enabled = true;
        }
    }

    pub fn render_env(&self) -> String {
        let mut lines = Vec::new();
        if self.s3.enabled {
            lines.push(format!("S3_ENDPOINT=http://{}:{}", self.host, self.s3.port));
            lines.push(format!(
                "AWS_ENDPOINT_URL_S3=http://{}:{}",
                self.host, self.s3.port
            ));
            lines.push("AWS_ACCESS_KEY_ID=tinystack".to_string());
            lines.push("AWS_SECRET_ACCESS_KEY=tinystack".to_string());
            lines.push("AWS_REGION=us-east-1".to_string());
            if let Some(bucket) = self.s3.buckets.first() {
                lines.push(format!("S3_BUCKET={bucket}"));
            }
        }
        if self.redis.enabled {
            lines.push(format!(
                "REDIS_URL=redis://{}:{}",
                self.host, self.redis.port
            ));
        }
        if self.smtp.enabled {
            lines.push(format!("SMTP_HOST={}", self.host));
            lines.push(format!("SMTP_PORT={}", self.smtp.port));
        }
        if self.dashboard.enabled {
            lines.push(format!(
                "TINYSTACK_DASHBOARD_URL=http://{}:{}",
                self.host, self.dashboard.port
            ));
        }
        lines.join("\n")
    }

    pub fn starter_toml() -> &'static str {
        r#"# tinystack.toml — Zero-Docker Local Cloud Configuration
host = "127.0.0.1"
data_dir = ".tinystack"

[dashboard]
enabled = true
port = 4000

[s3]
enabled = true
port = 4566
buckets = ["uploads", "assets"]

[redis]
enabled = true
port = 6379
snapshot_interval_secs = 15

[smtp]
enabled = true
port = 1025

[cron]
enabled = true

# Example scheduled webhook / shell job:
# [[cron.jobs]]
# name = "health-ping"
# schedule = "*/5 * * * *"
# method = "GET"
# url = "http://127.0.0.1:3000/api/health"
"#
    }
}
