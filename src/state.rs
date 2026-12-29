use crate::config::Config;
use crate::services::cron::CronRunLog;
use crate::services::redis::RedisStore;
use crate::services::s3::S3Store;
use crate::services::smtp::MailStore;
use chrono::{DateTime, Utc};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug)]
pub struct AppState {
    pub config: Config,
    pub ephemeral: bool,
    pub data_dir: PathBuf,
    pub started_at: DateTime<Utc>,
    pub s3: Arc<S3Store>,
    pub redis: Arc<RedisStore>,
    pub mail: Arc<MailStore>,
    pub cron_logs: Arc<RwLock<Vec<CronRunLog>>>,
    pub s3_requests: AtomicU64,
    pub redis_commands: AtomicU64,
    pub smtp_messages: AtomicU64,
}

impl AppState {
    pub fn new(config: Config, ephemeral: bool) -> anyhow::Result<Arc<Self>> {
        let data_dir = config.data_dir.clone();
        let s3_dir = if ephemeral {
            None
        } else {
            Some(data_dir.join("s3"))
        };
        let redis_snap = if ephemeral {
            None
        } else {
            Some(data_dir.join("redis.json"))
        };
        let mail_dir = if ephemeral {
            None
        } else {
            Some(data_dir.join("mail"))
        };

        let s3 = Arc::new(S3Store::new(s3_dir, &config.s3.buckets)?);
        let redis = Arc::new(RedisStore::new(redis_snap)?);
        let mail = Arc::new(MailStore::new(mail_dir)?);

        Ok(Arc::new(Self {
            config,
            ephemeral,
            data_dir,
            started_at: Utc::now(),
            s3,
            redis,
            mail,
            cron_logs: Arc::new(RwLock::new(Vec::new())),
            s3_requests: AtomicU64::new(0),
            redis_commands: AtomicU64::new(0),
            smtp_messages: AtomicU64::new(0),
        }))
    }

    pub fn inc_s3(&self) {
        self.s3_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_redis(&self) {
        self.redis_commands.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_smtp(&self) {
        self.smtp_messages.fetch_add(1, Ordering::Relaxed);
    }
}
