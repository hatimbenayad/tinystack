pub mod cron;
pub mod dashboard;
pub mod redis;
pub mod s3;
pub mod smtp;

use crate::state::AppState;
use anyhow::Context;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

#[derive(Debug, Clone)]
pub struct BoundService {
    pub name: &'static str,
    pub endpoint: String,
    pub port: u16,
}

pub struct RunningStack {
    pub services: Vec<BoundService>,
    shutdown_tx: watch::Sender<bool>,
    handles: Vec<JoinHandle<()>>,
    state: Arc<AppState>,
}

impl RunningStack {
    pub async fn start(state: Arc<AppState>) -> anyhow::Result<Self> {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut services = Vec::new();
        let mut handles = Vec::new();
        let host = state.config.host.clone();

        if state.config.s3.enabled {
            let addr = format!("{host}:{}", state.config.s3.port);
            let listener = TcpListener::bind(&addr)
                .await
                .with_context(|| format!("Failed to bind S3 service on {addr}"))?;
            let actual_port = listener.local_addr()?.port();
            let app = s3::router(state.clone());
            let mut rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                let _ = axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = rx.changed().await;
                    })
                    .await;
            }));
            services.push(BoundService {
                name: "S3 Object Store",
                endpoint: format!("http://{host}:{actual_port}"),
                port: actual_port,
            });
        }

        if state.config.redis.enabled {
            let addr = format!("{host}:{}", state.config.redis.port);
            let listener = TcpListener::bind(&addr)
                .await
                .with_context(|| format!("Failed to bind Redis RESP2 service on {addr}"))?;
            let actual_port = listener.local_addr()?.port();
            let st = state.clone();
            let rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                redis::serve(listener, st, rx).await;
            }));

            // Periodic TTL sweep & optional disk snapshot
            let st_bg = state.clone();
            let mut rx_bg = shutdown_rx.clone();
            let snap_secs = state.config.redis.snapshot_interval_secs.max(1);
            handles.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_secs(snap_secs));
                loop {
                    tokio::select! {
                        _ = rx_bg.changed() => break,
                        _ = ticker.tick() => {
                            st_bg.redis.sweep_expired().await;
                            let _ = st_bg.redis.persist_snapshot().await;
                        }
                    }
                }
            }));

            services.push(BoundService {
                name: "Redis KV & Queues",
                endpoint: format!("redis://{host}:{actual_port}"),
                port: actual_port,
            });
        }

        if state.config.smtp.enabled {
            let addr = format!("{host}:{}", state.config.smtp.port);
            let listener = TcpListener::bind(&addr)
                .await
                .with_context(|| format!("Failed to bind SMTP catcher on {addr}"))?;
            let actual_port = listener.local_addr()?.port();
            let st = state.clone();
            let rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                smtp::serve(listener, st, rx).await;
            }));
            services.push(BoundService {
                name: "SMTP Mail Catcher",
                endpoint: format!("smtp://{host}:{actual_port}"),
                port: actual_port,
            });
        }

        if state.config.cron.enabled {
            let st = state.clone();
            let rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                cron::run_scheduler(st, rx).await;
            }));
            services.push(BoundService {
                name: "Cron Runner",
                endpoint: format!("{} job(s) configured", state.config.cron.jobs.len()),
                port: 0,
            });
        }

        if state.config.dashboard.enabled {
            let addr = format!("{host}:{}", state.config.dashboard.port);
            let listener = TcpListener::bind(&addr)
                .await
                .with_context(|| format!("Failed to bind Web Dashboard on {addr}"))?;
            let actual_port = listener.local_addr()?.port();
            let app = dashboard::router(state.clone());
            let mut rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                let _ = axum::serve(
                    listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(async move {
                    let _ = rx.changed().await;
                })
                .await;
            }));
            services.push(BoundService {
                name: "Web Dashboard",
                endpoint: format!("http://{host}:{actual_port}"),
                port: actual_port,
            });
        }

        Ok(Self {
            services,
            shutdown_tx,
            handles,
            state,
        })
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.state.redis.persist_snapshot().await;
        for h in self.handles {
            let _ = h.await;
        }
    }
}
