# `tinystack` — Architecture & Technical Specification

> **Zero-Docker Local Cloud in One Rust Binary** — S3 object store, Redis RESP2 KV & queues, SMTP email catcher, cron/webhook runner, and embedded minimalist web dashboard starting in `<50ms`.

## 1. Design Constraints

1. **Single Native Binary:** Pure Rust (`tokio` + `axum` + `rustls`), zero Docker, zero external DBs, zero Node runtime, optimized with `opt-level = "z"`, LTO, and stripped symbols.
2. **Drop-In SDK Compatibility:**
   - **S3 (`127.0.0.1:4566`):** Path-style S3 REST/XML (`ListBuckets`, `CreateBucket`, `DeleteBucket`, `ListObjectsV2`, `PutObject` with MD5 ETag, `GetObject` with HTTP `Range`, `HeadObject`, `DeleteObject`), accepting any local/dummy SigV4 credentials.
   - **Redis (`127.0.0.1:6379`):** Native TCP RESP2 server supporting `PING`, `ECHO`, `QUIT`, `SELECT`, `INFO`, `GET`, `SET` (`EX`/`PX`/`NX`/`XX`), `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `INCR`, `DECR`, `MGET`, `MSET`, `KEYS`, `FLUSHDB`, `FLUSHALL`, `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `HSET`, `HGET`, `HGETALL`, `HDEL` with active/lazy TTL expiration and JSON snapshot persistence.
   - **SMTP (`127.0.0.1:1025`):** Native TCP SMTP server supporting `EHLO`/`HELO`, dummy `AUTH PLAIN`/`LOGIN`, `MAIL FROM`, `RCPT TO`, `DATA`, `RSET`, `NOOP`, `QUIT`, parsing headers and plain/HTML bodies for live dashboard inspection.
   - **Cron / Webhook Runner:** Evaluates standard 5-field or 6-field cron expressions from `tinystack.toml`, fires HTTP `GET`/`POST` webhooks or local shell commands, records run history, and supports instant manual trigger from the dashboard.
   - **Web Dashboard (`127.0.0.1:4000`):** Zero-build vanilla HTML/CSS/JS embedded via `include_str!` with 5 dark-monochrome tabs: Overview, S3 Explorer, Redis Inspector, Mail Catcher, and Cron.
3. **Persistence & CI Modes:** Stores state under `.tinystack/` by default (`--data-dir`), or runs purely in-memory with `--ephemeral`.
4. **CLI (`clap` derive):**
   - `tinystack up [--config tinystack.toml] [--data-dir <path>] [--ephemeral] [--only s3,redis,smtp,cron]`
   - `tinystack init`
   - `tinystack env [--config tinystack.toml]`
   - `tinystack reset [--data-dir <path>] [--yes]`
