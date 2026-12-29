# tinystack

> **Zero-Docker local cloud in one <15MB Rust binary** — S3 object storage, Redis KV & queues, SMTP email catcher, cron/webhook runner, and embedded web dashboard in **<50ms**.

Stop booting Docker Desktop and burning 4–6 GB of RAM just to test file uploads, caching, transactional emails, and background jobs locally. `tinystack up` runs your entire local cloud stack natively in a single lightweight Rust process—zero containers, zero VMs, zero cloud accounts.

## Services & Default Ports

| Service | Protocol | Default Endpoint | SDK / Tool Compatibility |
| :--- | :--- | :--- | :--- |
| **Web Dashboard** | HTTP | `http://127.0.0.1:4000` | Embedded zero-dependency offline UI |
| **S3 Object Store** | HTTP (REST/XML) | `http://127.0.0.1:4566` | `@aws-sdk/client-s3`, `boto3`, `aws-sdk-s3`, `aws` CLI |
| **Redis KV & Queues** | TCP (RESP2) | `redis://127.0.0.1:6379` | `ioredis`, `redis-py`, `fred`, `redis-cli` |
| **SMTP Email Catcher** | TCP (SMTP) | `127.0.0.1:1025` | `nodemailer`, `lettre`, Python `smtplib` |
| **Cron Runner** | Internal / HTTP / Shell | Configured in `tinystack.toml` | Standard cron schedules + manual UI trigger |

## Quickstart

```bash
# 1. Generate tinystack.toml and print .env variables
tinystack init

# 2. Boot all local cloud services + live web dashboard
tinystack up

# 3. Print shell-ready .env configuration
tinystack env

# 4. Wipe local .tinystack/ state cleanly
tinystack reset --yes
```

## Design Goals

- **< 15 MB** single native release binary
- **< 25 MB** idle RAM footprint
- **< 50 ms** cold startup time
- **Local-first persistence** in `.tinystack/` (or pure in-memory via `--ephemeral`)
- **Cross-platform** support across Windows, Linux, and macOS

## License

Released under the [MIT License](./LICENSE).
