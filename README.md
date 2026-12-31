# tinystack

[![CI](https://github.com/hatimbenayad/tinystack/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hatimbenayad/tinystack/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/hatimbenayad/tinystack?color=2563eb)](https://github.com/hatimbenayad/tinystack/releases/latest)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

> **Zero-Docker local cloud in one Rust binary** — S3 object storage, Redis RESP2 KV & queues, SMTP email catcher, cron/webhook runner, and embedded web dashboard booting in **`<50ms`**.

![tinystack live embedded local cloud dashboard](docs/demo-dashboard.png)

Stop booting Docker Desktop and burning 4–6 GB of RAM just to test file uploads, caching/queues, transactional emails, and scheduled jobs locally. `tinystack up` starts all of them natively in a single Rust process—zero containers, zero VMs, zero cloud accounts.

---

## Why `tinystack`?

| Metric | Docker Desktop + LocalStack + Redis + MailHog | **`tinystack`** |
| :--- | :--- | :--- |
| **Cold Startup** | ~30–45 seconds | **`< 50 ms`** |
| **Idle Memory** | ~3.5–5.0 GB RAM | **`< 25 MB` RAM** |
| **Install Footprint** | 2+ GB container images | **Single `<15 MB` native binary** |
| **Dependencies** | Docker daemon + compose YAML | **Zero** |
| **CI Ephemeral Mode** | Slow image pulls | **`tinystack up --ephemeral`** |

---

## Services & Drop-In SDK Endpoints

| Service | Protocol | Default Endpoint | Compatible Clients |
| :--- | :--- | :--- | :--- |
| **Web Dashboard** | HTTP | `http://127.0.0.1:4000` | Embedded zero-dependency offline UI |
| **S3 Object Store** | HTTP (REST/XML) | `http://127.0.0.1:4566` | `@aws-sdk/client-s3`, `boto3`, `aws-sdk-s3`, `aws` CLI |
| **Redis KV & Queues** | TCP (RESP2) | `redis://127.0.0.1:6379` | `ioredis`, `redis-py`, `fred`, `redis-cli` |
| **SMTP Email Catcher** | TCP (SMTP) | `smtp://127.0.0.1:1025` | `nodemailer`, `lettre`, Python `smtplib` |
| **Cron Runner** | HTTP / Shell | `tinystack.toml` | 5-field & 6-field cron + 1-click UI trigger |

---

## Quickstart

### Install Prebuilt Binary (No Rust Toolchain Needed)

**macOS (Apple Silicon):**
```sh
curl -fsSL https://github.com/hatimbenayad/tinystack/releases/latest/download/tinystack-v0.1.0-aarch64-apple-darwin.tar.gz | tar -xz
sudo mv tinystack /usr/local/bin/tinystack
```

**Linux (x86_64):**
```sh
curl -fsSL https://github.com/hatimbenayad/tinystack/releases/latest/download/tinystack-v0.1.0-x86_64-unknown-linux-gnu.tar.gz | tar -xz
sudo mv tinystack /usr/local/bin/tinystack
```

**Windows (PowerShell x64):**
```powershell
irm https://github.com/hatimbenayad/tinystack/releases/latest/download/tinystack-v0.1.0-x86_64-pc-windows-msvc.zip -OutFile tinystack.zip
Expand-Archive tinystack.zip -DestinationPath "$env:LOCALAPPDATA\tinystack" -Force
```

Or build from source (`Rust 1.80+`):

```bash
git clone https://github.com/hatimbenayad/tinystack.git
cd tinystack
cargo install --path .
```

### Run Your Local Cloud

```bash
# 1. Generate tinystack.toml and print ready-to-paste .env variables
tinystack init

# 2. Boot S3, Redis, SMTP, Cron, and the live Web Dashboard
tinystack up

# 3. Boot only specific services or run purely in-memory for CI
tinystack up --only s3,redis --ephemeral

# 4. Print .env snippet anytime / wipe .tinystack/ state cleanly
tinystack env
tinystack reset --yes
```

---

## Drop-In SDK Examples

**AWS S3 (`@aws-sdk/client-s3`):**
```ts
import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3";

const s3 = new S3Client({
  region: "us-east-1",
  endpoint: "http://127.0.0.1:4566",
  forcePathStyle: true,
  credentials: { accessKeyId: "tinystack", secretAccessKey: "tinystack" },
});
await s3.send(new PutObjectCommand({ Bucket: "uploads", Key: "hello.txt", Body: "hi" }));
```

**Redis (`ioredis` / `redis-cli`):**
```bash
redis-cli -p 6379 SET session:42 active EX 300
```

**SMTP (`nodemailer`):**
```ts
const transporter = nodemailer.createTransport({ host: "127.0.0.1", port: 1025, secure: false });
```

## License

Released under the [MIT License](LICENSE).
