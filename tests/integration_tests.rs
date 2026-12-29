use tinystack::config::{Config, CronJobConfig};
use tinystack::services::cron::execute_job;
use tinystack::services::RunningStack;
use tinystack::state::AppState;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn ephemeral_test_config() -> Config {
    let mut cfg = Config::default();
    cfg.dashboard.port = 0;
    cfg.s3.port = 0;
    cfg.redis.port = 0;
    cfg.smtp.port = 0;
    cfg.s3.buckets = vec!["uploads".to_string()];
    cfg.cron.jobs = vec![CronJobConfig {
        name: "echo-check".to_string(),
        schedule: "*/5 * * * *".to_string(),
        url: None,
        method: "POST".to_string(),
        body: None,
        command: Some("echo tinystack-cron-ok".to_string()),
    }];
    cfg
}

fn encode_resp_cmd(parts: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        out.extend_from_slice(format!("${}\r\n{}\r\n", p.len(), p).as_bytes());
    }
    out
}

async fn read_resp_line(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) -> String {
    let mut line = String::new();
    reader.read_line(&mut line).await.expect("read RESP line");
    line
}

#[tokio::test]
async fn s3_bucket_object_range_and_xml_list_integration() {
    let state = AppState::new(ephemeral_test_config(), true).expect("init state");
    let stack = RunningStack::start(state).await.expect("start stack");
    let s3_url = stack
        .services
        .iter()
        .find(|s| s.name == "S3 Object Store")
        .expect("s3 bound")
        .endpoint
        .clone();

    let client = reqwest::Client::new();

    // 1. Create bucket
    let create_res = client
        .put(format!("{s3_url}/invoices"))
        .send()
        .await
        .expect("create bucket");
    assert_eq!(create_res.status(), 200);

    // 2. ListBuckets XML includes both uploads and invoices
    let list_b = client
        .get(format!("{s3_url}/"))
        .send()
        .await
        .expect("list buckets")
        .text()
        .await
        .unwrap();
    assert!(list_b.contains("<Name>uploads</Name>"));
    assert!(list_b.contains("<Name>invoices</Name>"));

    // 3. PUT object & check ETag
    let payload = "hello-tinystack-s3-object";
    let put_res = client
        .put(format!("{s3_url}/invoices/2026/inv-01.txt"))
        .header("Content-Type", "text/plain")
        .body(payload)
        .send()
        .await
        .expect("put object");
    assert_eq!(put_res.status(), 200);
    let etag = put_res
        .headers()
        .get("etag")
        .expect("etag header")
        .to_str()
        .unwrap()
        .to_string();
    assert!(etag.starts_with('"') && etag.ends_with('"'));

    // 4. GET object full & Range partial content
    let get_full = client
        .get(format!("{s3_url}/invoices/2026/inv-01.txt"))
        .send()
        .await
        .expect("get object");
    assert_eq!(get_full.status(), 200);
    assert_eq!(get_full.text().await.unwrap(), payload);

    let get_range = client
        .get(format!("{s3_url}/invoices/2026/inv-01.txt"))
        .header("Range", "bytes=0-4")
        .send()
        .await
        .expect("range get");
    assert_eq!(get_range.status(), 206);
    assert_eq!(get_range.text().await.unwrap(), "hello");

    // 5. ListObjectsV2 XML with prefix
    let list_obj = client
        .get(format!("{s3_url}/invoices?list-type=2&prefix=2026/"))
        .send()
        .await
        .expect("list objects")
        .text()
        .await
        .unwrap();
    assert!(list_obj.contains("<Key>2026/inv-01.txt</Key>"));

    // 6. DELETE object
    let del_res = client
        .delete(format!("{s3_url}/invoices/2026/inv-01.txt"))
        .send()
        .await
        .expect("delete object");
    assert_eq!(del_res.status(), 204);

    let gone = client
        .get(format!("{s3_url}/invoices/2026/inv-01.txt"))
        .send()
        .await
        .expect("get deleted");
    assert_eq!(gone.status(), 404);

    stack.shutdown().await;
}

#[tokio::test]
async fn redis_raw_tcp_resp2_integration() {
    let state = AppState::new(ephemeral_test_config(), true).expect("init state");
    let stack = RunningStack::start(state).await.expect("start stack");
    let redis_port = stack
        .services
        .iter()
        .find(|s| s.name == "Redis KV & Queues")
        .expect("redis bound")
        .port;

    let stream = TcpStream::connect(("127.0.0.1", redis_port))
        .await
        .expect("connect redis");
    let (rh, mut wh) = stream.into_split();
    let mut reader = BufReader::new(rh);

    // PING
    wh.write_all(&encode_resp_cmd(&["PING"])).await.unwrap();
    assert_eq!(read_resp_line(&mut reader).await, "+PONG\r\n");

    // SET key val EX 10
    wh.write_all(&encode_resp_cmd(&["SET", "greeting", "hello", "EX", "10"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, "+OK\r\n");

    // GET greeting
    wh.write_all(&encode_resp_cmd(&["GET", "greeting"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, "$5\r\n");
    let mut buf = [0u8; 7];
    reader.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hello\r\n");

    // INCR counter
    wh.write_all(&encode_resp_cmd(&["INCR", "hits"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, ":1\r\n");
    wh.write_all(&encode_resp_cmd(&["INCR", "hits"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, ":2\r\n");

    // LPUSH + RPOP
    wh.write_all(&encode_resp_cmd(&["LPUSH", "jobs", "a", "b"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, ":2\r\n");
    wh.write_all(&encode_resp_cmd(&["RPOP", "jobs"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, "$1\r\n");
    let mut pop_buf = [0u8; 3];
    reader.read_exact(&mut pop_buf).await.unwrap();
    assert_eq!(&pop_buf, b"a\r\n");

    // HSET + HGET
    wh.write_all(&encode_resp_cmd(&["HSET", "user:1", "role", "admin"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, ":1\r\n");
    wh.write_all(&encode_resp_cmd(&["HGET", "user:1", "role"]))
        .await
        .unwrap();
    assert_eq!(read_resp_line(&mut reader).await, "$5\r\n");
    let mut hbuf = [0u8; 7];
    reader.read_exact(&mut hbuf).await.unwrap();
    assert_eq!(&hbuf, b"admin\r\n");

    stack.shutdown().await;
}

#[tokio::test]
async fn smtp_catcher_and_dashboard_api_integration() {
    let state = AppState::new(ephemeral_test_config(), true).expect("init state");
    let stack = RunningStack::start(state.clone())
        .await
        .expect("start stack");
    let smtp_port = stack
        .services
        .iter()
        .find(|s| s.name == "SMTP Mail Catcher")
        .expect("smtp bound")
        .port;
    let dash_url = stack
        .services
        .iter()
        .find(|s| s.name == "Web Dashboard")
        .expect("dashboard bound")
        .endpoint
        .clone();

    // Send an email over raw TCP SMTP
    let stream = TcpStream::connect(("127.0.0.1", smtp_port))
        .await
        .expect("connect smtp");
    let (rh, mut wh) = stream.into_split();
    let mut reader = BufReader::new(rh);

    let greeting = read_resp_line(&mut reader).await;
    assert!(greeting.starts_with("220 "));

    wh.write_all(b"EHLO test.local\r\n").await.unwrap();
    loop {
        let l = read_resp_line(&mut reader).await;
        if l.starts_with("250 ") {
            break;
        }
    }

    wh.write_all(b"MAIL FROM:<noreply@acme.dev>\r\n")
        .await
        .unwrap();
    assert!(read_resp_line(&mut reader).await.starts_with("250 "));

    wh.write_all(b"RCPT TO:<hatim@acme.dev>\r\n").await.unwrap();
    assert!(read_resp_line(&mut reader).await.starts_with("250 "));

    wh.write_all(b"DATA\r\n").await.unwrap();
    assert!(read_resp_line(&mut reader).await.starts_with("354 "));

    wh.write_all(
        b"From: Acme <noreply@acme.dev>\r\nTo: Hatim <hatim@acme.dev>\r\nSubject: Welcome to tinystack\r\n\r\nYour local cloud is live!\r\n.\r\n",
    )
    .await
    .unwrap();
    assert!(read_resp_line(&mut reader).await.starts_with("250 "));

    wh.write_all(b"QUIT\r\n").await.unwrap();
    assert!(read_resp_line(&mut reader).await.starts_with("221 "));

    // Execute configured cron job manually
    let cron_log = execute_job(&state.config.cron.jobs[0], "manual", &state).await;
    assert!(cron_log.success);
    assert!(cron_log.output_snippet.contains("tinystack-cron-ok"));

    // Verify all Dashboard JSON API endpoints
    let client = reqwest::Client::new();

    let status_json: serde_json::Value = client
        .get(format!("{dash_url}/api/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status_json["services"]["smtp"]["emails"], 1);
    assert_eq!(status_json["services"]["cron"]["runs"], 1);

    let s3_json: serde_json::Value = client
        .get(format!("{dash_url}/api/s3"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(s3_json["buckets"][0]["name"], "uploads");

    let redis_json: serde_json::Value = client
        .get(format!("{dash_url}/api/redis"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(redis_json["keys"].is_array());

    let mail_json: serde_json::Value = client
        .get(format!("{dash_url}/api/mail"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mail_json["emails"][0]["subject"], "Welcome to tinystack");
    assert!(mail_json["emails"][0]["text_body"]
        .as_str()
        .unwrap()
        .contains("Your local cloud is live!"));

    stack.shutdown().await;
}

#[tokio::test]
async fn disk_persistence_reloads_s3_and_redis_state() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = ephemeral_test_config();
    cfg.data_dir = dir.path().to_path_buf();

    let state1 = AppState::new(cfg.clone(), false).expect("state1");
    state1
        .s3
        .put_object(
            "uploads",
            "persist.txt",
            "text/plain".to_string(),
            b"persisted-data".to_vec(),
        )
        .await
        .expect("put persisted");
    state1
        .redis
        .execute(&["SET".into(), "persisted_key".into(), "ok".into()])
        .await;
    state1.redis.persist_snapshot().await.expect("save snap");

    // Reload fresh AppState from the same disk directory
    let state2 = AppState::new(cfg, false).expect("state2");
    let (_, bytes) = state2
        .s3
        .get_object("uploads", "persist.txt")
        .await
        .expect("reload s3 object");
    assert_eq!(bytes, b"persisted-data");
    let (resp, _) = state2
        .redis
        .execute(&["GET".into(), "persisted_key".into()])
        .await;
    assert_eq!(
        resp,
        tinystack::services::redis::RespValue::BulkString(Some("ok".to_string()))
    );
}
