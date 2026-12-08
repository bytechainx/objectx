#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试夹具允许直接解包与断言"
)]
//! 本地 HTTP Mock 集成测试：覆盖 `OBJ-GAP-1`（`x-amz-meta-*` 透传与回填）、
//! `OBJ-GAP-2`（元数据键下划线 `_` 与小写归一化）与 `OBJ-GAP-3`（`create_bucket` / `ensure_bucket`）。

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use objectx::minio::{MinioClient, MinioConfig};
use objectx::s3::{
    byte_stream_from_bytes, sha256_hex, DownloadOptions, ObjectKey, S3Client, S3Config, S3Error,
    UploadOptions, EMPTY_PAYLOAD_SHA256,
};

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

fn read_http_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut raw = Vec::new();
    let mut buf = [0_u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let head = String::from_utf8_lossy(&raw[..header_end - 4]);
    let mut lines = head.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();

    let mut headers = Vec::new();
    let mut content_length: usize = 0;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let key = name.trim().to_ascii_lowercase();
            let val = value.trim().to_owned();
            if key == "content-length" {
                content_length = val.parse::<usize>().unwrap_or(0);
            }
            headers.push((key, val));
        }
    }

    let mut body = raw[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&buf[..n]);
    }
    body.truncate(content_length);

    Some(RecordedRequest {
        method,
        target,
        headers,
        body,
    })
}

type ScriptedResponse = (
    &'static str,
    Vec<(&'static str, &'static str)>,
    &'static str,
);

fn spawn_scripted_server(
    responses: Vec<ScriptedResponse>,
) -> (
    String,
    Arc<Mutex<Vec<RecordedRequest>>>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("绑定本地端口必须成功");
    let addr = listener.local_addr().expect("读取地址");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let recorded_srv = Arc::clone(&recorded);
    let handle = std::thread::spawn(move || {
        for (status, headers, body) in responses {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            if let Some(req) = read_http_request(&mut stream) {
                recorded_srv.lock().expect("锁").push(req);
            }
            let mut resp = format!("{status}\r\ncontent-length: {}\r\n", body.len());
            for (k, v) in headers {
                let _ = write!(resp, "{k}: {v}\r\n");
            }
            resp.push_str("connection: close\r\n\r\n");
            resp.push_str(body);
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    (format!("http://{addr}"), recorded, handle)
}

fn s3_config(endpoint: &str, region: &str) -> S3Config {
    S3Config::builder()
        .endpoint(endpoint)
        .region(region)
        .bucket("archive-bucket")
        .access_key_id("AKIAIOSFODNN7EXAMPLE")
        .access_key_secret("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
        .force_path_style(true)
        .allow_unsigned_payload_over_http(true)
        .max_retries(1)
        .request_timeout(Duration::from_secs(2))
        .connect_timeout(Some(Duration::from_secs(1)))
        .build()
        .expect("测试配置有效")
}

#[tokio::test]
async fn ensure_bucket_idempotent_matrix() {
    // 1. 200 OK -> Ok(true)
    {
        let (ep, reqs, handle) = spawn_scripted_server(vec![("HTTP/1.1 200 OK", vec![], "")]);
        let client = S3Client::new(s3_config(&ep, "us-east-1")).expect("client");
        assert!(client.ensure_bucket().await.expect("200 应返回 Ok(true)"));
        handle.join().expect("server");
        let log = reqs.lock().expect("log");
        assert_eq!(log.len(), 1);
        assert_eq!(log[0].method, "PUT");
        assert_eq!(log[0].target, "/archive-bucket");
        assert!(log[0].body.is_empty(), "us-east-1 建桶请求体必须为空");
        assert_eq!(
            log[0].header("x-amz-content-sha256"),
            Some(EMPTY_PAYLOAD_SHA256)
        );
    }

    // 2. 409 BucketAlreadyOwnedByYou -> Ok(false)（不再追加 HEAD）
    {
        let body =
            "<Error><Code>BucketAlreadyOwnedByYou</Code><Message>Already owned</Message></Error>";
        let (ep, reqs, handle) =
            spawn_scripted_server(vec![("HTTP/1.1 409 Conflict", vec![], body)]);
        let client = S3Client::new(s3_config(&ep, "us-east-1")).expect("client");
        assert!(!client
            .ensure_bucket()
            .await
            .expect("BucketAlreadyOwnedByYou 应返回 Ok(false)"));
        handle.join().expect("server");
        assert_eq!(reqs.lock().expect("log").len(), 1);
    }

    // 3. 409 BucketAlreadyExists + HEAD 200 -> Ok(false)（兼容自建 MinIO）
    {
        let body =
            "<Error><Code>BucketAlreadyExists</Code><Message>Already exists</Message></Error>";
        let (ep, reqs, handle) = spawn_scripted_server(vec![
            ("HTTP/1.1 409 Conflict", vec![], body),
            ("HTTP/1.1 200 OK", vec![], ""),
        ]);
        let client = S3Client::new(s3_config(&ep, "us-east-1")).expect("client");
        assert!(!client
            .ensure_bucket()
            .await
            .expect("BucketAlreadyExists + HEAD 200 应返回 Ok(false)"));
        handle.join().expect("server");
        let log = reqs.lock().expect("log");
        assert_eq!(log.len(), 2);
        assert_eq!(log[0].method, "PUT");
        assert_eq!(log[1].method, "HEAD");
    }

    // 4. 409 BucketAlreadyExists + HEAD 403 -> Err(Backend { 409, BucketAlreadyExists }) fail-closed
    {
        let body = "<Error><Code>BucketAlreadyExists</Code><Message>Owned by another account</Message></Error>";
        let (ep, reqs, handle) = spawn_scripted_server(vec![
            ("HTTP/1.1 409 Conflict", vec![], body),
            (
                "HTTP/1.1 403 Forbidden",
                vec![],
                "<Error><Code>AccessDenied</Code><Message>Forbidden</Message></Error>",
            ),
        ]);
        let client = S3Client::new(s3_config(&ep, "us-east-1")).expect("client");
        let err = client
            .ensure_bucket()
            .await
            .expect_err("他人占用的桶必须 fail-closed 返回原始 409");
        handle.join().expect("server");
        assert!(
            matches!(
                &err,
                S3Error::Backend {
                    status: 409,
                    code: Some(code),
                    ..
                } if code == "BucketAlreadyExists"
            ),
            "应返回原始 409 BucketAlreadyExists，实际: {err:?}"
        );
        assert_eq!(reqs.lock().expect("log").len(), 2);
    }

    // 5. 403 AccessDenied -> Err(Backend { 403 })
    {
        let body = "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";
        let (ep, reqs, handle) =
            spawn_scripted_server(vec![("HTTP/1.1 403 Forbidden", vec![], body)]);
        let client = S3Client::new(s3_config(&ep, "us-east-1")).expect("client");
        let err = client.ensure_bucket().await.expect_err("403 必须返回 Err");
        handle.join().expect("server");
        assert!(
            matches!(
                &err,
                S3Error::Backend {
                    status: 403,
                    code: Some(code),
                    ..
                } if code == "AccessDenied"
            ),
            "{err:?}"
        );
        assert_eq!(reqs.lock().expect("log").len(), 1);
    }

    // 6. create_bucket 409 原样返回不吞错；非 us-east-1 携带 XML 与精确 SHA-256
    {
        let body =
            "<Error><Code>BucketAlreadyOwnedByYou</Code><Message>Already owned</Message></Error>";
        let (ep, reqs, handle) =
            spawn_scripted_server(vec![("HTTP/1.1 409 Conflict", vec![], body)]);
        let client = S3Client::new(s3_config(&ep, "ap-southeast-1")).expect("client");
        let err = client
            .create_bucket()
            .await
            .expect_err("create_bucket 遇到 409 不得吞错");
        handle.join().expect("server");
        assert!(matches!(
            &err,
            S3Error::Backend {
                status: 409,
                code: Some(code),
                ..
            } if code == "BucketAlreadyOwnedByYou"
        ));
        let log = reqs.lock().expect("log");
        assert_eq!(log.len(), 1);
        let req_body = std::str::from_utf8(&log[0].body).expect("XML");
        assert!(req_body.contains("<LocationConstraint>ap-southeast-1</LocationConstraint>"));
        assert_eq!(
            log[0].header("x-amz-content-sha256"),
            Some(sha256_hex(&log[0].body).as_str())
        );
    }

    // 7. MinioClient 委托验证（create_bucket + ensure_bucket）
    {
        let conflict =
            "<Error><Code>BucketAlreadyOwnedByYou</Code><Message>Owned</Message></Error>";
        let (ep, reqs, handle) = spawn_scripted_server(vec![
            ("HTTP/1.1 200 OK", vec![], ""),
            ("HTTP/1.1 409 Conflict", vec![], conflict),
        ]);
        let cfg = MinioConfig::builder()
            .endpoint(&ep)
            .region("us-east-1")
            .bucket("archive-bucket")
            .access_key_id("minioadmin")
            .access_key_secret("miniosecret")
            .max_retries(1)
            .build()
            .expect("minio config");
        let client = MinioClient::new(cfg).expect("minio client");
        client
            .create_bucket()
            .await
            .expect("MinioClient::create_bucket");
        assert!(!client
            .ensure_bucket()
            .await
            .expect("MinioClient::ensure_bucket 幂等 false"));
        handle.join().expect("server");
        assert_eq!(reqs.lock().expect("log").len(), 2);
    }
}

#[tokio::test]
async fn roundtrip_user_metadata_and_conditional_put_mock() {
    #[derive(Default)]
    struct StoredObject {
        body: Vec<u8>,
        etag: String,
        content_type: String,
        user_meta: Vec<(String, String)>,
    }

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let endpoint = format!("http://{addr}");

    // 有状态本地 S3/MinIO 桩：覆盖建桶、8 键含下划线元数据写入、HEAD/GET 读回、流式上传与 412 条件写。
    let server = std::thread::spawn(move || {
        let mut bucket_created = false;
        let mut objects: BTreeMap<String, StoredObject> = BTreeMap::new();

        // 处理固定 8 次请求后自动退出。
        for _ in 0..8 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let Some(req) = read_http_request(&mut stream) else {
                continue;
            };

            let resp = match (req.method.as_str(), req.target.as_str()) {
                ("PUT", "/archive-bucket") => {
                    if bucket_created {
                        let body = "<Error><Code>BucketAlreadyOwnedByYou</Code><Message>Owned</Message></Error>";
                        format!(
                            "HTTP/1.1 409 Conflict\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    } else {
                        bucket_created = true;
                        "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            .to_owned()
                    }
                }
                ("PUT", path) => {
                    let exists = objects.contains_key(path);
                    if req.header("if-none-match") == Some("*") && exists {
                        let body = "<Error><Code>PreconditionFailed</Code><Message>Precondition Failed</Message></Error>";
                        format!(
                            "HTTP/1.1 412 Precondition Failed\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    } else {
                        let user_meta: Vec<(String, String)> = req
                            .headers
                            .iter()
                            .filter(|(k, _)| k.starts_with("x-amz-meta-"))
                            .cloned()
                            .collect();
                        let content_type = req
                            .header("content-type")
                            .unwrap_or("application/octet-stream")
                            .to_owned();
                        let etag = format!("\"{}\"", &sha256_hex(&req.body)[..16]);
                        objects.insert(
                            path.to_owned(),
                            StoredObject {
                                body: req.body,
                                etag: etag.clone(),
                                content_type,
                                user_meta,
                            },
                        );
                        format!(
                            "HTTP/1.1 200 OK\r\netag: {etag}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                        )
                    }
                }
                ("HEAD", path) => match objects.get(path) {
                    Some(obj) => {
                        let mut out = format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\netag: {}\r\ncontent-type: {}\r\n",
                            obj.body.len(),
                            obj.etag,
                            obj.content_type
                        );
                        for (k, v) in &obj.user_meta {
                            let _ = write!(out, "{k}: {v}\r\n");
                        }
                        out.push_str("connection: close\r\n\r\n");
                        out
                    }
                    None => {
                        "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            .to_owned()
                    }
                },
                ("GET", path) => match objects.get(path) {
                    Some(obj) => {
                        let mut out = format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\netag: {}\r\ncontent-type: {}\r\n",
                            obj.body.len(),
                            obj.etag,
                            obj.content_type
                        );
                        for (k, v) in &obj.user_meta {
                            let _ = write!(out, "{k}: {v}\r\n");
                        }
                        out.push_str("connection: close\r\n\r\n");
                        out.push_str(&String::from_utf8_lossy(&obj.body));
                        out
                    }
                    None => {
                        "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            .to_owned()
                    }
                },
                _ => "HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    .to_owned(),
            };
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });

    let cfg = MinioConfig::builder()
        .endpoint(&endpoint)
        .bucket("archive-bucket")
        .access_key_id("minioadmin")
        .access_key_secret("miniosecret")
        .allow_unsigned_payload_over_http(true)
        .max_retries(1)
        .build()
        .expect("config");
    let client = MinioClient::new(cfg).expect("client");

    // 1 & 2: ensure_bucket 两次：首 true 次 false
    assert!(client.ensure_bucket().await.expect("首次建桶"));
    assert!(!client.ensure_bucket().await.expect("二次幂等"));

    // 3: put_object 写入 8 个含下划线元数据头（含引号与特殊符号）
    let key = ObjectKey::new("yahoo/raw/2026-12-08/gspc.json").expect("key");
    let body_v1 = Bytes::from_static(br#"{"symbol":"^GSPC","price":6000}"#);
    let sha_v1 = sha256_hex(&body_v1);
    let opts = UploadOptions::default()
        .with_content_type("application/json")
        .with_if_none_match("*")
        .push_metadata("SHA256", &sha_v1)
        .push_metadata("content_type", "application/json")
        .push_metadata("artifact_kind", "quote_snapshot")
        .push_metadata("provider_symbol", "\"^GSPC\"")
        .push_metadata("request_id", "req-001")
        .push_metadata("client_version", "0.1.0")
        .push_metadata("created_at", "2026-12-08T00:00:00Z")
        .push_metadata("schema_version", "1");
    let put_meta = client
        .put_object(&key, body_v1.clone(), &opts)
        .await
        .expect("首次写入");
    assert_eq!(put_meta.user_metadata("sha256"), Some(sha_v1.as_str()));
    assert_eq!(
        put_meta.user_metadata("provider_symbol"),
        Some("\"^GSPC\""),
        "put_object 回填元数据保留引号"
    );
    assert_eq!(put_meta.user_metadata.len(), 8);

    // 4: head_object 完整读回全部 8 键
    let head_meta = client.head_object(&key).await.expect("head_object");
    assert_eq!(head_meta.user_metadata.len(), 8);
    assert_eq!(head_meta.user_metadata("SHA256"), Some(sha_v1.as_str()));
    assert_eq!(
        head_meta.user_metadata("artifact_kind"),
        Some("quote_snapshot")
    );
    assert_eq!(
        head_meta.user_metadata("provider_symbol"),
        Some("\"^GSPC\""),
        "head_object 不误裁引号"
    );
    assert_eq!(head_meta.user_metadata("schema_version"), Some("1"));

    // 5: get_object 完整读回正文 + 全部 8 键
    let (get_meta, mut stream) = client
        .get_object(&key, &DownloadOptions::default())
        .await
        .expect("get_object");
    let mut got_bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        got_bytes.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(got_bytes, body_v1.as_ref());
    assert_eq!(get_meta.user_metadata.len(), 8);
    assert_eq!(get_meta.user_metadata("sha256"), Some(sha_v1.as_str()));
    assert_eq!(get_meta.user_metadata("provider_symbol"), Some("\"^GSPC\""));

    // 6 & 7: 条件写 with_if_none_match("*") 收到 412 后经 head_object 区分同哈希去重 vs 异哈希冲突
    let body_v2 = Bytes::from_static(br#"{"symbol":"^GSPC","price":9999}"#);
    let sha_v2 = sha256_hex(&body_v2);
    let conflict_opts = UploadOptions::default()
        .with_if_none_match("*")
        .push_metadata("sha256", &sha_v2);
    let err = client
        .put_object(&key, body_v2, &conflict_opts)
        .await
        .expect_err("已存在键条件写必须 412");
    assert!(matches!(err, S3Error::Backend { status: 412, .. }));
    let existing = client.head_object(&key).await.expect("冲突后 head");
    assert_eq!(existing.user_metadata("sha256"), Some(sha_v1.as_str()));
    assert_ne!(existing.user_metadata("sha256"), Some(sha_v2.as_str()));

    // 8: put_object_stream 同步回填归一化 user_metadata
    let stream_key = ObjectKey::new("yahoo/raw/2026-12-08/stream.bin").expect("key");
    let stream_opts = UploadOptions::default()
        .with_content_type("application/octet-stream")
        .push_metadata("Artifact_Kind", "stream_archive")
        .push_metadata("tags", " a ")
        .push_metadata("TAGS", " b ");
    let stream_meta = client
        .put_object_stream(
            &stream_key,
            byte_stream_from_bytes(Bytes::from_static(b"stream-body")),
            &stream_opts,
            Some(11),
        )
        .await
        .expect("put_object_stream");
    assert_eq!(
        stream_meta.user_metadata("artifact_kind"),
        Some("stream_archive")
    );
    assert_eq!(stream_meta.user_metadata("tags"), Some("a, b"));

    server.join().expect("mock server exit cleanly");
}
