#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "协议夹具在断言失败时立即终止"
)]
//! S3/MinIO 客户端边界。两个 HTTP 端点共享内存夹具，用于验证调用方的恢复流程。

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{stream, StreamExt};
use objectx::s3::{
    sha256_hex, DownloadOptions, ObjectKey, S3Client, S3Config, S3Error, UploadOptions,
    UNSIGNED_PAYLOAD,
};

const BUCKET: &str = "admission-fixture";
const KEY: &str = "archive.bin";
const ETAG: &str = "opaque-version";
const TIMEOUT: Duration = Duration::from_secs(4);

struct Request {
    line: String,
    headers: BTreeMap<String, String>,
}

impl Request {
    fn read(reader: &mut impl BufRead) -> Self {
        let mut line = String::new();
        reader.read_line(&mut line).expect("读取请求行");
        let mut headers = BTreeMap::new();
        loop {
            let mut header = String::new();
            assert_ne!(
                reader.read_line(&mut header).expect("读取请求头"),
                0,
                "请求头未以空行结束前遭遇 EOF"
            );
            if header == "\r\n" {
                break;
            }
            let (name, value) = header.split_once(':').expect("请求头必须包含冒号");
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        Self { line, headers }
    }

    fn assert_object_method(&self, method: &str) {
        // 精确匹配对象路径，捕获任何多段上传查询串或改用 POST / DELETE 的行为。
        assert_eq!(
            self.line,
            format!("{method} /{BUCKET}/{KEY} HTTP/1.1\r\n"),
            "对象请求行必须精确匹配 {method} /{BUCKET}/{KEY}"
        );
    }
}

fn serve(
    count: usize,
    mut handle: impl FnMut(usize, Request, &mut BufReader<TcpStream>) + Send + 'static,
) -> (S3Client, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("绑定临时协议端点");
    let addr = listener.local_addr().expect("读取临时端点地址");
    listener.set_nonblocking(true).expect("设置接收限时");
    let server = thread::spawn(move || {
        for index in 0..count {
            let deadline = Instant::now() + TIMEOUT;
            let connection = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "缺少协议请求 {index}");
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("接收协议请求失败：{error}"),
                }
            };
            connection
                .set_read_timeout(Some(TIMEOUT))
                .expect("设置读取限时");
            connection
                .set_write_timeout(Some(TIMEOUT))
                .expect("设置写入限时");
            let mut stream = BufReader::new(connection);
            let request = Request::read(&mut stream);
            handle(index, request, &mut stream);
        }
    });
    let config = S3Config::builder()
        .endpoint(format!("http://{addr}"))
        .force_path_style(true)
        .allow_unsigned_payload_over_http(true)
        .bucket(BUCKET)
        .access_key_id("fixture-key")
        .access_key_secret("fixture-secret")
        .request_timeout(TIMEOUT)
        .max_retries(2)
        .build()
        .expect("协议端点配置");
    (S3Client::new(config).expect("构造客户端"), server)
}

fn reply(stream: &mut BufReader<TcpStream>, status: &str, headers: &str, body: &[u8]) {
    let socket = stream.get_mut();
    write!(
        socket,
        "HTTP/1.1 {status}\r\nConnection: close\r\n{headers}\r\n"
    )
    .expect("写入响应头");
    socket.write_all(body).expect("写入响应体");
}

fn error_reply(stream: &mut BufReader<TcpStream>, status: &str, code: &str) {
    let body = format!("<Error><Code>{code}</Code><Message>fixture</Message></Error>");
    reply(
        stream,
        status,
        &format!("Content-Length: {}\r\n", body.len()),
        body.as_bytes(),
    );
}

#[tokio::test]
async fn s3_stream_at_and_above_5_gib_remains_one_put() {
    const LIMIT: u64 = 5 * 1024 * 1024 * 1024;
    for (size, status, status_line, code) in [
        (LIMIT, 503, "503 Service Unavailable", "SlowDown"),
        (LIMIT + 1, 400, "400 Bad Request", "EntityTooLarge"),
    ] {
        let (client, server) = serve(1, move |_, request, stream| {
            request.assert_object_method("PUT");
            assert_eq!(request.headers["content-length"], size.to_string());
            assert_eq!(request.headers["x-amz-content-sha256"], UNSIGNED_PAYLOAD);
            assert!(!request.headers.contains_key("transfer-encoding"));
            error_reply(stream, status_line, code);
        });
        // 夹具读完请求头即拒绝，始终挂起的流无需生成或分配 GiB 级载荷。
        let error = client
            .put_object_stream(
                &ObjectKey::new(KEY).expect("对象键"),
                Box::pin(stream::pending()),
                &UploadOptions::default(),
                Some(size),
            )
            .await
            .expect_err("必须返回原始服务端拒绝");
        assert!(
            matches!(error, S3Error::Backend { status: actual, code: Some(ref actual_code), .. }
            if actual == status && actual_code == code),
            "{error:?}"
        );
        server.join().expect("验证单次 PUT 的协议请求");
    }
}

#[tokio::test]
async fn concurrent_conditional_puts_expose_412_for_readback_reconciliation() {
    for (first, second) in [(b"same", b"same"), (b"left", b"rght")] {
        let committed = Arc::new(Mutex::new(None::<Vec<u8>>));
        let (first_sent, first_arrived) = mpsc::sync_channel(1);
        let (second_sent, second_arrived) = mpsc::sync_channel(1);
        let serve_writer = |count, arrived: mpsc::Receiver<()>, ready: mpsc::SyncSender<()>| {
            let committed = Arc::clone(&committed);
            serve(count, move |index, request, stream| match index {
                0 => {
                    request.assert_object_method("PUT");
                    assert_eq!(request.headers["if-none-match"], "*");
                    assert!(request.headers["authorization"]
                        .contains("SignedHeaders=host;if-none-match;"));
                    let mut body = [0; 4];
                    assert_eq!(request.headers["content-length"], body.len().to_string());
                    stream.read_exact(&mut body).expect("读取条件写载荷");
                    let sha = sha256_hex(&body);
                    assert_eq!(request.headers["x-amz-content-sha256"], sha);
                    assert_eq!(request.headers["x-amz-meta-sha256"], sha);
                    ready.send(()).expect("通知另一端条件写已到达");
                    arrived
                        .recv_timeout(TIMEOUT)
                        .expect("两端必须同时收到条件写");
                    let mut object = committed.lock().expect("读取共享对象");
                    if object.is_some() {
                        error_reply(stream, "412 Precondition Failed", "PreconditionFailed");
                    } else {
                        *object = Some(body.to_vec());
                        reply(
                            stream,
                            "200 OK",
                            &format!("Content-Length: 0\r\nETag: \"{ETAG}\"\r\n"),
                            b"",
                        );
                    }
                }
                1 | 2 => {
                    let is_head = index == 1;
                    request.assert_object_method(if is_head { "HEAD" } else { "GET" });
                    let object = committed.lock().expect("读取共享对象");
                    let body = object.as_deref().expect("必须已经有唯一提交");
                    let headers = format!(
                        "Content-Length: {}\r\nETag: \"{ETAG}\"\r\nx-amz-meta-sha256: {}\r\n",
                        body.len(),
                        sha256_hex(body)
                    );
                    reply(stream, "200 OK", &headers, if is_head { b"" } else { body });
                }
                _ => panic!("未登记的请求 {index}"),
            })
        };
        let (primary, primary_server) = serve_writer(1, second_arrived, first_sent);
        let (secondary, secondary_server) = serve_writer(3, first_arrived, second_sent);
        let key = ObjectKey::new(KEY).expect("对象键");
        let options = |body: &[u8]| {
            UploadOptions::default()
                .with_if_none_match("*")
                .push_metadata("sha256", sha256_hex(body))
        };
        let left_options = options(first);
        let right_options = options(second);
        let (left, right) = tokio::join!(
            primary.put_object(&key, Bytes::from_static(first), &left_options),
            secondary.put_object(&key, Bytes::from_static(second), &right_options),
        );
        let (winner, committed_bytes, error, attempted_bytes) = match (left, right) {
            (Ok(winner), Err(error)) => (winner, first, error, second),
            (Err(error), Ok(winner)) => (winner, second, error, first),
            (left, right) => panic!("两个并发写入必须恰好一个成功：{left:?}, {right:?}"),
        };
        assert!(
            matches!(&error, S3Error::Backend { status: 412, code: Some(code), .. }
            if code == "PreconditionFailed"),
            "{error:?}"
        );
        assert!(!error.is_retryable());
        let head = secondary
            .head_object(&key)
            .await
            .expect("HEAD 获取已提交对象身份");
        let stored = secondary
            .get_object_bytes(&key)
            .await
            .expect("GET 读取已提交对象");
        let stored_sha = sha256_hex(&stored);
        assert_eq!(head.etag, winner.etag);
        assert_eq!(head.etag.as_deref(), Some(ETAG));
        assert_eq!(head.user_metadata("sha256"), Some(stored_sha.as_str()));
        assert_eq!(stored.as_ref(), committed_bytes);
        // 412 一律透传。调用方在读回并校验后，才可把同哈希认作幂等成功。
        assert_eq!(sha256_hex(attempted_bytes) == stored_sha, first == second);
        primary_server.join().expect("核对主端点请求");
        secondary_server.join().expect("核对备端点请求");
    }
}

#[tokio::test]
async fn response_headers_retry_and_partial_read_requires_explicit_endpoint_switch() {
    let (received_prefix, wait_for_prefix) = mpsc::sync_channel(1);
    let (primary, primary_server) = serve(2, move |index, request, wire| {
        request.assert_object_method("GET");
        assert_eq!(request.headers["range"], "bytes=0-7");
        if index == 0 {
            error_reply(wire, "503 Service Unavailable", "SlowDown");
        } else {
            reply(
                wire,
                "206 Partial Content",
                "Content-Length: 8\r\nContent-Range: bytes 0-7/8\r\nETag: \"opaque-version\"\r\n",
                b"abcd",
            );
            // 收到客户端确认后再断开，保证确实消费过部分响应体。
            wait_for_prefix
                .recv_timeout(TIMEOUT)
                .expect("客户端必须先读到前半段");
        }
    });
    let key = ObjectKey::new(KEY).expect("对象键");
    let (meta, mut body) = primary
        .get_object(&key, &DownloadOptions::with_range(0, 7))
        .await
        .expect("同端点上的 503 必须自动重试");
    assert_eq!(meta.size, 8);
    let mut assembled = Vec::new();
    while assembled.len() < 4 {
        let chunk = body
            .next()
            .await
            .expect("必须收到前半段")
            .expect("断开前的数据块");
        assembled.extend_from_slice(&chunk);
    }
    assert_eq!(assembled, b"abcd");
    received_prefix.send(()).expect("通知主端点断开");
    assert!(
        matches!(body.next().await, Some(Err(_))),
        "提前 EOF 必须作为流错误交给调用方"
    );
    assert!(
        body.next().await.is_none(),
        "中断的流不得自动重放或拼接数据"
    );
    primary_server.join().expect("核对主端点请求");

    let (secondary, secondary_server) = serve(1, |_, request, wire| {
        request.assert_object_method("GET");
        assert_eq!(request.headers["range"], "bytes=4-7");
        reply(
            wire,
            "206 Partial Content",
            "Content-Length: 4\r\nContent-Range: bytes 4-7/8\r\nETag: \"opaque-version\"\r\n",
            b"efgh",
        );
    });
    let offset = u64::try_from(assembled.len()).expect("已读取字节数");
    let (resumed_meta, mut resumed) = secondary
        .get_object(&key, &DownloadOptions::with_range(offset, 7))
        .await
        .expect("切换端点后按已消费字节续读");
    assert_eq!(resumed_meta.etag, meta.etag);
    assert_eq!(resumed_meta.etag.as_deref(), Some(ETAG));
    while let Some(chunk) = resumed.next().await {
        assembled.extend_from_slice(&chunk.expect("备端点读取成功"));
    }
    assert_eq!(assembled.len(), 8);
    assert_eq!(sha256_hex(&assembled), sha256_hex(b"abcdefgh"));
    secondary_server.join().expect("核对备端点请求");
}
