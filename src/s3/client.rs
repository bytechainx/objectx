//! S3 客户端：`SigV4` 头签名、并发背压、重试与数据面操作。
//!
//! 所有请求都经过同一条链路：获取 [`Semaphore`] 许可 → 计算 `x-amz-date` /
//! `x-amz-content-sha256` → `SigV4` 签名 → 发送 → 状态码与 XML 错误映射 →
//! 按 [`RetryConfig`] 策略重试。
//!
//! 说明：
//!
//! - [`S3Client::connect`] **不发起网络请求**，只做配置校验与 HTTP 客户端构造；
//!   连通性请用 [`S3Client::ping`] 显式验证（`HEAD /{bucket}`）。
//! - [`S3Client::put_object_stream`] 使用 `UNSIGNED-PAYLOAD` 占位哈希，即**签名不
//!   覆盖请求体**。HTTPS 下传输层仍保证完整性；明文 HTTP 下两个环节同时失守，
//!   故该组合默认被拒绝，需显式放行。流式请求体无法回放，故不做重试。
//! - 批量删除 [`S3Client::delete_objects`] 走 `DeleteObjects` 协议：请求体由
//!   [`build_delete_objects_body`](crate::s3::build_delete_objects_body) 构造，
//!   响应由 [`parse_delete_objects`](crate::s3::parse_delete_objects) 解析，
//!   逐键失败保留在 [`DeleteObjectsResult::errors`](crate::s3::DeleteObjectsResult)
//!   中；超过 [`MAX_DELETE_OBJECTS`] 自动分块。
//! - `max_in_flight` 覆盖**整个请求生命周期**：并发许可由请求发起时取得，直到
//!   响应处理完毕才释放。[`S3Client::get_object`] 返回的字节流会**继续持有**该许可
//!   （见 [`guarded_body_stream`]），因此流未被消费完或未被丢弃之前，不会让出并发额度。

// [INPUT]: 依赖 S3 配置、签名、重试与数据面类型。
// [OUTPUT]: 定义 S3Client、共享请求描述、版本参数与响应头处理。
// [POS]: S3 客户端门面，供单对象与批量数据面共享 HTTP 逻辑。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::collections::{btree_map::Entry, BTreeMap};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_core::Stream;
use reqwest::header::HeaderMap;
use reqwest::Method;
use reqwest::StatusCode;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::s3::config::S3Config;
use crate::s3::error::{S3Error, S3Result};
use crate::s3::retry::RetryConfig;
use crate::s3::sign;
use crate::s3::types::{ByteStream, ObjectKey, ObjectMeta};
use crate::s3::xml;

mod api;
mod batch;
mod inner;

/// 读取**错误**响应时最多保留的字节数（避免无界读取与日志放大）。
pub const MAX_ERROR_BODY_BYTES: usize = 4096;
/// 错误消息中保留的最大字符数。
pub const MAX_ERROR_MESSAGE_CHARS: usize = 512;
/// 单次 `ListObjectsV2` 允许的最大页大小。
pub const MAX_LIST_KEYS: usize = 1_000;
/// 单次 `DeleteObjects` 允许的最大对象数（S3 协议上限）。
pub const MAX_DELETE_OBJECTS: usize = 1_000;

/// 健康检查结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Health {
    /// `HEAD /{bucket}` 是否可用（`401` / `403` 视为“可达但无权限”，仍算健康）。
    pub healthy: bool,
    /// 实际使用的 endpoint。
    pub endpoint: String,
    /// 目标存储桶。
    pub bucket: String,
    /// `HEAD /{bucket}` 往返耗时（毫秒）。
    pub latency_ms: u64,
}

/// 一次请求的签名输入（方法、寻址、参与签名的头与载荷哈希）。
struct RequestSpec {
    method: reqwest::Method,
    /// 完整 URL（不含查询串）。
    url: String,
    /// `Host` 头（参与签名）。
    host: String,
    /// 规范化 URI（参与签名）。
    canonical_uri: String,
    /// 查询参数（参与签名）。
    query: Vec<(String, String)>,
    /// 除 `host` / `x-amz-date` / `x-amz-content-sha256` 之外的附加签名头。
    extra_headers: Vec<(String, String)>,
    /// 载荷哈希或 [`UNSIGNED_PAYLOAD`](crate::s3::UNSIGNED_PAYLOAD)。
    payload_hash: String,
}

impl RequestSpec {
    /// 构造基础请求描述；`payload_hash` 默认为空请求体的哈希。
    ///
    /// `method` 取 [`reqwest::Method`] 常量而非字符串：字符串需要解析，解析失败时
    /// 无论回退到哪个方法都会让「方法写错了」这一事实悄无声息地溜过去。
    fn new(method: Method, config: &S3Config, key: Option<&str>) -> Self {
        let parts = config.endpoint_parts(key);
        Self {
            method,
            url: parts.url,
            host: parts.host,
            canonical_uri: parts.canonical_uri,
            query: Vec::new(),
            extra_headers: Vec::new(),
            payload_hash: sign::EMPTY_PAYLOAD_SHA256.to_owned(),
        }
    }

    fn with_query(mut self, query: Vec<(String, String)>) -> Self {
        self.query = query;
        self
    }

    fn with_version_id(mut self, version_id: Option<&str>) -> S3Result<Self> {
        if let Some(version_id) = version_id {
            if !valid_version_id(version_id) {
                return Err(S3Error::Config(
                    "version_id 不能为空或包含空白、控制字符".to_owned(),
                ));
            }
            // 查询参数保留原值，由 SigV4 查询串编码器统一处理签名与 URL。
            self.query
                .push(("versionId".to_owned(), version_id.to_owned()));
        }
        Ok(self)
    }

    fn with_headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.extra_headers = headers;
        self
    }

    fn with_payload_hash(mut self, payload_hash: impl Into<String>) -> Self {
        self.payload_hash = payload_hash.into();
        self
    }
}

/// 共享状态：HTTP 客户端、配置、重试策略与背压信号量。
struct Inner {
    http: reqwest::Client,
    config: S3Config,
    retry: RetryConfig,
    sem: Arc<Semaphore>,
}

/// S3 客户端。
///
/// 内部为 `Arc`，克隆廉价；克隆体共享同一个 `reqwest::Client` 连接池与并发额度。
#[derive(Clone)]
pub struct S3Client {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for S3Client {
    /// 只打印目标端点与桶名（不含任何凭据）。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Client")
            .field("endpoint", &self.inner.config.effective_endpoint())
            .field("bucket", &self.inner.config.bucket)
            .field("force_path_style", &self.inner.config.force_path_style)
            .field("max_in_flight", &self.inner.config.max_in_flight)
            .finish()
    }
}

/// 持有并发许可的响应体流。
///
/// `max_in_flight` 的语义是「同时在途的请求上限」。响应体的读取发生在
/// [`S3Client::get_object`] 返回**之后**，若不把许可带到这里，慢速大对象下载可以
/// 无限并发，并发上限便形同虚设。因此许可随本结构体保存：
///
/// - 读到流结束（`None`）时**立即**归还额度，不必等调用方 drop；
/// - 调用方提前 drop 时随析构归还；
/// - 结束后再被 poll 仍返回 `None`，**不 panic**。
///
/// 最后一点是刻意不用 [`futures_util::stream::unfold`] 的原因：后者在返回过
/// `None` 之后再被 poll 会直接 panic，那等于给公开的下载流引入一条可被误用触发的
/// panic 路径。
struct GuardedBodyStream {
    /// 响应体流；读到结束后置 `None`。
    body: Option<futures_util::stream::BoxStream<'static, Result<Bytes, reqwest::Error>>>,
    /// 并发许可；置 `None` 即归还额度。
    permit: Option<OwnedSemaphorePermit>,
}

impl Stream for GuardedBodyStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(body) = this.body.as_mut() else {
            // 已结束：保持返回 `None`，可安全重复 poll。
            return Poll::Ready(None);
        };
        match body.as_mut().poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(chunk))) => Poll::Ready(Some(Ok(chunk))),
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(std::io::Error::other(error)))),
            Poll::Ready(None) => {
                this.body = None;
                // 传输结束即归还并发额度，无需等待流被 drop。
                this.permit = None;
                Poll::Ready(None)
            }
        }
    }
}

/// 把并发许可附着到响应体流上（见 [`GuardedBodyStream`]）。
fn guarded_body_stream(permit: OwnedSemaphorePermit, response: reqwest::Response) -> ByteStream {
    Box::pin(GuardedBodyStream {
        body: Some(Box::pin(response.bytes_stream())),
        permit: Some(permit),
    })
}

/// 构造 `reqwest::Client`（超时、`User-Agent`、自定义 CA 与连接池）。
fn build_http_client(config: &S3Config) -> S3Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .user_agent(config.user_agent.clone())
        .timeout(Duration::from_millis(config.request_timeout_ms));
    if config.connect_timeout_ms > 0 {
        builder = builder.connect_timeout(Duration::from_millis(config.connect_timeout_ms));
    }
    if let Some(ca_file) = config.tls_ca_file.as_deref() {
        let cert = load_ca_certificate(ca_file)?;
        builder = builder.add_root_certificate(cert);
    }
    builder
        .build()
        .map_err(|error| S3Error::Config(format!("HTTP 客户端构建失败: {error}")))
}

/// 从 PEM 文件加载并校验自定义 CA 根证书（不可读或非有效 PEM 一律 fail-closed）。
fn load_ca_certificate(path: &str) -> S3Result<reqwest::Certificate> {
    if path.trim().is_empty() {
        return Err(S3Error::Config("tls_ca_file 不能为空".to_owned()));
    }
    let pem = std::fs::read(path)
        .map_err(|error| S3Error::Config(format!("无法读取 tls_ca_file ({path}): {error}")))?;
    let certs = reqwest::Certificate::from_pem_bundle(&pem)
        .map_err(|error| S3Error::Config(format!("tls_ca_file PEM 解析失败: {error}")))?;
    if certs.is_empty() {
        return Err(S3Error::Config(
            "tls_ca_file 未包含有效 PEM 证书".to_owned(),
        ));
    }
    reqwest::Certificate::from_pem(&pem)
        .map_err(|error| S3Error::Config(format!("tls_ca_file PEM 加载失败: {error}")))
}

/// `401` / `403`：端点可达，但当前凭据无权执行该操作。
fn is_reachable_without_permission(status: StatusCode) -> bool {
    status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN
}

/// 构造 `CreateBucket`（`PUT /{bucket}`）请求描述与可选 XML 请求体。
///
/// `us-east-1` 发送空体与 [`EMPTY_PAYLOAD_SHA256`](crate::s3::EMPTY_PAYLOAD_SHA256)；
/// 其余区域附带 `<CreateBucketConfiguration>` XML 并计算精确 SHA-256 载荷哈希。
fn create_bucket_spec(config: &S3Config) -> (RequestSpec, Option<Bytes>) {
    match xml::build_create_bucket_body(&config.region) {
        Some(body) => {
            let body_bytes = Bytes::from(body.into_bytes());
            let spec = RequestSpec::new(Method::PUT, config, None)
                .with_headers(vec![(
                    "content-type".to_owned(),
                    "application/xml".to_owned(),
                )])
                .with_payload_hash(sign::sha256_hex(&body_bytes));
            (spec, Some(body_bytes))
        }
        None => (RequestSpec::new(Method::PUT, config, None), None),
    }
}

/// 从响应头构造对象元数据。
fn object_meta_from_headers(key: &ObjectKey, headers: &HeaderMap) -> ObjectMeta {
    let size = header_value(headers, "content-length")
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or_default();
    ObjectMeta {
        key: key.as_str().to_owned(),
        size,
        etag: etag_header_value(headers),
        last_modified: header_value(headers, "last-modified"),
        content_type: header_value(headers, "content-type"),
        user_metadata: extract_user_metadata(headers),
    }
}

/// 提取所有 `x-amz-meta-*` 响应头为确定性映射（键名已去前缀并保证 ASCII 小写）。
///
/// - 过滤空后缀键名与非 UTF-8 头值；
/// - 保留值内引号不做 `trim_matches('"')`，仅按 RFC 9110 对头值首尾做 `trim()`；
/// - 同一键出现多值时按 RFC 9110 以 `, ` 拼接。
fn extract_user_metadata(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut metadata = BTreeMap::new();
    for (name, value) in headers {
        let Some(meta_key) = name.as_str().strip_prefix("x-amz-meta-") else {
            continue;
        };
        if meta_key.is_empty() {
            continue;
        }
        let Ok(raw) = value.to_str() else {
            continue;
        };
        let trimmed = raw.trim();
        match metadata.entry(meta_key.to_owned()) {
            Entry::Vacant(slot) => {
                slot.insert(trimmed.to_owned());
            }
            Entry::Occupied(mut slot) => {
                let existing = slot.get_mut();
                existing.push_str(", ");
                existing.push_str(trimmed);
            }
        }
    }
    metadata
}

/// 读取响应头取值（缺失或非 UTF-8 时返回 `None`，保留原值不做引号裁剪）。
fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// 读取 `ETag` 响应头并去掉首尾双引号。
fn etag_header_value(headers: &HeaderMap) -> Option<String> {
    header_value(headers, "etag")
        .map(|value| value.trim_matches('"').to_owned())
        .filter(|value| !value.is_empty())
}

/// 版本 ID 是不透明值，校验时保留原样。
fn valid_version_id(value: &str) -> bool {
    !value.is_empty()
        && !value
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control())
}

/// 只接受单个有效的版本响应头，防止把歧义值用作固定版本查询。
fn version_id_header_value(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all("x-amz-version-id").iter();
    let value = std::str::from_utf8(values.next()?.as_bytes()).ok()?;
    if values.next().is_some() || !valid_version_id(value) {
        return None;
    }
    Some(value.to_owned())
}

/// 固定版本读回必须由服务端确认版本，以防端点忽略查询参数。
fn require_response_version(headers: &HeaderMap, requested: &str) -> S3Result<String> {
    let received = version_id_header_value(headers).ok_or_else(|| {
        S3Error::Serialization("固定版本读取缺少有效的 x-amz-version-id 响应头".to_owned())
    })?;
    if received != requested {
        return Err(S3Error::Serialization(
            "x-amz-version-id 响应头与请求的 version_id 不一致".to_owned(),
        ));
    }
    Ok(received)
}

/// 把传输层错误映射为连接/超时错误（不回显 URL 与凭据）。
fn map_transport_error(error: &reqwest::Error) -> S3Error {
    if error.is_timeout() {
        return S3Error::Timeout("请求超时（远端未在时限内响应）".to_owned());
    }
    let stage = if error.is_connect() {
        "建立连接"
    } else if error.is_body() {
        "发送请求体"
    } else if error.is_decode() {
        "解析响应"
    } else if error.is_redirect() {
        "跟随重定向"
    } else if error.is_request() {
        "构造请求"
    } else {
        "传输"
    };
    S3Error::Connection(format!("{stage}失败（远端不可达或被拒绝）"))
}

/// 把 HTTP 状态码与 S3 错误体映射为错误。
///
/// `message` 只保留服务端 `<Message>` 并按 [`MAX_ERROR_MESSAGE_CHARS`] 截断，
/// 不含任何凭据。
fn map_http_error(status: StatusCode, body: &[u8]) -> S3Error {
    let text = String::from_utf8_lossy(body);
    let (code, message) = match xml::parse_error_code_message(&text) {
        Some((code, message)) => (
            Some(code),
            truncate_chars(&message, MAX_ERROR_MESSAGE_CHARS),
        ),
        None => (None, format!("S3 请求失败（HTTP {}）", status.as_u16())),
    };
    S3Error::Backend {
        status: status.as_u16(),
        code,
        message,
    }
}

/// 有界读取响应体前缀（最多 [`MAX_ERROR_BODY_BYTES`]）。
async fn read_body_prefix(response: reqwest::Response) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(MAX_ERROR_BODY_BYTES);
    let mut stream = response.bytes_stream();
    while prefix.len() < MAX_ERROR_BODY_BYTES {
        match futures_util::StreamExt::next(&mut stream).await {
            Some(Ok(chunk)) => {
                let remaining = MAX_ERROR_BODY_BYTES - prefix.len();
                prefix.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if chunk.len() >= remaining {
                    break;
                }
            }
            Some(Err(_)) | None => break,
        }
    }
    prefix
}

/// 截断字符串到指定字符数。
fn truncate_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_owned();
    }
    let mut truncated: String = value.chars().take(max_chars).collect();
    truncated.push('…');
    truncated
}

/// 序列化错误附带（已截断的）响应前缀：便于定位，又不会放大日志。
fn with_body_prefix(error: &S3Error, body: &str) -> S3Error {
    S3Error::Serialization(format!(
        "{}；响应前缀: {}",
        error,
        truncate_chars(body, MAX_ERROR_MESSAGE_CHARS)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    // `HeaderValue` 仅测试用到，故导入写在测试模块内（避免非测试构建 unused import）。
    use crate::s3::types::{DownloadOptions, UploadOptions};
    use reqwest::header::HeaderValue;

    #[test]
    fn version_id_header_is_opaque_and_rejects_invalid_values() {
        let mut headers = HeaderMap::new();
        assert_eq!(version_id_header_value(&headers), None);
        for value in ["v+/=%", "版本", "null"] {
            headers.insert(
                "x-amz-version-id",
                HeaderValue::from_bytes(value.as_bytes()).unwrap(),
            );
            assert_eq!(version_id_header_value(&headers).as_deref(), Some(value));
        }
        headers.append("x-amz-version-id", HeaderValue::from_static("duplicate"));
        assert_eq!(version_id_header_value(&headers), None);
        for value in [b"".as_slice(), b" \t", b" a", b"a b", b"a\tb", b"\xff"] {
            headers.insert("x-amz-version-id", HeaderValue::from_bytes(value).unwrap());
            assert_eq!(version_id_header_value(&headers), None, "{value:?}");
        }
    }

    fn config(bucket: &str) -> S3Config {
        S3Config::builder()
            .bucket(bucket)
            .access_key_id("TESTKEYEXAMPLE000001")
            .access_key_secret("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .request_timeout(Duration::from_millis(300))
            .connect_timeout(Some(Duration::from_millis(300)))
            .max_retries(1)
            .build()
            .expect("测试配置有效")
    }

    fn build(request: &RequestSpec, config: &S3Config, body: Option<Bytes>) -> reqwest::Request {
        let client = S3Client::new(config.clone()).expect("构造成功");
        client
            .inner
            .build_request(request, body)
            .expect("构造请求成功")
            .build()
            .expect("Build 成功")
    }

    fn authorization(request: &reqwest::Request) -> String {
        request
            .headers()
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .expect("必须带 Authorization")
            .to_owned()
    }

    #[test]
    fn new_builds_client_without_network() {
        let client = S3Client::new(config("examplebucket")).expect("同步构造必须成功");
        assert_eq!(client.config().bucket, "examplebucket");
        assert_eq!(client.inner.retry.max_attempts, 1);
        let rendered = format!("{client:?}");
        assert!(rendered.contains("examplebucket"), "{rendered}");
        assert!(!rendered.contains("wJalrXUtnFEMI"), "{rendered}");
    }

    #[test]
    fn new_rejects_invalid_config() {
        let error = S3Client::new(S3Config::default()).expect_err("默认配置必须拒绝");
        assert!(matches!(error, S3Error::Config(_)));
    }

    #[test]
    fn request_is_signed_for_path_style() {
        let config = S3Config {
            endpoint: Some("https://minio.example.com:9000".to_owned()),
            force_path_style: true,
            ..config("examplebucket")
        };
        let key = ObjectKey::new("dir/a b.txt").expect("合法键");
        let spec = RequestSpec::new(Method::PUT, &config, Some(key.as_str()))
            .with_headers(vec![("content-type".to_owned(), "text/plain".to_owned())])
            .with_payload_hash(sign::sha256_hex(b"hello"));
        let request = build(&spec, &config, Some(Bytes::from_static(b"hello")));

        assert_eq!(request.method(), reqwest::Method::PUT);
        assert_eq!(
            request.url().as_str(),
            "https://minio.example.com:9000/examplebucket/dir/a%20b.txt"
        );
        let authorization = authorization(&request);
        assert!(
            authorization.starts_with("AWS4-HMAC-SHA256 Credential=TESTKEYEXAMPLE000001/"),
            "{authorization}"
        );
        assert!(
            authorization
                .contains("SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date"),
            "{authorization}"
        );
        assert_eq!(
            request
                .headers()
                .get("x-amz-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some(sign::sha256_hex(b"hello").as_str())
        );
        assert!(request.headers().get("x-amz-security-token").is_none());
    }

    #[test]
    fn request_is_signed_for_virtual_hosted_style() {
        let config = config("examplebucket");
        let key = ObjectKey::new("dir/a b.txt").expect("合法键");
        let spec = RequestSpec::new(Method::GET, &config, Some(key.as_str()));
        let request = build(&spec, &config, None);
        assert_eq!(
            request.url().as_str(),
            "https://examplebucket.s3.us-east-1.amazonaws.com/dir/a%20b.txt"
        );
        let authorization = authorization(&request);
        assert!(
            authorization.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"),
            "{authorization}"
        );
        assert_eq!(
            request
                .headers()
                .get("x-amz-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some(sign::EMPTY_PAYLOAD_SHA256)
        );
    }

    #[test]
    fn session_token_is_sent_and_signed() {
        let config = S3Config {
            session_token: Some("token-value".to_owned()),
            ..config("examplebucket")
        };
        let spec = RequestSpec::new(Method::GET, &config, None);
        let request = build(&spec, &config, None);
        assert_eq!(
            request
                .headers()
                .get("x-amz-security-token")
                .and_then(|value| value.to_str().ok()),
            Some("token-value")
        );
        assert!(
            authorization(&request).contains("x-amz-security-token"),
            "session token 必须参与签名"
        );
    }

    #[test]
    fn query_parameters_are_encoded_and_sorted_in_url() {
        let config = config("examplebucket");
        let spec = RequestSpec::new(Method::GET, &config, None).with_query(vec![
            ("list-type".to_owned(), "2".to_owned()),
            ("encoding-type".to_owned(), "url".to_owned()),
            ("prefix".to_owned(), "a b/".to_owned()),
        ]);
        let request = build(&spec, &config, None);
        assert_eq!(
            request.url().query(),
            Some("encoding-type=url&list-type=2&prefix=a%20b%2F")
        );
    }

    #[test]
    fn version_query_is_encoded_sorted_and_signed() {
        let config = config("examplebucket");
        let canonical_query =
            "response-content-type=text%2Fplain&versionId=v1%2B%2F%3D%25%26%3F%23%E7%89%88&z=last";
        for method in [Method::GET, Method::HEAD] {
            let spec = RequestSpec::new(method, &config, Some("object"))
                .with_query(vec![
                    ("z".to_owned(), "last".to_owned()),
                    ("response-content-type".to_owned(), "text/plain".to_owned()),
                ])
                .with_version_id(Some("v1+/=%&?#版"))
                .unwrap();
            let request = build(&spec, &config, None);
            assert_eq!(request.url().query(), Some(canonical_query));
            let date = request.headers()["x-amz-date"].to_str().unwrap();
            let payload = sign::EMPTY_PAYLOAD_SHA256;
            let signed_headers = "host;x-amz-content-sha256;x-amz-date";
            let canonical = format!(
                "{method}\n/object\n{canonical_query}\nhost:examplebucket.s3.us-east-1.amazonaws.com\nx-amz-content-sha256:{payload}\nx-amz-date:{date}\n\n{signed_headers}\n{payload}",
                method = request.method()
            );
            let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
            let to_sign = format!(
                "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
                sign::sha256_hex(canonical.as_bytes())
            );
            let key = sign::signing_key(&config.access_key_secret, &date[..8], "us-east-1", "s3");
            let signature = hex::encode(sign::hmac_sha256(&key, to_sign.as_bytes()));
            assert_eq!(
                authorization(&request),
                format!("AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}", config.access_key_id)
            );
        }
    }

    #[test]
    fn map_http_error_extracts_code_and_truncates() {
        let error = map_http_error(
            StatusCode::SERVICE_UNAVAILABLE,
            b"<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>",
        );
        match &error {
            S3Error::Backend {
                status,
                code,
                message,
            } => {
                assert_eq!(*status, 503);
                assert_eq!(code.as_deref(), Some("SlowDown"));
                assert!(message.starts_with("Please reduce"), "{message}");
            }
            other => panic!("意外的错误类型: {other:?}"),
        }
        assert!(error.is_retryable());

        let permanent = map_http_error(
            StatusCode::FORBIDDEN,
            b"<Error><Code>SignatureDoesNotMatch</Code><Message>nope</Message></Error>",
        );
        assert!(!permanent.is_retryable());

        let plain = map_http_error(StatusCode::NOT_FOUND, b"not xml");
        assert!(matches!(
            plain,
            S3Error::Backend {
                status: 404,
                code: None,
                ..
            }
        ));

        let long = format!(
            "<Error><Code>X</Code><Message>{}</Message></Error>",
            "m".repeat(MAX_ERROR_MESSAGE_CHARS * 2)
        );
        match map_http_error(StatusCode::BAD_REQUEST, long.as_bytes()) {
            S3Error::Backend { message, .. } => {
                assert!(message.chars().count() <= MAX_ERROR_MESSAGE_CHARS + 1);
            }
            other => panic!("意外的错误类型: {other:?}"),
        }
    }

    #[test]
    fn object_meta_from_headers_reads_expected_fields() {
        let mut headers = HeaderMap::new();
        headers.insert("content-length", HeaderValue::from_static("42"));
        headers.insert("etag", HeaderValue::from_static("\"abc\""));
        headers.insert("content-type", HeaderValue::from_static("text/plain"));
        headers.insert(
            "last-modified",
            HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
        );
        let key = ObjectKey::new("k").expect("合法键");
        let meta = object_meta_from_headers(&key, &headers);
        assert_eq!(meta.key, "k");
        assert_eq!(meta.size, 42);
        assert_eq!(meta.etag.as_deref(), Some("abc"), "ETag 引号必须被去掉");
        assert_eq!(meta.content_type.as_deref(), Some("text/plain"));
        assert_eq!(
            meta.last_modified.as_deref(),
            Some("Wed, 21 Oct 2015 07:28:00 GMT")
        );

        assert!(object_meta_from_headers(&key, &HeaderMap::new())
            .etag
            .is_none());
    }

    #[test]
    fn object_meta_extracts_user_metadata_case_insensitive() {
        let mut headers = HeaderMap::new();
        headers.insert("content-length", HeaderValue::from_static("128"));
        headers.insert("etag", HeaderValue::from_static("\"etag-quoted\""));
        headers.insert(
            "x-amz-meta-sha256",
            HeaderValue::from_static("0123456789abcdef"),
        );
        headers.insert(
            "x-amz-meta-artifact_kind",
            HeaderValue::from_static("daily_bar"),
        );
        headers.insert(
            "x-amz-meta-provider_symbol",
            HeaderValue::from_static("\"^GSPC\""),
        );
        headers.insert("x-amz-meta-fx_pair", HeaderValue::from_static("EURUSD=X"));
        headers.append("x-amz-meta-tags", HeaderValue::from_static("  alpha "));
        headers.append("x-amz-meta-tags", HeaderValue::from_static(" \"beta\" "));
        // 空后缀应被忽略。
        headers.insert("x-amz-meta-", HeaderValue::from_static("ignored"));

        let key = ObjectKey::new("archive/gspc.json").expect("合法键");
        let meta = object_meta_from_headers(&key, &headers);
        assert_eq!(meta.etag.as_deref(), Some("etag-quoted"));
        assert_eq!(meta.user_metadata("SHA256"), Some("0123456789abcdef"));
        assert_eq!(meta.user_metadata("sha256"), Some("0123456789abcdef"));
        assert_eq!(meta.user_metadata("artifact_kind"), Some("daily_bar"));
        assert_eq!(
            meta.user_metadata("PROVIDER_SYMBOL"),
            Some("\"^GSPC\""),
            "用户元数据不得误删引号"
        );
        assert_eq!(meta.user_metadata("fx_pair"), Some("EURUSD=X"));
        assert_eq!(meta.user_metadata("tags"), Some("alpha, \"beta\""));
        assert!(!meta.user_metadata.contains_key(""));
        assert_eq!(meta.user_metadata.len(), 5);
    }

    #[test]
    fn create_bucket_body_follows_s3_region_rule() {
        let us_east = S3Config {
            region: "us-east-1".to_owned(),
            endpoint: Some("https://minio.example.com:9000".to_owned()),
            force_path_style: true,
            ..config("examplebucket")
        };
        let (us_spec, us_body) = create_bucket_spec(&us_east);
        assert!(us_body.is_none(), "us-east-1 必须发送空请求体");
        assert_eq!(us_spec.payload_hash, sign::EMPTY_PAYLOAD_SHA256);
        let us_req = build(&us_spec, &us_east, us_body);
        assert_eq!(us_req.method(), Method::PUT);
        assert_eq!(
            us_req.url().as_str(),
            "https://minio.example.com:9000/examplebucket"
        );
        assert_eq!(
            us_req
                .headers()
                .get("x-amz-content-sha256")
                .and_then(|v| v.to_str().ok()),
            Some(sign::EMPTY_PAYLOAD_SHA256)
        );

        let ap_se = S3Config {
            region: "ap-southeast-1".to_owned(),
            endpoint: Some("https://minio.example.com:9000".to_owned()),
            force_path_style: true,
            ..config("examplebucket")
        };
        let (ap_spec, ap_body) = create_bucket_spec(&ap_se);
        let body_bytes = ap_body.clone().expect("ap-southeast-1 必须携带 XML 体");
        let body_text = std::str::from_utf8(&body_bytes).expect("XML 为合法 UTF-8");
        assert!(body_text.contains("<CreateBucketConfiguration"));
        assert!(body_text.contains("<LocationConstraint>ap-southeast-1</LocationConstraint>"));
        let expected_hash = sign::sha256_hex(&body_bytes);
        assert_eq!(ap_spec.payload_hash, expected_hash);
        let ap_req = build(&ap_spec, &ap_se, ap_body);
        assert_eq!(ap_req.method(), Method::PUT);
        assert_eq!(
            ap_req
                .headers()
                .get("x-amz-content-sha256")
                .and_then(|v| v.to_str().ok()),
            Some(expected_hash.as_str())
        );
        assert_eq!(
            ap_req
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/xml")
        );
    }

    #[test]
    fn truncate_chars_is_bounded() {
        assert_eq!(truncate_chars("abc", 10), "abc");
        assert_eq!(truncate_chars("abcdef", 3), "abc…");
        assert_eq!(truncate_chars("", 0), "");
    }

    #[tokio::test]
    async fn ping_on_unreachable_endpoint_returns_err() {
        let client = S3Client::new(S3Config {
            endpoint: Some("http://127.0.0.1:1".to_owned()),
            force_path_style: true,
            ..config("examplebucket")
        })
        .expect("构造成功");

        let error = client.ping().await.expect_err("127.0.0.1:1 必须失败");
        assert!(
            matches!(error, S3Error::Connection(_) | S3Error::Timeout(_)),
            "{error:?}"
        );
        assert!(error.is_retryable());

        let health = client.health_check().await.expect("健康检查不返回 Err");
        assert!(!health.healthy);
        assert_eq!(health.bucket, "examplebucket");
        assert_eq!(health.endpoint, "http://127.0.0.1:1");
    }

    #[tokio::test]
    async fn data_plane_on_unreachable_endpoint_returns_err() {
        let client = S3Client::new(S3Config {
            endpoint: Some("http://127.0.0.1:1".to_owned()),
            force_path_style: true,
            ..config("examplebucket")
        })
        .expect("构造成功");
        let key = ObjectKey::new("k").expect("合法键");

        assert!(client
            .put_object(&key, Bytes::from_static(b"x"), &UploadOptions::default())
            .await
            .is_err());
        assert!(client
            .get_object(&key, &DownloadOptions::default())
            .await
            .is_err());
        assert!(client.get_object_bytes(&key).await.is_err());
        assert!(client.delete_object(&key).await.is_err());
        assert!(client.head_object(&key).await.is_err());
        assert!(client.list_objects_v2(None, None, None).await.is_err());
    }

    #[tokio::test]
    async fn list_objects_rejects_zero_max_keys_before_network() {
        let client = S3Client::new(config("examplebucket")).expect("构造成功");
        let error = client
            .list_objects_v2(None, None, Some(0))
            .await
            .expect_err("max_keys=0 必须拒绝");
        assert!(matches!(error, S3Error::Config(_)));
    }

    #[tokio::test]
    async fn get_object_rejects_inverted_range_before_network() {
        let client = S3Client::new(config("examplebucket")).expect("构造成功");
        let key = ObjectKey::new("k").expect("合法键");
        // `(ObjectMeta, ByteStream)` 不实现 Debug，故用 matches! 判定。
        let result = client
            .get_object(&key, &DownloadOptions::with_range(9, 0))
            .await;
        assert!(
            matches!(result, Err(S3Error::Config(_))),
            "反向范围必须拒绝"
        );
    }

    const TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBkDCCATWgAwIBAgIUdv4lR3CFRGVdfpcTuEObdZXcf98wCgYIKoZIzj0EAwIw
HTEbMBkGA1UEAwwSYnl0ZWNoYWlueC10ZXN0LWNhMB4XDTI2MTIwNTEyNDY0MloX
DTM2MTIwMjEyNDY0MlowHTEbMBkGA1UEAwwSYnl0ZWNoYWlueC10ZXN0LWNhMFkw
EwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE6rxw/s/rmyxDl+9yyBHLA7F5nBsIrY0V
EG39Hte2aCQKAsr2aUX5uqh7Y43c8mwbLEJbjny4VJmClVUDYJdVxaNTMFEwHQYD
VR0OBBYEFO014n4L+Z9NaKC7zxSkA4ElxYYfMB8GA1UdIwQYMBaAFO014n4L+Z9N
aKC7zxSkA4ElxYYfMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSQAwRgIh
AOAFD8UQmm9vV9CuHsDjcA6fohetoolbRigIelUDc92LAiEA+9GKYw+dkQevIYsU
R/XOYZsjQk8fEvtmT3yP3xsb8mY=
-----END CERTIFICATE-----
";

    fn write_temp_pem(tag: &str, content: &[u8]) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("objectx-{tag}-{}-{id}.pem", std::process::id()));
        std::fs::write(&path, content).expect("write temp pem");
        path
    }

    fn spawn_head_status_server(
        status_line: &'static str,
    ) -> (String, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().expect("local_addr");
        let handle = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0_u8; 2048];
                let _ = stream.read(&mut buf);
                let resp =
                    format!("{status_line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[test]
    fn tls_ca_file_loading_valid_missing_and_invalid_pem() {
        let valid_path = write_temp_pem("valid", TEST_CA_PEM.as_bytes());
        let valid_cfg = S3Config::builder()
            .bucket("examplebucket")
            .access_key_id("id")
            .access_key_secret("secret")
            .tls_ca_file(valid_path.to_str().expect("path"))
            .build()
            .expect("config");
        assert!(S3Client::new(valid_cfg).is_ok());

        let missing =
            std::env::temp_dir().join(format!("objectx-missing-{}.pem", std::process::id()));
        let missing_cfg = S3Config::builder()
            .bucket("examplebucket")
            .access_key_id("id")
            .access_key_secret("secret")
            .tls_ca_file(missing.to_str().expect("path"))
            .build()
            .expect("config");
        assert!(matches!(
            S3Client::new(missing_cfg),
            Err(S3Error::Config(_))
        ));

        let non_pem = write_temp_pem("non-pem", b"not a pem cert");
        let non_pem_cfg = S3Config::builder()
            .bucket("examplebucket")
            .access_key_id("id")
            .access_key_secret("secret")
            .tls_ca_file(non_pem.to_str().expect("path"))
            .build()
            .expect("config");
        assert!(matches!(
            S3Client::new(non_pem_cfg),
            Err(S3Error::Config(_))
        ));

        let bad_der = write_temp_pem(
            "bad-der",
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        );
        let bad_der_cfg = S3Config::builder()
            .bucket("examplebucket")
            .access_key_id("id")
            .access_key_secret("secret")
            .tls_ca_file(bad_der.to_str().expect("path"))
            .build()
            .expect("config");
        assert!(matches!(
            S3Client::new(bad_der_cfg),
            Err(S3Error::Config(_))
        ));

        let _ = std::fs::remove_file(&valid_path);
        let _ = std::fs::remove_file(&non_pem);
        let _ = std::fs::remove_file(&bad_der);
    }

    #[tokio::test]
    async fn bucket_exists_maps_200_404_and_403() {
        for (status_line, expected) in [
            ("HTTP/1.1 200 OK", Some(true)),
            ("HTTP/1.1 404 Not Found", Some(false)),
            ("HTTP/1.1 403 Forbidden", None),
            ("HTTP/1.1 401 Unauthorized", None),
        ] {
            let (endpoint, handle) = spawn_head_status_server(status_line);
            let cfg = S3Config {
                endpoint: Some(endpoint),
                force_path_style: true,
                ..config("examplebucket")
            };
            let client = S3Client::new(cfg).expect("client");
            let result = client.bucket_exists().await;
            let _ = handle.join();
            match expected {
                Some(flag) => assert_eq!(result.expect("status ok/404"), flag, "{status_line}"),
                None => assert!(
                    matches!(
                        result,
                        Err(S3Error::Backend {
                            status: 401 | 403,
                            ..
                        })
                    ),
                    "{status_line} -> {result:?}"
                ),
            }
        }
    }
}
