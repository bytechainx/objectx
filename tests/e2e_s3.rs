#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
//! E2E（s3x）：在**本地 HTTP 桩**上端到端执行全部公开接口。
//!
//! 对齐对象是 `cargo +nightly public-api --simplified` 导出的完整公开面：
//! `fn` / `type` / `field` / `const` / `variant` 登记在 [`E2E_MANIFEST`]，
//! 运行期由 `cover` 核对「声明 = 实际执行」。
//!
//! **这不是真 AWS 资格证据。** 不把本文件绿测写成 T3/T4 PASS 或
//! `INTERNAL_PRODUCTION_RELEASED`。真连服用 `tests/live_s3.rs`（`#[ignore]`）。
//!
//! 独立核对：`scripts/verify-e2e-coverage.mjs s3x`。
//!
//! ```text
//! CARGO_TARGET_DIR=/home/workspace/bytechainx/.cargo/wt/s3x \\
//!   cargo test --test e2e_s3 -- --test-threads=1
//! ```

// [INPUT]: 依赖公开 S3 API 与本地 HTTP 响应夹具。
// [OUTPUT]: 覆盖 S3 公开面，包括写入版本回执与固定版本读回。
// [POS]: S3 公开 API 的离线端到端清单和测试。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::Duration;

use bytes::Bytes;
use chrono::{TimeZone, Utc};
use futures_util::StreamExt;
use objectx::s3::{
    authorization_header, aws_endpoint_for_region, backoff_delay, build_delete_objects_body,
    byte_stream_from_bytes, canonical_headers, canonical_query_string, canonical_request,
    canonical_uri_for_key, credential_scope, date_stamp, default_retry_config, hmac_sha256,
    is_s3_retryable, parse_delete_objects, parse_error_code_message, parse_list_objects_v2,
    percent_encode, presign_get, presign_put, presign_url, sha256_hex, sign_request, signing_key,
    string_to_sign, with_retry, with_retry_deadline, DownloadOptions, ObjectKey, ObjectMeta,
    PresignOptions, RetryConfig, S3Client, S3Config, S3ConfigBuilder, S3Error, S3Health, S3Result,
    SignRequest, Signature, UploadOptions, ALGORITHM, DEFAULT_BASE_DELAY_MS,
    DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_JITTER_RATIO, DEFAULT_MAX_ATTEMPTS, DEFAULT_MAX_DELAY_MS,
    DEFAULT_MAX_IN_FLIGHT, DEFAULT_MAX_RETRIES, DEFAULT_REGION, DEFAULT_REQUEST_TIMEOUT_MS,
    DEFAULT_USER_AGENT, EMPTY_PAYLOAD_SHA256, ENV_ACCESS_KEY_ID, ENV_ACCESS_KEY_SECRET,
    ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET, ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT,
    ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT, ENV_MAX_RETRIES, ENV_PREFIX, ENV_REGION,
    ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN, ENV_TLS_CA_FILE, ENV_USER_AGENT,
    HARD_MAX_CONNECT_TIMEOUT_MS, HARD_MAX_DELAY_MS, HARD_MAX_IN_FLIGHT,
    HARD_MAX_PRESIGN_EXPIRES_SECS, HARD_MAX_REQUEST_TIMEOUT_MS, HARD_MAX_RETRIES,
    MAX_BUCKET_NAME_LEN, MAX_DELETE_OBJECTS, MAX_ERROR_BODY_BYTES, MAX_ERROR_MESSAGE_CHARS,
    MAX_LIST_KEYS, MAX_OBJECT_KEY_BYTES, MAX_RETRY_ATTEMPTS, MIN_BUCKET_NAME_LEN,
    PRESIGN_SIGNED_HEADERS, S3_SERVICE, TERMINATOR, UNSIGNED_PAYLOAD,
};

const E2E_MANIFEST: &[(&str, &str)] = &[
    ("type", "S3Error"),
    ("variant", "S3Error::Backend"),
    ("variant", "S3Error::Config"),
    ("variant", "S3Error::Connection"),
    ("variant", "S3Error::InvalidObjectKey"),
    ("variant", "S3Error::Io"),
    ("variant", "S3Error::Serialization"),
    ("variant", "S3Error::Timeout"),
    ("variant", "S3Error::Unsupported"),
    ("fn", "S3Error::is_retryable"),
    ("type", "BatchItem"),
    ("field", "BatchItem::key"),
    ("field", "BatchItem::result"),
    ("type", "CanonicalRequest"),
    ("field", "CanonicalRequest::canonical_request"),
    ("field", "CanonicalRequest::signed_headers"),
    ("type", "DeleteError"),
    ("field", "DeleteError::code"),
    ("field", "DeleteError::key"),
    ("field", "DeleteError::message"),
    ("type", "DeleteObjectsResult"),
    ("field", "DeleteObjectsResult::deleted"),
    ("field", "DeleteObjectsResult::errors"),
    ("type", "DownloadOptions"),
    ("field", "DownloadOptions::range"),
    ("fn", "DownloadOptions::range_header"),
    ("fn", "DownloadOptions::with_range"),
    ("type", "ListObjectsResult"),
    ("field", "ListObjectsResult::common_prefixes"),
    ("field", "ListObjectsResult::is_truncated"),
    ("field", "ListObjectsResult::keys"),
    ("field", "ListObjectsResult::next_continuation_token"),
    ("type", "ObjectKey"),
    ("fn", "ObjectKey::as_str"),
    ("fn", "ObjectKey::new"),
    ("type", "ObjectMeta"),
    ("field", "ObjectMeta::content_type"),
    ("field", "ObjectMeta::etag"),
    ("field", "ObjectMeta::key"),
    ("field", "ObjectMeta::last_modified"),
    ("field", "ObjectMeta::size"),
    ("field", "ObjectMeta::user_metadata"),
    ("fn", "ObjectMeta::insert_user_metadata"),
    ("fn", "ObjectMeta::new"),
    ("fn", "ObjectMeta::user_metadata"),
    ("fn", "ObjectMeta::with_content_type"),
    ("fn", "ObjectMeta::with_etag"),
    ("fn", "ObjectMeta::with_last_modified"),
    ("fn", "ObjectMeta::with_size"),
    ("fn", "ObjectMeta::with_user_metadata"),
    ("type", "VersionedObjectMeta"),
    ("field", "VersionedObjectMeta::object"),
    ("field", "VersionedObjectMeta::version_id"),
    ("type", "PresignOptions"),
    ("field", "PresignOptions::expires_in_secs"),
    ("field", "PresignOptions::method"),
    ("field", "PresignOptions::now"),
    ("fn", "PresignOptions::at"),
    ("fn", "PresignOptions::get"),
    ("fn", "PresignOptions::put"),
    ("type", "RetryConfig"),
    ("field", "RetryConfig::base_delay_ms"),
    ("field", "RetryConfig::jitter_ratio"),
    ("field", "RetryConfig::max_attempts"),
    ("field", "RetryConfig::max_delay_ms"),
    ("fn", "RetryConfig::new"),
    ("fn", "RetryConfig::validate"),
    ("fn", "RetryConfig::with_jitter_ratio"),
    ("fn", "RetryConfig::with_max_delay_ms"),
    ("type", "S3Client"),
    ("fn", "S3Client::bucket_exists"),
    ("fn", "S3Client::config"),
    ("fn", "S3Client::connect"),
    ("fn", "S3Client::connect_from_env"),
    ("fn", "S3Client::create_bucket"),
    ("fn", "S3Client::delete_object"),
    ("fn", "S3Client::delete_objects"),
    ("fn", "S3Client::ensure_bucket"),
    ("fn", "S3Client::get_object"),
    ("fn", "S3Client::get_object_bytes"),
    ("fn", "S3Client::get_object_version"),
    ("fn", "S3Client::get_object_version_bytes"),
    ("fn", "S3Client::get_objects"),
    ("fn", "S3Client::head_object"),
    ("fn", "S3Client::head_object_version"),
    ("fn", "S3Client::health_check"),
    ("fn", "S3Client::list_objects_v2"),
    ("fn", "S3Client::new"),
    ("fn", "S3Client::ping"),
    ("fn", "S3Client::put_object"),
    ("fn", "S3Client::put_object_stream"),
    ("fn", "S3Client::put_object_stream_versioned"),
    ("fn", "S3Client::put_object_versioned"),
    ("fn", "S3Client::put_objects"),
    ("type", "S3Config"),
    ("field", "S3Config::access_key_id"),
    ("field", "S3Config::access_key_secret"),
    ("field", "S3Config::allow_unsigned_payload_over_http"),
    ("field", "S3Config::bucket"),
    ("field", "S3Config::connect_timeout_ms"),
    ("field", "S3Config::endpoint"),
    ("field", "S3Config::force_path_style"),
    ("field", "S3Config::max_in_flight"),
    ("field", "S3Config::max_retries"),
    ("field", "S3Config::region"),
    ("field", "S3Config::request_timeout_ms"),
    ("field", "S3Config::session_token"),
    ("field", "S3Config::tls_ca_file"),
    ("field", "S3Config::user_agent"),
    ("fn", "S3Config::bucket_url"),
    ("fn", "S3Config::effective_endpoint"),
    ("fn", "S3Config::endpoint_is_plain_http"),
    ("fn", "S3Config::object_url"),
    ("fn", "S3Config::service"),
    ("fn", "S3Config::builder"),
    ("fn", "S3Config::from_env"),
    ("fn", "S3Config::from_toml"),
    ("fn", "S3Config::validate"),
    ("type", "S3ConfigBuilder"),
    ("fn", "S3ConfigBuilder::access_key_id"),
    ("fn", "S3ConfigBuilder::access_key_secret"),
    ("fn", "S3ConfigBuilder::allow_unsigned_payload_over_http"),
    ("fn", "S3ConfigBuilder::aws_endpoint"),
    ("fn", "S3ConfigBuilder::bucket"),
    ("fn", "S3ConfigBuilder::build"),
    ("fn", "S3ConfigBuilder::connect_timeout"),
    ("fn", "S3ConfigBuilder::endpoint"),
    ("fn", "S3ConfigBuilder::force_path_style"),
    ("fn", "S3ConfigBuilder::from_config"),
    ("fn", "S3ConfigBuilder::max_in_flight"),
    ("fn", "S3ConfigBuilder::max_retries"),
    ("fn", "S3ConfigBuilder::new"),
    ("fn", "S3ConfigBuilder::region"),
    ("fn", "S3ConfigBuilder::request_timeout"),
    ("fn", "S3ConfigBuilder::session_token"),
    ("fn", "S3ConfigBuilder::tls_ca_file"),
    ("fn", "S3ConfigBuilder::user_agent"),
    ("type", "S3Health"),
    ("field", "S3Health::bucket"),
    ("field", "S3Health::endpoint"),
    ("field", "S3Health::healthy"),
    ("field", "S3Health::latency_ms"),
    ("type", "SignRequest"),
    ("field", "SignRequest::access_key_id"),
    ("field", "SignRequest::amz_date"),
    ("field", "SignRequest::canonical_uri"),
    ("field", "SignRequest::headers"),
    ("field", "SignRequest::method"),
    ("field", "SignRequest::payload_hash"),
    ("field", "SignRequest::query"),
    ("field", "SignRequest::region"),
    ("field", "SignRequest::secret_access_key"),
    ("field", "SignRequest::service"),
    ("type", "Signature"),
    ("field", "Signature::authorization"),
    ("field", "Signature::canonical_request"),
    ("field", "Signature::credential_scope"),
    ("field", "Signature::signature"),
    ("field", "Signature::signed_headers"),
    ("field", "Signature::string_to_sign"),
    ("type", "UploadOptions"),
    ("field", "UploadOptions::content_type"),
    ("field", "UploadOptions::if_match"),
    ("field", "UploadOptions::if_none_match"),
    ("field", "UploadOptions::metadata"),
    ("field", "UploadOptions::storage_class"),
    ("fn", "UploadOptions::push_metadata"),
    ("fn", "UploadOptions::with_content_type"),
    ("fn", "UploadOptions::with_if_match"),
    ("fn", "UploadOptions::with_if_none_match"),
    ("fn", "UploadOptions::with_metadata"),
    ("fn", "UploadOptions::with_storage_class"),
    ("const", "ALGORITHM"),
    ("const", "DEFAULT_BASE_DELAY_MS"),
    ("const", "DEFAULT_CONNECT_TIMEOUT_MS"),
    ("const", "DEFAULT_JITTER_RATIO"),
    ("const", "DEFAULT_MAX_ATTEMPTS"),
    ("const", "DEFAULT_MAX_DELAY_MS"),
    ("const", "DEFAULT_MAX_IN_FLIGHT"),
    ("const", "DEFAULT_MAX_RETRIES"),
    ("const", "DEFAULT_REGION"),
    ("const", "DEFAULT_REQUEST_TIMEOUT_MS"),
    ("const", "DEFAULT_USER_AGENT"),
    ("const", "EMPTY_PAYLOAD_SHA256"),
    ("const", "ENV_ACCESS_KEY_ID"),
    ("const", "ENV_ACCESS_KEY_SECRET"),
    ("const", "ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP"),
    ("const", "ENV_BUCKET"),
    ("const", "ENV_CONNECT_TIMEOUT_MS"),
    ("const", "ENV_ENDPOINT"),
    ("const", "ENV_FORCE_PATH_STYLE"),
    ("const", "ENV_MAX_IN_FLIGHT"),
    ("const", "ENV_MAX_RETRIES"),
    ("const", "ENV_PREFIX"),
    ("const", "ENV_REGION"),
    ("const", "ENV_REQUEST_TIMEOUT_MS"),
    ("const", "ENV_SESSION_TOKEN"),
    ("const", "ENV_TLS_CA_FILE"),
    ("const", "ENV_USER_AGENT"),
    ("const", "HARD_MAX_CONNECT_TIMEOUT_MS"),
    ("const", "HARD_MAX_DELAY_MS"),
    ("const", "HARD_MAX_IN_FLIGHT"),
    ("const", "HARD_MAX_PRESIGN_EXPIRES_SECS"),
    ("const", "HARD_MAX_REQUEST_TIMEOUT_MS"),
    ("const", "HARD_MAX_RETRIES"),
    ("const", "MAX_BUCKET_NAME_LEN"),
    ("const", "MAX_DELETE_OBJECTS"),
    ("const", "MAX_ERROR_BODY_BYTES"),
    ("const", "MAX_ERROR_MESSAGE_CHARS"),
    ("const", "MAX_LIST_KEYS"),
    ("const", "MAX_OBJECT_KEY_BYTES"),
    ("const", "MAX_RETRY_ATTEMPTS"),
    ("const", "MIN_BUCKET_NAME_LEN"),
    ("const", "PRESIGN_SIGNED_HEADERS"),
    ("const", "S3_SERVICE"),
    ("const", "TERMINATOR"),
    ("const", "UNSIGNED_PAYLOAD"),
    ("fn", "authorization_header"),
    ("fn", "aws_endpoint_for_region"),
    ("fn", "backoff_delay"),
    ("fn", "build_delete_objects_body"),
    ("fn", "byte_stream_from_bytes"),
    ("fn", "canonical_headers"),
    ("fn", "canonical_query_string"),
    ("fn", "canonical_request"),
    ("fn", "canonical_uri_for_key"),
    ("fn", "credential_scope"),
    ("fn", "date_stamp"),
    ("fn", "default_retry_config"),
    ("fn", "hmac_sha256"),
    ("fn", "is_s3_retryable"),
    ("fn", "parse_delete_objects"),
    ("fn", "parse_error_code_message"),
    ("fn", "parse_list_objects_v2"),
    ("fn", "percent_encode"),
    ("fn", "presign_get"),
    ("fn", "presign_put"),
    ("fn", "presign_url"),
    ("fn", "sha256_hex"),
    ("fn", "sign_request"),
    ("fn", "signing_key"),
    ("fn", "string_to_sign"),
    ("fn", "with_retry"),
    ("fn", "with_retry_deadline"),
    ("type", "ByteStream"),
    ("type", "S3Result"),
];

mod cover {
    use super::E2E_MANIFEST;
    use std::collections::BTreeSet;
    use std::sync::{Mutex, OnceLock};

    fn log() -> &'static Mutex<BTreeSet<(&'static str, &'static str)>> {
        static LOG: OnceLock<Mutex<BTreeSet<(&'static str, &'static str)>>> = OnceLock::new();
        LOG.get_or_init(|| Mutex::new(BTreeSet::new()))
    }

    pub(super) fn hit(kind: &'static str, id: &'static str) {
        assert!(
            E2E_MANIFEST
                .iter()
                .any(|(declared_kind, declared_id)| *declared_kind == kind && *declared_id == id),
            "登记了清单外的公开条目：{kind} {id}"
        );
        log().lock().expect("覆盖登记表锁中毒").insert((kind, id));
    }

    pub(super) fn executed() -> BTreeSet<(&'static str, &'static str)> {
        log().lock().expect("覆盖登记表锁中毒").clone()
    }
}

fn hit(kind: &'static str, id: &'static str) {
    cover::hit(kind, id);
}

fn assert_manifest_wellformed() {
    let mut seen: BTreeSet<(&str, &str)> = BTreeSet::new();
    for (kind, id) in E2E_MANIFEST {
        assert!(
            matches!(*kind, "fn" | "type" | "field" | "const" | "variant"),
            "未知条目类别 {kind}（id={id}）"
        );
        assert!(seen.insert((kind, id)), "清单重复条目：{kind} {id}");
    }
    assert!(!seen.is_empty(), "清单不得为空");
}

fn assert_coverage_complete() {
    let declared: BTreeSet<(&str, &str)> = E2E_MANIFEST.iter().copied().collect();
    let executed = cover::executed();
    let missing: Vec<&(&str, &str)> = declared.difference(&executed).collect();
    let ghost: Vec<&(&str, &str)> = executed.difference(&declared).collect();
    assert!(
        missing.is_empty(),
        "以下 {} 条公开条目被声明却未执行：{missing:?}",
        missing.len()
    );
    assert!(
        ghost.is_empty(),
        "以下 {} 条执行未登记在清单：{ghost:?}",
        ghost.len()
    );
    tracing::info!(
        executed = executed.len(),
        declared = declared.len(),
        "S3 离线桩已覆盖清单中的全部公开条目"
    );
}

const EMPTY_LIST: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></ListBucketResult>";

/// `DeleteObjects` 成功响应：两个 Deleted + 一个逐键 Error。
const DELETE_RESULT: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
<Deleted><Key>e2e/a.txt</Key></Deleted>\
<Deleted><Key>e2e/b.txt</Key></Deleted>\
</DeleteResult>";

fn serve_ok(
    bodies: Vec<&'static str>,
    extra_headers: &'static str,
) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("绑定本地端口必须成功");
    let addr = listener.local_addr().expect("读取本地地址");
    let handle = std::thread::spawn(move || {
        for body in bodies {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_millis(800)));
            let mut buffer = [0_u8; 16384];
            let _ = stream.read(&mut buffer);
            let response = format!(
                "HTTP/1.1 200 OK\r\netag: \"e2e\"\r\ncontent-length: {}\r\ncontent-type: text/plain\r\n{extra_headers}connection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        }
    });
    (format!("http://{addr}"), handle)
}

fn phase_constants() {
    let pairs = [
        ("ENV_PREFIX", ENV_PREFIX),
        ("ENV_ENDPOINT", ENV_ENDPOINT),
        ("ENV_REGION", ENV_REGION),
        ("ENV_BUCKET", ENV_BUCKET),
        ("ENV_ACCESS_KEY_ID", ENV_ACCESS_KEY_ID),
        ("ENV_ACCESS_KEY_SECRET", ENV_ACCESS_KEY_SECRET),
        ("ENV_SESSION_TOKEN", ENV_SESSION_TOKEN),
        ("ENV_FORCE_PATH_STYLE", ENV_FORCE_PATH_STYLE),
        (
            "ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP",
            ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP,
        ),
        ("ENV_REQUEST_TIMEOUT_MS", ENV_REQUEST_TIMEOUT_MS),
        ("ENV_CONNECT_TIMEOUT_MS", ENV_CONNECT_TIMEOUT_MS),
        ("ENV_MAX_RETRIES", ENV_MAX_RETRIES),
        ("ENV_MAX_IN_FLIGHT", ENV_MAX_IN_FLIGHT),
        ("ENV_USER_AGENT", ENV_USER_AGENT),
        ("ENV_TLS_CA_FILE", ENV_TLS_CA_FILE),
    ];
    for (id, value) in pairs {
        hit("const", id);
        assert!(value.starts_with(ENV_PREFIX), "{id} 必须带前缀");
    }
    hit("const", "DEFAULT_REGION");
    assert_eq!(
        DEFAULT_REGION, "us-east-1",
        "缺省区域须保持 AWS S3 的默认区域"
    );
    hit("const", "DEFAULT_REQUEST_TIMEOUT_MS");
    assert_eq!(DEFAULT_REQUEST_TIMEOUT_MS, 30_000, "默认请求超时须为 30 秒");
    hit("const", "DEFAULT_CONNECT_TIMEOUT_MS");
    assert_eq!(DEFAULT_CONNECT_TIMEOUT_MS, 5_000, "默认连接超时须为 5 秒");
    hit("const", "DEFAULT_MAX_RETRIES");
    assert_eq!(DEFAULT_MAX_RETRIES, 3, "默认重试次数须为 3");
    hit("const", "DEFAULT_MAX_IN_FLIGHT");
    assert_eq!(DEFAULT_MAX_IN_FLIGHT, 64, "默认并发请求上限须为 64");
    hit("const", "DEFAULT_USER_AGENT");
    assert!(
        DEFAULT_USER_AGENT.starts_with("objectx-s3/"),
        "默认 User-Agent 须标识 objectx 的 S3 后端"
    );
    hit("const", "HARD_MAX_REQUEST_TIMEOUT_MS");
    assert_eq!(
        HARD_MAX_REQUEST_TIMEOUT_MS, 600_000,
        "请求超时硬上限须为 10 分钟"
    );
    hit("const", "HARD_MAX_CONNECT_TIMEOUT_MS");
    assert_eq!(
        HARD_MAX_CONNECT_TIMEOUT_MS, 60_000,
        "连接超时硬上限须为 1 分钟"
    );
    hit("const", "HARD_MAX_RETRIES");
    assert_eq!(HARD_MAX_RETRIES, 10, "重试次数硬上限须为 10");
    hit("const", "HARD_MAX_IN_FLIGHT");
    assert_eq!(HARD_MAX_IN_FLIGHT, 1_024, "并发请求硬上限须为 1024");
    hit("const", "MIN_BUCKET_NAME_LEN");
    assert_eq!(MIN_BUCKET_NAME_LEN, 3, "bucket 名至少需要 3 个字符");
    hit("const", "MAX_BUCKET_NAME_LEN");
    assert_eq!(MAX_BUCKET_NAME_LEN, 63, "bucket 名最多允许 63 个字符");
    hit("const", "MAX_OBJECT_KEY_BYTES");
    assert_eq!(
        MAX_OBJECT_KEY_BYTES, 1024,
        "对象键的协议上限按 UTF-8 字节计"
    );
    hit("const", "MAX_ERROR_BODY_BYTES");
    assert_eq!(MAX_ERROR_BODY_BYTES, 4096, "错误响应体的读取上限须为 4 KiB");
    hit("const", "MAX_ERROR_MESSAGE_CHARS");
    assert_eq!(MAX_ERROR_MESSAGE_CHARS, 512, "错误消息截断须以字符计");
    hit("const", "MAX_LIST_KEYS");
    assert_eq!(MAX_LIST_KEYS, 1_000, "单页列表上限须符合 S3 协议");
    hit("const", "HARD_MAX_PRESIGN_EXPIRES_SECS");
    assert_eq!(
        HARD_MAX_PRESIGN_EXPIRES_SECS, 604_800,
        "SigV4 预签名有效期上限须为 7 天"
    );
    hit("const", "PRESIGN_SIGNED_HEADERS");
    assert_eq!(PRESIGN_SIGNED_HEADERS, "host", "预签名须将 Host 纳入签名");
    hit("const", "ALGORITHM");
    assert_eq!(
        ALGORITHM, "AWS4-HMAC-SHA256",
        "签名算法标识须符合 SigV4 协议"
    );
    hit("const", "TERMINATOR");
    assert_eq!(
        TERMINATOR, "aws4_request",
        "签名凭据范围须以 aws4_request 结尾"
    );
    hit("const", "S3_SERVICE");
    assert_eq!(S3_SERVICE, "s3", "签名凭据范围的服务名须为 s3");
    hit("const", "UNSIGNED_PAYLOAD");
    assert_eq!(
        UNSIGNED_PAYLOAD, "UNSIGNED-PAYLOAD",
        "未签名请求体标记须符合 S3 协议"
    );
    hit("const", "EMPTY_PAYLOAD_SHA256");
    assert_eq!(
        EMPTY_PAYLOAD_SHA256,
        sha256_hex(b""),
        "空请求体摘要须与 SHA-256 实算值一致"
    );
    hit("const", "MAX_RETRY_ATTEMPTS");
    assert_eq!(MAX_RETRY_ATTEMPTS, 10, "重试策略的尝试次数硬上限须为 10");
    hit("const", "DEFAULT_MAX_ATTEMPTS");
    assert_eq!(DEFAULT_MAX_ATTEMPTS, 3, "重试策略默认最多尝试 3 次");
    hit("const", "DEFAULT_BASE_DELAY_MS");
    assert_eq!(
        DEFAULT_BASE_DELAY_MS, 100,
        "重试策略默认基础延时须为 100 毫秒"
    );
    hit("const", "DEFAULT_MAX_DELAY_MS");
    assert_eq!(DEFAULT_MAX_DELAY_MS, 5_000, "重试策略默认最大延时须为 5 秒");
    hit("const", "DEFAULT_JITTER_RATIO");
    assert_eq!(
        DEFAULT_JITTER_RATIO.to_bits(),
        0.2_f64.to_bits(),
        "重试策略默认抖动比例须为 20%"
    );
    hit("const", "HARD_MAX_DELAY_MS");
    assert_eq!(HARD_MAX_DELAY_MS, 60_000, "重试策略延时硬上限须为 1 分钟");
}

fn phase_errors() {
    hit("type", "S3Error");
    hit("type", "S3Result");
    let config = S3Error::Config("bad".into());
    hit("variant", "S3Error::Config");
    let connection = S3Error::Connection("down".into());
    hit("variant", "S3Error::Connection");
    let serialization = S3Error::Serialization("xml".into());
    hit("variant", "S3Error::Serialization");
    let timeout = S3Error::Timeout("late".into());
    hit("variant", "S3Error::Timeout");
    let unsupported = S3Error::Unsupported("no".into());
    hit("variant", "S3Error::Unsupported");
    let invalid = S3Error::InvalidObjectKey("..".into());
    hit("variant", "S3Error::InvalidObjectKey");
    let io = S3Error::from(std::io::Error::other("io"));
    hit("variant", "S3Error::Io");
    let backend = S3Error::Backend {
        status: 503,
        code: Some("SlowDown".into()),
        message: "slow".into(),
    };
    hit("variant", "S3Error::Backend");
    match &backend {
        S3Error::Backend {
            status,
            code,
            message,
        } => {
            assert_eq!(*status, 503, "错误分类须保留远端 HTTP 状态码");
            assert_eq!(
                code.as_deref(),
                Some("SlowDown"),
                "后端错误须保留用于分类的 S3 错误码"
            );
            assert_eq!(message, "slow", "后端错误须保留响应中的消息");
        }
        _ => panic!("必须是 Backend"),
    }
    hit("fn", "S3Error::is_retryable");
    assert!(backend.is_retryable(), "HTTP 503 SlowDown 应可重试");
    assert!(connection.is_retryable(), "连接错误应可重试");
    assert!(timeout.is_retryable(), "超时错误应可重试");
    assert!(io.is_retryable(), "I/O 错误应可重试");
    assert!(!config.is_retryable(), "重试无法修复配置错误");
    assert!(!serialization.is_retryable(), "重试无法修复序列化错误");
    assert!(
        !unsupported.is_retryable(),
        "重试无法使服务支持不兼容的操作"
    );
    assert!(!invalid.is_retryable(), "重试无法使非法对象键变为有效");
    hit("fn", "is_s3_retryable");
    assert!(
        is_s3_retryable(&backend),
        "公开重试判断函数须识别可重试的后端错误"
    );
    let _: S3Result<()> = Err(config);
}

fn phase_value_types() {
    hit("type", "ObjectKey");
    hit("fn", "ObjectKey::new");
    let key = ObjectKey::new("e2e/a.txt").expect("合法键");
    hit("fn", "ObjectKey::as_str");
    assert_eq!(key.as_str(), "e2e/a.txt", "对象键须保留完整路径");

    hit("type", "ObjectMeta");
    hit("fn", "ObjectMeta::new");
    hit("fn", "ObjectMeta::with_size");
    hit("fn", "ObjectMeta::with_etag");
    hit("fn", "ObjectMeta::with_last_modified");
    hit("fn", "ObjectMeta::with_content_type");
    hit("fn", "ObjectMeta::with_user_metadata");
    hit("fn", "ObjectMeta::insert_user_metadata");
    hit("fn", "ObjectMeta::user_metadata");
    let mut initial_meta = BTreeMap::new();
    initial_meta.insert("Artifact_Kind".to_owned(), "daily_bar".to_owned());
    let meta = ObjectMeta::new("k")
        .with_size(3)
        .with_etag("etag")
        .with_last_modified("now")
        .with_content_type("text/plain")
        .with_user_metadata(initial_meta)
        .insert_user_metadata("SHA256", "deadbeef");
    assert_eq!(
        meta.user_metadata("sha256"),
        Some("deadbeef"),
        "应按字段名读取用户元数据"
    );
    let ObjectMeta {
        key: meta_key,
        size,
        etag,
        last_modified,
        content_type,
        user_metadata,
    } = meta;
    hit("field", "ObjectMeta::key");
    hit("field", "ObjectMeta::size");
    hit("field", "ObjectMeta::etag");
    hit("field", "ObjectMeta::last_modified");
    hit("field", "ObjectMeta::content_type");
    hit("field", "ObjectMeta::user_metadata");
    assert_eq!(meta_key, "k", "对象元数据须保留对象键");
    assert_eq!(size, 3, "对象元数据须保留字节数");
    assert_eq!(etag.as_deref(), Some("etag"), "对象元数据须保留 ETag");
    assert_eq!(
        last_modified.as_deref(),
        Some("now"),
        "对象元数据须保留最后修改时间"
    );
    assert_eq!(
        content_type.as_deref(),
        Some("text/plain"),
        "对象元数据须保留 Content-Type"
    );
    assert_eq!(
        user_metadata.get("artifact_kind").map(String::as_str),
        Some("daily_bar"),
        "对象元数据须保留 artifact_kind 字段"
    );

    hit("type", "UploadOptions");
    hit("fn", "UploadOptions::with_content_type");
    hit("fn", "UploadOptions::with_metadata");
    hit("fn", "UploadOptions::push_metadata");
    hit("fn", "UploadOptions::with_storage_class");
    hit("fn", "UploadOptions::with_if_none_match");
    hit("fn", "UploadOptions::with_if_match");
    let upload = UploadOptions::default()
        .with_content_type("text/csv")
        .with_metadata(vec![("a".into(), "1".into())])
        .push_metadata("b", "2")
        .with_storage_class("STANDARD")
        .with_if_none_match("*");
    let UploadOptions {
        content_type: up_ct,
        metadata,
        storage_class,
        if_none_match,
        if_match,
    } = upload;
    hit("field", "UploadOptions::content_type");
    hit("field", "UploadOptions::metadata");
    hit("field", "UploadOptions::storage_class");
    hit("field", "UploadOptions::if_none_match");
    hit("field", "UploadOptions::if_match");
    assert_eq!(
        up_ct.as_deref(),
        Some("text/csv"),
        "上传参数须保留显式 Content-Type"
    );
    assert_eq!(
        metadata.as_ref().map(Vec::len),
        Some(2),
        "上传参数须保留两条用户元数据"
    );
    assert_eq!(
        storage_class.as_deref(),
        Some("STANDARD"),
        "上传参数须保留存储类别"
    );
    assert_eq!(
        if_none_match.as_deref(),
        Some("*"),
        "上传参数须保留 If-None-Match 通配符"
    );
    assert!(if_match.is_none(), "仅指定 If-None-Match 时应没有 If-Match");
    let _ = UploadOptions::default().with_if_match("\"etag\"");

    hit("type", "DownloadOptions");
    hit("fn", "DownloadOptions::with_range");
    let download = DownloadOptions::with_range(0, 1);
    hit("fn", "DownloadOptions::range_header");
    assert_eq!(
        download.range_header().as_deref(),
        Some("bytes=0-1"),
        "下载字节范围须编码为 HTTP Range 值"
    );
    let DownloadOptions { range } = download;
    hit("field", "DownloadOptions::range");
    assert_eq!(range, Some((0, 1)), "下载参数须保留字节范围的起止位置");

    hit("type", "RetryConfig");
    hit("fn", "RetryConfig::new");
    hit("fn", "RetryConfig::with_max_delay_ms");
    hit("fn", "RetryConfig::with_jitter_ratio");
    let retry = RetryConfig::new(2, 10)
        .with_max_delay_ms(20)
        .with_jitter_ratio(0.0);
    hit("fn", "RetryConfig::validate");
    retry.validate().expect("合法重试配置");
    let RetryConfig {
        max_attempts,
        base_delay_ms,
        max_delay_ms,
        jitter_ratio,
    } = retry;
    hit("field", "RetryConfig::max_attempts");
    hit("field", "RetryConfig::base_delay_ms");
    hit("field", "RetryConfig::max_delay_ms");
    hit("field", "RetryConfig::jitter_ratio");
    assert_eq!(max_attempts, 2, "重试配置须保留最大尝试次数");
    assert_eq!(base_delay_ms, 10, "重试配置须保留基础延时");
    assert_eq!(max_delay_ms, 20, "重试配置须保留最大延时");
    assert_eq!(
        jitter_ratio.to_bits(),
        0.0_f64.to_bits(),
        "重试配置须支持关闭抖动"
    );

    hit("type", "PresignOptions");
    hit("fn", "PresignOptions::get");
    hit("fn", "PresignOptions::put");
    hit("fn", "PresignOptions::at");
    let now = Utc.with_ymd_and_hms(2015, 8, 30, 12, 36, 0).unwrap();
    let opts = PresignOptions::get(60).at(now);
    let _put = PresignOptions::put(30);
    let PresignOptions {
        method,
        expires_in_secs,
        now: now_field,
    } = opts;
    hit("field", "PresignOptions::method");
    hit("field", "PresignOptions::expires_in_secs");
    hit("field", "PresignOptions::now");
    assert_eq!(method, "GET", "预签名参数须保留 GET 方法");
    assert_eq!(expires_in_secs, 60, "预签名参数须保留 60 秒有效期");
    assert_eq!(now_field, Some(now), "预签名参数须保留用于确定性签名的时刻");

    hit("type", "ByteStream");
    hit("fn", "byte_stream_from_bytes");
    let stream: objectx::s3::ByteStream = byte_stream_from_bytes(Bytes::from_static(b"x"));
    drop(stream);
}

fn phase_config() {
    hit("type", "S3ConfigBuilder");
    hit("fn", "S3ConfigBuilder::new");
    let _standalone = S3ConfigBuilder::new();
    hit("fn", "S3Config::builder");
    hit("fn", "S3ConfigBuilder::endpoint");
    hit("fn", "S3ConfigBuilder::aws_endpoint");
    hit("fn", "S3ConfigBuilder::region");
    hit("fn", "S3ConfigBuilder::bucket");
    hit("fn", "S3ConfigBuilder::access_key_id");
    hit("fn", "S3ConfigBuilder::access_key_secret");
    hit("fn", "S3ConfigBuilder::session_token");
    hit("fn", "S3ConfigBuilder::force_path_style");
    hit("fn", "S3ConfigBuilder::allow_unsigned_payload_over_http");
    hit("fn", "S3ConfigBuilder::request_timeout");
    hit("fn", "S3ConfigBuilder::connect_timeout");
    hit("fn", "S3ConfigBuilder::max_retries");
    hit("fn", "S3ConfigBuilder::max_in_flight");
    hit("fn", "S3ConfigBuilder::user_agent");
    hit("fn", "S3ConfigBuilder::tls_ca_file");
    hit("fn", "S3ConfigBuilder::build");
    let built = S3Config::builder()
        .aws_endpoint()
        .endpoint("https://s3.example.test")
        .region("eu-west-1")
        .bucket("examplebucket")
        .access_key_id("AKID")
        .access_key_secret("SECRET")
        .session_token("TOKEN")
        .force_path_style(true)
        .allow_unsigned_payload_over_http(true)
        .request_timeout(Duration::from_millis(400))
        .connect_timeout(Some(Duration::from_millis(200)))
        .max_retries(1)
        .max_in_flight(4)
        .user_agent("s3x-e2e")
        .build()
        .expect("构建必须成功");
    hit("fn", "S3ConfigBuilder::from_config");
    let _again = S3ConfigBuilder::from_config(built.clone())
        .build()
        .expect("from_config 必须成功");

    hit("type", "S3Config");
    hit("fn", "S3Config::validate");
    built.validate().expect("配置必须合法");
    hit("fn", "S3Config::effective_endpoint");
    hit("fn", "S3Config::endpoint_is_plain_http");
    hit("fn", "S3Config::bucket_url");
    hit("fn", "S3Config::object_url");
    hit("fn", "S3Config::service");
    let key = ObjectKey::new("k").expect("合法键");
    assert_ne!(
        built.effective_endpoint(),
        "",
        "显式配置须生成有效的服务地址"
    );
    assert!(
        !built.endpoint_is_plain_http(),
        "HTTPS 地址不可被识别为明文 HTTP"
    );
    assert!(
        built.bucket_url().contains("examplebucket"),
        "bucket URL 须包含配置的 bucket"
    );
    assert!(
        built.object_url(&key).contains("/k"),
        "对象 URL 须包含对象键路径"
    );
    assert_eq!(built.service(), S3_SERVICE, "S3 配置须提供用于签名的服务名");

    let S3Config {
        endpoint,
        region,
        bucket,
        access_key_id,
        access_key_secret,
        session_token,
        force_path_style,
        allow_unsigned_payload_over_http,
        request_timeout_ms,
        connect_timeout_ms,
        max_retries,
        max_in_flight,
        user_agent,
        tls_ca_file,
    } = built;
    hit("field", "S3Config::endpoint");
    hit("field", "S3Config::region");
    hit("field", "S3Config::bucket");
    hit("field", "S3Config::access_key_id");
    hit("field", "S3Config::access_key_secret");
    hit("field", "S3Config::session_token");
    hit("field", "S3Config::force_path_style");
    hit("field", "S3Config::allow_unsigned_payload_over_http");
    hit("field", "S3Config::request_timeout_ms");
    hit("field", "S3Config::connect_timeout_ms");
    hit("field", "S3Config::max_retries");
    hit("field", "S3Config::max_in_flight");
    hit("field", "S3Config::user_agent");
    hit("field", "S3Config::tls_ca_file");
    assert!(tls_ca_file.is_none(), "未设置自定义 CA 时应留空");
    assert!(endpoint.is_some(), "配置须保留显式 endpoint");
    assert_eq!(region, "eu-west-1", "配置须保留签名区域");
    assert_eq!(bucket, "examplebucket", "配置须保留目标 bucket");
    assert_eq!(access_key_id, "AKID", "配置须保留显式访问密钥 ID");
    assert_eq!(access_key_secret, "SECRET", "配置须保留显式访问密钥");
    assert_eq!(
        session_token.as_deref(),
        Some("TOKEN"),
        "配置须保留临时会话令牌"
    );
    assert!(force_path_style, "配置须保留路径式寻址选项");
    assert!(
        allow_unsigned_payload_over_http,
        "配置须保留明文 HTTP 未签名载荷的显式许可"
    );
    assert_eq!(request_timeout_ms, 400, "请求超时须保留毫秒配置值");
    assert_eq!(connect_timeout_ms, 200, "连接超时须保留毫秒配置值");
    assert_eq!(max_retries, 1, "配置须保留重试次数上限");
    assert_eq!(max_in_flight, 4, "配置须保留并发上限");
    assert_eq!(user_agent, "s3x-e2e", "配置须保留自定义 User-Agent");

    hit("fn", "S3Config::from_toml");
    let toml = S3Config::from_toml(
        "bucket = \"examplebucket\"\nregion = \"us-east-1\"\naccess_key_id = \"AKID\"\n",
    )
    .expect("不含 secret 的 TOML 必须可解析");
    assert_eq!(toml.bucket, "examplebucket", "TOML 加载须保留 bucket 配置");
    let secret_err =
        S3Config::from_toml("access_key_secret = \"x\"\n").expect_err("TOML 必须拒凭据");
    assert!(
        matches!(secret_err, S3Error::Config(_)),
        "TOML 包含密钥字段时须返回配置错误"
    );
}

fn phase_env_and_connect() {
    let keys = [
        ENV_ENDPOINT,
        ENV_REGION,
        ENV_BUCKET,
        ENV_ACCESS_KEY_ID,
        ENV_ACCESS_KEY_SECRET,
        ENV_SESSION_TOKEN,
        ENV_FORCE_PATH_STYLE,
        ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP,
        ENV_REQUEST_TIMEOUT_MS,
        ENV_CONNECT_TIMEOUT_MS,
        ENV_MAX_RETRIES,
        ENV_MAX_IN_FLIGHT,
        ENV_USER_AGENT,
    ];
    let previous: Vec<(String, Option<String>)> = keys
        .iter()
        .map(|k| ((*k).to_owned(), std::env::var(k).ok()))
        .collect();
    std::env::set_var(ENV_ENDPOINT, "http://127.0.0.1:9");
    std::env::set_var(ENV_REGION, "us-east-1");
    std::env::set_var(ENV_BUCKET, "examplebucket");
    std::env::set_var(ENV_ACCESS_KEY_ID, "AKID");
    std::env::set_var(ENV_ACCESS_KEY_SECRET, "SECRET");
    std::env::set_var(ENV_SESSION_TOKEN, "TOKEN");
    std::env::set_var(ENV_FORCE_PATH_STYLE, "true");
    std::env::set_var(ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, "true");
    std::env::set_var(ENV_REQUEST_TIMEOUT_MS, "400");
    std::env::set_var(ENV_CONNECT_TIMEOUT_MS, "200");
    std::env::set_var(ENV_MAX_RETRIES, "1");
    std::env::set_var(ENV_MAX_IN_FLIGHT, "2");
    std::env::set_var(ENV_USER_AGENT, "s3x-e2e-env");
    hit("fn", "S3Config::from_env");
    let from_env = S3Config::from_env().expect("环境变量配置必须成功");
    assert_eq!(
        from_env.bucket, "examplebucket",
        "环境变量加载须读取目标 bucket"
    );
    for (key, old) in previous {
        match old {
            Some(value) => std::env::set_var(&key, value),
            None => {
                std::env::remove_var(&key);
            }
        }
    }
}

fn phase_sign_presign_xml(config: &S3Config, key: &ObjectKey) {
    hit("fn", "percent_encode");
    assert_eq!(
        percent_encode("a b", true),
        "a%20b",
        "SigV4 百分号编码须把空格编码为 %20"
    );
    hit("fn", "sha256_hex");
    hit("fn", "hmac_sha256");
    assert_eq!(
        hmac_sha256(b"k", b"m").len(),
        32,
        "HMAC-SHA256 输出长度须为 32 字节"
    );
    hit("fn", "signing_key");
    assert_eq!(
        signing_key(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20150830",
            "us-east-1",
            "s3"
        )
        .len(),
        32,
        "SigV4 派生签名密钥须为 32 字节"
    );
    hit("fn", "date_stamp");
    assert_eq!(
        date_stamp("20150830T123600Z"),
        "20150830",
        "SigV4 日期戳须取时间戳的 UTC 日期部分"
    );
    hit("fn", "canonical_query_string");
    assert_ne!(
        canonical_query_string(&[("b", "2"), ("a", "1")]),
        "",
        "非空查询参数须生成规范查询字符串"
    );
    hit("fn", "canonical_headers");
    let (block, signed) = canonical_headers(&[("Host", "s3.amazonaws.com")]);
    assert!(block.contains("host:"), "规范请求头块须包含 Host");
    assert_eq!(signed, "host", "已签名请求头列表须包含 Host");
    hit("fn", "canonical_request");
    hit("type", "CanonicalRequest");
    let cr = canonical_request(
        "GET",
        "/",
        &[],
        &[("host", "s3.amazonaws.com")],
        EMPTY_PAYLOAD_SHA256,
    );
    let objectx::s3::CanonicalRequest {
        canonical_request: cr_text,
        signed_headers,
    } = cr;
    hit("field", "CanonicalRequest::canonical_request");
    hit("field", "CanonicalRequest::signed_headers");
    assert!(cr_text.contains("GET"), "规范请求须包含 HTTP 方法");
    assert_eq!(signed_headers, "host", "规范请求须返回参与签名的请求头列表");
    hit("fn", "credential_scope");
    hit("fn", "string_to_sign");
    let scope = credential_scope("20150830", "us-east-1", S3_SERVICE);
    let sts = string_to_sign("20150830T123600Z", &scope, &cr_text);
    assert!(
        sts.starts_with(ALGORITHM),
        "待签名字符串须以 SigV4 算法名开头"
    );
    hit("fn", "authorization_header");
    assert!(
        authorization_header("AKID", "20150830", "us-east-1", S3_SERVICE, "host", "00")
            .contains("Signature="),
        "Authorization 请求头须包含签名参数"
    );
    hit("fn", "canonical_uri_for_key");
    assert_eq!(
        canonical_uri_for_key(key),
        "/e2e/a.txt",
        "规范 URI 须保留对象键的路径分隔符"
    );
    hit("fn", "aws_endpoint_for_region");
    assert!(
        aws_endpoint_for_region("us-east-1").contains("amazonaws.com"),
        "标准 AWS 区域须解析为 AWS 服务域名"
    );

    hit("type", "SignRequest");
    let req = SignRequest {
        method: "GET",
        canonical_uri: "/",
        query: &[],
        headers: &[("host", "s3.amazonaws.com")],
        payload_hash: EMPTY_PAYLOAD_SHA256,
        amz_date: "20150830T123600Z",
        region: "us-east-1",
        service: S3_SERVICE,
        access_key_id: "AKID",
        secret_access_key: "SECRET",
    };
    hit("field", "SignRequest::method");
    hit("field", "SignRequest::canonical_uri");
    hit("field", "SignRequest::query");
    hit("field", "SignRequest::headers");
    hit("field", "SignRequest::payload_hash");
    hit("field", "SignRequest::amz_date");
    hit("field", "SignRequest::region");
    hit("field", "SignRequest::service");
    hit("field", "SignRequest::access_key_id");
    hit("field", "SignRequest::secret_access_key");
    assert_eq!(req.method, "GET", "待签名请求须保留 GET 方法");
    hit("fn", "sign_request");
    hit("type", "Signature");
    let Signature {
        authorization,
        canonical_request,
        signed_headers: sig_headers,
        string_to_sign,
        signature,
        credential_scope,
    } = sign_request(&req);
    hit("field", "Signature::authorization");
    hit("field", "Signature::canonical_request");
    hit("field", "Signature::signed_headers");
    hit("field", "Signature::string_to_sign");
    hit("field", "Signature::signature");
    hit("field", "Signature::credential_scope");
    assert!(
        authorization.contains("AWS4-HMAC-SHA256"),
        "Authorization 请求头须标识 SigV4 算法"
    );
    assert_ne!(canonical_request, "", "签名结果须携带用于核对的规范请求");
    assert_eq!(sig_headers, "host", "签名结果须列出参与签名的 Host 头");
    assert_ne!(string_to_sign, "", "签名结果须携带待签名字符串");
    assert_eq!(
        signature.len(),
        64,
        "SHA-256 签名须编码为 64 位十六进制字符"
    );
    assert!(
        credential_scope.contains("s3"),
        "签名凭据范围须包含服务名 s3"
    );

    hit("fn", "presign_get");
    hit("fn", "presign_put");
    hit("fn", "presign_url");
    let get = presign_get(config, key, 60).expect("HTTPS 预签名 GET");
    let put = presign_put(config, key, 60).expect("HTTPS 预签名 PUT");
    let custom = presign_url(config, key, &PresignOptions::get(90)).expect("presign_url");
    assert!(
        get.contains("X-Amz-Signature="),
        "GET 预签名 URL 须带上签名参数"
    );
    assert!(
        put.contains("X-Amz-Algorithm="),
        "PUT 预签名 URL 须带上算法参数"
    );
    assert!(
        custom.contains("X-Amz-Expires="),
        "自定义方法的预签名 URL 须带上有效期参数"
    );

    hit("fn", "parse_error_code_message");
    let parsed =
        parse_error_code_message("<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>");
    assert_eq!(
        parsed,
        Some(("NoSuchKey".into(), "gone".into())),
        "S3 错误 XML 须保留错误码和消息"
    );
    hit("fn", "parse_list_objects_v2");
    hit("type", "ListObjectsResult");
    let list = parse_list_objects_v2(
        "<ListBucketResult><IsTruncated>true</IsTruncated>\
         <NextContinuationToken>n</NextContinuationToken>\
         <Contents><Key>a</Key><Size>2</Size></Contents>\
         <CommonPrefixes><Prefix>p/</Prefix></CommonPrefixes></ListBucketResult>",
    )
    .expect("list xml");
    let objectx::s3::ListObjectsResult {
        is_truncated,
        next_continuation_token,
        keys,
        common_prefixes,
    } = list;
    hit("field", "ListObjectsResult::is_truncated");
    hit("field", "ListObjectsResult::next_continuation_token");
    hit("field", "ListObjectsResult::keys");
    hit("field", "ListObjectsResult::common_prefixes");
    assert!(is_truncated, "列表 XML 须标识仍有下一页");
    assert_eq!(
        next_continuation_token.as_deref(),
        Some("n"),
        "列表 XML 须保留下一页令牌"
    );
    assert_eq!(keys.len(), 1, "列表 XML 须返回桩响应中的对象");
    assert_eq!(
        common_prefixes,
        vec!["p/".to_owned()],
        "列表 XML 须保留公共前缀"
    );

    hit("fn", "build_delete_objects_body");
    let body = build_delete_objects_body(std::slice::from_ref(key));
    assert!(
        body.contains(key.as_str()),
        "批量删除请求体须包含待删除对象键"
    );
    hit("fn", "parse_delete_objects");
    hit("type", "DeleteObjectsResult");
    hit("type", "DeleteError");
    let deleted = parse_delete_objects(
        "<DeleteResult><Deleted><Key>a</Key></Deleted>\
         <Error><Key>b</Key><Code>AccessDenied</Code><Message>no</Message></Error></DeleteResult>",
    )
    .expect("delete xml");
    let objectx::s3::DeleteObjectsResult { deleted, errors } = deleted;
    hit("field", "DeleteObjectsResult::deleted");
    hit("field", "DeleteObjectsResult::errors");
    assert_eq!(
        deleted,
        vec!["a".to_owned()],
        "批量删除响应须保留成功键列表"
    );
    let objectx::s3::DeleteError {
        key: err_key,
        code,
        message,
    } = errors.into_iter().next().expect("一条失败");
    hit("field", "DeleteError::key");
    hit("field", "DeleteError::code");
    hit("field", "DeleteError::message");
    assert_eq!(err_key, "b", "批量删除错误须能关联回失败对象键");
    assert_eq!(code, "AccessDenied", "批量删除错误须保留逐键错误码");
    assert_eq!(message, "no", "批量删除错误须保留逐键错误消息");
}

async fn phase_retry() {
    hit("fn", "default_retry_config");
    let retry = default_retry_config();
    hit("fn", "backoff_delay");
    assert!(
        backoff_delay(&retry, 1).as_millis() > 0,
        "首次重试须等待正数毫秒"
    );
    hit("fn", "with_retry");
    let ok = with_retry(&RetryConfig::new(1, 1), "e2e", || async {
        Ok::<_, S3Error>(7)
    })
    .await
    .expect("with_retry 成功");
    assert_eq!(ok, 7, "显式策略的重试包装须返回成功值");
    hit("fn", "with_retry_deadline");
    let ok = with_retry_deadline(
        &RetryConfig::new(1, 1),
        "e2e",
        Duration::from_secs(1),
        || async { Ok::<_, S3Error>(8) },
    )
    .await
    .expect("with_retry_deadline 成功");
    assert_eq!(ok, 8, "带截止时间的重试包装须返回成功值");
}

fn offline_config(endpoint: &str) -> S3Config {
    S3Config::builder()
        .endpoint(endpoint)
        .region("us-east-1")
        .bucket("examplebucket")
        .access_key_id("AKID")
        .access_key_secret("SECRET")
        .force_path_style(true)
        .allow_unsigned_payload_over_http(true)
        .max_retries(1)
        .request_timeout(Duration::from_millis(800))
        .connect_timeout(Some(Duration::from_millis(400)))
        .build()
        .expect("桩服务配置")
}

async fn phase_client(endpoint: &str) {
    let config = offline_config(endpoint);
    hit("type", "S3Client");
    hit("fn", "S3Client::new");
    let client = S3Client::new(config.clone()).expect("new");
    hit("fn", "S3Client::connect");
    let connected = S3Client::connect(config.clone())
        .await
        .expect("connect 不联网");
    drop(connected);

    let keys = [
        ENV_ENDPOINT,
        ENV_REGION,
        ENV_BUCKET,
        ENV_ACCESS_KEY_ID,
        ENV_ACCESS_KEY_SECRET,
    ];
    let previous: Vec<(String, Option<String>)> = keys
        .iter()
        .map(|k| ((*k).to_owned(), std::env::var(k).ok()))
        .collect();
    std::env::set_var(ENV_ENDPOINT, endpoint);
    std::env::set_var(ENV_REGION, "us-east-1");
    std::env::set_var(ENV_BUCKET, "examplebucket");
    std::env::set_var(ENV_ACCESS_KEY_ID, "AKID");
    std::env::set_var(ENV_ACCESS_KEY_SECRET, "SECRET");
    hit("fn", "S3Client::connect_from_env");
    let from_env = S3Client::connect_from_env()
        .await
        .expect("connect_from_env");
    drop(from_env);
    for (key, old) in previous {
        match old {
            Some(value) => std::env::set_var(&key, value),
            None => std::env::remove_var(&key),
        }
    }

    hit("fn", "S3Client::config");
    assert_eq!(
        client.config().bucket,
        "examplebucket",
        "客户端构造后须保留 bucket 配置"
    );
    let key = ObjectKey::new("e2e/a.txt").expect("合法键");

    hit("fn", "S3Client::ping");
    client.ping().await.expect("桩 HEAD ping");
    hit("fn", "S3Client::bucket_exists");
    assert!(
        client.bucket_exists().await.expect("桩 bucket_exists"),
        "HEAD bucket 收到成功响应时须识别 bucket 已存在"
    );
    hit("fn", "S3Client::create_bucket");
    client.create_bucket().await.expect("桩 create_bucket");
    hit("fn", "S3Client::ensure_bucket");
    assert!(
        client.ensure_bucket().await.expect("桩 ensure_bucket"),
        "桶由 ensure_bucket 创建时须返回 true"
    );
    hit("fn", "S3Client::health_check");
    hit("type", "S3Health");
    let health = client.health_check().await.expect("桩 health");
    let S3Health {
        healthy,
        endpoint: health_ep,
        bucket,
        latency_ms,
    } = health;
    hit("field", "S3Health::healthy");
    hit("field", "S3Health::endpoint");
    hit("field", "S3Health::bucket");
    hit("field", "S3Health::latency_ms");
    assert!(healthy, "健康检查须接受桩的成功响应");
    assert!(health_ep.contains("127.0.0.1"), "健康检查须报告回环桩地址");
    assert_eq!(bucket, "examplebucket", "健康检查须报告目标 bucket");
    let _ = latency_ms;

    hit("fn", "S3Client::put_object");
    client
        .put_object(&key, Bytes::from_static(b"abc"), &UploadOptions::default())
        .await
        .expect("put");
    hit("fn", "S3Client::put_object_stream");
    client
        .put_object_stream(
            &key,
            byte_stream_from_bytes(Bytes::from_static(b"xyz")),
            &UploadOptions::default(),
            Some(3),
        )
        .await
        .expect("put stream");
    hit("fn", "S3Client::get_object");
    let (meta, mut stream) = client
        .get_object(&key, &DownloadOptions::default())
        .await
        .expect("get");
    assert_eq!(meta.key, key.as_str(), "GET 返回的元数据须保留请求对象键");
    while let Some(chunk) = stream.next().await {
        chunk.expect("流块");
    }
    hit("fn", "S3Client::get_object_bytes");
    let bytes = client.get_object_bytes(&key).await.expect("get bytes");
    assert_eq!(&bytes[..], b"payload", "GET 须返回桩提供的对象内容");
    hit("fn", "S3Client::head_object");
    let headed = client.head_object(&key).await.expect("head");
    assert_eq!(
        headed.key,
        key.as_str(),
        "HEAD 返回的元数据须保留请求对象键"
    );
    hit("fn", "S3Client::list_objects_v2");
    let page = client
        .list_objects_v2(Some("e2e/"), None, Some(10))
        .await
        .expect("list");
    assert!(!page.is_truncated, "空列表响应应为最后一页");
    hit("fn", "S3Client::delete_object");
    client.delete_object(&key).await.expect("delete");

    // ── 批量面：扇出 put/get + 协议级 delete_objects ──
    hit("type", "BatchItem");
    hit("const", "MAX_DELETE_OBJECTS");
    assert_eq!(MAX_DELETE_OBJECTS, 1_000, "单次 S3 批量删除上限须符合协议");
    let batch_key = ObjectKey::new("e2e/b.txt").expect("合法键");
    let items = [
        (key.clone(), Bytes::from_static(b"one")),
        (batch_key.clone(), Bytes::from_static(b"two")),
    ];
    hit("fn", "S3Client::put_objects");
    let puts = client.put_objects(&items, &UploadOptions::default()).await;
    assert_eq!(puts.len(), 2, "两项批量写入须分别返回结果");
    for item in &puts {
        hit("field", "BatchItem::key");
        hit("field", "BatchItem::result");
        let _ = (&item.key, &item.result);
        item.result.as_ref().expect("批量 put 必须成功");
    }
    hit("fn", "S3Client::get_objects");
    let gets = client
        .get_objects(
            &[key.clone(), batch_key.clone()],
            &DownloadOptions::default(),
        )
        .await;
    assert_eq!(gets.len(), 2, "两项批量下载须分别返回结果");
    for item in &gets {
        let (_, bytes) = item.result.as_ref().expect("批量 get 必须成功");
        assert_eq!(&bytes[..], b"payload", "每项批量下载须返回桩提供的内容");
    }
    hit("fn", "S3Client::delete_objects");
    let deleted = client
        .delete_objects(&[key.clone(), batch_key.clone()])
        .await
        .expect("delete_objects");
    hit("field", "DeleteObjectsResult::deleted");
    hit("field", "DeleteObjectsResult::errors");
    assert_eq!(deleted.deleted.len(), 2, "批量删除须保留两个成功删除项");
    assert!(
        deleted.errors.is_empty(),
        "批量删除错误列表必须为空: {:?}",
        deleted.errors
    );
    let empty = client
        .delete_objects(&[])
        .await
        .expect("空批量删除不发请求");
    assert!(
        empty.deleted.is_empty() && empty.errors.is_empty(),
        "空键列表应同时返回空删除列表与空错误列表"
    );

    let Err(inverted) = client
        .get_object(&key, &DownloadOptions::with_range(8, 1))
        .await
    else {
        panic!("倒序 range 必须本地失败");
    };
    assert!(
        matches!(inverted, S3Error::Config(_)),
        "下载范围起点大于终点时须返回配置错误"
    );
    let zero = client
        .list_objects_v2(None, None, Some(0))
        .await
        .expect_err("max_keys=0 必须本地失败");
    assert!(
        matches!(zero, S3Error::Config(_)),
        "列表请求的 max_keys 为零时须返回配置错误"
    );
}

async fn phase_versioned_client() {
    let (endpoint, handle) = serve_ok(vec!["", "", "v1", "v1", ""], "x-amz-version-id: v1\r\n");
    let client = S3Client::new(offline_config(&endpoint)).expect("本地客户端");
    let key = ObjectKey::new("e2e/versioned").expect("合法键");
    let body = Bytes::from_static(b"v1");
    let options = UploadOptions::default();

    hit("fn", "S3Client::put_object_versioned");
    let put = client
        .put_object_versioned(&key, body.clone(), &options)
        .await
        .expect("上传");
    hit("type", "VersionedObjectMeta");
    hit("field", "VersionedObjectMeta::object");
    hit("field", "VersionedObjectMeta::version_id");
    assert_eq!(put.object.size, 2, "版本化上传返回对象大小应为 2");
    assert_eq!(
        put.version_id.as_deref(),
        Some("v1"),
        "版本化上传应回传响应头版本 ID"
    );

    hit("fn", "S3Client::put_object_stream_versioned");
    let streamed = client
        .put_object_stream_versioned(
            &key,
            byte_stream_from_bytes(body.clone()),
            &options,
            Some(2),
        )
        .await
        .expect("流式上传");
    assert_eq!(streamed, put, "流式与整块版本化上传元数据应一致");

    hit("fn", "S3Client::get_object_version");
    let (meta, mut stream) = client
        .get_object_version(&key, "v1", &DownloadOptions::default())
        .await
        .expect("固定版本流");
    assert_eq!(
        meta.version_id.as_deref(),
        Some("v1"),
        "固定版本流式读取应返回对应版本 ID"
    );
    let mut contents = Vec::new();
    while let Some(chunk) = stream.next().await {
        contents.extend_from_slice(&chunk.expect("读取响应块"));
    }
    assert_eq!(contents, body, "固定版本流式读取内容应与写入一致");

    hit("fn", "S3Client::get_object_version_bytes");
    let (meta, contents) = client
        .get_object_version_bytes(&key, "v1")
        .await
        .expect("固定版本字节");
    assert_eq!(
        meta.version_id.as_deref(),
        Some("v1"),
        "固定版本整块读取应返回对应版本 ID"
    );
    assert_eq!(contents, body, "固定版本整块读取内容应与写入一致");

    hit("fn", "S3Client::head_object_version");
    let head = client
        .head_object_version(&key, "v1")
        .await
        .expect("固定版本 HEAD");
    assert_eq!(
        head.version_id.as_deref(),
        Some("v1"),
        "固定版本 HEAD 应返回对应版本 ID"
    );
    handle.join().expect("本地 HTTP 桩");
}

#[tokio::test]
async fn e2e_public_api_offline_roundtrip() {
    assert_manifest_wellformed();
    phase_constants();
    phase_errors();
    phase_value_types();
    phase_config();
    phase_env_and_connect();
    let https = S3Config::builder()
        .endpoint("https://s3.example.test")
        .region("us-east-1")
        .bucket("examplebucket")
        .access_key_id("AKID")
        .access_key_secret("SECRET")
        .build()
        .expect("预签名用 HTTPS 配置");
    let key = ObjectKey::new("e2e/a.txt").expect("合法键");
    phase_sign_presign_xml(&https, &key);
    phase_retry().await;
    // 扇出请求并发到达，桩按 accept 顺序应答：put/get 槽位统一回 `payload`
    // （PUT 忽略响应体，GET 需要它）；delete_objects 是串行最后一个请求。
    let (endpoint, handle) = serve_ok(
        vec![
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "payload",
            "payload",
            "",
            EMPTY_LIST,
            "",
            "payload",
            "payload",
            "payload",
            "payload",
            DELETE_RESULT,
        ],
        "",
    );
    phase_client(&endpoint).await;
    let _ = handle.join();
    phase_versioned_client().await;
    assert_coverage_complete();
}
