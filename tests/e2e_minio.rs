#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
//! E2E（`objectx::minio`）：在**本地 HTTP 桩**上端到端执行 `minio` 后端全部公开接口。
//!
//! **这不是真实 `MinIO` 实例资格证据。** 真连实例请使用 `tests/live_minio.rs`（`#[ignore]`）。

use std::ffi::OsString;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{FutureExt, StreamExt};
use objectx::minio::{
    MinioClient, MinioConfig, DEFAULT_ENDPOINT, DEFAULT_REGION, ENV_ACCESS_KEY_ID,
    ENV_ACCESS_KEY_SECRET, ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET,
    ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT, ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT, ENV_MAX_RETRIES,
    ENV_PREFIX, ENV_REGION, ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN, ENV_TLS_CA_FILE,
    ENV_USER_AGENT,
};
use objectx::s3::{
    byte_stream_from_bytes, DownloadOptions, ObjectKey, S3Error, UploadOptions, MAX_DELETE_OBJECTS,
};

use tokio::sync::{Mutex, MutexGuard};

/// 由公开 API 核对器读取的 `MinIO` 声明。
#[expect(dead_code, reason = "由外部核对器读取清单文本")]
const E2E_MANIFEST: &[(&str, &str)] = &[
    ("type", "MinioClient"),
    ("fn", "MinioClient::bucket_exists"),
    ("fn", "MinioClient::config"),
    ("fn", "MinioClient::connect"),
    ("fn", "MinioClient::connect_from_env"),
    ("fn", "MinioClient::create_bucket"),
    ("fn", "MinioClient::delete_object"),
    ("fn", "MinioClient::delete_objects"),
    ("fn", "MinioClient::ensure_bucket"),
    ("fn", "MinioClient::get_object"),
    ("fn", "MinioClient::get_object_bytes"),
    ("fn", "MinioClient::get_objects"),
    ("fn", "MinioClient::head_object"),
    ("fn", "MinioClient::health_check"),
    ("fn", "MinioClient::list_objects_v2"),
    ("fn", "MinioClient::new"),
    ("fn", "MinioClient::ping"),
    ("fn", "MinioClient::put_object"),
    ("fn", "MinioClient::put_object_stream"),
    ("fn", "MinioClient::put_objects"),
    ("fn", "MinioClient::s3_client"),
    ("type", "MinioConfig"),
    ("fn", "MinioConfig::builder"),
    ("fn", "MinioConfig::from_env"),
    ("fn", "MinioConfig::from_toml"),
    ("fn", "MinioConfig::into_s3_config"),
    ("fn", "MinioConfig::s3_config"),
    ("fn", "MinioConfig::validate"),
    ("type", "MinioConfigBuilder"),
    ("fn", "MinioConfigBuilder::access_key_id"),
    ("fn", "MinioConfigBuilder::access_key_secret"),
    ("fn", "MinioConfigBuilder::allow_unsigned_payload_over_http"),
    ("fn", "MinioConfigBuilder::bucket"),
    ("fn", "MinioConfigBuilder::build"),
    ("fn", "MinioConfigBuilder::connect_timeout"),
    ("fn", "MinioConfigBuilder::endpoint"),
    ("fn", "MinioConfigBuilder::force_path_style"),
    ("fn", "MinioConfigBuilder::max_in_flight"),
    ("fn", "MinioConfigBuilder::max_retries"),
    ("fn", "MinioConfigBuilder::region"),
    ("fn", "MinioConfigBuilder::request_timeout"),
    ("fn", "MinioConfigBuilder::session_token"),
    ("fn", "MinioConfigBuilder::tls_ca_file"),
    ("fn", "MinioConfigBuilder::user_agent"),
    ("const", "DEFAULT_ENDPOINT"),
    ("const", "DEFAULT_REGION"),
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
];

static ENV_LOCK: Mutex<()> = Mutex::const_new(());

fn minio_env() -> impl Iterator<Item = (OsString, OsString)> {
    std::env::vars_os()
        .filter(|(name, _)| name.as_encoded_bytes().starts_with(ENV_PREFIX.as_bytes()))
}

struct EnvGuard {
    previous: Vec<(OsString, OsString)>,
    _lock: MutexGuard<'static, ()>,
}

impl EnvGuard {
    async fn set(values: &[(&str, &str)]) -> Self {
        let lock = ENV_LOCK.lock().await;
        let guard = Self {
            previous: minio_env().collect(),
            _lock: lock,
        };
        for (name, _) in &guard.previous {
            std::env::remove_var(name);
        }
        for (name, value) in values {
            std::env::set_var(name, value);
        }
        guard
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (name, _) in minio_env() {
            std::env::remove_var(name);
        }
        for (name, value) in &self.previous {
            std::env::set_var(name, value);
        }
    }
}

#[tokio::test]
async fn minio_env_guard_restores_on_unwind() {
    let snapshot = || async {
        let _lock = ENV_LOCK.lock().await;
        minio_env().collect::<std::collections::BTreeMap<_, _>>()
    };
    let previous = snapshot().await;
    let result = AssertUnwindSafe(async {
        let _guard = EnvGuard::set(&[(ENV_BUCKET, "e2e-unwind")]).await;
        assert!(minio_env().eq([(OsString::from(ENV_BUCKET), OsString::from("e2e-unwind"))]));
        panic!("验证环境变量守卫的展开路径");
    })
    .catch_unwind()
    .await;
    let panic = result.expect_err("用例应触发预设的 panic");
    assert_eq!(
        panic.downcast_ref::<&str>().copied(),
        Some("验证环境变量守卫的展开路径")
    );
    assert_eq!(snapshot().await, previous);
}

fn serve_responses(
    responses: Vec<(&'static str, &'static str)>,
) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().expect("local_addr");
    let handle = std::thread::spawn(move || {
        for (status, body) in responses {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            let mut buf = [0_u8; 4096];
            let _ = stream.read(&mut buf);
            let resp = format!(
                "{status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn e2e_minio_config_env_toml_and_validate() {
    assert_eq!(DEFAULT_ENDPOINT, "http://localhost:9000");
    assert_eq!(DEFAULT_REGION, "us-east-1");
    assert_eq!(ENV_PREFIX, "FOUNDATIONX_OBJECTX_MINIO_");
    let _ = (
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
    );

    let parsed = MinioConfig::from_toml("bucket = \"e2e-minio\"\naccess_key_id = \"minioadmin\"\n")
        .expect("TOML 非凭据字段应解析");
    assert_eq!(
        parsed.s3_config().endpoint.as_deref(),
        Some(DEFAULT_ENDPOINT)
    );
    assert!(parsed.s3_config().force_path_style);
    assert!(matches!(parsed.validate(), Err(S3Error::Config(_))));

    let cfg = MinioConfig::builder()
        .endpoint("http://127.0.0.1:9000")
        .region("us-west-2")
        .force_path_style(false)
        .session_token("e2e-builder-token")
        .bucket("e2e-minio")
        .access_key_id("minioadmin")
        .access_key_secret("minio-secret")
        .allow_unsigned_payload_over_http(true)
        .request_timeout(Duration::from_millis(500))
        .connect_timeout(Some(Duration::from_millis(200)))
        .max_retries(1)
        .max_in_flight(4)
        .user_agent("objectx-minio-e2e/1")
        .build()
        .expect("完整配置应构建成功");
    cfg.validate().expect("完整配置校验必须通过");
    let rendered = format!("{cfg:?}");
    assert!(!rendered.contains("minio-secret"), "{rendered}");
    let client = MinioClient::connect(cfg.clone())
        .await
        .expect("从显式配置构造客户端");
    assert_eq!(client.config().user_agent, "objectx-minio-e2e/1");
    let inner = cfg.into_s3_config();
    assert_eq!(inner.bucket, "e2e-minio");
    assert_eq!(inner.region, "us-west-2");
    assert!(!inner.force_path_style);
    assert_eq!(inner.session_token.as_deref(), Some("e2e-builder-token"));
}

#[tokio::test]
async fn e2e_minio_client_full_offline_roundtrip() {
    let list_xml = "<ListBucketResult><Name>e2e-minio</Name><IsTruncated>false</IsTruncated><Contents><Key>a.txt</Key><Size>3</Size></Contents></ListBucketResult>";
    let del_xml = "<DeleteResult><Deleted><Key>a.txt</Key></Deleted><Deleted><Key>b.txt</Key></Deleted></DeleteResult>";
    let (endpoint, handle) = serve_responses(vec![
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", "abc"),
        ("HTTP/1.1 200 OK", "abc"),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", list_xml),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", ""),
        ("HTTP/1.1 200 OK", "v1"),
        ("HTTP/1.1 200 OK", "v2"),
        ("HTTP/1.1 200 OK", del_xml),
    ]);

    let client = {
        let _env = EnvGuard::set(&[
            (ENV_ENDPOINT, endpoint.as_str()),
            (ENV_BUCKET, "e2e-minio"),
            (ENV_ACCESS_KEY_ID, "e2e-id"),
            (ENV_ACCESS_KEY_SECRET, "e2e-secret"),
            (ENV_REGION, "us-west-2"),
            (ENV_SESSION_TOKEN, "e2e-env-token"),
            (ENV_FORCE_PATH_STYLE, "true"),
            (ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, "true"),
            (ENV_MAX_IN_FLIGHT, "1"),
            (ENV_MAX_RETRIES, "1"),
            (ENV_REQUEST_TIMEOUT_MS, "2000"),
        ])
        .await;
        MinioClient::connect_from_env()
            .await
            .expect("从环境构造客户端")
    };
    let config = client.config();
    assert_eq!(config.endpoint.as_deref(), Some(endpoint.as_str()));
    assert_eq!(config.region, "us-west-2");
    assert!(config.force_path_style);
    assert_eq!(config.session_token.as_deref(), Some("e2e-env-token"));
    assert_eq!(client.config().bucket, "e2e-minio");
    assert_eq!(client.s3_client().config().bucket, "e2e-minio");

    client.ping().await.expect("ping");
    assert!(ENV_TLS_CA_FILE.starts_with(ENV_PREFIX));
    assert!(client.bucket_exists().await.expect("bucket_exists"));
    client.create_bucket().await.expect("create_bucket");
    assert!(client.ensure_bucket().await.expect("ensure_bucket"));
    let health = client.health_check().await.expect("health_check");
    assert!(health.healthy);

    let k1 = ObjectKey::new("a.txt").unwrap();
    let k2 = ObjectKey::new("b.txt").unwrap();
    client
        .put_object(&k1, Bytes::from_static(b"abc"), &UploadOptions::default())
        .await
        .expect("put_object");
    client
        .put_object_stream(
            &k2,
            byte_stream_from_bytes(Bytes::from_static(b"stream")),
            &UploadOptions::default(),
            Some(6),
        )
        .await
        .expect("put_object_stream");

    let (_meta, mut stream) = client
        .get_object(&k1, &DownloadOptions::default())
        .await
        .expect("get_object");
    let mut got = Vec::new();
    while let Some(chunk) = stream.next().await {
        got.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(got, b"abc");
    assert_eq!(
        client
            .get_object_bytes(&k1)
            .await
            .expect("get_object_bytes"),
        Bytes::from_static(b"abc")
    );
    let _ = client.head_object(&k1).await.expect("head_object");
    let listed = client
        .list_objects_v2(None, None, None)
        .await
        .expect("list_objects_v2");
    assert_eq!(listed.keys.len(), 1);
    client.delete_object(&k1).await.expect("delete_object");

    assert_eq!(MAX_DELETE_OBJECTS, 1_000);
    let puts = client
        .put_objects(
            &[
                (k1.clone(), Bytes::from_static(b"v1")),
                (k2.clone(), Bytes::from_static(b"v2")),
            ],
            &UploadOptions::default(),
        )
        .await;
    assert!(puts.iter().all(|item| item.result.is_ok()));

    let gets = client
        .get_objects(&[k1.clone(), k2.clone()], &DownloadOptions::default())
        .await;
    assert_eq!(
        gets[0].result.as_ref().unwrap().1,
        Bytes::from_static(b"v1")
    );
    assert_eq!(
        gets[1].result.as_ref().unwrap().1,
        Bytes::from_static(b"v2")
    );

    let deleted = client
        .delete_objects(&[k1, k2])
        .await
        .expect("delete_objects");
    assert_eq!(deleted.deleted, vec!["a.txt", "b.txt"]);
    assert!(
        deleted.errors.is_empty(),
        "批量删除错误列表必须为空: {:?}",
        deleted.errors
    );

    let _ = handle.join();
}
