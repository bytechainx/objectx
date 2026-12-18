#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
//! live 真连 `MinIO`（`objectx::minio`）：需注入 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量。
//!
//! 既有真连用例用 `#[ignore]` 标记，显式运行：
//!
//! ```bash
//! eval "$(node /home/workspace/bytechainx/scripts/lib/config-file.mjs --shell-export /home/workspace/bytechainx/.config/objectx-minio.toml)"
//! cargo test --test live_minio -- --ignored --test-threads=1
//! ```
//!
//! `live_minio_pinned_version` 仅在 `OBJECTX_LIVE_MINIO_ENDPOINT`、
//! `OBJECTX_LIVE_MINIO_ACCESS_KEY`、`OBJECTX_LIVE_MINIO_SECRET_KEY` 均设置时连接端点。
//! 该用例会在独立临时桶上开启 Versioning，运行读写校验后清理桶与对象版本。

// [INPUT]: 依赖显式注入的 MinIO 端点和凭据，以及公开客户端与 SigV4 原语。
// [OUTPUT]: 验证真实 MinIO 的对象操作、条件写和固定版本读回。
// [POS]: 可选真实服务集成测试，版本测试使用独立临时桶。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use bytes::Bytes;
use futures_util::{future::join_all, StreamExt};
use md5::{Digest, Md5};
use objectx::minio::{MinioClient, MinioConfig};
use objectx::s3::{
    canonical_query_string, sha256_hex, sign_request, DownloadOptions, ObjectKey, S3Config,
    S3Error, SignRequest, UploadOptions,
};
use reqwest::Method;

fn env_config() -> MinioConfig {
    MinioConfig::from_env().expect("FOUNDATIONX_OBJECTX_MINIO_* 必须已注入")
}

fn unique_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    format!("{}-{nanos}", std::process::id())
}

fn unique_key(suffix: &str) -> ObjectKey {
    ObjectKey::new(format!("bytechainx-e2e/{}/{suffix}", unique_id())).expect("key")
}

#[tokio::test]
#[ignore = "需要真实 MinIO 实例及 FOUNDATIONX_OBJECTX_MINIO_* 环境变量"]
async fn live_minio_ping_and_roundtrip() {
    let client = MinioClient::connect(env_config()).await.expect("connect");
    client.ping().await.expect("ping");
    let health = client.health_check().await.expect("health_check");
    assert!(health.healthy);

    let k1 = unique_key("single.txt");
    let k2 = unique_key("batch.txt");
    client
        .put_object(
            &k1,
            Bytes::from_static(b"hello minio"),
            &UploadOptions::default(),
        )
        .await
        .expect("put_object");
    let body = client
        .get_object_bytes(&k1)
        .await
        .expect("get_object_bytes");
    assert_eq!(body, Bytes::from_static(b"hello minio"));

    let puts = client
        .put_objects(
            &[(k2.clone(), Bytes::from_static(b"batch"))],
            &UploadOptions::default(),
        )
        .await;
    assert!(puts[0].result.is_ok());
    let gets = client
        .get_objects(&[k1.clone(), k2.clone()], &DownloadOptions::default())
        .await;
    assert_eq!(gets.len(), 2);

    let del = client
        .delete_objects(&[k1, k2])
        .await
        .expect("delete_objects");
    assert!(del.errors.is_empty(), "{del:?}");
}

#[tokio::test]
#[ignore = "需要真实 MinIO 实例及 FOUNDATIONX_OBJECTX_MINIO_* 环境变量"]
async fn live_minio_ensure_bucket_metadata_and_conditional_put() {
    let client = MinioClient::connect(env_config()).await.expect("connect");
    let first = client.ensure_bucket().await.expect("首次 ensure_bucket");
    let second = client.ensure_bucket().await.expect("二次 ensure_bucket");
    assert!(
        !second,
        "已存在桶二次 ensure_bucket 必须返回 false (first={first})"
    );

    let key = unique_key("archive-meta.json");
    let payload = Bytes::from_static(br#"{"symbol":"^GSPC"}"#);
    let sha = objectx::s3::sha256_hex(&payload);
    let options = UploadOptions::default()
        .with_content_type("application/json")
        .with_if_none_match("*")
        .push_metadata("sha256", &sha)
        .push_metadata("content_type", "application/json")
        .push_metadata("artifact_kind", "quote_snapshot")
        .push_metadata("provider_symbol", "^GSPC")
        .push_metadata("request_id", "req-live-1")
        .push_metadata("client_version", "0.1.0")
        .push_metadata("created_at", "2026-12-08T00:00:00Z")
        .push_metadata("schema_version", "1");

    let put_meta = client
        .put_object(&key, payload.clone(), &options)
        .await
        .expect("首次条件写应成功");
    assert_eq!(put_meta.user_metadata("SHA256"), Some(sha.as_str()));
    assert_eq!(
        put_meta.user_metadata("artifact_kind"),
        Some("quote_snapshot")
    );

    let head_meta = client.head_object(&key).await.expect("head_object");
    for (k, v) in [
        ("sha256", sha.as_str()),
        ("content_type", "application/json"),
        ("artifact_kind", "quote_snapshot"),
        ("provider_symbol", "^GSPC"),
        ("request_id", "req-live-1"),
        ("client_version", "0.1.0"),
        ("created_at", "2026-12-08T00:00:00Z"),
        ("schema_version", "1"),
    ] {
        assert_eq!(head_meta.user_metadata(k), Some(v), "head_object 键 {k}");
    }

    let (get_meta, mut stream) = client
        .get_object(&key, &DownloadOptions::default())
        .await
        .expect("get_object");
    let mut got = Vec::new();
    while let Some(chunk) = stream.next().await {
        got.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(got, payload.as_ref());
    assert_eq!(get_meta.user_metadata("sha256"), Some(sha.as_str()));
    assert_eq!(get_meta.user_metadata("provider_symbol"), Some("^GSPC"));

    let dup_err = client
        .put_object(&key, payload, &options)
        .await
        .expect_err("重复条件写必须返回 412");
    assert!(matches!(dup_err, S3Error::Backend { status: 412, .. }));
    let existing = client.head_object(&key).await.expect("冲突后 head_object");
    assert_eq!(existing.user_metadata("sha256"), Some(sha.as_str()));

    client.delete_object(&key).await.expect("清理测试对象");
}

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

#[tokio::test]
async fn live_minio_pinned_version() {
    let (Ok(endpoint), Ok(access_key), Ok(secret_key)) = (
        std::env::var("OBJECTX_LIVE_MINIO_ENDPOINT"),
        std::env::var("OBJECTX_LIVE_MINIO_ACCESS_KEY"),
        std::env::var("OBJECTX_LIVE_MINIO_SECRET_KEY"),
    ) else {
        return;
    };
    let client = MinioClient::new(
        MinioConfig::builder()
            .endpoint(endpoint)
            .bucket(format!("objectx-version-{}", unique_id()))
            .access_key_id(access_key)
            .access_key_secret(secret_key)
            .build()
            .expect("真实 MinIO 测试配置"),
    )
    .expect("创建 MinIO 客户端");
    let config = client.config();
    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .expect("创建测试控制请求客户端");
    let key = ObjectKey::new("object.bin").expect("测试对象键");
    client.create_bucket().await.expect("创建临时版本桶");
    let mut versions = Vec::new();
    let result = check_live_minio_versions(&http, &client, &config, &key, &mut versions).await;
    let removed = join_all(versions.iter().map(|id| async {
        minio_control_request(
            &http,
            &config,
            Method::DELETE,
            Some(&key),
            &[("versionId", id)],
            "",
        )
        .await
    }))
    .await;
    let bucket_removed = minio_control_request(&http, &config, Method::DELETE, None, &[], "").await;
    let (latest, fixed, actual_id, head_id, missing) = result.expect("写入和读回真实 MinIO 版本");
    for removal in removed {
        removal.expect("清理测试对象版本");
    }
    bucket_removed.expect("清理临时版本桶");
    assert_eq!(versions.len(), 2);
    assert_ne!(versions[0], versions[1]);
    assert_eq!(latest, LIVE_V2);
    assert_eq!(fixed, LIVE_V1);
    assert_eq!(sha256_hex(&fixed), sha256_hex(LIVE_V1));
    assert_eq!(actual_id, versions[0]);
    assert_eq!(head_id, versions[0]);
    assert!(
        matches!(missing, Err(S3Error::Backend { status: 404, code: Some(code), .. }) if code == "NoSuchVersion")
    );
}

const LIVE_V1: &[u8] = b"first version\0\xff";
const LIVE_V2: &[u8] = b"overwritten second version";

async fn check_live_minio_versions(
    http: &reqwest::Client,
    client: &MinioClient,
    config: &S3Config,
    key: &ObjectKey,
    versions: &mut Vec<String>,
) -> TestResult<(Bytes, Bytes, String, String, Result<(), S3Error>)> {
    const ENABLED: &str = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
    minio_control_request(
        http,
        config,
        Method::PUT,
        None,
        &[("versioning", "")],
        ENABLED,
    )
    .await?;
    for data in [LIVE_V1, LIVE_V2] {
        let meta = client
            .put_object_versioned(key, Bytes::from_static(data), &UploadOptions::default())
            .await?;
        let id = meta
            .version_id
            .ok_or_else(|| std::io::Error::other("上传响应缺少版本 ID"))?;
        versions.push(id);
    }
    let latest = client.get_object_bytes(key).await?;
    let v1_id = &versions[0];
    let (fixed_meta, fixed) = client.get_object_version_bytes(key, v1_id).await?;
    let head = client.head_object_version(key, v1_id).await?;
    let missing = client
        .get_object_version_bytes(key, "00000000-0000-4000-8000-000000000000")
        .await
        .map(|_| ());
    Ok((
        latest,
        fixed,
        fixed_meta.version_id.unwrap_or_default(),
        head.version_id.unwrap_or_default(),
        missing,
    ))
}

// 仅用于开启临时桶的版本控制并清理对象版本与桶。
async fn minio_control_request(
    http: &reqwest::Client,
    config: &S3Config,
    method: Method,
    key: Option<&ObjectKey>,
    query: &[(&str, &str)],
    body: &'static str,
) -> TestResult<()> {
    let mut url =
        url::Url::parse(&key.map_or_else(|| config.bucket_url(), |key| config.object_url(key)))?;
    if !query.is_empty() {
        url.set_query(Some(&canonical_query_string(query)));
    }
    let host = &url[url::Position::BeforeHost..url::Position::AfterPort];
    let amz_date = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let payload_hash = sha256_hex(body.as_bytes());
    let body_md5 = base64::engine::general_purpose::STANDARD.encode(Md5::digest(body.as_bytes()));
    let mut headers = vec![
        ("host", host),
        ("x-amz-content-sha256", &payload_hash),
        ("x-amz-date", &amz_date),
    ];
    if !body.is_empty() {
        headers.extend([
            ("content-type", "application/xml"),
            ("content-md5", body_md5.as_str()),
        ]);
    }
    let signature = sign_request(&SignRequest {
        method: method.as_str(),
        canonical_uri: url.path(),
        query,
        headers: &headers,
        payload_hash: &payload_hash,
        amz_date: &amz_date,
        region: &config.region,
        service: config.service(),
        access_key_id: &config.access_key_id,
        secret_access_key: &config.access_key_secret,
    });
    let mut request = http
        .request(method, url.clone())
        .header("authorization", signature.authorization)
        .body(body);
    for (name, value) in headers {
        request = request.header(name, value);
    }
    request.send().await?.error_for_status()?;
    Ok(())
}
