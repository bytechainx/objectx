#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
//! live 真连 `MinIO`（`objectx::minio`）：需注入 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量。
//!
//! 全部用例 `#[ignore]`，默认不跑（CI 行为不变）。显式运行：
//!
//! ```bash
//! eval "$(node /home/workspace/bytechainx/scripts/lib/config-file.mjs --shell-export /home/workspace/bytechainx/.config/objectx-minio.toml)"
//! cargo test --test live_minio -- --ignored --test-threads=1
//! ```

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::StreamExt;
use objectx::minio::{MinioClient, MinioConfig};
use objectx::s3::{DownloadOptions, ObjectKey, S3Error, UploadOptions};

fn env_config() -> MinioConfig {
    MinioConfig::from_env().expect("FOUNDATIONX_OBJECTX_MINIO_* 必须已注入")
}

fn unique_key(suffix: &str) -> ObjectKey {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    ObjectKey::new(format!(
        "bytechainx-e2e/{}-{nanos}/{suffix}",
        std::process::id()
    ))
    .expect("key")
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
