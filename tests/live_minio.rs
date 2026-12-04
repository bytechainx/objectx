#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable
)]
//! live 真连 MinIO（`objectx::minio`）：需注入 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量。
//!
//! 全部用例 `#[ignore]`，默认不跑（CI 行为不变）。显式运行：
//!
//! ```bash
//! set -a; source /home/workspace/bytechainx/.config/objectx-minio.env; set +a
//! cargo test --test live_minio -- --ignored --test-threads=1
//! ```

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use objectx::minio::{MinioClient, MinioConfig};
use objectx::s3::{DownloadOptions, ObjectKey, UploadOptions};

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
