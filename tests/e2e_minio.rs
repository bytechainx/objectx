#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable
)]
//! E2E（objectx::minio）：在**本地 HTTP 桩**上端到端执行 `minio` 后端全部公开接口。
//!
//! **这不是真实 MinIO 实例资格证据。** 真连实例请使用 `tests/live_minio.rs`（`#[ignore]`）。

use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use objectx::minio::{
    MinioClient, MinioConfig, DEFAULT_ENDPOINT, DEFAULT_REGION, ENV_ACCESS_KEY_ID,
    ENV_ACCESS_KEY_SECRET, ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET,
    ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT, ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT, ENV_MAX_RETRIES,
    ENV_PREFIX, ENV_REGION, ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN, ENV_USER_AGENT,
};
use objectx::s3::{
    byte_stream_from_bytes, DownloadOptions, ObjectKey, S3Error, UploadOptions, MAX_DELETE_OBJECTS,
};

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

#[test]
fn e2e_minio_config_env_toml_and_validate() {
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
    assert_eq!(cfg.s3_config().user_agent, "objectx-minio-e2e/1");
    let inner = cfg.into_s3_config();
    assert_eq!(inner.bucket, "e2e-minio");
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

    let cfg = MinioConfig::builder()
        .endpoint(&endpoint)
        .bucket("e2e-minio")
        .access_key_id("minioadmin")
        .access_key_secret("minioadmin")
        .allow_unsigned_payload_over_http(true)
        .max_in_flight(1)
        .max_retries(1)
        .build()
        .expect("config");

    let client = MinioClient::connect(cfg).await.expect("connect");
    assert_eq!(client.config().bucket, "e2e-minio");
    assert_eq!(client.s3_client().config().bucket, "e2e-minio");

    client.ping().await.expect("ping");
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
    assert!(deleted.errors.is_empty());

    let _ = handle.join();
}
