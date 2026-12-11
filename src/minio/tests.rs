//! `MinIO` 后端配置与客户端行为的单元测试。

// [INPUT]: 依赖公开 MinIO 接口及本地 HTTP 测试桩。
// [OUTPUT]: 提供默认值、TOML、TLS 与存储桶行为的测试。
// [POS]: MinIO 后端行为验证。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::s3::S3Error;

use super::{
    MinioClient, MinioConfig, DEFAULT_ENDPOINT, DEFAULT_REGION, ENV_ACCESS_KEY_SECRET,
    ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_ENDPOINT, ENV_PREFIX,
};

#[test]
fn builder_defaults_are_minio_shaped() {
    let config = MinioConfig::builder()
        .access_key_id("ak")
        .access_key_secret("sk")
        .bucket("bkt")
        .build()
        .expect("config");
    assert!(config.s3_config().force_path_style);
    assert_eq!(config.s3_config().region, DEFAULT_REGION);
    assert_eq!(config.s3_config().effective_endpoint(), DEFAULT_ENDPOINT);
    assert!(config.s3_config().user_agent.starts_with("objectx-minio/"));
}

#[test]
fn env_prefix_constants_are_namespaced() {
    assert!(ENV_ENDPOINT.starts_with(ENV_PREFIX));
    assert!(ENV_ACCESS_KEY_SECRET.starts_with(ENV_PREFIX));
    assert!(ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP.starts_with(ENV_PREFIX));
}

#[test]
fn from_toml_applies_minio_defaults_and_rejects_secrets() {
    let parsed =
        MinioConfig::from_toml("bucket = \"demo-bucket\"\naccess_key_id = \"minioadmin\"\n")
            .expect("合法 TOML 应通过");
    assert_eq!(
        parsed.s3_config().endpoint.as_deref(),
        Some(DEFAULT_ENDPOINT)
    );
    assert_eq!(parsed.s3_config().region, DEFAULT_REGION);
    assert!(parsed.s3_config().force_path_style);
    assert!(parsed.s3_config().user_agent.starts_with("objectx-minio/"));
    assert!(parsed.validate().is_err());

    for bad in [
        "bucket = \"b\"\naccess_key_id = \"id\"\naccess_key_secret = \"sec\"\n",
        "bucket = \"b\"\naccess_key_id = \"id\"\nsession_token = \"tok\"\n",
    ] {
        assert!(matches!(
            MinioConfig::from_toml(bad),
            Err(S3Error::Config(_))
        ));
    }
}

#[test]
fn minio_tls_ca_file_builder_and_client_loading() {
    let cfg = MinioConfig::builder()
        .bucket("demo")
        .access_key_id("ak")
        .access_key_secret("sk")
        .tls_ca_file("/tmp/minio-ca.pem")
        .build()
        .expect("config");
    assert_eq!(
        cfg.s3_config().tls_ca_file.as_deref(),
        Some("/tmp/minio-ca.pem")
    );
    // 缺失 PEM 文件时建连构造 fail-closed
    assert!(matches!(MinioClient::new(cfg), Err(S3Error::Config(_))));
}

#[tokio::test]
async fn minio_bucket_exists_handles_200_404_403() {
    use std::io::{Read, Write};
    use std::net::TcpListener;

    for (status_line, expected) in [
        ("HTTP/1.1 200 OK", Some(true)),
        ("HTTP/1.1 404 Not Found", Some(false)),
        ("HTTP/1.1 403 Forbidden", None),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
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
        let cfg = MinioConfig::builder()
            .endpoint(format!("http://{addr}"))
            .bucket("demo")
            .access_key_id("ak")
            .access_key_secret("sk")
            .max_retries(1)
            .build()
            .expect("config");
        let client = MinioClient::new(cfg).expect("client");
        let result = client.bucket_exists().await;
        let _ = handle.join();
        match expected {
            Some(flag) => assert_eq!(result.expect("status"), flag),
            None => assert!(matches!(result, Err(S3Error::Backend { status: 403, .. }))),
        }
    }
}
