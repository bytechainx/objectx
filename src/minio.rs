//! # `objectx::minio` — `MinIO` 后端
//!
//! `MinIO` 以显式第三后端身份接入：协议层复用 [`crate::s3`] 的 `SigV4` 实现，
//! 本模块只负责 `MinIO` 语义的默认值与 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量。
//! 默认强制 path-style 寻址（`{endpoint}/{bucket}/{key}`），这是 `MinIO` 与
//! virtual-hosted 风格网关的通行做法；如需 virtual-hosted 可显式关闭。

// [INPUT]: 依赖 minio/ 子模块提供配置与客户端。
// [OUTPUT]: 导出 MinioConfig、MinioConfigBuilder、MinioClient 与配置常量。
// [POS]: MinIO 后端公开入口，协议实现由 S3 后端提供。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

mod builder;
mod client;
mod config;
mod env;

pub use builder::MinioConfigBuilder;
pub use client::MinioClient;
pub use config::{MinioConfig, DEFAULT_ENDPOINT, DEFAULT_REGION};
pub use env::{
    ENV_ACCESS_KEY_ID, ENV_ACCESS_KEY_SECRET, ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET,
    ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT, ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT, ENV_MAX_RETRIES,
    ENV_PREFIX, ENV_REGION, ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN, ENV_TLS_CA_FILE,
    ENV_USER_AGENT,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod public_api_surface {
    use crate::s3::{S3Client, S3Config};

    use super::{
        MinioClient, MinioConfig, DEFAULT_ENDPOINT, DEFAULT_REGION, ENV_ACCESS_KEY_ID,
        ENV_ACCESS_KEY_SECRET, ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET,
        ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT, ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT,
        ENV_MAX_RETRIES, ENV_PREFIX, ENV_REGION, ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN,
        ENV_TLS_CA_FILE, ENV_USER_AGENT,
    };

    #[test]
    fn minio_exports_are_named_and_usable() {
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
            ENV_TLS_CA_FILE,
        );

        let cfg = MinioConfig::builder()
            .bucket("demo")
            .access_key_id("ak")
            .access_key_secret("sk")
            .build()
            .expect("config");
        cfg.validate().expect("validate");
        let _: &S3Config = cfg.s3_config();
        let client = MinioClient::new(cfg.clone()).expect("client");
        let _ = client.config();
        let _: &S3Client = client.s3_client();
        let _ = cfg.into_s3_config();

        let _ = MinioClient::connect;
        let _ = MinioClient::connect_from_env;
        let _ = MinioConfig::from_env;
        let _ = MinioConfig::from_toml;
        let _ = MinioClient::ping;
        let _ = MinioClient::bucket_exists;
        let _ = MinioClient::create_bucket;
        let _ = MinioClient::ensure_bucket;
        let _ = MinioClient::health_check;
        let _ = MinioClient::put_object;
        let _ = MinioClient::put_object_stream;
        let _ = MinioClient::get_object;
        let _ = MinioClient::get_object_bytes;
        let _ = MinioClient::delete_object;
        let _ = MinioClient::head_object;
        let _ = MinioClient::list_objects_v2;
        let _ = MinioClient::put_objects;
        let _ = MinioClient::get_objects;
        let _ = MinioClient::delete_objects;
    }
}
