//! # objectx — 对象存储适配器（`oss` / `s3` / `minio` 三后端）
//!
//! `objectx` 合并原 `ossx`（Aliyun OSS）与 `s3x`（AWS S3 / S3 兼容）为单 crate：
//! 一份仓、一套门禁，后端差异收敛在各自模块内。MinIO 以显式第三后端身份接入
//! （[`minio`] 模块），不是「S3 兼容端点」的隐含用法。
//!
//! 本 crate 只提供对象存储基础设施原语；不含领域模型或业务编排，零内部耦合，
//! 不依赖任何私有 crate（`instrumentationx` 之外无内部依赖）。
//!
//! ## 后端选择
//!
//! | 后端 | 模块 | 客户端 | 配置环境变量前缀 |
//! | --- | --- | --- | --- |
//! | Aliyun OSS | [`oss`] | [`oss::OssClient`] / [`oss::OssPool`] | `FOUNDATIONX_OBJECTX_OSS_` |
//! | AWS S3 / S3 兼容 | [`s3`] | [`s3::S3Client`] | `FOUNDATIONX_OBJECTX_S3_` |
//! | `MinIO` | [`minio`] | [`minio::MinioClient`] | `FOUNDATIONX_OBJECTX_MINIO_` |
//!
//! ## 最小可运行示例（MinIO）
//!
//! ```no_run
//! use bytes::Bytes;
//! use objectx::minio::{MinioClient, MinioConfig};
//!
//! # async fn run() -> Result<(), objectx::s3::S3Error> {
//! let config = MinioConfig::builder()
//!     .endpoint("http://minio.example.com:9000")
//!     .bucket("demo-bucket")
//!     .access_key_id("minioadmin")
//!     .access_key_secret("your-secret")
//!     .build()?;
//! let client = MinioClient::connect(config).await?;
//! client.put_object(
//!     &objectx::s3::ObjectKey::new("dir/object.txt")?,
//!     Bytes::from_static(b"hello objectx"),
//!     &objectx::s3::UploadOptions::default(),
//! ).await?;
//! client.ping().await?;
//! # Ok(())
//! # }
//! ```

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        reason = "单元测试允许使用 unwrap/expect/panic/unreachable 快速失败"
    )
)]
#![deny(missing_docs)]
#![deny(unreachable_pub)]
#![forbid(unsafe_code)]

pub mod minio;
pub mod oss;
pub mod s3;

#[cfg(test)]
mod public_api_surface {
    /// 三后端核心配置、客户端、批量模型与错误类型在 crate 根均可达且可绑定。
    #[test]
    fn backends_are_reachable() {
        let _ = std::any::type_name::<crate::oss::OssClient>();
        let _ = std::any::type_name::<crate::oss::OssPool>();
        let _ = std::any::type_name::<crate::oss::OssConfig>();
        let _ = std::any::type_name::<crate::oss::OssError>();
        let _ = std::any::type_name::<crate::oss::BatchItem<crate::oss::PutObjectOutput>>();
        let _ = std::any::type_name::<crate::oss::DeleteObjectsResult>();

        let _ = std::any::type_name::<crate::s3::S3Client>();
        let _ = std::any::type_name::<crate::s3::S3Config>();
        let _ = std::any::type_name::<crate::s3::S3Error>();
        let _ = std::any::type_name::<crate::s3::ObjectKey>();
        let _ = std::any::type_name::<crate::s3::BatchItem<crate::s3::ObjectMeta>>();
        let _ = std::any::type_name::<crate::s3::DeleteObjectsResult>();

        let _ = std::any::type_name::<crate::minio::MinioClient>();
        let _ = std::any::type_name::<crate::minio::MinioConfig>();
        let _ = std::any::type_name::<crate::minio::MinioConfigBuilder>();
        let _ = crate::minio::MinioConfig::from_toml;
        let _ = crate::minio::MinioConfig::from_env;
        let _ = crate::minio::MinioClient::connect_from_env;
        let _ = crate::minio::MinioClient::put_objects;
        let _ = crate::minio::MinioClient::get_objects;
        let _ = crate::minio::MinioClient::delete_objects;
        let _ = crate::minio::MinioClient::bucket_exists;
        let _ = crate::minio::MinioClient::create_bucket;
        let _ = crate::minio::MinioClient::ensure_bucket;
        let _ = crate::s3::S3Client::bucket_exists;
        let _ = crate::s3::S3Client::create_bucket;
        let _ = crate::s3::S3Client::ensure_bucket;
        let _ = crate::s3::ENV_TLS_CA_FILE;
        let _ = crate::minio::ENV_TLS_CA_FILE;
    }
}
