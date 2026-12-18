//! `MinioClient` 客户端与 S3 数据面委托。

// [INPUT]: 依赖 MinioConfig 与 S3Client 提供连接及存储操作。
// [OUTPUT]: 导出 MinioClient，提供写入版本回执与固定版本读回。
// [POS]: MinIO 客户端的唯一包装层，复用 S3 的协议实现。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use bytes::Bytes;

use crate::s3::{
    BatchItem, ByteStream, DeleteObjectsResult, DownloadOptions, ListObjectsResult, ObjectKey,
    ObjectMeta, S3Client, S3Config, S3Health, S3Result, UploadOptions, VersionedObjectMeta,
};

use super::MinioConfig;

/// `MinIO` 客户端：数据面对 [`S3Client`] 的显式后端门面。
///
/// 所有方法签名与 [`S3Client`] 一致；本类型只标识「该连接面向 `MinIO`」，
/// 便于调用方在三后端中显式选择，协议实现不复制第二份。
#[derive(Debug, Clone)]
pub struct MinioClient {
    inner: S3Client,
}

impl MinioClient {
    /// 同步构造：仅做配置校验与 HTTP 客户端构造，**不发起网络请求**。
    ///
    /// # Errors
    ///
    /// 配置非法时返回 [`S3Error::Config`](crate::s3::S3Error::Config)。
    pub fn new(config: MinioConfig) -> S3Result<Self> {
        Ok(Self {
            inner: S3Client::new(config.into_s3_config())?,
        })
    }

    /// 异步构造入口（不发起网络请求；连通性用 [`MinioClient::ping`] 显式确认）。
    ///
    /// # Errors
    ///
    /// 配置非法时返回 [`S3Error::Config`](crate::s3::S3Error::Config)。
    pub async fn connect(config: MinioConfig) -> S3Result<Self> {
        std::future::ready(Self::new(config)).await
    }

    /// 从 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量构造。
    ///
    /// # Errors
    ///
    /// 必填凭据缺失或配置非法时返回 [`S3Error::Config`](crate::s3::S3Error::Config)。
    pub async fn connect_from_env() -> S3Result<Self> {
        Self::connect(MinioConfig::from_env()?).await
    }

    /// 当前配置的底层 [`S3Config`] 副本。
    #[must_use]
    pub fn config(&self) -> S3Config {
        self.inner.config()
    }

    /// 底层 [`S3Client`] 只读引用（逃生舱：S3 专有能力可经此调用）。
    #[must_use]
    pub fn s3_client(&self) -> &S3Client {
        &self.inner
    }
}

impl MinioClient {
    /// 连通性探测：`HEAD /{bucket}`。语义同 [`S3Client::ping`]。
    ///
    /// # Errors
    ///
    /// 端点不可达或返回非权限类错误状态码时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn ping(&self) -> S3Result<()> {
        self.inner.ping().await
    }

    /// 健康检查。语义同 [`S3Client::health_check`]。
    ///
    /// # Errors
    ///
    /// 探活请求失败或底层传输异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn health_check(&self) -> S3Result<S3Health> {
        self.inner.health_check().await
    }

    /// 探测存储桶是否存在（`HEAD /{bucket}`）。语义同 [`S3Client::bucket_exists`]。
    ///
    /// - `2xx` -> `Ok(true)`；
    /// - `404` -> `Ok(false)`；
    /// - `401` / `403` 及其他错误状态码或传输失败 -> `Err`。
    ///
    /// # Errors
    ///
    /// 鉴权失败、非 404 错误状态码或传输异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn bucket_exists(&self) -> S3Result<bool> {
        self.inner.bucket_exists().await
    }

    /// 创建目标存储桶（`PUT /{bucket}`）。语义同 [`S3Client::create_bucket`]。
    ///
    /// 桶已存在时原样返回服务端 `409` [`S3Error::Backend`](crate::s3::S3Error::Backend)；幂等建桶请使用 [`Self::ensure_bucket`]。
    ///
    /// # Errors
    ///
    /// 鉴权失败、存储桶冲突（`409`）、服务端返回非 2xx 或网络/超时异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn create_bucket(&self) -> S3Result<()> {
        self.inner.create_bucket().await
    }

    /// 幂等确保目标存储桶存在（`PUT /{bucket}`）。语义同 [`S3Client::ensure_bucket`]。
    ///
    /// - `2xx` -> `Ok(true)`（本次新创建）；
    /// - `409 BucketAlreadyOwnedByYou` 或 `409 BucketAlreadyExists` 且 `HEAD /{bucket}` 为 `2xx` -> `Ok(false)`；
    /// - `409 BucketAlreadyExists` 且 `HEAD /{bucket}` 返回 `401` / `403` -> fail-closed 返回原始 `409` [`S3Error::Backend`](crate::s3::S3Error::Backend)。
    ///
    /// # Errors
    ///
    /// 鉴权失败、存储桶被他人占用（`409`）、服务端返回非 2xx 或网络/超时异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn ensure_bucket(&self) -> S3Result<bool> {
        self.inner.ensure_bucket().await
    }
}

impl MinioClient {
    /// 上传内存对象。语义同 [`S3Client::put_object`]。
    ///
    /// # Errors
    ///
    /// 网络错误、超时、鉴权失败或服务端返回非 2xx 时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn put_object(
        &self,
        key: &ObjectKey,
        body: Bytes,
        options: &UploadOptions,
    ) -> S3Result<ObjectMeta> {
        self.inner.put_object(key, body, options).await
    }

    /// 上传内存对象并返回响应版本 ID。语义同 [`S3Client::put_object_versioned`]。
    ///
    /// # Errors
    ///
    /// 请求头非法、网络异常或服务端拒绝时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn put_object_versioned(
        &self,
        key: &ObjectKey,
        body: Bytes,
        options: &UploadOptions,
    ) -> S3Result<VersionedObjectMeta> {
        self.inner.put_object_versioned(key, body, options).await
    }

    /// 流式上传。语义同 [`S3Client::put_object_stream`]。
    ///
    /// # Errors
    ///
    /// 协议配置不支持、网络错误、超时或服务端拒绝时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn put_object_stream(
        &self,
        key: &ObjectKey,
        stream: ByteStream,
        options: &UploadOptions,
        content_length: Option<u64>,
    ) -> S3Result<ObjectMeta> {
        self.inner
            .put_object_stream(key, stream, options, content_length)
            .await
    }

    /// 流式上传并返回响应版本 ID。语义同 [`S3Client::put_object_stream_versioned`]。
    ///
    /// # Errors
    ///
    /// 协议配置不支持、网络异常或服务端拒绝时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn put_object_stream_versioned(
        &self,
        key: &ObjectKey,
        stream: ByteStream,
        options: &UploadOptions,
        content_length: Option<u64>,
    ) -> S3Result<VersionedObjectMeta> {
        self.inner
            .put_object_stream_versioned(key, stream, options, content_length)
            .await
    }

    /// 下载对象。语义同 [`S3Client::get_object`]。
    ///
    /// # Errors
    ///
    /// 对象不存在、鉴权失败、超时或网络错误时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn get_object(
        &self,
        key: &ObjectKey,
        options: &DownloadOptions,
    ) -> S3Result<(ObjectMeta, ByteStream)> {
        self.inner.get_object(key, options).await
    }

    /// 下载指定版本的字节流与元数据。语义同 [`S3Client::get_object_version`]。
    ///
    /// # Errors
    ///
    /// 版本 ID 非法、响应版本无法确认、指定版本不存在或请求失败时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn get_object_version(
        &self,
        key: &ObjectKey,
        version_id: &str,
        options: &DownloadOptions,
    ) -> S3Result<(VersionedObjectMeta, ByteStream)> {
        self.inner
            .get_object_version(key, version_id, options)
            .await
    }

    /// 下载指定版本的全部字节与元数据。语义同 [`S3Client::get_object_version_bytes`]。
    ///
    /// # Errors
    ///
    /// 版本 ID 非法、响应版本无法确认、指定版本不存在或传输失败时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn get_object_version_bytes(
        &self,
        key: &ObjectKey,
        version_id: &str,
    ) -> S3Result<(VersionedObjectMeta, Bytes)> {
        self.inner.get_object_version_bytes(key, version_id).await
    }

    /// 下载并读完全部字节。语义同 [`S3Client::get_object_bytes`]。
    ///
    /// # Errors
    ///
    /// 对象不存在、鉴权失败、流读取中断或超时时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn get_object_bytes(&self, key: &ObjectKey) -> S3Result<Bytes> {
        self.inner.get_object_bytes(key).await
    }

    /// 删除对象。语义同 [`S3Client::delete_object`]。
    ///
    /// # Errors
    ///
    /// 鉴权失败、超时或网络/服务端异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn delete_object(&self, key: &ObjectKey) -> S3Result<()> {
        self.inner.delete_object(key).await
    }

    /// 对象元数据。语义同 [`S3Client::head_object`]。
    ///
    /// # Errors
    ///
    /// 对象不存在、鉴权失败、超时或网络异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn head_object(&self, key: &ObjectKey) -> S3Result<ObjectMeta> {
        self.inner.head_object(key).await
    }

    /// 读取指定版本的元数据。语义同 [`S3Client::head_object_version`]。
    ///
    /// # Errors
    ///
    /// 版本 ID 非法、响应版本无法确认、指定版本不存在或请求失败时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn head_object_version(
        &self,
        key: &ObjectKey,
        version_id: &str,
    ) -> S3Result<VersionedObjectMeta> {
        self.inner.head_object_version(key, version_id).await
    }

    /// 分页列举。语义同 [`S3Client::list_objects_v2`]。
    ///
    /// # Errors
    ///
    /// 鉴权失败、XML 响应解析失败、超时或网络异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn list_objects_v2(
        &self,
        prefix: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: Option<usize>,
    ) -> S3Result<ListObjectsResult> {
        self.inner
            .list_objects_v2(prefix, continuation_token, max_keys)
            .await
    }
}

impl MinioClient {
    /// 批量上传。语义同 [`S3Client::put_objects`]。
    pub async fn put_objects(
        &self,
        items: &[(ObjectKey, Bytes)],
        options: &UploadOptions,
    ) -> Vec<BatchItem<ObjectMeta>> {
        self.inner.put_objects(items, options).await
    }

    /// 批量下载。语义同 [`S3Client::get_objects`]。
    pub async fn get_objects(
        &self,
        keys: &[ObjectKey],
        options: &DownloadOptions,
    ) -> Vec<BatchItem<(ObjectMeta, Bytes)>> {
        self.inner.get_objects(keys, options).await
    }

    /// 批量删除。语义同 [`S3Client::delete_objects`]。
    ///
    /// # Errors
    ///
    /// 单批键数量超限、XML 响应解析失败或网络/服务端异常时返回 [`S3Error`](crate::s3::S3Error)。
    pub async fn delete_objects(&self, keys: &[ObjectKey]) -> S3Result<DeleteObjectsResult> {
        self.inner.delete_objects(keys).await
    }
}
