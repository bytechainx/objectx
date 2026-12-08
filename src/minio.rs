//! # `objectx::minio` — `MinIO` 后端
//!
//! `MinIO` 以显式第三后端身份接入：协议层复用 [`crate::s3`] 的 `SigV4` 实现，
//! 本模块只负责 `MinIO` 语义的默认值与 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量。
//! 默认强制 path-style 寻址（`{endpoint}/{bucket}/{key}`），这是 `MinIO` 与
//! virtual-hosted 风格网关的通行做法；如需 virtual-hosted 可显式关闭。

use std::time::Duration;

use bytes::Bytes;

use crate::s3::{
    BatchItem, ByteStream, DeleteObjectsResult, DownloadOptions, ListObjectsResult, ObjectKey,
    ObjectMeta, S3Client, S3Config, S3ConfigBuilder, S3Error, S3Health, S3Result, UploadOptions,
};

/// `MinIO` 默认 endpoint（本机开发实例）。
pub const DEFAULT_ENDPOINT: &str = "http://localhost:9000";
/// `MinIO` 默认 region；`SigV4` 签名串中 region 段，对 `MinIO` 一般任意合法值均可。
pub const DEFAULT_REGION: &str = "us-east-1";

/// `FOUNDATIONX_OBJECTX_MINIO_` 前缀下的环境变量名。
pub const ENV_PREFIX: &str = "FOUNDATIONX_OBJECTX_MINIO_";
/// 自定义 endpoint 环境变量名。
pub const ENV_ENDPOINT: &str = "FOUNDATIONX_OBJECTX_MINIO_ENDPOINT";
/// region 环境变量名。
pub const ENV_REGION: &str = "FOUNDATIONX_OBJECTX_MINIO_REGION";
/// bucket 环境变量名。
pub const ENV_BUCKET: &str = "FOUNDATIONX_OBJECTX_MINIO_BUCKET";
/// access key id 环境变量名。
pub const ENV_ACCESS_KEY_ID: &str = "FOUNDATIONX_OBJECTX_MINIO_ACCESS_KEY_ID";
/// access key secret 环境变量名。
pub const ENV_ACCESS_KEY_SECRET: &str = "FOUNDATIONX_OBJECTX_MINIO_ACCESS_KEY_SECRET";
/// session token 环境变量名。
pub const ENV_SESSION_TOKEN: &str = "FOUNDATIONX_OBJECTX_MINIO_SESSION_TOKEN";
/// 是否强制 path-style 环境变量名。
pub const ENV_FORCE_PATH_STYLE: &str = "FOUNDATIONX_OBJECTX_MINIO_FORCE_PATH_STYLE";
/// 是否允许明文 HTTP 上使用 `UNSIGNED-PAYLOAD` 环境变量名。
pub const ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP: &str =
    "FOUNDATIONX_OBJECTX_MINIO_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP";
/// 请求超时（毫秒）环境变量名。
pub const ENV_REQUEST_TIMEOUT_MS: &str = "FOUNDATIONX_OBJECTX_MINIO_REQUEST_TIMEOUT_MS";
/// 连接超时（毫秒）环境变量名。
pub const ENV_CONNECT_TIMEOUT_MS: &str = "FOUNDATIONX_OBJECTX_MINIO_CONNECT_TIMEOUT_MS";
/// 最大重试次数环境变量名。
pub const ENV_MAX_RETRIES: &str = "FOUNDATIONX_OBJECTX_MINIO_MAX_RETRIES";
/// 最大并发在途请求数环境变量名。
pub const ENV_MAX_IN_FLIGHT: &str = "FOUNDATIONX_OBJECTX_MINIO_MAX_IN_FLIGHT";
/// `User-Agent` 环境变量名。
pub const ENV_USER_AGENT: &str = "FOUNDATIONX_OBJECTX_MINIO_USER_AGENT";
/// 自定义 TLS CA 根证书文件路径环境变量名（PEM 格式）。
pub const ENV_TLS_CA_FILE: &str = "FOUNDATIONX_OBJECTX_MINIO_TLS_CA_FILE";

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn env_parsed<T>(name: &str) -> S3Result<Option<T>>
where
    T: std::str::FromStr,
{
    let Some(value) = env_non_empty(name) else {
        return Ok(None);
    };
    value
        .parse::<T>()
        .map(Some)
        .map_err(|_| S3Error::Config(format!("环境变量 {name} 取值非法")))
}

fn env_bool(name: &str) -> S3Result<Option<bool>> {
    let Some(value) = env_non_empty(name) else {
        return Ok(None);
    };
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(Some(true)),
        "0" | "false" | "no" | "off" => Ok(Some(false)),
        _ => Err(S3Error::Config(format!("环境变量 {name} 取值非法"))),
    }
}

#[derive(serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MinioTomlConfig {
    endpoint: Option<String>,
    region: String,
    bucket: String,
    access_key_id: String,
    force_path_style: bool,
    allow_unsigned_payload_over_http: bool,
    request_timeout_ms: u64,
    connect_timeout_ms: u64,
    max_retries: u32,
    max_in_flight: usize,
    user_agent: String,
    tls_ca_file: Option<String>,
}

impl Default for MinioTomlConfig {
    fn default() -> Self {
        let base = S3Config::default();
        Self {
            endpoint: Some(DEFAULT_ENDPOINT.to_owned()),
            region: DEFAULT_REGION.to_owned(),
            bucket: base.bucket,
            access_key_id: base.access_key_id,
            force_path_style: true,
            allow_unsigned_payload_over_http: base.allow_unsigned_payload_over_http,
            request_timeout_ms: base.request_timeout_ms,
            connect_timeout_ms: base.connect_timeout_ms,
            max_retries: base.max_retries,
            max_in_flight: base.max_in_flight,
            user_agent: concat!("objectx-minio/", env!("CARGO_PKG_VERSION")).to_owned(),
            tls_ca_file: None,
        }
    }
}

/// `MinIO` 后端配置：字段语义与 [`S3Config`] 一致，默认值面向 `MinIO`。
///
/// 构造途径：[`MinioConfig::builder`]（链式）、[`MinioConfig::from_env`]
/// （`FOUNDATIONX_OBJECTX_MINIO_*`）、[`MinioConfig::from_toml`]（不含 secret）。
/// 最终校验与上界收敛由底层 [`S3Config::validate`] 统一执行。
#[derive(Debug, Clone)]
pub struct MinioConfig {
    inner: S3Config,
}

impl MinioConfig {
    /// 链式构造器；默认 `endpoint = http://localhost:9000`、`region = us-east-1`、
    /// `force_path_style = true`。
    #[must_use]
    pub fn builder() -> MinioConfigBuilder {
        MinioConfigBuilder {
            endpoint: Some(DEFAULT_ENDPOINT.to_owned()),
            region: DEFAULT_REGION.to_owned(),
            bucket: None,
            access_key_id: None,
            access_key_secret: None,
            session_token: None,
            force_path_style: true,
            allow_unsigned_payload_over_http: None,
            request_timeout: None,
            connect_timeout: None,
            max_retries: None,
            max_in_flight: None,
            user_agent: None,
            tls_ca_file: None,
        }
    }

    /// 从 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量加载；未设置的字段沿用 builder 默认。
    ///
    /// # Errors
    ///
    /// 必填凭据缺失、布尔或数值型环境变量非法时返回 [`S3Error::Config`]。
    pub fn from_env() -> S3Result<Self> {
        let mut builder = Self::builder();
        if let Some(endpoint) = env_non_empty(ENV_ENDPOINT) {
            builder = builder.endpoint(endpoint);
        }
        if let Some(region) = env_non_empty(ENV_REGION) {
            builder = builder.region(region);
        }
        if let Some(bucket) = env_non_empty(ENV_BUCKET) {
            builder = builder.bucket(bucket);
        }
        if let Some(id) = env_non_empty(ENV_ACCESS_KEY_ID) {
            builder = builder.access_key_id(id);
        }
        if let Some(secret) = env_non_empty(ENV_ACCESS_KEY_SECRET) {
            builder = builder.access_key_secret(secret);
        }
        if let Some(token) = env_non_empty(ENV_SESSION_TOKEN) {
            builder = builder.session_token(token);
        }
        if let Some(flag) = env_bool(ENV_FORCE_PATH_STYLE)? {
            builder = builder.force_path_style(flag);
        }
        if let Some(allow) = env_bool(ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP)? {
            builder = builder.allow_unsigned_payload_over_http(allow);
        }
        if let Some(ms) = env_parsed::<u64>(ENV_REQUEST_TIMEOUT_MS)? {
            builder = builder.request_timeout(Duration::from_millis(ms));
        }
        if let Some(ms) = env_parsed::<u64>(ENV_CONNECT_TIMEOUT_MS)? {
            builder = builder.connect_timeout(Some(Duration::from_millis(ms)));
        }
        if let Some(n) = env_parsed::<u32>(ENV_MAX_RETRIES)? {
            builder = builder.max_retries(n);
        }
        if let Some(n) = env_parsed::<usize>(ENV_MAX_IN_FLIGHT)? {
            builder = builder.max_in_flight(n);
        }
        if let Some(agent) = env_non_empty(ENV_USER_AGENT) {
            builder = builder.user_agent(agent);
        }
        if let Some(ca_file) = env_non_empty(ENV_TLS_CA_FILE) {
            builder = builder.tls_ca_file(ca_file);
        }
        builder.build()
    }

    /// 从 TOML 文本解析并校验非凭据字段（语义同 [`S3Config::from_toml`]，缺省沿用 `MinIO` 默认）。
    ///
    /// TOML 中不允许出现 `access_key_secret` 或 `session_token`（将被拒绝）；
    /// 凭据需后续经 [`MinioConfigBuilder`] 或环境变量补齐再调用 [`MinioConfig::validate`]。
    ///
    /// # Errors
    ///
    /// TOML 语法非法、包含未知/凭据字段或配置校验失败时返回 [`S3Error::Config`]。
    pub fn from_toml(text: &str) -> S3Result<Self> {
        let parsed: MinioTomlConfig = toml::from_str(text)
            .map_err(|error| S3Error::Config(format!("TOML 解析失败: {}", error.message())))?;
        let inner = S3Config {
            endpoint: parsed.endpoint,
            region: parsed.region,
            bucket: parsed.bucket,
            access_key_id: parsed.access_key_id,
            access_key_secret: String::new(),
            session_token: None,
            force_path_style: parsed.force_path_style,
            allow_unsigned_payload_over_http: parsed.allow_unsigned_payload_over_http,
            request_timeout_ms: parsed.request_timeout_ms,
            connect_timeout_ms: parsed.connect_timeout_ms,
            max_retries: parsed.max_retries,
            max_in_flight: parsed.max_in_flight,
            user_agent: parsed.user_agent,
            tls_ca_file: parsed.tls_ca_file,
        };
        inner.validate_shape()?;
        Ok(Self { inner })
    }

    /// 底层 [`S3Config`] 的只读视图。
    #[must_use]
    pub fn s3_config(&self) -> &S3Config {
        &self.inner
    }

    /// 消耗自身得到底层 [`S3Config`]。
    #[must_use]
    pub fn into_s3_config(self) -> S3Config {
        self.inner
    }

    /// 校验底层 [`S3Config`]；与 [`S3Config::validate`] 语义一致。
    ///
    /// # Errors
    ///
    /// 字段非法时返回 [`S3Error::Config`]。
    pub fn validate(&self) -> S3Result<()> {
        self.inner.validate()
    }
}

impl<'de> serde::Deserialize<'de> for MinioConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(Self {
            inner: <S3Config as serde::Deserialize>::deserialize(deserializer)?,
        })
    }
}

/// `MinIO` 配置链式构造器。
#[derive(Debug, Clone)]
pub struct MinioConfigBuilder {
    endpoint: Option<String>,
    region: String,
    bucket: Option<String>,
    access_key_id: Option<String>,
    access_key_secret: Option<String>,
    session_token: Option<String>,
    force_path_style: bool,
    allow_unsigned_payload_over_http: Option<bool>,
    request_timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    max_retries: Option<u32>,
    max_in_flight: Option<usize>,
    user_agent: Option<String>,
    tls_ca_file: Option<String>,
}

impl MinioConfigBuilder {
    /// endpoint；`None` 时使用 [`DEFAULT_ENDPOINT`]。
    #[must_use]
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// region；默认 [`DEFAULT_REGION`]。
    #[must_use]
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = region.into();
        self
    }

    /// 目标 bucket。
    #[must_use]
    pub fn bucket(mut self, bucket: impl Into<String>) -> Self {
        self.bucket = Some(bucket.into());
        self
    }

    /// access key id。
    #[must_use]
    pub fn access_key_id(mut self, access_key_id: impl Into<String>) -> Self {
        self.access_key_id = Some(access_key_id.into());
        self
    }

    /// access key secret。
    #[must_use]
    pub fn access_key_secret(mut self, access_key_secret: impl Into<String>) -> Self {
        self.access_key_secret = Some(access_key_secret.into());
        self
    }

    /// STS session token。
    #[must_use]
    pub fn session_token(mut self, session_token: impl Into<String>) -> Self {
        self.session_token = Some(session_token.into());
        self
    }

    /// 是否强制 path-style；默认 `true`。
    #[must_use]
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "对外公开的 Builder 配置方法，保持现有 bool 开关 API 兼容"
    )]
    pub fn force_path_style(mut self, force_path_style: bool) -> Self {
        self.force_path_style = force_path_style;
        self
    }

    /// 是否允许明文 HTTP endpoint 上使用 `UNSIGNED-PAYLOAD`。
    #[must_use]
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "对外公开的 Builder 配置方法，保持现有 bool 开关 API 兼容"
    )]
    pub fn allow_unsigned_payload_over_http(mut self, allow: bool) -> Self {
        self.allow_unsigned_payload_over_http = Some(allow);
        self
    }

    /// 单次请求超时。
    #[must_use]
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// 连接超时；`None` 表示沿用 [`S3Config`] 默认。
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// 最大重试次数。
    #[must_use]
    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    /// 最大并发在途请求数。
    #[must_use]
    pub fn max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = Some(max_in_flight);
        self
    }

    /// `User-Agent`；默认 `objectx-minio/<version>`。
    #[must_use]
    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = Some(user_agent.into());
        self
    }

    /// 设置自定义 TLS CA 根证书文件路径（PEM 格式）。
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<String>) -> Self {
        self.tls_ca_file = Some(path.into());
        self
    }

    /// 构建 [`MinioConfig`]；字段校验与上界收敛委托 [`S3Config::validate`]。
    ///
    /// # Errors
    ///
    /// 任何字段非法时返回 [`S3Error::Config`]。
    pub fn build(self) -> S3Result<MinioConfig> {
        let mut builder = S3ConfigBuilder::new()
            .region(self.region)
            .force_path_style(self.force_path_style)
            .user_agent(self.user_agent.unwrap_or_else(|| {
                concat!("objectx-minio/", env!("CARGO_PKG_VERSION")).to_owned()
            }));
        if let Some(endpoint) = self.endpoint {
            builder = builder.endpoint(endpoint);
        }
        if let Some(bucket) = self.bucket {
            builder = builder.bucket(bucket);
        }
        if let Some(id) = self.access_key_id {
            builder = builder.access_key_id(id);
        }
        if let Some(secret) = self.access_key_secret {
            builder = builder.access_key_secret(secret);
        }
        if let Some(token) = self.session_token {
            builder = builder.session_token(token);
        }
        if let Some(allow) = self.allow_unsigned_payload_over_http {
            builder = builder.allow_unsigned_payload_over_http(allow);
        }
        if let Some(timeout) = self.request_timeout {
            builder = builder.request_timeout(timeout);
        }
        if let Some(timeout) = self.connect_timeout {
            builder = builder.connect_timeout(Some(timeout));
        }
        if let Some(max_retries) = self.max_retries {
            builder = builder.max_retries(max_retries);
        }
        if let Some(max_in_flight) = self.max_in_flight {
            builder = builder.max_in_flight(max_in_flight);
        }
        if let Some(ca_file) = self.tls_ca_file {
            builder = builder.tls_ca_file(ca_file);
        }
        let inner = builder.build()?;
        inner.validate()?;
        Ok(MinioConfig { inner })
    }
}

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
    /// 配置非法时返回 [`S3Error::Config`]。
    pub fn new(config: MinioConfig) -> S3Result<Self> {
        Ok(Self {
            inner: S3Client::new(config.into_s3_config())?,
        })
    }

    /// 异步构造入口（不发起网络请求；连通性用 [`MinioClient::ping`] 显式确认）。
    ///
    /// # Errors
    ///
    /// 配置非法时返回 [`S3Error::Config`]。
    pub async fn connect(config: MinioConfig) -> S3Result<Self> {
        std::future::ready(Self::new(config)).await
    }

    /// 从 `FOUNDATIONX_OBJECTX_MINIO_*` 环境变量构造。
    ///
    /// # Errors
    ///
    /// 必填凭据缺失或配置非法时返回 [`S3Error::Config`]。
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

    /// 连通性探测：`HEAD /{bucket}`。语义同 [`S3Client::ping`]。
    ///
    /// # Errors
    ///
    /// 端点不可达或返回非权限类错误状态码时返回 [`S3Error`]。
    pub async fn ping(&self) -> S3Result<()> {
        self.inner.ping().await
    }

    /// 健康检查。语义同 [`S3Client::health_check`]。
    ///
    /// # Errors
    ///
    /// 探活请求失败或底层传输异常时返回 [`S3Error`]。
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
    /// 鉴权失败、非 404 错误状态码或传输异常时返回 [`S3Error`]。
    pub async fn bucket_exists(&self) -> S3Result<bool> {
        self.inner.bucket_exists().await
    }

    /// 创建目标存储桶（`PUT /{bucket}`）。语义同 [`S3Client::create_bucket`]。
    ///
    /// 桶已存在时原样返回服务端 `409` [`S3Error::Backend`]；幂等建桶请使用 [`Self::ensure_bucket`]。
    ///
    /// # Errors
    ///
    /// 鉴权失败、存储桶冲突（`409`）、服务端返回非 2xx 或网络/超时异常时返回 [`S3Error`]。
    pub async fn create_bucket(&self) -> S3Result<()> {
        self.inner.create_bucket().await
    }

    /// 幂等确保目标存储桶存在（`PUT /{bucket}`）。语义同 [`S3Client::ensure_bucket`]。
    ///
    /// - `2xx` -> `Ok(true)`（本次新创建）；
    /// - `409 BucketAlreadyOwnedByYou` 或 `409 BucketAlreadyExists` 且 `HEAD /{bucket}` 为 `2xx` -> `Ok(false)`；
    /// - `409 BucketAlreadyExists` 且 `HEAD /{bucket}` 返回 `401` / `403` -> fail-closed 返回原始 `409` [`S3Error::Backend`]。
    ///
    /// # Errors
    ///
    /// 鉴权失败、存储桶被他人占用（`409`）、服务端返回非 2xx 或网络/超时异常时返回 [`S3Error`]。
    pub async fn ensure_bucket(&self) -> S3Result<bool> {
        self.inner.ensure_bucket().await
    }

    /// 上传内存对象。语义同 [`S3Client::put_object`]。
    ///
    /// # Errors
    ///
    /// 网络错误、超时、鉴权失败或服务端返回非 2xx 时返回 [`S3Error`]。
    pub async fn put_object(
        &self,
        key: &ObjectKey,
        body: Bytes,
        options: &UploadOptions,
    ) -> S3Result<ObjectMeta> {
        self.inner.put_object(key, body, options).await
    }

    /// 流式上传。语义同 [`S3Client::put_object_stream`]。
    ///
    /// # Errors
    ///
    /// 协议配置不支持、网络错误、超时或服务端拒绝时返回 [`S3Error`]。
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

    /// 下载对象。语义同 [`S3Client::get_object`]。
    ///
    /// # Errors
    ///
    /// 对象不存在、鉴权失败、超时或网络错误时返回 [`S3Error`]。
    pub async fn get_object(
        &self,
        key: &ObjectKey,
        options: &DownloadOptions,
    ) -> S3Result<(ObjectMeta, ByteStream)> {
        self.inner.get_object(key, options).await
    }

    /// 下载并读完全部字节。语义同 [`S3Client::get_object_bytes`]。
    ///
    /// # Errors
    ///
    /// 对象不存在、鉴权失败、流读取中断或超时时返回 [`S3Error`]。
    pub async fn get_object_bytes(&self, key: &ObjectKey) -> S3Result<Bytes> {
        self.inner.get_object_bytes(key).await
    }

    /// 删除对象。语义同 [`S3Client::delete_object`]。
    ///
    /// # Errors
    ///
    /// 鉴权失败、超时或网络/服务端异常时返回 [`S3Error`]。
    pub async fn delete_object(&self, key: &ObjectKey) -> S3Result<()> {
        self.inner.delete_object(key).await
    }

    /// 对象元数据。语义同 [`S3Client::head_object`]。
    ///
    /// # Errors
    ///
    /// 对象不存在、鉴权失败、超时或网络异常时返回 [`S3Error`]。
    pub async fn head_object(&self, key: &ObjectKey) -> S3Result<ObjectMeta> {
        self.inner.head_object(key).await
    }

    /// 分页列举。语义同 [`S3Client::list_objects_v2`]。
    ///
    /// # Errors
    ///
    /// 鉴权失败、XML 响应解析失败、超时或网络异常时返回 [`S3Error`]。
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
    /// 单批键数量超限、XML 响应解析失败或网络/服务端异常时返回 [`S3Error`]。
    pub async fn delete_objects(&self, keys: &[ObjectKey]) -> S3Result<DeleteObjectsResult> {
        self.inner.delete_objects(keys).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}

#[cfg(test)]
mod public_api_surface {
    use super::*;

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
