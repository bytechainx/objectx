//! `MinIO` 配置类型、默认值与 TOML 装载。

// [INPUT]: 依赖 S3Config 提供配置校验与反序列化。
// [OUTPUT]: 导出 MinioConfig、DEFAULT_ENDPOINT、DEFAULT_REGION。
// [POS]: MinIO 配置的类型与校验边界，供 Builder 和客户端使用。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::s3::{S3Config, S3Error, S3Result};

/// `MinIO` 默认 endpoint（本机开发实例）。
pub const DEFAULT_ENDPOINT: &str = "http://localhost:9000";
/// `MinIO` 默认 region；`SigV4` 签名串中 region 段，对 `MinIO` 一般任意合法值均可。
pub const DEFAULT_REGION: &str = "us-east-1";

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
    pub(super) inner: S3Config,
}

impl MinioConfig {
    /// 从 TOML 文本解析并校验非凭据字段（语义同 [`S3Config::from_toml`]，缺省沿用 `MinIO` 默认）。
    ///
    /// TOML 中不允许出现 `access_key_secret` 或 `session_token`（将被拒绝）；
    /// 凭据需后续经 [`MinioConfigBuilder`](super::MinioConfigBuilder) 或环境变量补齐再调用 [`MinioConfig::validate`]。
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
