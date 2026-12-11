//! `MinioConfigBuilder` 链式配置构造器。

// [INPUT]: 依赖 MinioConfig 的默认值和 S3ConfigBuilder。
// [OUTPUT]: 导出 MinioConfigBuilder 与 MinioConfig::builder。
// [POS]: 收集 MinIO 配置参数，并委托 S3 构造与校验。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::Duration;

use crate::s3::{S3ConfigBuilder, S3Result};

use super::{MinioConfig, DEFAULT_ENDPOINT, DEFAULT_REGION};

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
}

impl MinioConfigBuilder {
    /// 单次请求超时。
    #[must_use]
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// 连接超时；`None` 表示沿用 [`S3Config`](crate::s3::S3Config) 默认。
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
}

impl MinioConfigBuilder {
    /// 构建 [`MinioConfig`]；字段校验与上界收敛委托 [`S3Config::validate`](crate::s3::S3Config::validate)。
    ///
    /// # Errors
    ///
    /// 任何字段非法时返回 [`S3Error::Config`](crate::s3::S3Error::Config)。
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
