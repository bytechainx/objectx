//! `MinIO` 环境变量常量与配置装载。

// [INPUT]: 依赖 MinioConfig 的 Builder 和 S3 错误类型。
// [OUTPUT]: 导出 MINIO 环境变量名与 MinioConfig::from_env。
// [POS]: 将进程环境转换为 MinIO 配置。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::Duration;

use crate::s3::{S3Error, S3Result};

use super::MinioConfig;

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

impl MinioConfig {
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
}
