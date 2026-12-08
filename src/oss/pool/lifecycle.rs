//! `OssPool` 的构造、建连、只读观测与关闭。
//!
//! 自 `src/pool.rs` 下沉而来：`new` / `connect` / `new_with_retry` / `connect_with_retry` /
//! `connect_with_provider` / `from_env` / `config` / `retry_config` / `provider_name` /
//! `stats` / `close`。`OssPool` / `PoolInner` 的定义仍在门面 `src/pool.rs`；本模块是它的
//! 子模块，故可直接读写二者的私有字段。方法全部为 `pub`，**无需任何可见性调整**。

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use reqwest::Client;
use tokio::sync::Semaphore;

use crate::oss::client::virtual_host_base;
use crate::oss::config::OssConfig;
use crate::oss::credential::{CredentialProvider, StaticCredentialProvider};
use crate::oss::error::{OssError, OssResult};
use crate::oss::retry::{default_retry_config, RetryConfig};

use super::{OssPool, OssPoolStats, PoolInner};

impl OssPool {
    /// 同步构造：只做配置校验与连接池预热，不发起网络请求。
    ///
    /// # Errors
    ///
    /// 当配置校验失败或底层 HTTP 客户端构建失败时返回 [`OssError`]。
    pub fn new(config: OssConfig) -> OssResult<Self> {
        Self::new_with_retry(config, default_retry_config(), None)
    }

    /// 按配置建立连接池（异步入口，语义同 [`OssPool::new`]）。
    ///
    /// # Errors
    ///
    /// 当配置校验失败或底层 HTTP 客户端构建失败时返回 [`OssError`]。
    pub async fn connect(config: OssConfig) -> OssResult<Self> {
        std::future::ready(Self::new(config)).await
    }

    /// 同步构造并使用自定义重试配置。
    ///
    /// # Errors
    ///
    /// 当配置或重试参数非法、endpoint 非法或底层 HTTP 客户端构建失败时返回 [`OssError`]。
    pub fn new_with_retry(
        config: OssConfig,
        retry: RetryConfig,
        credential_provider: Option<Arc<dyn CredentialProvider>>,
    ) -> OssResult<Self> {
        config.validate()?;
        retry.validate()?;
        let provider = match credential_provider {
            Some(provider) => provider,
            None => Arc::new(StaticCredentialProvider::new(
                config.access_key_id.clone(),
                config.access_key_secret(),
                config.security_token().map(str::to_owned),
            )),
        };
        let base = virtual_host_base(&config.endpoint, &config.bucket)?;
        let max_in_flight = config.max_in_flight;
        let http = Client::builder()
            // 签名与批准目标绑定；连接池与直接客户端使用相同边界。
            .redirect(reqwest::redirect::Policy::none())
            .timeout(config.request_timeout)
            .pool_max_idle_per_host(max_in_flight)
            .user_agent(concat!("objectx-oss/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| OssError::Connection(format!("oss http client 构建失败: {error}")))?;
        Ok(Self {
            inner: Arc::new(PoolInner {
                http,
                config,
                base,
                closed: AtomicBool::new(false),
                permits: Arc::new(Semaphore::new(max_in_flight)),
                retry,
                credential_provider: provider,
                puts_ok: AtomicU64::new(0),
                puts_err: AtomicU64::new(0),
                gets_ok: AtomicU64::new(0),
                gets_err: AtomicU64::new(0),
                deletes_ok: AtomicU64::new(0),
                deletes_err: AtomicU64::new(0),
                timeouts: AtomicU64::new(0),
                cancelled: AtomicU64::new(0),
                orphan_audits: std::sync::Mutex::new(std::collections::VecDeque::new()),
                orphan_audit_overflow: AtomicU64::new(0),
            }),
        })
    }

    /// 异步构造并使用自定义重试配置与凭据提供者。
    ///
    /// # Errors
    ///
    /// 当配置或重试参数非法或底层 HTTP 客户端构建失败时返回 [`OssError`]。
    pub async fn connect_with_retry(config: OssConfig, retry: RetryConfig) -> OssResult<Self> {
        std::future::ready(Self::new_with_retry(config, retry, None)).await
    }

    /// 异步构造并注入自定义凭据提供者（用于 STS / 自建凭据服务）。
    ///
    /// # Errors
    ///
    /// 当配置或重试参数非法或底层 HTTP 客户端构建失败时返回 [`OssError`]。
    pub async fn connect_with_provider(
        config: OssConfig,
        retry: RetryConfig,
        credential_provider: Arc<dyn CredentialProvider>,
    ) -> OssResult<Self> {
        std::future::ready(Self::new_with_retry(
            config,
            retry,
            Some(credential_provider),
        ))
        .await
    }

    /// 从 `FOUNDATIONX_OBJECTX_OSS_*` 环境变量构造。
    ///
    /// # Errors
    ///
    /// 当必需环境变量缺失、取值非法或底层 HTTP 客户端构建失败时返回 [`OssError`]。
    pub fn from_env() -> OssResult<Self> {
        Self::new(OssConfig::from_env()?)
    }

    /// 配置只读视图。
    #[must_use]
    pub fn config(&self) -> &OssConfig {
        &self.inner.config
    }

    /// 当前重试配置。
    #[must_use]
    pub fn retry_config(&self) -> RetryConfig {
        self.inner.retry
    }

    /// 凭据提供者名称（不含凭据）。
    #[must_use]
    pub fn provider_name(&self) -> &'static str {
        self.inner.credential_provider.provider_name()
    }

    /// 统计快照。
    #[must_use]
    pub fn stats(&self) -> OssPoolStats {
        let inner = &self.inner;
        OssPoolStats {
            closed: inner.closed.load(Ordering::SeqCst),
            in_flight: inner
                .config
                .max_in_flight
                .saturating_sub(inner.permits.available_permits()),
            max_in_flight: inner.config.max_in_flight,
            puts_ok: inner.puts_ok.load(Ordering::Relaxed),
            puts_err: inner.puts_err.load(Ordering::Relaxed),
            gets_ok: inner.gets_ok.load(Ordering::Relaxed),
            gets_err: inner.gets_err.load(Ordering::Relaxed),
            deletes_ok: inner.deletes_ok.load(Ordering::Relaxed),
            deletes_err: inner.deletes_err.load(Ordering::Relaxed),
            timeouts: inner.timeouts.load(Ordering::Relaxed),
            cancelled: inner.cancelled.load(Ordering::Relaxed),
        }
    }

    /// 流式 multipart 补偿失败后登记的孤儿分片审计快照（有界）。
    ///
    /// `UploadId` 属运维敏感标识：只应交给受控补偿流程（如 bucket lifecycle
    /// `AbortIncompleteMultipartUpload` 或显式 abort），禁止写入公共日志。
    #[must_use]
    pub fn multipart_orphan_audits(&self) -> Vec<crate::oss::MultipartOrphanAudit> {
        let audits = match self.inner.orphan_audits.lock() {
            Ok(audits) => audits,
            Err(poisoned) => poisoned.into_inner(),
        };
        audits.iter().cloned().collect()
    }

    /// orphan 审计因容量上限被丢弃的累计次数。
    #[must_use]
    pub fn orphan_audit_overflow_count(&self) -> u64 {
        self.inner.orphan_audit_overflow.load(Ordering::Relaxed)
    }

    /// 关闭连接池（幂等）；关闭后所有数据面操作立即失败。
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        self.inner.permits.close();
    }
}
