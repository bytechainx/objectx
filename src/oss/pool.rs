//! [`OssPool`]：带并发许可、统计与**可刷新凭据**的 OSS 连接池。
//!
//! 与 [`crate::oss::OssClient`] 的差别：
//! - 每次请求都向 [`CredentialProvider`] 取一次凭据，支持 STS/自建凭据服务轮换；
//! - 内置计数（成功/失败/超时/取消），可经 [`OssPool::stats`] 直接对接指标；
//! - 提供流式上传/下载（[`OssPool::put_stream`] / [`OssPool::get_stream`]）。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use reqwest::{Client, Url};
use tokio::sync::Semaphore;
use tokio::time;

use crate::oss::client::MultipartOrphanAudit;
use crate::oss::config::OssConfig;
use crate::oss::credential::{CredentialProvider, OssCredentials};
use crate::oss::error::{OssError, OssResult};
use crate::oss::retry::RetryConfig;

/// 连接池统计快照。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OssPoolStats {
    /// 池是否已关闭。
    pub closed: bool,
    /// 当前借出的并发许可数。
    pub in_flight: usize,
    /// 并发许可上限。
    pub max_in_flight: usize,
    /// 成功上传次数。
    pub puts_ok: u64,
    /// 失败上传次数。
    pub puts_err: u64,
    /// 成功下载次数。
    pub gets_ok: u64,
    /// 失败下载次数。
    pub gets_err: u64,
    /// 成功删除次数。
    pub deletes_ok: u64,
    /// 失败删除次数。
    pub deletes_err: u64,
    /// 获取并发许可超时次数。
    pub timeouts: u64,
    /// 因池关闭被拒绝的次数。
    pub cancelled: u64,
}

pub use crate::oss::types::OssHealth;

struct PoolInner {
    http: Client,
    config: OssConfig,
    base: Url,
    closed: AtomicBool,
    permits: Arc<Semaphore>,
    retry: RetryConfig,
    credential_provider: Arc<dyn CredentialProvider>,
    puts_ok: AtomicU64,
    puts_err: AtomicU64,
    gets_ok: AtomicU64,
    gets_err: AtomicU64,
    deletes_ok: AtomicU64,
    deletes_err: AtomicU64,
    timeouts: AtomicU64,
    cancelled: AtomicU64,
    /// 流式 multipart 补偿失败后登记的孤儿分片审计（有界，超限计 overflow）。
    orphan_audits: Mutex<VecDeque<MultipartOrphanAudit>>,
    orphan_audit_overflow: AtomicU64,
}

/// 可克隆的 OSS 连接池。
///
/// ```
/// use objectx::oss::{OssConfig, OssPool};
///
/// # async fn demo() -> Result<(), objectx::oss::OssError> {
/// let config = OssConfig::builder()
///     .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
///     .bucket("demo-bucket")
///     .access_key_id("LTAI5tExample")
///     .access_key_secret("secret")
///     .build()?;
/// let pool = OssPool::connect(config).await?;
/// assert_eq!(pool.stats().max_in_flight, 64);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct OssPool {
    inner: Arc<PoolInner>,
}

impl std::fmt::Debug for OssPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OssPool")
            .field("config", &self.inner.config)
            .field(
                "credential_provider",
                &self.inner.credential_provider.provider_name(),
            )
            .field("stats", &self.stats())
            .finish()
    }
}

impl OssPool {
    // ── 内部 ─────────────────────────────────────────────────────────────

    fn ensure_open(&self) -> OssResult<()> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(OssError::Unsupported("oss pool 已关闭".into()));
        }
        Ok(())
    }

    async fn acquire(&self) -> OssResult<tokio::sync::OwnedSemaphorePermit> {
        if self.inner.closed.load(Ordering::SeqCst) {
            self.inner.cancelled.fetch_add(1, Ordering::Relaxed);
            return Err(OssError::Unsupported("oss pool 已关闭".into()));
        }
        match time::timeout(
            self.inner.config.acquire_timeout,
            Arc::clone(&self.inner.permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => {
                if self.inner.closed.load(Ordering::SeqCst) {
                    self.inner.cancelled.fetch_add(1, Ordering::Relaxed);
                    drop(permit);
                    return Err(OssError::Unsupported("oss pool 已关闭".into()));
                }
                Ok(permit)
            }
            Ok(Err(_)) => Err(OssError::Unsupported("oss pool 信号量已关闭".into())),
            Err(_) => {
                self.inner.timeouts.fetch_add(1, Ordering::Relaxed);
                Err(OssError::Timeout(format!(
                    "oss 获取 in-flight 许可超时（max={}）",
                    self.inner.config.max_in_flight
                )))
            }
        }
    }

    async fn credentials(&self) -> OssResult<OssCredentials> {
        self.ensure_open()?;
        self.inner.credential_provider.get_credentials().await
    }

    fn validate_size(&self, size: usize) -> OssResult<()> {
        if size > self.inner.config.max_object_bytes {
            return Err(OssError::Config(format!(
                "oss 对象大小 {size} 超过上限 {}",
                self.inner.config.max_object_bytes
            )));
        }
        if size > self.inner.config.max_buffer_bytes {
            return Err(OssError::Config(format!(
                "oss 缓冲大小 {size} 超过上限 {}，请改用 put_stream",
                self.inner.config.max_buffer_bytes
            )));
        }
        Ok(())
    }

    fn record<T, E>(ok: &AtomicU64, err: &AtomicU64, result: &Result<T, E>) {
        if result.is_ok() {
            ok.fetch_add(1, Ordering::Relaxed);
        } else {
            err.fetch_add(1, Ordering::Relaxed);
        }
    }
}

mod health;
mod lifecycle;
mod multipart;
mod objects;
mod ops;
mod stream;

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn http_pool_does_not_follow_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("本机监听");
        let address = listener.local_addr().expect("本机地址");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("接受连接");
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                assert!(request.len() < 4096, "请求头必须有界");
                request.push(stream.read_u8().await.expect("读取请求"));
            }
            stream.write_all(b"HTTP/1.1 302 Found\r\nLocation: /other-key\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.expect("返回重定向");
        });
        let pool = test_pool();
        let response = pool
            .inner
            .http
            .get(format!("http://{address}/original-key"))
            .send()
            .await
            .expect("收到原始响应");
        assert_eq!(response.status(), reqwest::StatusCode::FOUND);
        assert_eq!(response.url().path(), "/original-key");
        server.await.expect("服务完成");
    }

    // 仅测试用到的项写在测试模块内（避免非测试构建 unused import）。
    use std::time::Duration;

    use bytes::Bytes;

    use crate::oss::client::{normalize_key, object_url, virtual_host_base};
    use crate::oss::retry::default_retry_config;
    use crate::oss::types::UploadOptions;

    fn test_config() -> OssConfig {
        OssConfig::builder()
            .endpoint("https://oss.example.com")
            .bucket("test-bucket")
            .access_key_id("test-id")
            .access_key_secret("test-secret")
            .build()
            .expect("config")
    }

    fn test_pool() -> OssPool {
        OssPool::new(test_config()).expect("pool")
    }

    #[test]
    fn virtual_host_and_object_url_are_shared() {
        assert_eq!(
            virtual_host_base("https://oss.example.com", "b")
                .expect("base")
                .host_str(),
            Some("b.oss.example.com")
        );
        let base = virtual_host_base("https://oss.example.com", "b").expect("base");
        let url = object_url(&base, "path/to/object.txt").expect("object url");
        assert_eq!(url.path(), "/path/to/object.txt");
    }

    #[test]
    fn stats_defaults_and_provider_name() {
        let stats = test_pool().stats();
        assert!(!stats.closed);
        assert_eq!(stats.max_in_flight, 64);
        assert_eq!(stats.in_flight, 0);
        assert_eq!(stats.puts_ok, 0);
        assert_eq!(stats.puts_ok, stats.puts_err);
        assert_eq!(test_pool().provider_name(), "static");
        assert!(format!("{:?}", test_pool()).contains("static"));
    }

    #[tokio::test]
    async fn close_rejects_and_is_idempotent() {
        let pool = test_pool();
        pool.close();
        pool.close();
        assert!(pool.stats().closed);
        let error = pool
            .put_object("k", Bytes::from_static(b"v"))
            .await
            .expect_err("closed pool");
        assert!(matches!(error, OssError::Unsupported(_)));
        assert!(pool.get_object("k").await.is_err());
        assert!(pool.delete_object("k").await.is_err());
        assert!(pool.head("k").await.is_err());
        assert_eq!(
            pool.stats().cancelled,
            4,
            "acquire 在池关闭时计入 cancelled"
        );
        assert_eq!(pool.stats().puts_err, 1);
    }

    #[test]
    fn invalid_keys_and_sizes_fail_closed() {
        let pool = test_pool();
        assert!(normalize_key("").is_err());
        assert!(normalize_key("../escape").is_err());
        assert!(pool
            .validate_size(pool.config().max_object_bytes + 1)
            .is_err());
        assert!(pool
            .validate_size(pool.config().max_buffer_bytes + 1)
            .is_err());
        assert!(pool.validate_size(1).is_ok());
    }

    #[tokio::test]
    async fn put_stream_rejects_unsupported_metadata_and_part_size() {
        let pool = test_pool();
        let options = UploadOptions {
            metadata: Some(vec![("k".into(), "v".into())]),
            ..UploadOptions::default()
        };
        let error = pool
            .put_stream(
                "k",
                crate::oss::types::byte_stream_from_bytes(Bytes::from_static(b"x")),
                options,
            )
            .await
            .expect_err("metadata 必须 fail-closed");
        assert!(matches!(error, OssError::Unsupported(_)));

        let options = UploadOptions {
            part_size: 1,
            ..UploadOptions::default()
        };
        let error = pool
            .put_stream(
                "k",
                crate::oss::types::byte_stream_from_bytes(Bytes::from_static(b"x")),
                options,
            )
            .await
            .expect_err("非法分片大小必须被拒绝");
        assert!(matches!(error, OssError::Config(_)));
    }

    #[tokio::test]
    async fn custom_credential_provider_is_used() {
        struct CountingProvider {
            calls: Arc<AtomicU64>,
        }

        impl CredentialProvider for CountingProvider {
            fn get_credentials(
                &self,
            ) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = OssResult<OssCredentials>> + Send + '_>,
            > {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    Ok(OssCredentials {
                        access_key_id: "custom-id".into(),
                        access_key_secret: "custom-secret".into(),
                        security_token: Some("sts".into()),
                    })
                })
            }

            fn provider_name(&self) -> &'static str {
                "counting"
            }
        }

        let calls = Arc::new(AtomicU64::new(0));
        let pool = OssPool::new_with_retry(
            test_config(),
            default_retry_config(),
            Some(Arc::new(CountingProvider {
                calls: Arc::clone(&calls),
            })),
        )
        .expect("pool");
        assert_eq!(pool.provider_name(), "counting");
        let credentials = pool.credentials().await.expect("credentials");
        assert_eq!(credentials.access_key_id, "custom-id");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn acquire_is_bounded_by_concurrency_and_timeout() {
        let config = OssConfig::builder()
            .endpoint("https://oss.example.com")
            .bucket("test-bucket")
            .access_key_id("id")
            .access_key_secret("secret")
            .max_in_flight(1)
            .acquire_timeout(Duration::from_millis(200))
            .build()
            .expect("config");
        let pool = OssPool::new(config).expect("pool");
        let permit = pool.acquire().await.expect("first permit");
        let error = pool
            .acquire()
            .await
            .expect_err("second permit must time out");
        assert!(matches!(error, OssError::Timeout(_)));
        assert_eq!(pool.stats().timeouts, 1);
        assert_eq!(pool.stats().in_flight, 1);
        drop(permit);
        let _permit = pool.acquire().await.expect("permit released");
        assert_eq!(pool.stats().in_flight, 1);
    }

    #[tokio::test]
    async fn health_check_reports_unreachable_endpoint() {
        let config = OssConfig::builder()
            .endpoint("http://localhost:1")
            .bucket("test-bucket")
            .access_key_id("id")
            .access_key_secret("secret")
            .request_timeout(Duration::from_millis(300))
            .operation_deadline(Duration::from_millis(500))
            .build()
            .expect("config");
        let pool = OssPool::new(config).expect("pool");
        let health = pool
            .health(Duration::from_millis(500))
            .await
            .expect("结构化结果");
        assert!(!health.ready);
        assert!(!health.bucket_accessible);
        assert_ne!(health.detail, "");
        assert!(pool.ping().await.is_err(), "不可达 endpoint 必须返回 Err");
    }
}
