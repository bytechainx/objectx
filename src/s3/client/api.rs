//! `S3Client` 的数据面实现。
//!
//! 自 `src/client.rs` 下沉而来：`impl S3Client`。类型定义（`S3Client` / `Inner` /
//! `RequestSpec`）与 HTTP 层辅助（错误映射、响应流包装等）仍留在门面 `src/client.rs`；
//! 本模块是它的子模块，故可直接使用那些私有项。

// [INPUT]: 依赖客户端共享请求、签名与响应头处理。
// [OUTPUT]: 实现 S3Client 的连接、存储桶、对象读写与固定版本读回。
// [POS]: S3 单对象数据面，MinIO 通过客户端委托复用。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use reqwest::header::HeaderMap;
use reqwest::{Method, Response, StatusCode};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::debug;

use crate::s3::config::S3Config;
use crate::s3::error::{S3Error, S3Result};
use crate::s3::retry::{self, RetryConfig};
use crate::s3::sign::{self, UNSIGNED_PAYLOAD};
use crate::s3::types::{
    ByteStream, DownloadOptions, ObjectKey, ObjectMeta, UploadOptions, VersionedObjectMeta,
};
use crate::s3::xml::{self, ListObjectsResult};

use super::{
    build_http_client, create_bucket_spec, etag_header_value, guarded_body_stream,
    is_reachable_without_permission, map_http_error, map_transport_error, object_meta_from_headers,
    read_body_prefix, require_response_version, version_id_header_value, with_body_prefix, Inner,
    RequestSpec, S3Client, S3Health, MAX_LIST_KEYS,
};

impl S3Client {
    /// 同步构造客户端：仅做配置校验并构造 `reqwest::Client`，**不发起网络请求**。
    ///
    /// # Errors
    ///
    /// 当配置校验失败或底层 HTTP 客户端构建失败时返回 [`S3Error`]。
    pub fn new(config: S3Config) -> S3Result<Self> {
        config.validate()?;
        let http = build_http_client(&config)?;
        let retry = RetryConfig::new(config.max_retries, retry::DEFAULT_BASE_DELAY_MS);
        let sem = Arc::new(Semaphore::new(config.max_in_flight));
        Ok(Self {
            inner: Arc::new(Inner {
                http,
                config,
                retry,
                sem,
            }),
        })
    }

    /// 按配置构造客户端（异步入口，与同级适配器保持一致的调用形态）。
    ///
    /// **本方法不发起任何网络请求**：配置非法时返回 [`S3Error::Config`]，但不会
    /// 校验远端可达性或凭据有效性。需要确认「桶可达」请显式调用
    /// [`S3Client::ping`]——这是刻意的取舍：`HEAD /{bucket}` 需要
    /// `s3:ListBucket` 权限，把探测塞进 `connect` 会让只具备对象级权限的凭据
    /// 无法建连。
    ///
    /// # Errors
    ///
    /// 当配置校验失败或底层 HTTP 客户端构建失败时返回 [`S3Error`]。
    pub async fn connect(config: S3Config) -> S3Result<Self> {
        std::future::ready(Self::new(config)).await
    }

    /// 从环境变量加载配置并构造客户端（同样不发起网络请求）。
    ///
    /// # Errors
    ///
    /// 当环境变量缺失、非法或客户端构建失败时返回 [`S3Error`]。
    pub async fn connect_from_env() -> S3Result<Self> {
        Self::connect(S3Config::from_env()?).await
    }

    /// 当前配置的副本。
    #[must_use]
    pub fn config(&self) -> S3Config {
        self.inner.config.clone()
    }

    /// 连通性探测：`HEAD /{bucket}`。
    ///
    /// - `2xx` -> `Ok(())`；
    /// - `401` / `403` -> `Ok(())`（端点可达，但当前凭据没有 `s3:ListBucket`
    ///   权限；在只授予对象级权限的部署中这是正常状态）；
    /// - 其它状态码（如 `404` 桶不存在）或传输失败 -> `Err`。
    ///
    /// # Errors
    ///
    /// 当端点不可达、超时或返回非 2xx/401/403 状态码时返回 [`S3Error`]。
    pub async fn ping(&self) -> S3Result<()> {
        let spec = RequestSpec::new(Method::HEAD, &self.inner.config, None);
        let response = self.inner.send(&spec, None).await?;
        let status = response.status();
        if is_reachable_without_permission(status) {
            debug!(
                status = status.as_u16(),
                "s3 ping 返回权限错误，端点视为可达"
            );
            return Ok(());
        }
        if !status.is_success() {
            let body = read_body_prefix(response).await;
            return Err(map_http_error(status, &body));
        }
        Ok(())
    }

    /// 健康检查：返回结构化结果（失败体现在 `healthy = false`，不返回 `Err`）。
    ///
    /// `Result` 仅用于与同级适配器保持 API 形态一致；正常路径恒为 `Ok`。
    ///
    /// # Errors
    ///
    /// 当前实现把探活结果收敛为 `Ok(S3Health)`，保留 `Result` 签名用于兼容扩展。
    pub async fn health_check(&self) -> S3Result<S3Health> {
        let started = Instant::now();
        let healthy = self.ping().await.is_ok();
        Ok(S3Health {
            healthy,
            endpoint: self.inner.config.effective_endpoint(),
            bucket: self.inner.config.bucket.clone(),
            latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        })
    }

    /// 探测存储桶是否存在（`HEAD /{bucket}`）。
    ///
    /// - `2xx` -> `Ok(true)`；
    /// - `404` -> `Ok(false)`；
    /// - `401` / `403` 及其他错误状态码或传输失败 -> `Err`。
    ///
    /// # Errors
    ///
    /// 当鉴权失败、返回非 2xx/404 状态码或底层传输失败时返回 [`S3Error`]。
    pub async fn bucket_exists(&self) -> S3Result<bool> {
        let spec = RequestSpec::new(Method::HEAD, &self.inner.config, None);
        let response = self.inner.send(&spec, None).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(true);
        }
        if status == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        let body = read_body_prefix(response).await;
        Err(map_http_error(status, &body))
    }

    /// 创建配置中的目标存储桶（`PUT /{bucket}`）。
    ///
    /// - 当 `region != "us-east-1"` 时，自动附带标准
    ///   `<CreateBucketConfiguration><LocationConstraint>{region}</LocationConstraint></CreateBucketConfiguration>`
    ///   并计算精确 SHA-256 载荷签名；`us-east-1` 发送空请求体（AWS S3 规范要求，否则报 `InvalidLocationConstraint`）。
    /// - 桶已存在时原样返回服务端 `409` [`S3Error::Backend`]（不吞错误）；幂等建桶请使用 [`Self::ensure_bucket`]。
    /// - 不自动重试非幂等 `4xx`，仅对 [`S3Error::is_retryable`] 瞬时故障按 `RetryConfig` 重试。
    ///
    /// # Errors
    ///
    /// 鉴权失败、存储桶冲突（`409`）、服务端返回非 2xx 或网络/超时异常时返回 [`S3Error`]。
    pub async fn create_bucket(&self) -> S3Result<()> {
        let (spec, body) = create_bucket_spec(&self.inner.config);
        retry::with_retry(&self.inner.retry, "create_bucket", || {
            let spec = &spec;
            let body = body.clone();
            async move { self.inner.send_checked(spec, body).await }
        })
        .await?;
        Ok(())
    }

    /// 幂等确保配置中的目标存储桶存在（`PUT /{bucket}`）。
    ///
    /// - `2xx` -> `Ok(true)`（本次新创建）；
    /// - `409` 且 S3 错误码为 `BucketAlreadyOwnedByYou` -> `Ok(false)`（已归当前账号持有）；
    /// - `409` 且 S3 错误码为 `BucketAlreadyExists` ->
    ///   - 追加 [`Self::bucket_exists`]（`HEAD /{bucket}`）确认归属可见性：返回 `2xx` 视同已存在返回 `Ok(false)`；
    ///   - 若 `HEAD /{bucket}` 返回 `401` / `403`（全局命名空间被他人占用）或 `404`，则 fail-closed 返回原始 `409` [`S3Error::Backend`]；
    /// - `401` / `403` 及其他错误状态码或传输失败 -> `Err`。
    ///
    /// # Errors
    ///
    /// 鉴权失败、存储桶归属不可确认或被他人占用（`409`）、服务端返回非 2xx 或网络/超时异常时返回 [`S3Error`]。
    pub async fn ensure_bucket(&self) -> S3Result<bool> {
        match self.create_bucket().await {
            Ok(()) => Ok(true),
            Err(error) => match &error {
                S3Error::Backend {
                    status: 409,
                    code: Some(code),
                    ..
                } if code == "BucketAlreadyOwnedByYou" => Ok(false),
                S3Error::Backend {
                    status: 409,
                    code: Some(code),
                    ..
                } if code == "BucketAlreadyExists" => match self.bucket_exists().await {
                    Ok(true) => Ok(false),
                    Ok(false)
                    | Err(S3Error::Backend {
                        status: 401 | 403, ..
                    }) => Err(error),
                    Err(check_error) => Err(check_error),
                },
                _ => Err(error),
            },
        }
    }

    /// 上传一段内存数据。
    ///
    /// 返回的对象元数据取自响应头（`ETag`）；`size` 为请求体字节数，
    /// `user_metadata` 同步回填本次归一化后的 `options.metadata`。
    ///
    /// # Errors
    ///
    /// 当附加请求头非法、超时或网络/服务端异常时返回 [`S3Error`]。
    pub async fn put_object(
        &self,
        key: &ObjectKey,
        body: Bytes,
        options: &UploadOptions,
    ) -> S3Result<ObjectMeta> {
        self.put_object_versioned(key, body, options)
            .await
            .map(|result| result.object)
    }

    /// 上传一段内存数据，返回元数据及 `x-amz-version-id` 响应头。
    ///
    /// # Errors
    ///
    /// 适用与 [`Self::put_object`] 相同的错误条件。
    pub async fn put_object_versioned(
        &self,
        key: &ObjectKey,
        body: Bytes,
        options: &UploadOptions,
    ) -> S3Result<VersionedObjectMeta> {
        let size = u64::try_from(body.len()).unwrap_or(u64::MAX);
        let spec = RequestSpec::new(Method::PUT, &self.inner.config, Some(key.as_str()))
            .with_headers(options.additional_headers()?)
            .with_payload_hash(sign::sha256_hex(&body));
        let response = retry::with_retry(&self.inner.retry, "put_object", || {
            let spec = &spec;
            let body = body.clone();
            async move { self.inner.send_checked(spec, Some(body)).await }
        })
        .await?;
        Ok(upload_meta(key, size, options, response.headers()))
    }

    /// 以字节流上传（长度未知时使用）。
    ///
    /// 载荷哈希固定为 [`UNSIGNED_PAYLOAD`]，即**签名不覆盖请求体**。HTTPS 下传输层
    /// 仍保证完整性，但明文 HTTP 下两个环节会同时失守（请求体可被篡改而签名依然
    /// 有效），因此本方法在 endpoint 为 `http` 时默认返回 [`S3Error::Config`]；
    /// 确认可接受该降级（例如本地 `MinIO` 调试）时，用
    /// [`S3Config::allow_unsigned_payload_over_http`](crate::s3::S3Config::allow_unsigned_payload_over_http)
    /// 或环境变量 `FOUNDATIONX_OBJECTX_S3_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP` 显式放行。
    ///
    /// # 不重试
    ///
    /// **此方法不做自动重试**，与 [`put_object`](Self::put_object) /
    /// [`get_object`](Self::get_object) 等走 [`retry::with_retry`] 的方法不同。
    /// 原因：流式请求体（`ByteStream`）只能消费一次，无法回放以生成新的请求体；
    /// 在网络瞬断等可重试场景下，重试器无法重新构造已被部分消费的流。
    ///
    /// 调用方如需重试，须自行处理：
    /// - 确保流可重新构造（如从 `Vec<u8>` 或可 seek 的文件重新创建）；
    /// - 在每次重试时用新的 `ByteStream` 调用本方法。
    ///
    /// `content_length` 为 `Some` 时显式设置 `Content-Length`（否则使用分块传输编码）。
    /// 返回的 [`ObjectMeta::size`](crate::s3::ObjectMeta) 在长度为 `None` 时为 `0`，表示「未提供长度」而不是空对象。
    ///
    /// # 警告
    ///
    /// 不要假设 `S3Client` 的所有数据面方法都会自动重试。本方法是单次发送。
    ///
    /// # Errors
    ///
    /// 当明文 HTTP 未显式放行 `UNSIGNED-PAYLOAD`、请求头非法、超时或服务端拒绝时返回 [`S3Error`]。
    pub async fn put_object_stream(
        &self,
        key: &ObjectKey,
        stream: ByteStream,
        options: &UploadOptions,
        content_length: Option<u64>,
    ) -> S3Result<ObjectMeta> {
        self.put_object_stream_versioned(key, stream, options, content_length)
            .await
            .map(|result| result.object)
    }

    /// 流式上传，返回元数据及 `x-amz-version-id` 响应头。
    ///
    /// 与 [`Self::put_object_stream`] 使用同一条单次发送路径和载荷签名策略。
    ///
    /// # Errors
    ///
    /// 适用与 [`Self::put_object_stream`] 相同的错误条件。
    pub async fn put_object_stream_versioned(
        &self,
        key: &ObjectKey,
        stream: ByteStream,
        options: &UploadOptions,
        content_length: Option<u64>,
    ) -> S3Result<VersionedObjectMeta> {
        self.reject_unsigned_payload_over_http()?;
        let spec = RequestSpec::new(Method::PUT, &self.inner.config, Some(key.as_str()))
            .with_headers(options.additional_headers()?)
            .with_payload_hash(UNSIGNED_PAYLOAD);
        let _permit = self.inner.acquire().await?;
        let mut request = self
            .inner
            .build_request(&spec, None)?
            .body(reqwest::Body::wrap_stream(stream));
        if let Some(content_length) = content_length {
            request = request.header(reqwest::header::CONTENT_LENGTH, content_length);
        }
        let response = request
            .send()
            .await
            .map_err(|error| map_transport_error(&error))?;
        let status = response.status();
        if !status.is_success() {
            let response_body = read_body_prefix(response).await;
            return Err(map_http_error(status, &response_body));
        }
        Ok(upload_meta(
            key,
            content_length.unwrap_or_default(),
            options,
            response.headers(),
        ))
    }

    /// 下载对象：返回元数据与字节流（内容按需读取）。
    ///
    /// 返回的流会**持有**一个 `max_in_flight` 并发许可，直到流被消费完或丢弃；
    /// 因此调用方应及时消费或丢弃该流，否则会占着并发额度不放。
    ///
    /// # Errors
    ///
    /// 当下载范围非法、对象不存在、超时或网络/服务端异常时返回 [`S3Error`]。
    pub async fn get_object(
        &self,
        key: &ObjectKey,
        options: &DownloadOptions,
    ) -> S3Result<(ObjectMeta, ByteStream)> {
        let (permit, response) = self.get_object_response(key, options, None).await?;
        let meta = object_meta_from_headers(key, response.headers());
        Ok((meta, guarded_body_stream(permit, response)))
    }

    /// 下载指定版本，返回经响应头确认的版本 ID、对象元数据和字节流。
    ///
    /// `options.range` 同样适用，并发许可随流持有。
    ///
    /// # Errors
    ///
    /// 适用与 [`Self::get_object`] 相同的错误条件。空或含空白、控制字符的
    /// `version_id` 返回 [`S3Error::Config`]。成功响应缺少有效版本头、或版本头与
    /// 请求值不一致时返回 [`S3Error::Serialization`]。
    pub async fn get_object_version(
        &self,
        key: &ObjectKey,
        version_id: &str,
        options: &DownloadOptions,
    ) -> S3Result<(VersionedObjectMeta, ByteStream)> {
        let (permit, response) = self
            .get_object_response(key, options, Some(version_id))
            .await?;
        let meta = versioned_read_meta(key, response.headers(), version_id)?;
        Ok((meta, guarded_body_stream(permit, response)))
    }

    /// 下载指定版本的全部字节，返回经响应头确认的版本 ID 和对象元数据。
    ///
    /// # Errors
    ///
    /// 适用与 [`Self::get_object_version`] 相同的错误条件。响应体传输中断也返回错误。
    pub async fn get_object_version_bytes(
        &self,
        key: &ObjectKey,
        version_id: &str,
    ) -> S3Result<(VersionedObjectMeta, Bytes)> {
        let (_permit, response) = self
            .get_object_response(key, &DownloadOptions::default(), Some(version_id))
            .await?;
        let meta = versioned_read_meta(key, response.headers(), version_id)?;
        let bytes = response
            .bytes()
            .await
            .map_err(|error| map_transport_error(&error))?;
        Ok((meta, bytes))
    }

    async fn get_object_response(
        &self,
        key: &ObjectKey,
        options: &DownloadOptions,
        version_id: Option<&str>,
    ) -> S3Result<(OwnedSemaphorePermit, Response)> {
        let headers = match options.range {
            Some((start, end)) if start > end => {
                return Err(S3Error::Config("下载范围非法：起点不得大于终点".to_owned()));
            }
            Some((start, end)) => vec![("range".to_owned(), format!("bytes={start}-{end}"))],
            None => Vec::new(),
        };
        let spec = RequestSpec::new(Method::GET, &self.inner.config, Some(key.as_str()))
            .with_headers(headers)
            .with_version_id(version_id)?;
        // 许可在重试闭包内逐次获取与释放，成功后覆盖响应体读取。
        retry::with_retry(&self.inner.retry, "get_object", || {
            let spec = &spec;
            async move { self.inner.send_checked_holding_permit(spec, None).await }
        })
        .await
    }

    /// 下载对象并读完全部字节。
    ///
    /// # Errors
    ///
    /// 当对象不存在、超时、流读取中断或网络/服务端异常时返回 [`S3Error`]。
    pub async fn get_object_bytes(&self, key: &ObjectKey) -> S3Result<Bytes> {
        let spec = RequestSpec::new(Method::GET, &self.inner.config, Some(key.as_str()));
        let response = retry::with_retry(&self.inner.retry, "get_object_bytes", || {
            let spec = &spec;
            async move { self.inner.send_checked(spec, None).await }
        })
        .await?;
        response
            .bytes()
            .await
            .map_err(|error| map_transport_error(&error))
    }

    /// 拒绝「明文 HTTP + 未签名载荷」这一组合。
    ///
    /// `UNSIGNED-PAYLOAD` 不覆盖请求体，明文传输也不提供完整性，二者叠加时请求体
    /// 在链路上可被篡改而签名依然有效。默认拒绝，可用配置或环境变量显式放行。
    fn reject_unsigned_payload_over_http(&self) -> S3Result<()> {
        let config = &self.inner.config;
        if config.endpoint_is_plain_http() && !config.allow_unsigned_payload_over_http {
            return Err(S3Error::Config(
                "明文 HTTP endpoint 不允许使用 UNSIGNED-PAYLOAD：签名不覆盖请求体，\
                 传输层亦无完整性保护，请求体可被篡改。请改用 HTTPS，或设置 \
                 allow_unsigned_payload_over_http / \
                 FOUNDATIONX_OBJECTX_S3_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP 显式接受该降级"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// 删除单个对象（幂等，可安全重试）。
    ///
    /// # Errors
    ///
    /// 当超时或网络/服务端异常时返回 [`S3Error`]。
    pub async fn delete_object(&self, key: &ObjectKey) -> S3Result<()> {
        let spec = RequestSpec::new(Method::DELETE, &self.inner.config, Some(key.as_str()));
        retry::with_retry(&self.inner.retry, "delete_object", || {
            let spec = &spec;
            async move { self.inner.send_checked(spec, None).await }
        })
        .await?;
        Ok(())
    }

    /// 读取对象元数据（`HEAD`，不下载内容）。
    ///
    /// # Errors
    ///
    /// 当对象不存在、超时或网络/服务端异常时返回 [`S3Error`]。
    pub async fn head_object(&self, key: &ObjectKey) -> S3Result<ObjectMeta> {
        let response = self.head_object_response(key, None).await?;
        Ok(object_meta_from_headers(key, response.headers()))
    }

    /// 读取指定版本的元数据，返回经响应头确认的版本 ID。
    ///
    /// # Errors
    ///
    /// 适用与 [`Self::get_object_version`] 相同的版本校验和请求错误条件。
    /// `HEAD` 错误响应通常只有 HTTP 状态码。
    pub async fn head_object_version(
        &self,
        key: &ObjectKey,
        version_id: &str,
    ) -> S3Result<VersionedObjectMeta> {
        let response = self.head_object_response(key, Some(version_id)).await?;
        versioned_read_meta(key, response.headers(), version_id)
    }

    async fn head_object_response(
        &self,
        key: &ObjectKey,
        version_id: Option<&str>,
    ) -> S3Result<Response> {
        let spec = RequestSpec::new(Method::HEAD, &self.inner.config, Some(key.as_str()))
            .with_version_id(version_id)?;
        retry::with_retry(&self.inner.retry, "head_object", || {
            let spec = &spec;
            async move { self.inner.send_checked(spec, None).await }
        })
        .await
    }

    /// 列举对象（`ListObjectsV2`）。
    ///
    /// 请求固定携带 `encoding-type=url`，因此响应中的对象键与公共前缀会被百分号
    /// 解码后返回。`max_keys` 会被收敛到 `1..=`[`MAX_LIST_KEYS`]。
    ///
    /// # Errors
    ///
    /// 当超时、XML 解析失败或网络/服务端异常时返回 [`S3Error`]。
    pub async fn list_objects_v2(
        &self,
        prefix: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: Option<usize>,
    ) -> S3Result<ListObjectsResult> {
        let mut query = vec![
            ("list-type".to_owned(), "2".to_owned()),
            ("encoding-type".to_owned(), "url".to_owned()),
        ];
        if let Some(prefix) = prefix {
            query.push(("prefix".to_owned(), prefix.to_owned()));
        }
        if let Some(token) = continuation_token {
            query.push(("continuation-token".to_owned(), token.to_owned()));
        }
        if let Some(max_keys) = max_keys {
            if max_keys == 0 {
                return Err(S3Error::Config("max_keys 必须 ≥ 1".to_owned()));
            }
            query.push((
                "max-keys".to_owned(),
                max_keys.min(MAX_LIST_KEYS).to_string(),
            ));
        }
        let spec = RequestSpec::new(Method::GET, &self.inner.config, None).with_query(query);
        let response = retry::with_retry(&self.inner.retry, "list_objects_v2", || {
            let spec = &spec;
            async move { self.inner.send_checked(spec, None).await }
        })
        .await?;
        // 成功响应必须完整读取（页面大小由 max-keys 约束）。
        let body = response
            .bytes()
            .await
            .map_err(|error| map_transport_error(&error))?;
        let text = String::from_utf8_lossy(&body);
        xml::parse_list_objects_v2(&text).map_err(|error| with_body_prefix(&error, &text))
    }
}

fn upload_meta(
    key: &ObjectKey,
    size: u64,
    options: &UploadOptions,
    headers: &HeaderMap,
) -> VersionedObjectMeta {
    VersionedObjectMeta {
        object: ObjectMeta {
            key: key.as_str().to_owned(),
            size,
            etag: etag_header_value(headers),
            last_modified: None,
            content_type: options.content_type.clone(),
            user_metadata: options.normalized_user_metadata(),
        },
        version_id: version_id_header_value(headers),
    }
}

fn versioned_read_meta(
    key: &ObjectKey,
    headers: &HeaderMap,
    requested: &str,
) -> S3Result<VersionedObjectMeta> {
    let version_id = require_response_version(headers, requested)?;
    Ok(VersionedObjectMeta {
        object: object_meta_from_headers(key, headers),
        version_id: Some(version_id),
    })
}
