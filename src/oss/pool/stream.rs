//! `OssPool` 的流式上传/下载（`put_stream` / `get_stream`）与 multipart 补偿守卫。

use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use reqwest::{Method, Response, StatusCode};
use tokio::time;

use crate::oss::client::{
    header_value, map_network, normalize_key, object_meta_from_headers, object_url,
    read_limited_body, signed_headers, status_error, MultipartOrphanAudit, MAX_MULTIPART_PARTS,
    MAX_MULTIPART_PART_BYTES, MIN_MULTIPART_PART_BYTES, ORPHAN_AUDIT_CAPACITY,
};
use crate::oss::error::{OssError, OssResult};
use crate::oss::retry;
use crate::oss::sign;
use crate::oss::types::{ByteStream, DownloadOptions, ObjectMeta, UploadOptions};

use super::OssPool;

/// `put_stream` 未显式指定 `part_size` 时的默认分片大小（5 MiB）。
const DEFAULT_STREAM_PART_BYTES: usize = 5 * 1024 * 1024;

impl OssPool {
    /// 流式上传：分片填满即传，内存中不聚合全量分片。
    ///
    /// - `part_size == 0` 时使用 5 MiB 默认值；单片走单次 PUT，多片走 multipart；
    /// - 内存占用上界为一个 `part_size` 缓冲加单个 stream chunk，与对象总大小无关，
    ///   因此 TB 级对象不依赖 `max_buffer_bytes`；对象总大小仍受 `max_object_bytes` 约束，
    ///   超限时若已发起 multipart 会先 `AbortMultipartUpload` 补偿再返回错误；
    /// - `opts.metadata` 当前不支持（自定义 `x-oss-meta-*` 头需要参与 V1 签名），
    ///   传入非空值会返回 [`OssError::Unsupported`]，不会静默忽略；
    /// - 分片失败会尝试 `AbortMultipartUpload`。
    ///
    /// # Errors
    ///
    /// 当 key/分片参数非法、传入不支持的自定义 metadata、对象大小/分片数超限、流读取错误、超时或服务端拒绝时返回 [`OssError`]。
    #[tracing::instrument(skip(self, key, stream))]
    pub async fn put_stream(
        &self,
        key: impl Into<String>,
        stream: ByteStream,
        opts: UploadOptions,
    ) -> OssResult<ObjectMeta> {
        let key = normalize_key(&key.into())?;
        let part_size = validate_stream_upload_options(&opts)?;
        let content_type = opts
            .content_type
            .as_deref()
            .unwrap_or("application/octet-stream");
        let max_object_bytes =
            u64::try_from(self.inner.config.max_object_bytes).unwrap_or(u64::MAX);
        let max_parts = u32::try_from(MAX_MULTIPART_PARTS).unwrap_or(u32::MAX);
        let mut reader = StreamPartReader::new(
            stream,
            part_size,
            max_object_bytes,
            self.inner.config.request_timeout,
        );

        let mut upload_id: Option<String> = None;
        let mut guard: Option<StreamAbortGuard> = None;
        let mut uploaded: Vec<(u32, String)> = Vec::new();

        // 任一失败路径经 `?` 返回错误；已发起的 multipart 由 `StreamAbortGuard`
        // 在 Drop 时统一补偿（spawn 异步 abort，失败写 orphan 审计）。
        while let NextPart::Part {
            data: part,
            is_last,
        } = reader.next_part().await?
        {
            let part_number = next_part_number(uploaded.len(), max_parts)?;
            // 只有「首个分片即最后一个分片」时走单次 PUT，避免无谓的 multipart 往返。
            if upload_id.is_none() && is_last {
                let _permit = self.acquire().await?;
                self.put_once(&key, &part, Some(content_type), opts.sse_enabled, false)
                    .await?;
                return Ok(ObjectMeta::with_size(reader.total));
            }
            let mp_id = if let Some(id) = upload_id.as_deref() {
                id
            } else {
                let _permit = self.acquire().await?;
                let id = self.init_mp_once(&key, opts.sse_enabled).await?;
                guard = Some(StreamAbortGuard::new(self, &key, &id));
                upload_id.insert(id).as_str()
            };
            let etag = self
                .upload_stream_part(&key, mp_id, part_number, part, &opts)
                .await?;
            uploaded.push((part_number, etag));
            if is_last {
                break;
            }
        }

        // 走到这里仍无 upload_id ⟺ 流为空：按空对象单次 PUT 处理。
        let Some(mp_id) = upload_id else {
            let _permit = self.acquire().await?;
            self.put_once(&key, &[], Some(content_type), opts.sse_enabled, false)
                .await?;
            return Ok(ObjectMeta::with_size(0));
        };
        let _permit = self.acquire().await?;
        // complete 失败时 `?` 直接返回，guard Drop 负责 abort 补偿。
        self.complete_mp_once(&key, &mp_id, &uploaded).await?;
        if let Some(g) = guard.as_mut() {
            g.disarm();
        }
        Ok(ObjectMeta::with_size(reader.total))
    }

    /// 流式下载：返回元数据与惰性字节流。
    ///
    /// 流会在累计字节数超过 `max_object_bytes` 时以 [`OssError::Config`] 终止，
    /// 避免无界下游把内存吃满。
    ///
    /// # Errors
    ///
    /// 当连接池已关闭、key 或条件请求头非法、超时或服务端返回非 2xx/304 状态码时返回 [`OssError`]。
    #[tracing::instrument(skip(self, key))]
    pub async fn get_stream(
        &self,
        key: impl Into<String>,
        opts: DownloadOptions,
    ) -> OssResult<(ObjectMeta, ByteStream)> {
        let key = normalize_key(&key.into())?;
        let credentials = self.credentials().await?;
        let resource = sign::canonicalized_resource(&self.inner.config.bucket, &key);
        let mut headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "GET",
            "",
            &resource,
            self.inner.config.sse_enabled,
        )?;
        if let Some(range) = &opts.range {
            headers.insert("Range", header_value(range)?);
        }
        if let Some(if_match) = &opts.if_match {
            headers.insert("If-Match", header_value(if_match)?);
        }
        if let Some(if_none_match) = &opts.if_none_match {
            headers.insert("If-None-Match", header_value(if_none_match)?);
        }
        let url = object_url(&self.inner.base, &key)?;
        let _permit = self.acquire().await?;
        let response = self
            .inner
            .http
            .request(Method::GET, url)
            .headers(headers)
            .send()
            .await
            .map_err(|error| map_network("GET stream", &error))?;

        if response.status() == StatusCode::NOT_MODIFIED {
            return Ok((ObjectMeta::with_size(0), empty_stream()));
        }
        if !response.status().is_success() {
            let status = response.status();
            let body = read_limited_body(
                response,
                self.inner.config.max_error_body_bytes,
                "GET error body",
            )
            .await?;
            return Err(status_error(
                "GET stream",
                &key,
                status,
                &String::from_utf8_lossy(&body),
            ));
        }
        let meta = object_meta_from_headers(response.headers());
        let stream = bounded_response_stream(response, self.inner.config.max_object_bytes);
        Ok((meta, stream))
    }

    async fn upload_stream_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        part: Bytes,
        opts: &UploadOptions,
    ) -> OssResult<String> {
        let sse = opts.sse_enabled;
        let retry = self.inner.retry;
        let deadline = self.inner.config.operation_deadline;
        retry::with_retry_deadline(&retry, "upload_part", deadline, || {
            let data = part.clone();
            async move {
                let _permit = self.acquire().await?;
                self.upload_part_once(key, upload_id, part_number, data, sse)
                    .await
            }
        })
        .await
    }

    /// 流式路径的 abort 补偿：取并发许可后执行 DELETE ?uploadId。
    async fn abort_stream_upload(&self, key: &str, upload_id: &str) -> OssResult<()> {
        let _permit = self.acquire().await?;
        self.abort_mp_once(key, upload_id).await
    }

    /// 写入有界 orphan 审计；容量满时丢弃并累计 overflow。
    fn push_orphan_audit(&self, key: &str, upload_id: &str) {
        let audit = MultipartOrphanAudit::new(key.to_owned(), upload_id.to_owned());
        let mut audits = match self.inner.orphan_audits.lock() {
            Ok(audits) => audits,
            Err(poisoned) => poisoned.into_inner(),
        };
        if audits.len() < ORPHAN_AUDIT_CAPACITY {
            audits.push_back(audit);
        } else {
            self.inner
                .orphan_audit_overflow
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn validate_stream_upload_options(opts: &UploadOptions) -> OssResult<usize> {
    if opts
        .metadata
        .as_ref()
        .is_some_and(|metadata| !metadata.is_empty())
    {
        return Err(OssError::Unsupported(
            "put_stream 暂不支持自定义 metadata（x-oss-meta-* 需参与 V1 签名）".into(),
        ));
    }
    let part_size = if opts.part_size > 0 {
        opts.part_size
    } else {
        DEFAULT_STREAM_PART_BYTES
    };
    if !(MIN_MULTIPART_PART_BYTES..=MAX_MULTIPART_PART_BYTES).contains(&part_size) {
        return Err(OssError::Config(format!(
            "put_stream part_size 必须在 {MIN_MULTIPART_PART_BYTES}..={MAX_MULTIPART_PART_BYTES} 范围内"
        )));
    }
    Ok(part_size)
}

fn next_part_number(uploaded_len: usize, max_parts: u32) -> OssResult<u32> {
    match u32::try_from(uploaded_len + 1) {
        Ok(number) if number <= max_parts => Ok(number),
        _ => Err(OssError::Config(format!(
            "multipart 分片数超过上限 {MAX_MULTIPART_PARTS}"
        ))),
    }
}

enum NextPart {
    Part { data: Bytes, is_last: bool },
    End,
}

struct StreamPartReader {
    stream: ByteStream,
    pending: BytesMut,
    part_size: usize,
    max_object_bytes: u64,
    request_timeout: Duration,
    total: u64,
}

impl StreamPartReader {
    fn new(
        stream: ByteStream,
        part_size: usize,
        max_object_bytes: u64,
        request_timeout: Duration,
    ) -> Self {
        Self {
            stream,
            pending: BytesMut::with_capacity(part_size),
            part_size,
            max_object_bytes,
            request_timeout,
            total: 0,
        }
    }

    async fn next_part(&mut self) -> OssResult<NextPart> {
        let eof = loop {
            if self.pending.len() >= self.part_size {
                break false;
            }
            match time::timeout(self.request_timeout, self.stream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    self.total = self
                        .total
                        .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                    if self.total > self.max_object_bytes {
                        return Err(OssError::Config(format!(
                            "stream 对象大小超过上限 {}",
                            self.max_object_bytes
                        )));
                    }
                    self.pending.extend_from_slice(&chunk);
                }
                Ok(Some(Err(error))) => return Err(error),
                Ok(None) => break true,
                Err(_) => {
                    return Err(OssError::Timeout(format!(
                        "oss put_stream 读取分片超过 request_timeout {}ms",
                        self.request_timeout.as_millis()
                    )));
                }
            }
        };
        if self.pending.is_empty() {
            debug_assert!(eof, "pending 为空时只能来自流结束");
            return Ok(NextPart::End);
        }
        let data = if eof {
            self.pending.split_to(self.pending.len()).freeze()
        } else {
            self.pending.split_to(self.part_size).freeze()
        };
        Ok(NextPart::Part { data, is_last: eof })
    }
}

fn bounded_response_stream(response: Response, max_object_bytes: usize) -> ByteStream {
    let budget = Some(max_object_bytes);
    Box::pin(futures_util::stream::unfold(
        (response, budget),
        |(mut response, budget)| async move {
            let remaining = budget?;
            match response.chunk().await {
                Ok(Some(chunk)) => match remaining.checked_sub(chunk.len()) {
                    Some(left) => Some((Ok(chunk), (response, Some(left)))),
                    None => Some((
                        Err(OssError::Config(
                            "get_stream 累计字节数超过 max_object_bytes".into(),
                        )),
                        (response, None),
                    )),
                },
                Ok(None) => None,
                Err(error) => Some((
                    Err(map_network("GET stream", &error)),
                    (response, Some(remaining)),
                )),
            }
        },
    ))
}

/// 空字节流（`304 Not Modified` 等无实体场景）。
fn empty_stream() -> ByteStream {
    Box::pin(futures_util::stream::empty::<OssResult<Bytes>>())
}

/// `put_stream` 的 multipart 补偿守卫。
///
/// multipart 已发起但尚未 complete 时，任何退出路径——错误返回、future 取消、
/// panic 展开——都会在 `Drop` 中 spawn 异步 abort；abort 失败（或当前无线程
/// runtime 可用）时把 `(key, upload_id)` 写入有界 orphan 审计，进程退出窗口
/// 由 bucket lifecycle `AbortIncompleteMultipartUpload` 兜底。
struct StreamAbortGuard {
    pool: OssPool,
    key: String,
    upload_id: String,
    armed: bool,
}

impl StreamAbortGuard {
    fn new(pool: &OssPool, key: &str, upload_id: &str) -> Self {
        Self {
            pool: pool.clone(),
            key: key.to_owned(),
            upload_id: upload_id.to_owned(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StreamAbortGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let pool = self.pool.clone();
        let key = self.key.clone();
        let upload_id = self.upload_id.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(abort_err) = pool.abort_stream_upload(&key, &upload_id).await {
                    pool.push_orphan_audit(&key, &upload_id);
                    tracing::error!(
                        key = %key,
                        upload_id = %upload_id,
                        error = %abort_err,
                        "put_stream abort 失败，OSS 可能残留未完成的分片上传（会产生存储费用）"
                    );
                }
            });
        } else {
            pool.push_orphan_audit(&key, &upload_id);
            tracing::error!(
                key = %key,
                upload_id = %upload_id,
                "put_stream 补偿时无 runtime 可用，已登记 orphan 审计"
            );
        }
    }
}
