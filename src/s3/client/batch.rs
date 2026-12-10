//! `S3Client` 的批量数据面：扇出读写与协议级 `DeleteObjects`。
//!
//! 扇出方法（`put_objects` / `get_objects`）对每个对象调用既有单对象路径，
//! 由 [`futures_util::future::join_all`] 并发执行；每项独立成败，结果顺序与
//! 请求一致。`delete_objects` 走 S3 原生 `DeleteObjects`（单次上限
//! [`MAX_DELETE_OBJECTS`] 个键，超出自动分块），响应中的逐键失败经
//! [`DeleteObjectsResult`] 原样返回。

use bytes::Bytes;
use futures_util::future::join_all;
use reqwest::Method;

use crate::s3::error::S3Result;
use crate::s3::retry;
use crate::s3::sign;
use crate::s3::types::{BatchItem, DownloadOptions, ObjectKey, ObjectMeta, UploadOptions};
use crate::s3::xml::{self, DeleteObjectsResult};

use super::{
    map_transport_error, object_meta_from_headers, with_body_prefix, RequestSpec, S3Client,
    MAX_DELETE_OBJECTS,
};

/// 计算请求体的 `Content-MD5`（Base64 编码的 MD5 摘要）。
///
/// S3 `DeleteObjects` 与 OSS `DeleteMultipleObjects` 都强制要求该头；
/// 摘要输入是原始请求体字节。
fn content_md5(body: &[u8]) -> String {
    use base64::Engine;
    use md5::Digest;
    base64::engine::general_purpose::STANDARD.encode(md5::Md5::digest(body))
}

impl S3Client {
    /// 批量上传：对每个 `(键, 数据)` 并发执行 [`put_object`](Self::put_object)。
    ///
    /// 每项独立成败，返回顺序与 `items` 一致；单项失败不影响其它项。
    /// 并发度受 `max_in_flight` 背压约束。
    pub async fn put_objects(
        &self,
        items: &[(ObjectKey, Bytes)],
        options: &UploadOptions,
    ) -> Vec<BatchItem<ObjectMeta>> {
        join_all(items.iter().map(|(key, body)| async move {
            let result = self.put_object(key, body.clone(), options).await;
            BatchItem {
                key: key.as_str().to_owned(),
                result,
            }
        }))
        .await
    }

    /// 批量下载：对每个键并发执行带选项的整对象读取。
    ///
    /// 返回 `(元数据, 全部字节)`；`options.range` 对每个键同样生效
    /// （返回 206 时 `ObjectMeta.size` 为实际返回字节数）。每项独立成败，
    /// 返回顺序与 `keys` 一致。
    pub async fn get_objects(
        &self,
        keys: &[ObjectKey],
        options: &DownloadOptions,
    ) -> Vec<BatchItem<(ObjectMeta, Bytes)>> {
        join_all(keys.iter().map(|key| async move {
            let result = self.get_object_bytes_with_options(key, options).await;
            BatchItem {
                key: key.as_str().to_owned(),
                result,
            }
        }))
        .await
    }

    /// 带 [`DownloadOptions`] 的整对象读取（供批量路径复用，含元数据）。
    async fn get_object_bytes_with_options(
        &self,
        key: &ObjectKey,
        options: &DownloadOptions,
    ) -> S3Result<(ObjectMeta, Bytes)> {
        let headers = match options.range {
            Some((start, end)) if start > end => {
                return Err(crate::s3::error::S3Error::Config(
                    "下载范围非法：起点不得大于终点".to_owned(),
                ));
            }
            Some((start, end)) => vec![("range".to_owned(), format!("bytes={start}-{end}"))],
            None => Vec::new(),
        };
        let spec = RequestSpec::new(Method::GET, &self.inner.config, Some(key.as_str()))
            .with_headers(headers);
        let response = retry::with_retry(&self.inner.retry, "get_objects", || {
            let spec = &spec;
            async move { self.inner.send_checked(spec, None).await }
        })
        .await?;
        let meta = object_meta_from_headers(key, response.headers());
        let bytes = response
            .bytes()
            .await
            .map_err(|error| map_transport_error(&error))?;
        Ok((meta, bytes))
    }

    /// 批量删除：`DeleteObjects` 协议调用，键数超过 [`MAX_DELETE_OBJECTS`]
    /// 时自动分块并合并结果。
    ///
    /// 单次请求失败（整个 chunk）返回 `Err`；chunk 内逐键失败保留在
    /// [`DeleteObjectsResult::errors`] 中。空输入直接返回空结果。
    ///
    /// # Errors
    ///
    /// 当整批请求超时、XML 响应解析失败或网络/服务端异常时返回 [`crate::s3::S3Error`]。
    pub async fn delete_objects(&self, keys: &[ObjectKey]) -> S3Result<DeleteObjectsResult> {
        let mut merged = DeleteObjectsResult::default();
        for chunk in keys.chunks(MAX_DELETE_OBJECTS) {
            if chunk.is_empty() {
                continue;
            }
            let body = xml::build_delete_objects_body(chunk);
            let body_bytes = Bytes::from(body.into_bytes());
            let spec = RequestSpec::new(Method::POST, &self.inner.config, None)
                .with_query(vec![("delete".to_owned(), String::new())])
                .with_headers(vec![("content-md5".to_owned(), content_md5(&body_bytes))])
                .with_payload_hash(sign::sha256_hex(&body_bytes));
            let response = retry::with_retry(&self.inner.retry, "delete_objects", || {
                let spec = &spec;
                let body = body_bytes.clone();
                async move { self.inner.send_checked(spec, Some(body)).await }
            })
            .await?;
            let text = response
                .bytes()
                .await
                .map_err(|error| map_transport_error(&error))?;
            let text = String::from_utf8_lossy(&text);
            let parsed = xml::parse_delete_objects(&text)
                .map_err(|error| with_body_prefix(&error, &text))?;
            merged.deleted.extend(parsed.deleted);
            merged.errors.extend(parsed.errors);
        }
        Ok(merged)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_md5_matches_rfc_vector() {
        // RFC 1864 / AWS 已知向量：空串 MD5 的 Base64。
        assert_eq!(content_md5(b""), "1B2M2Y8AsgTpgAmY7PhCfg==");
        assert_eq!(content_md5(b"abc"), "kAFQmDzST7DWlj99KOF/cg==");
    }
}
