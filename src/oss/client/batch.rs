//! [`OssClient`] 的批量数据面：扇出读写与 `DeleteMultipleObjects`。
//!
//! 扇出方法（`put_objects` / `get_objects`）对每个对象调用既有单对象路径，
//! 由 [`futures_util::future::join_all`] 并发执行；每项独立成败，结果顺序与
//! 请求一致。`delete_objects` 走 OSS 原生 `DeleteMultipleObjects`
//! （`POST /{bucket}/?delete`，单次上限 [`MAX_DELETE_OBJECTS`] 个键，超出自动
//! 分块），该接口强制要求 `Content-MD5`，由 [`content_md5`] 计算并随签名提交。

use bytes::Bytes;
use futures_util::future::join_all;
use reqwest::Method;

use crate::oss::retry::with_retry_deadline;
use crate::oss::types::{BatchItem, DeleteObjectsResult, PutObjectOutput, UploadOptions};

use super::{
    build_delete_multiple_objects_xml, canonicalized_resource_with_subresources, content_md5,
    map_network, normalize_key, parse_delete_result, read_limited_body, signed_headers_with,
    status_error, OssClient, OssResult, MAX_DELETE_OBJECTS,
};

impl OssClient {
    /// 批量上传：对每个 `(key, data)` 并发执行 [`put_object_with`](Self::put_object_with)。
    ///
    /// 每项独立成败，返回顺序与 `items` 一致；单项失败不影响其它项。
    /// 并发度受 `max_in_flight` 背压约束。
    pub async fn put_objects(
        &self,
        items: &[(&str, Bytes)],
        options: &UploadOptions,
    ) -> Vec<BatchItem<PutObjectOutput>> {
        join_all(items.iter().map(|(key, data)| async move {
            let result = self.put_object_with(key, data.clone(), options).await;
            BatchItem {
                key: (*key).to_owned(),
                result,
            }
        }))
        .await
    }

    /// 批量下载：对每个 key 并发执行 [`get_object`](Self::get_object)。
    ///
    /// 每项独立成败，返回顺序与 `keys` 一致；单项失败不影响其它项。
    pub async fn get_objects(&self, keys: &[&str]) -> Vec<BatchItem<Bytes>> {
        join_all(keys.iter().map(|key| async move {
            let result = self.get_object(key).await;
            BatchItem {
                key: (*key).to_owned(),
                result,
            }
        }))
        .await
    }

    /// 批量删除：`DeleteMultipleObjects` 协议调用，键数超过
    /// [`MAX_DELETE_OBJECTS`] 时自动分块并合并结果。
    ///
    /// key 在发起请求前统一校验，任一非法即整体返回 [`crate::oss::OssError::Config`]；
    /// 空输入直接返回空结果。单个 chunk 的请求级失败返回 `Err`；chunk 内
    /// 逐键失败保留在 [`DeleteObjectsResult::errors`] 中。
    ///
    /// # Errors
    ///
    /// 当任一 key 非法、XML 构建/解析失败、超过重试 deadline 或底层网络/服务端异常时返回 [`crate::oss::OssError`]。
    pub async fn delete_objects(&self, keys: &[&str]) -> OssResult<DeleteObjectsResult> {
        let mut normalized = Vec::with_capacity(keys.len());
        for key in keys {
            normalized.push(normalize_key(key)?);
        }
        let mut merged = DeleteObjectsResult::default();
        for chunk in normalized.chunks(MAX_DELETE_OBJECTS) {
            if chunk.is_empty() {
                continue;
            }
            let chunk = chunk.to_vec();
            let result = with_retry_deadline(
                &self.inner.retry,
                "delete_objects",
                self.inner.config.operation_deadline,
                || async { self.delete_objects_once(&chunk).await },
            )
            .await?;
            merged.deleted.extend(result.deleted);
            merged.errors.extend(result.errors);
        }
        Ok(merged)
    }

    /// 单个 chunk 的 `DeleteMultipleObjects` 请求（含并发许可）。
    async fn delete_objects_once(&self, keys: &[String]) -> OssResult<DeleteObjectsResult> {
        let _permit = self.acquire().await?;
        let config = &self.inner.config;
        let body = build_delete_multiple_objects_xml(keys);
        let body_bytes = Bytes::from(body.into_bytes());
        let md5 = content_md5(&body_bytes);
        // bucket 根子资源签名：canonicalized resource 为 /{bucket}/?delete
        let resource =
            canonicalized_resource_with_subresources(&config.bucket, "", &[("delete", None)]);
        let headers = signed_headers_with(
            &config.access_key_id,
            config.access_key_secret(),
            config.security_token(),
            "POST",
            "application/xml",
            &resource,
            config.sse_enabled,
            false,
            &md5,
        )?;

        let mut url = self.inner.base.clone();
        url.set_path("/");
        url.set_query(Some("delete"));
        let response = self
            .inner
            .http
            .request(Method::POST, url)
            .headers(headers)
            .body(body_bytes)
            .send()
            .await
            .map_err(|error| map_network("DELETE_MULTIPLE", &error))?;

        let status = response.status();
        if !status.is_success() {
            let body = read_limited_body(
                response,
                config.max_error_body_bytes,
                "DELETE_MULTIPLE error body",
            )
            .await?;
            return Err(status_error(
                "DELETE_MULTIPLE",
                "/",
                status,
                &String::from_utf8_lossy(&body),
            ));
        }
        let bytes = read_limited_body(response, self.read_limit(), "DELETE_MULTIPLE body").await?;
        parse_delete_result(&String::from_utf8_lossy(&bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::content_md5;

    #[test]
    fn content_md5_matches_rfc_vector() {
        // RFC 1864 / AWS 已知向量：空串 MD5 的 Base64。
        assert_eq!(content_md5(b""), "1B2M2Y8AsgTpgAmY7PhCfg==");
        assert_eq!(content_md5(b"abc"), "kAFQmDzST7DWlj99KOF/cg==");
    }
}
