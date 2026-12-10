//! 低层单次对象请求实现：单对象读写删、批量删除与 HEAD 的 HTTP 往返及错误映射。
//!
//! 本模块是 `pool` 的子模块，可直接访问 `PoolInner` 与内部辅助；
//! 供同级子模块调用的入口使用 `pub(super)`。

use bytes::Bytes;
use reqwest::{Method, StatusCode};

use crate::oss::client::{
    build_delete_multiple_objects_xml, content_md5, map_network, object_meta_from_headers,
    object_url, parse_delete_result, put_output_from_headers, read_limited_body, signed_headers,
    signed_headers_with, status_error,
};
use crate::oss::error::{OssError, OssResult};
use crate::oss::sign;
use crate::oss::types::{DeleteObjectsResult, ObjectMeta, PutObjectOutput};

use super::OssPool;

impl OssPool {
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "内部单次 PUT 辅助，直接透传 sse 与 forbid_overwrite 两个协议头开关"
    )]
    pub(super) async fn put_once(
        &self,
        key: &str,
        data: &[u8],
        content_type: Option<&str>,
        sse: bool,
        forbid_overwrite: bool,
    ) -> OssResult<PutObjectOutput> {
        let credentials = self.credentials().await?;
        let content_type = content_type.unwrap_or("application/octet-stream");
        let resource = sign::canonicalized_resource(&self.inner.config.bucket, key);
        let headers = signed_headers_with(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "PUT",
            content_type,
            &resource,
            sse,
            forbid_overwrite,
            "",
        )?;
        let url = object_url(&self.inner.base, key)?;
        let response = self
            .inner
            .http
            .request(Method::PUT, url)
            .headers(headers)
            .body(data.to_vec())
            .send()
            .await
            .map_err(|error| map_network("PUT", &error))?;
        let status = response.status();
        let output = put_output_from_headers(response.headers());
        if status.is_success() {
            return Ok(output);
        }
        let body = read_limited_body(
            response,
            self.inner.config.max_error_body_bytes,
            "PUT error body",
        )
        .await?;
        Err(status_error(
            "PUT",
            key,
            status,
            &String::from_utf8_lossy(&body),
        ))
    }

    pub(super) async fn get_once(&self, key: &str) -> OssResult<Bytes> {
        let credentials = self.credentials().await?;
        let resource = sign::canonicalized_resource(&self.inner.config.bucket, key);
        let headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "GET",
            "",
            &resource,
            self.inner.config.sse_enabled,
        )?;
        let url = object_url(&self.inner.base, key)?;
        let response = self
            .inner
            .http
            .request(Method::GET, url)
            .headers(headers)
            .send()
            .await
            .map_err(|error| map_network("GET", &error))?;
        let status = response.status();
        if status.is_success() {
            let max_object_bytes =
                u64::try_from(self.inner.config.max_object_bytes).unwrap_or(u64::MAX);
            if response
                .content_length()
                .is_some_and(|length| length > max_object_bytes)
            {
                return Err(OssError::Config("对象过大，请改用 get_stream".into()));
            }
            return read_limited_body(response, self.inner.config.max_buffer_bytes, "GET body")
                .await;
        }
        let body = read_limited_body(
            response,
            self.inner.config.max_error_body_bytes,
            "GET error body",
        )
        .await?;
        Err(status_error(
            "GET",
            key,
            status,
            &String::from_utf8_lossy(&body),
        ))
    }

    pub(super) async fn delete_once(&self, key: &str) -> OssResult<()> {
        let credentials = self.credentials().await?;
        let resource = sign::canonicalized_resource(&self.inner.config.bucket, key);
        let headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "DELETE",
            "",
            &resource,
            self.inner.config.sse_enabled,
        )?;
        let url = object_url(&self.inner.base, key)?;
        let response = self
            .inner
            .http
            .request(Method::DELETE, url)
            .headers(headers)
            .send()
            .await
            .map_err(|error| map_network("DELETE", &error))?;
        let status = response.status();
        if status.is_success()
            || status == StatusCode::NO_CONTENT
            || status == StatusCode::NOT_FOUND
        {
            return Ok(());
        }
        let body = read_limited_body(
            response,
            self.inner.config.max_error_body_bytes,
            "DELETE error body",
        )
        .await?;
        Err(status_error(
            "DELETE",
            key,
            status,
            &String::from_utf8_lossy(&body),
        ))
    }

    /// 单个 chunk 的 `DeleteMultipleObjects` 请求（并发许可由调用方持有）。
    pub(super) async fn delete_objects_once(
        &self,
        keys: &[String],
    ) -> OssResult<DeleteObjectsResult> {
        let credentials = self.credentials().await?;
        let body = build_delete_multiple_objects_xml(keys);
        let body_bytes = Bytes::from(body.into_bytes());
        let md5 = content_md5(&body_bytes);
        let resource = sign::canonicalized_resource_with_subresources(
            &self.inner.config.bucket,
            "",
            &[("delete", None)],
        );
        let headers = signed_headers_with(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "POST",
            "application/xml",
            &resource,
            self.inner.config.sse_enabled,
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
                self.inner.config.max_error_body_bytes,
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
        let bytes = read_limited_body(
            response,
            self.inner.config.max_buffer_bytes,
            "DELETE_MULTIPLE body",
        )
        .await?;
        parse_delete_result(&String::from_utf8_lossy(&bytes))
    }

    pub(super) async fn head_once(&self, key: &str) -> OssResult<ObjectMeta> {
        let credentials = self.credentials().await?;
        let resource = sign::canonicalized_resource(&self.inner.config.bucket, key);
        let headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "HEAD",
            "",
            &resource,
            self.inner.config.sse_enabled,
        )?;
        let url = object_url(&self.inner.base, key)?;
        let response = self
            .inner
            .http
            .request(Method::HEAD, url)
            .headers(headers)
            .send()
            .await
            .map_err(|error| map_network("HEAD", &error))?;
        let status = response.status();
        if status.is_success() {
            return Ok(object_meta_from_headers(response.headers()));
        }
        if status == StatusCode::NOT_FOUND {
            return Err(OssError::Backend(format!("oss HEAD not found key={key}")));
        }
        let body = read_limited_body(
            response,
            self.inner.config.max_error_body_bytes,
            "HEAD error body",
        )
        .await?;
        Err(status_error(
            "HEAD",
            key,
            status,
            &String::from_utf8_lossy(&body),
        ))
    }
}
