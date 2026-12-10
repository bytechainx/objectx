//! 低层单次 multipart HTTP 请求实现：`Initiate` / `UploadPart` / `Complete` / `Abort`。

use bytes::Bytes;
use reqwest::{Method, StatusCode};

use crate::oss::client::{
    build_complete_xml, map_network, object_url, parse_upload_id, read_limited_body,
    signed_headers, status_error, validate_upload_id,
};
use crate::oss::error::{OssError, OssResult};
use crate::oss::sign;

use super::OssPool;

impl OssPool {
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "内部 multipart 初始化辅助，直接透传 sse 协议头开关"
    )]
    pub(super) async fn init_mp_once(&self, key: &str, sse: bool) -> OssResult<String> {
        let credentials = self.credentials().await?;
        let resource = sign::canonicalized_resource_with_subresources(
            &self.inner.config.bucket,
            key,
            &[("uploads", None)],
        );
        let headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "POST",
            "",
            &resource,
            sse,
        )?;
        let mut url = object_url(&self.inner.base, key)?;
        url.set_query(Some("uploads"));
        let response = self
            .inner
            .http
            .request(Method::POST, url)
            .headers(headers)
            .send()
            .await
            .map_err(|error| map_network("InitiateMultipart", &error))?;
        let status = response.status();
        let body = read_limited_body(
            response,
            self.inner.config.max_error_body_bytes,
            "InitiateMultipart XML",
        )
        .await?;
        let body = String::from_utf8(body.to_vec()).map_err(|error| {
            OssError::Serialization(format!("InitiateMultipart XML 非 UTF-8: {error}"))
        })?;
        if !status.is_success() {
            return Err(status_error("InitiateMultipart", key, status, &body));
        }
        parse_upload_id(&body)
    }

    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "内部 multipart 分片上传辅助，直接透传 sse 协议头开关"
    )]
    pub(super) async fn upload_part_once(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        data: Bytes,
        sse: bool,
    ) -> OssResult<String> {
        validate_upload_id(upload_id)?;
        let credentials = self.credentials().await?;
        let part_number_text = part_number.to_string();
        let content_type = "application/octet-stream";
        let resource = sign::canonicalized_resource_with_subresources(
            &self.inner.config.bucket,
            key,
            &[
                ("partNumber", Some(part_number_text.as_str())),
                ("uploadId", Some(upload_id)),
            ],
        );
        let headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "PUT",
            content_type,
            &resource,
            sse,
        )?;
        let mut url = object_url(&self.inner.base, key)?;
        url.query_pairs_mut()
            .append_pair("partNumber", &part_number_text)
            .append_pair("uploadId", upload_id);
        let response = self
            .inner
            .http
            .request(Method::PUT, url)
            .headers(headers)
            .body(data)
            .send()
            .await
            .map_err(|error| map_network("UploadPart", &error))?;
        let status = response.status();
        if !status.is_success() {
            let body = read_limited_body(
                response,
                self.inner.config.max_error_body_bytes,
                "UploadPart error body",
            )
            .await?;
            return Err(status_error(
                "UploadPart",
                key,
                status,
                &String::from_utf8_lossy(&body),
            ));
        }
        response
            .headers()
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| OssError::Backend("UploadPart 响应缺 ETag".into()))
    }

    pub(super) async fn complete_mp_once(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[(u32, String)],
    ) -> OssResult<()> {
        validate_upload_id(upload_id)?;
        let mut sorted = parts.to_vec();
        sorted.sort_by_key(|(number, _)| *number);
        let body = build_complete_xml(&sorted)?;
        let credentials = self.credentials().await?;
        let resource = sign::canonicalized_resource_with_subresources(
            &self.inner.config.bucket,
            key,
            &[("uploadId", Some(upload_id))],
        );
        let headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "POST",
            "application/xml",
            &resource,
            self.inner.config.sse_enabled,
        )?;
        let mut url = object_url(&self.inner.base, key)?;
        url.query_pairs_mut().append_pair("uploadId", upload_id);
        let response = self
            .inner
            .http
            .request(Method::POST, url)
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|error| map_network("CompleteMultipart", &error))?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        let body = read_limited_body(
            response,
            self.inner.config.max_error_body_bytes,
            "CompleteMultipart error body",
        )
        .await?;
        Err(status_error(
            "CompleteMultipart",
            key,
            status,
            &String::from_utf8_lossy(&body),
        ))
    }

    pub(super) async fn abort_mp_once(&self, key: &str, upload_id: &str) -> OssResult<()> {
        validate_upload_id(upload_id)?;
        let credentials = self.credentials().await?;
        let resource = sign::canonicalized_resource_with_subresources(
            &self.inner.config.bucket,
            key,
            &[("uploadId", Some(upload_id))],
        );
        let headers = signed_headers(
            &credentials.access_key_id,
            &credentials.access_key_secret,
            credentials.security_token.as_deref(),
            "DELETE",
            "",
            &resource,
            self.inner.config.sse_enabled,
        )?;
        let mut url = object_url(&self.inner.base, key)?;
        url.query_pairs_mut().append_pair("uploadId", upload_id);
        let response = self
            .inner
            .http
            .request(Method::DELETE, url)
            .headers(headers)
            .send()
            .await
            .map_err(|error| map_network("AbortMultipart", &error))?;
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
            "AbortMultipart error body",
        )
        .await?;
        Err(status_error(
            "AbortMultipart",
            key,
            status,
            &String::from_utf8_lossy(&body),
        ))
    }
}
