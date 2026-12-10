//! `OssPool` 的单对象与批量数据面操作：`put_object` / `get_object` / `delete_object` / `head` 与批量版本。

use bytes::Bytes;

use crate::oss::client::{normalize_key, MAX_DELETE_OBJECTS};
use crate::oss::error::OssResult;
use crate::oss::retry;
use crate::oss::types::{
    BatchItem, DeleteObjectsResult, ObjectMeta, PutObjectOutput, UploadOptions,
};

use super::OssPool;

impl OssPool {
    /// 上传对象（整体驻留内存，含重试）。丢弃 `ETag` 与版本回执，
    /// 需要回执时用 [`OssPool::put_object_with`]。
    ///
    /// # Errors
    ///
    /// 当连接池已关闭、key 非法、对象超限、超时或网络/服务端异常时返回 [`crate::oss::OssError`]。
    #[tracing::instrument(skip(self, key, data))]
    pub async fn put_object(&self, key: impl Into<String>, data: Bytes) -> OssResult<()> {
        self.put_object_with(key, data, &UploadOptions::default())
            .await
            .map(|_| ())
    }

    /// 上传对象（整体驻留内存，含重试），应用 [`UploadOptions`] 并返回回执。
    ///
    /// `options.metadata` 与 `options.part_size` 在单次 `PUT` 路径上不生效；
    /// `forbid_overwrite` 同名存在时映射为后端错误（HTTP 409）。
    ///
    /// # Errors
    ///
    /// 当连接池已关闭、key 非法、对象超限、超时或网络/服务端异常时返回 [`crate::oss::OssError`]。
    #[tracing::instrument(skip(self, key, data, options))]
    pub async fn put_object_with(
        &self,
        key: impl Into<String>,
        data: Bytes,
        options: &UploadOptions,
    ) -> OssResult<PutObjectOutput> {
        let key = normalize_key(&key.into())?;
        self.validate_size(data.len())?;
        let sse = self.inner.config.sse_enabled || options.sse_enabled;
        let content_type = options.content_type.as_deref();
        let forbid_overwrite = options.forbid_overwrite;
        let result = retry::with_retry_deadline(
            &self.inner.retry,
            "put_object",
            self.inner.config.operation_deadline,
            || async {
                let _permit = self.acquire().await?;
                self.put_once(&key, &data, content_type, sse, forbid_overwrite)
                    .await
            },
        )
        .await;
        Self::record(&self.inner.puts_ok, &self.inner.puts_err, &result);
        result
    }

    /// 下载对象（整体驻留内存，含重试）。
    ///
    /// # Errors
    ///
    /// 当连接池已关闭、key 非法、对象不存在、响应超限、超时或网络/服务端异常时返回 [`crate::oss::OssError`]。
    #[tracing::instrument(skip(self, key))]
    pub async fn get_object(&self, key: impl Into<String>) -> OssResult<Bytes> {
        let key = normalize_key(&key.into())?;
        let result = retry::with_retry_deadline(
            &self.inner.retry,
            "get_object",
            self.inner.config.operation_deadline,
            || async {
                let _permit = self.acquire().await?;
                self.get_once(&key).await
            },
        )
        .await;
        Self::record(&self.inner.gets_ok, &self.inner.gets_err, &result);
        result
    }

    /// 删除对象（幂等，含重试）。
    ///
    /// # Errors
    ///
    /// 当连接池已关闭、key 非法、超时或网络/服务端异常时返回 [`crate::oss::OssError`]。
    #[tracing::instrument(skip(self, key))]
    pub async fn delete_object(&self, key: impl Into<String>) -> OssResult<()> {
        let key = normalize_key(&key.into())?;
        let result = retry::with_retry_deadline(
            &self.inner.retry,
            "delete_object",
            self.inner.config.operation_deadline,
            || async {
                let _permit = self.acquire().await?;
                self.delete_once(&key).await
            },
        )
        .await;
        Self::record(&self.inner.deletes_ok, &self.inner.deletes_err, &result);
        result
    }

    /// 批量上传：对每个 `(key, data)` 并发执行 [`put_object_with`](Self::put_object_with)。
    ///
    /// 每项独立成败，返回顺序与 `items` 一致；单项失败不影响其它项。
    /// 统计由 `put_object_with` 按每项实际成败计入 `puts_ok` / `puts_err`。
    #[tracing::instrument(skip(self, items, options))]
    pub async fn put_objects(
        &self,
        items: &[(&str, Bytes)],
        options: &UploadOptions,
    ) -> Vec<BatchItem<PutObjectOutput>> {
        futures_util::future::join_all(items.iter().map(|(key, data)| {
            let key = (*key).to_string();
            let data = data.clone();
            async move {
                let result = self.put_object_with(key.clone(), data, options).await;
                BatchItem { key, result }
            }
        }))
        .await
    }

    /// 批量下载：对每个 key 并发执行 [`get_object`](Self::get_object)。
    ///
    /// 每项独立成败，返回顺序与 `keys` 一致。统计由 `get_object` 按每项实际成败计入
    /// `gets_ok` / `gets_err`。
    #[tracing::instrument(skip(self, keys))]
    pub async fn get_objects(&self, keys: &[&str]) -> Vec<BatchItem<Bytes>> {
        futures_util::future::join_all(keys.iter().map(|key| async move {
            let result = self.get_object(*key).await;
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
    /// 空输入直接返回空结果。
    ///
    /// # Errors
    ///
    /// 当任一 key 非法、连接池已关闭、超时或网络/服务端异常时返回 [`crate::oss::OssError`]。
    #[tracing::instrument(skip(self, keys))]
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
            let result = retry::with_retry_deadline(
                &self.inner.retry,
                "delete_objects",
                self.inner.config.operation_deadline,
                || async {
                    let _permit = self.acquire().await?;
                    self.delete_objects_once(&chunk).await
                },
            )
            .await;
            match result {
                Ok(page) => {
                    merged.deleted.extend(page.deleted);
                    merged.errors.extend(page.errors);
                }
                Err(error) => {
                    Self::record(
                        &self.inner.deletes_ok,
                        &self.inner.deletes_err,
                        &Err::<(), _>(&error),
                    );
                    return Err(error);
                }
            }
        }
        Self::record(
            &self.inner.deletes_ok,
            &self.inner.deletes_err,
            &Ok::<_, ()>(()),
        );
        Ok(merged)
    }

    /// 取对象元数据（HEAD，含重试）。
    ///
    /// # Errors
    ///
    /// 当连接池已关闭、key 非法、对象不存在、超时或网络/服务端异常时返回 [`crate::oss::OssError`]。
    #[tracing::instrument(skip(self, key))]
    pub async fn head(&self, key: impl Into<String>) -> OssResult<ObjectMeta> {
        let key = normalize_key(&key.into())?;
        retry::with_retry_deadline(
            &self.inner.retry,
            "head",
            self.inner.config.operation_deadline,
            || async {
                let _permit = self.acquire().await?;
                self.head_once(&key).await
            },
        )
        .await
    }
}
