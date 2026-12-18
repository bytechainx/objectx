//! 对象存储数据面类型，包括可携带版本 ID 的响应元数据。

// [INPUT]: 依赖 S3 错误类型与字节流原语。
// [OUTPUT]: 定义对象键、普通与版本化元数据、读写选项和字节流。
// [POS]: S3 与 MinIO 共享的数据面类型。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::collections::{btree_map::Entry, BTreeMap};
use std::fmt;

use bytes::Bytes;

use crate::s3::error::{S3Error, S3Result};

/// 对象键最大 UTF-8 字节数（与服务端上限一致）。
pub const MAX_OBJECT_KEY_BYTES: usize = 1024;

/// 已校验的对象键。
///
/// 构造时即完成校验，因此后续所有 API 都可以安全地把它拼进 URL 与查询参数：
/// 非空、无前导 `/`、无 `..`（阻断路径穿越）、无控制字符、UTF-8 字节数
/// `<= `[`MAX_OBJECT_KEY_BYTES`]。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// 校验并构造对象键。
    ///
    /// # Errors
    ///
    /// 任一校验失败返回 [`S3Error::InvalidObjectKey`]；错误消息只描述违规原因，
    /// 不回显完整键内容。
    pub fn new(key: impl Into<String>) -> S3Result<Self> {
        let key = key.into();
        if key.is_empty() {
            return Err(S3Error::InvalidObjectKey("对象键不能为空".to_owned()));
        }
        if key.starts_with('/') {
            return Err(S3Error::InvalidObjectKey(
                "对象键不能以 `/` 开头".to_owned(),
            ));
        }
        if key.contains("..") {
            return Err(S3Error::InvalidObjectKey(
                "对象键不能包含 `..` 路径片段".to_owned(),
            ));
        }
        if key.chars().any(char::is_control) {
            return Err(S3Error::InvalidObjectKey(
                "对象键不能包含控制字符".to_owned(),
            ));
        }
        if key.len() > MAX_OBJECT_KEY_BYTES {
            return Err(S3Error::InvalidObjectKey(format!(
                "对象键长度 {} 字节超过上限 {MAX_OBJECT_KEY_BYTES} 字节",
                key.len()
            )));
        }
        Ok(Self(key))
    }

    /// 以 `&str` 形式返回对象键。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ObjectKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for ObjectKey {
    type Error = S3Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// 对象元数据。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectMeta {
    /// 对象键。
    pub key: String,
    /// 对象字节数。
    pub size: u64,
    /// ETag（通常为 MD5，多段上传时带 `-<part>` 后缀）。
    pub etag: Option<String>,
    /// 最后修改时间，保留服务端原始字符串（XML 为 ISO8601，响应头为 HTTP 日期）。
    pub last_modified: Option<String>,
    /// `Content-Type`。
    pub content_type: Option<String>,
    /// 用户自定义元数据（对应 S3/MinIO `x-amz-meta-*` 响应头；键名已去前缀并转 ASCII 小写）。
    ///
    /// 使用 `BTreeMap` 保证确定性遍历顺序，且默认为空映射。
    pub user_metadata: BTreeMap<String, String>,
}

impl ObjectMeta {
    /// 以键构造空元数据（其余字段为 `None` / `0` / 空映射）。
    #[must_use]
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            ..Self::default()
        }
    }

    /// 设置对象字节数。
    #[must_use]
    pub fn with_size(mut self, size: u64) -> Self {
        self.size = size;
        self
    }

    /// 设置 `ETag`。
    #[must_use]
    pub fn with_etag(mut self, etag: impl Into<String>) -> Self {
        self.etag = Some(etag.into());
        self
    }

    /// 设置最后修改时间（原样保存）。
    #[must_use]
    pub fn with_last_modified(mut self, last_modified: impl Into<String>) -> Self {
        self.last_modified = Some(last_modified.into());
        self
    }

    /// 设置 `Content-Type`。
    #[must_use]
    pub fn with_content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// 整体设置用户自定义元数据（键名归一化为 ASCII 小写）。
    #[must_use]
    pub fn with_user_metadata(mut self, metadata: BTreeMap<String, String>) -> Self {
        self.user_metadata = metadata
            .into_iter()
            .map(|(key, value)| (key.to_ascii_lowercase(), value))
            .collect();
        self
    }

    /// 追加单条用户自定义元数据（键名归一化为 ASCII 小写）。
    #[must_use]
    pub fn insert_user_metadata(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.user_metadata
            .insert(key.into().to_ascii_lowercase(), value.into());
        self
    }

    /// 按大小写不敏感键名读取单条用户元数据（无需带 `x-amz-meta-` 前缀）。
    #[must_use]
    pub fn user_metadata(&self, key: &str) -> Option<&str> {
        self.user_metadata
            .get(&key.to_ascii_lowercase())
            .map(String::as_str)
    }
}

/// 对象操作的元数据与服务端返回的版本 ID。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VersionedObjectMeta {
    /// 对象元数据。
    pub object: ObjectMeta,
    /// 有效的 `x-amz-version-id` 响应头。上传响应未提供有效版本 ID 时为 `None`。
    pub version_id: Option<String>,
}

/// 上传选项。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UploadOptions {
    /// `Content-Type`；`None` 时由 `reqwest` 决定（通常为 `application/octet-stream`）。
    pub content_type: Option<String>,
    /// 自定义元数据，写入 `x-amz-meta-*` 头。
    ///
    /// 键名允许 ASCII 字母、数字、`-` 与 `_`，发送前统一转为 ASCII 小写以匹配 `SigV4`
    /// 规范头名与 [`ObjectMeta::user_metadata`] 读回键名。
    ///
    /// 注意：若前置 Nginx / 反向代理未启用 `underscores_in_headers on`，含 `_` 的
    /// `x-amz-meta-*` 头可能被代理丢弃；新协议优先使用 `-`，`_` 用于兼容既有 S3/MinIO 归档契约。
    pub metadata: Option<Vec<(String, String)>>,
    /// 存储类别，写入 `x-amz-storage-class` 头（如 `STANDARD`、`STANDARD_IA`）。
    pub storage_class: Option<String>,
    /// 条件写：`If-None-Match`（常见取值 `*`，键已存在则 412）。
    pub if_none_match: Option<String>,
    /// 条件写：`If-Match`（`ETag` 未变才写，否则 412）。
    pub if_match: Option<String>,
}

impl UploadOptions {
    /// 设置 `Content-Type`。
    #[must_use]
    pub fn with_content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// 设置自定义元数据（整体覆盖）。
    #[must_use]
    pub fn with_metadata(mut self, metadata: Vec<(String, String)>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// 追加一条自定义元数据。
    #[must_use]
    pub fn push_metadata(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata
            .get_or_insert_with(Vec::new)
            .push((name.into(), value.into()));
        self
    }

    /// 设置存储类别。
    #[must_use]
    pub fn with_storage_class(mut self, storage_class: impl Into<String>) -> Self {
        self.storage_class = Some(storage_class.into());
        self
    }

    /// 设置 `If-None-Match`（与 `if_match` 互斥）。
    #[must_use]
    pub fn with_if_none_match(mut self, value: impl Into<String>) -> Self {
        self.if_none_match = Some(value.into());
        self
    }

    /// 设置 `If-Match`（与 `if_none_match` 互斥）。
    #[must_use]
    pub fn with_if_match(mut self, value: impl Into<String>) -> Self {
        self.if_match = Some(value.into());
        self
    }

    /// 归一化为含 `x-amz-meta-*` 在内的显式请求头。
    ///
    /// 元数据键名只允许 ASCII 字母、数字、`-` 与 `_`（并统一转为 ASCII 小写），
    /// 值不允许控制字符：两个位置都直接进入 HTTP 头，非法取值必须 fail-closed。
    ///
    /// 若前置 Nginx / 反向代理未启用 `underscores_in_headers on`，含 `_` 的头可能被
    /// 代理丢弃；新协议优先使用 `-`，`_` 用于兼容既有 S3/MinIO 归档契约。
    pub(crate) fn additional_headers(&self) -> S3Result<Vec<(String, String)>> {
        let mut headers = Vec::new();
        if let Some(content_type) = &self.content_type {
            headers.push(("content-type".to_owned(), content_type.clone()));
        }
        if let Some(storage_class) = &self.storage_class {
            headers.push(("x-amz-storage-class".to_owned(), storage_class.clone()));
        }
        if self.if_none_match.is_some() && self.if_match.is_some() {
            return Err(S3Error::Config(
                "If-None-Match 与 If-Match 不能同时设置".to_owned(),
            ));
        }
        if let Some(value) = &self.if_none_match {
            headers.push((
                "if-none-match".to_owned(),
                precondition_header_value(value)?,
            ));
        }
        if let Some(value) = &self.if_match {
            headers.push(("if-match".to_owned(), precondition_header_value(value)?));
        }
        for (name, value) in self.metadata.iter().flatten() {
            if name.is_empty()
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                return Err(S3Error::Config(
                    "自定义元数据键名只允许 ASCII 字母、数字、`-` 与 `_`".to_owned(),
                ));
            }
            if value.chars().any(char::is_control) {
                return Err(S3Error::Config(
                    "自定义元数据取值不能包含控制字符".to_owned(),
                ));
            }
            // SigV4 规范头名必须小写；保持与 `object_meta_from_headers` 读取键一致。
            headers.push((
                format!("x-amz-meta-{}", name.to_ascii_lowercase()),
                value.clone(),
            ));
        }
        Ok(headers)
    }

    /// 将已校验的 `metadata` 归一化为 [`ObjectMeta::user_metadata`] 形态（键名转 ASCII 小写，
    /// 同键多值按 RFC 9110 以 `, ` 拼接并去除首尾空白），供上传成功后回填返回元数据。
    pub(crate) fn normalized_user_metadata(&self) -> BTreeMap<String, String> {
        let mut metadata = BTreeMap::new();
        for (name, value) in self.metadata.iter().flatten() {
            let key = name.to_ascii_lowercase();
            let trimmed = value.trim();
            match metadata.entry(key) {
                Entry::Vacant(slot) => {
                    slot.insert(trimmed.to_owned());
                }
                Entry::Occupied(mut slot) => {
                    let existing = slot.get_mut();
                    existing.push_str(", ");
                    existing.push_str(trimmed);
                }
            }
        }
        metadata
    }
}

fn precondition_header_value(value: &str) -> S3Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(S3Error::Config(
            "条件写头取值不能为空或含控制字符".to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

/// 批量操作的逐项结果。
///
/// 批量扇出（`put_objects` / `get_objects`）按请求顺序返回一项一结果：
/// 每个对象独立成败，`result` 为 `Ok` 时携带该对象的结果，`Err` 时携带
/// 该对象的单次错误。批量删除 `delete_objects` 走协议级 `DeleteObjects`，
/// 不使用本类型。
#[derive(Debug)]
pub struct BatchItem<T> {
    /// 请求中的对象键。
    pub key: String,
    /// 该键的操作结果。
    pub result: S3Result<T>,
}

/// 下载选项。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DownloadOptions {
    /// 闭区间字节范围 `(start, end)`，映射为 `Range: bytes=start-end`。
    pub range: Option<(u64, u64)>,
}

impl DownloadOptions {
    /// 构造带范围下载的选项。
    #[must_use]
    pub fn with_range(start: u64, end: u64) -> Self {
        Self {
            range: Some((start, end)),
        }
    }

    /// 转换为 `Range` 头取值；起点大于终点时返回 `None`（由调用方拒绝）。
    #[must_use]
    pub fn range_header(&self) -> Option<String> {
        self.range
            .filter(|(start, end)| start <= end)
            .map(|(start, end)| format!("bytes={start}-{end}"))
    }
}

/// 下载流：字节块流，单项错误为 [`std::io::Error`]。
pub type ByteStream = futures_util::stream::BoxStream<'static, Result<Bytes, std::io::Error>>;

/// 把一段内存数据包装成单元素字节流。
pub fn byte_stream_from_bytes(data: Bytes) -> ByteStream {
    Box::pin(futures_util::stream::once(async move { Ok(data) }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    #[test]
    fn object_key_accepts_valid_keys() {
        for key in ["a", "a/b", "dir/sub/file.txt", "k/", "a b", "a$b.txt", "键"] {
            let parsed =
                ObjectKey::new(key).unwrap_or_else(|error| panic!("{key} 应合法: {error}"));
            assert_eq!(parsed.as_str(), key);
            assert_eq!(parsed.to_string(), key);
            assert_eq!(parsed.as_ref(), key);
        }
    }

    #[test]
    fn object_key_rejects_invalid_keys() {
        let cases = [
            ("", "空"),
            ("/leading", "前导斜杠"),
            ("../escape", "路径穿越"),
            ("a/../b", "路径穿越"),
            ("a..b", "含 `..`"),
            ("a\nb", "控制字符"),
            ("a\0b", "控制字符"),
        ];
        for (key, reason) in cases {
            let error = ObjectKey::new(key).expect_err(reason);
            assert!(matches!(error, S3Error::InvalidObjectKey(_)), "{error:?}");
            assert!(!error.is_retryable());
        }

        // 边界：1024 字节通过，1025 字节拒绝。
        assert!(ObjectKey::new("x".repeat(MAX_OBJECT_KEY_BYTES)).is_ok());
        assert!(ObjectKey::new("x".repeat(MAX_OBJECT_KEY_BYTES + 1)).is_err());
        // 多字节字符按字节数计算。
        assert!(ObjectKey::new("键".repeat(341)).is_ok());
        assert!(ObjectKey::new("键".repeat(342)).is_err());
    }

    #[test]
    fn object_meta_builders() {
        let mut initial = BTreeMap::new();
        initial.insert("Artifact_Kind".to_owned(), "daily_bar".to_owned());
        let meta = ObjectMeta::new("a/b")
            .with_size(7)
            .with_etag("etag")
            .with_last_modified("2024-01-01T00:00:00.000Z")
            .with_content_type("text/plain")
            .with_user_metadata(initial)
            .insert_user_metadata("SHA256", "deadbeef");
        assert_eq!(meta.key, "a/b");
        assert_eq!(meta.size, 7);
        assert_eq!(meta.etag.as_deref(), Some("etag"));
        assert_eq!(meta.content_type.as_deref(), Some("text/plain"));
        assert!(meta.last_modified.is_some());
        assert_eq!(meta.user_metadata("artifact_kind"), Some("daily_bar"));
        assert_eq!(meta.user_metadata("ARTIFACT_KIND"), Some("daily_bar"));
        assert_eq!(meta.user_metadata("sha256"), Some("deadbeef"));
        assert_eq!(meta.user_metadata("SHA256"), Some("deadbeef"));
        assert_eq!(meta.user_metadata("missing"), None);
        assert!(ObjectMeta::default().user_metadata.is_empty());
        assert_eq!(ObjectMeta::default(), ObjectMeta::new(String::new()));
    }

    #[test]
    fn upload_options_accepts_underscore_and_lowercases_keys() {
        let options = UploadOptions::default()
            .push_metadata("SHA256", "abcdef0123456789")
            .push_metadata("content_type", "application/json")
            .push_metadata("Artifact_Kind", "quote_snapshot")
            .push_metadata("provider_symbol", "^GSPC")
            .push_metadata("request_id", "req-001")
            .push_metadata("client_version", "0.1.0")
            .push_metadata("created_at", "2026-12-08T00:00:00Z")
            .push_metadata("schema_version", "1");

        let headers = options
            .additional_headers()
            .expect("8 个标准元数据键应通过");
        assert_eq!(
            headers,
            vec![
                (
                    "x-amz-meta-sha256".to_owned(),
                    "abcdef0123456789".to_owned()
                ),
                (
                    "x-amz-meta-content_type".to_owned(),
                    "application/json".to_owned()
                ),
                (
                    "x-amz-meta-artifact_kind".to_owned(),
                    "quote_snapshot".to_owned()
                ),
                ("x-amz-meta-provider_symbol".to_owned(), "^GSPC".to_owned()),
                ("x-amz-meta-request_id".to_owned(), "req-001".to_owned()),
                ("x-amz-meta-client_version".to_owned(), "0.1.0".to_owned()),
                (
                    "x-amz-meta-created_at".to_owned(),
                    "2026-12-08T00:00:00Z".to_owned()
                ),
                ("x-amz-meta-schema_version".to_owned(), "1".to_owned()),
            ]
        );

        let normalized = options.normalized_user_metadata();
        assert_eq!(normalized.len(), 8);
        assert_eq!(
            normalized.get("artifact_kind").map(String::as_str),
            Some("quote_snapshot")
        );
        assert_eq!(
            normalized.get("provider_symbol").map(String::as_str),
            Some("^GSPC")
        );

        for invalid_key in ["", "bad key", "a/b", "a:b", "a\nb", "a\0b", "键", "a.b"] {
            let err = UploadOptions::default()
                .push_metadata(invalid_key, "ok")
                .additional_headers()
                .expect_err("非法元数据键必须拒绝");
            assert!(
                matches!(err, S3Error::Config(_)),
                "key={invalid_key:?} err={err:?}"
            );
        }
        for invalid_value in ["a\rb", "a\nb", "a\0b"] {
            let err = UploadOptions::default()
                .push_metadata("valid_key", invalid_value)
                .additional_headers()
                .expect_err("含控制字符的元数据值必须拒绝");
            assert!(
                matches!(err, S3Error::Config(_)),
                "value={invalid_value:?} err={err:?}"
            );
        }
    }

    #[test]
    fn upload_options_normalize_headers() {
        let options = UploadOptions::default()
            .with_content_type("text/plain")
            .with_storage_class("STANDARD_IA")
            .push_metadata("owner", "team-a");
        let headers = options.additional_headers().expect("合法选项");
        assert_eq!(
            headers,
            vec![
                ("content-type".to_owned(), "text/plain".to_owned()),
                ("x-amz-storage-class".to_owned(), "STANDARD_IA".to_owned()),
                ("x-amz-meta-owner".to_owned(), "team-a".to_owned()),
            ]
        );

        let bad_key = UploadOptions::default().push_metadata("bad key", "v");
        assert!(bad_key.additional_headers().is_err());
        let bad_value = UploadOptions::default().push_metadata("ok", "a\r\nb");
        assert!(bad_value.additional_headers().is_err());

        let create = UploadOptions::default().with_if_none_match("*");
        assert_eq!(
            create.additional_headers().expect("If-None-Match"),
            vec![("if-none-match".to_owned(), "*".to_owned())]
        );
        let replace = UploadOptions::default().with_if_match("\"abc\"");
        assert_eq!(
            replace.additional_headers().expect("If-Match"),
            vec![("if-match".to_owned(), "\"abc\"".to_owned())]
        );
        let both = UploadOptions::default()
            .with_if_none_match("*")
            .with_if_match("\"abc\"");
        assert!(matches!(both.additional_headers(), Err(S3Error::Config(_))));
        let empty = UploadOptions::default().with_if_none_match("   ");
        assert!(matches!(
            empty.additional_headers(),
            Err(S3Error::Config(_))
        ));
        let control = UploadOptions::default().with_if_match("a\nb");
        assert!(matches!(
            control.additional_headers(),
            Err(S3Error::Config(_))
        ));
    }

    #[test]
    fn download_options_range_header() {
        assert_eq!(
            DownloadOptions::with_range(0, 9).range_header().as_deref(),
            Some("bytes=0-9")
        );
        assert!(DownloadOptions::default().range_header().is_none());
        // 起点大于终点：拒绝生成（而非构造一个非法 Range 头）。
        assert!(DownloadOptions::with_range(9, 0).range_header().is_none());
    }

    #[tokio::test]
    async fn byte_stream_yields_exactly_once() {
        let mut stream = byte_stream_from_bytes(Bytes::from_static(b"payload"));
        let first = stream.next().await.expect("应有元素").expect("无错误");
        assert_eq!(first, Bytes::from_static(b"payload"));
        assert!(stream.next().await.is_none());
    }
}
