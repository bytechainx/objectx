//! OSS XML 的解析 / 构造与 multipart 字段校验。
//!
//! 自 `src/client.rs` 下沉而来；`pub(crate)` 项经门面 `pub(crate) use` 转出，
//! 故 `src/pool.rs` 的显式导入列表与各子模块的 `use super::*` 路径均不变。

use std::collections::HashSet;

use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};

use crate::oss::error::{OssError, OssResult};
use crate::oss::types::{DeleteError, DeleteObjectsResult};

use super::{MAX_ETAG_BYTES, MAX_MULTIPART_PARTS, MAX_PART_NUMBER, MAX_UPLOAD_ID_BYTES};

/// 解析 XML 文本时使用的版本（OSS 响应均为 XML 1.0）。
const XML_VERSION: XmlVersion = XmlVersion::Implicit1_0;

/// 构造 `DeleteMultipleObjects` 请求体（`POST /{bucket}/?delete`）。
///
/// key 已在进入本函数前完成 [`super::normalize_key`] 校验；此处只做 XML 转义。
pub(crate) fn build_delete_multiple_objects_xml(keys: &[String]) -> String {
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Delete>");
    for key in keys {
        xml.push_str("<Object><Key>");
        xml.push_str(&escape_xml_text(key));
        xml.push_str("</Key></Object>");
    }
    xml.push_str("</Delete>");
    xml
}

/// 解析 `DeleteMultipleObjects` 响应（`DeleteResult`）。
///
/// 与 S3 `DeleteObjects` 响应同构：`<Deleted><Key>` 记成功，
/// `<Error><Key><Code><Message>` 记逐键失败；不做整体成败判定。
pub(crate) fn parse_delete_result(xml: &str) -> OssResult<DeleteObjectsResult> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut path: Vec<String> = Vec::with_capacity(3);
    let mut text = String::new();
    let mut result = DeleteObjectsResult::default();
    let mut pending: Option<DeleteError> = None;
    let mut root_seen = false;

    loop {
        match reader.read_event() {
            Ok(Event::Start(start)) => {
                let name = local_name(start.local_name().as_ref());
                if path.is_empty() && name == "DeleteResult" {
                    root_seen = true;
                }
                path.push(name);
                text.clear();
            }
            Ok(Event::Empty(empty)) => {
                let name = local_name(empty.local_name().as_ref());
                if path.is_empty() && name == "DeleteResult" {
                    root_seen = true;
                }
            }
            Ok(Event::Text(chunk)) => {
                let decoded = chunk.xml_content(XML_VERSION).map_err(|error| {
                    OssError::Serialization(format!("DeleteResult 文本解码失败: {error}"))
                })?;
                text.push_str(&decoded);
            }
            Ok(Event::CData(chunk)) => {
                let decoded = std::str::from_utf8(chunk.as_ref()).map_err(|error| {
                    OssError::Serialization(format!("DeleteResult CDATA 解码失败: {error}"))
                })?;
                text.push_str(decoded);
            }
            Ok(Event::End(_)) => {
                let current: Vec<&str> = path.iter().map(String::as_str).collect();
                let value = text.trim();
                match current.as_slice() {
                    ["DeleteResult", "Deleted", "Key"] => result.deleted.push(value.to_owned()),
                    ["DeleteResult", "Error", "Key"] => {
                        value.clone_into(&mut pending.get_or_insert_with(DeleteError::default).key);
                    }
                    ["DeleteResult", "Error", "Code"] => {
                        value
                            .clone_into(&mut pending.get_or_insert_with(DeleteError::default).code);
                    }
                    ["DeleteResult", "Error", "Message"] => {
                        value.clone_into(
                            &mut pending.get_or_insert_with(DeleteError::default).message,
                        );
                    }
                    ["DeleteResult", "Error"] => {
                        if let Some(entry) = pending.take() {
                            result.errors.push(entry);
                        }
                    }
                    _ => {}
                }
                path.pop();
                text.clear();
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(error) => {
                return Err(OssError::Serialization(format!(
                    "DeleteResult XML 解析失败: {error}"
                )));
            }
        }
    }

    if !path.is_empty() {
        return Err(OssError::Serialization(
            "DeleteResult 响应 XML 未闭合（可能被截断）".to_owned(),
        ));
    }
    if !root_seen {
        return Err(OssError::Serialization(
            "DeleteResult 响应缺少 DeleteResult 根元素".to_owned(),
        ));
    }
    Ok(result)
}

/// 取限定名的本地部分（去掉命名空间前缀）。
fn local_name(raw: &[u8]) -> String {
    match raw.iter().rposition(|byte| *byte == b':') {
        Some(index) => String::from_utf8_lossy(&raw[index + 1..]).into_owned(),
        None => String::from_utf8_lossy(raw).into_owned(),
    }
}

/// 从 `InitiateMultipartUploadResult` XML 中提取并校验 `UploadId`。
pub(crate) fn parse_upload_id(xml: &str) -> OssResult<String> {
    const OPEN: &str = "<UploadId>";
    const CLOSE: &str = "</UploadId>";
    let start = xml
        .find(OPEN)
        .map(|index| index + OPEN.len())
        .ok_or_else(|| OssError::Serialization("InitiateMultipart 响应缺 UploadId".into()))?;
    let end = xml[start..]
        .find(CLOSE)
        .map(|index| index + start)
        .ok_or_else(|| OssError::Serialization("InitiateMultipart UploadId 未闭合".into()))?;
    let upload_id = xml[start..end].trim();
    validate_upload_id(upload_id)?;
    Ok(upload_id.to_owned())
}

/// 构造 `CompleteMultipartUpload` XML（含 XML 转义与分片校验）。
pub(crate) fn build_complete_xml(parts: &[(u32, String)]) -> OssResult<String> {
    validate_complete_parts(parts)?;
    let mut xml = String::from("<CompleteMultipartUpload>");
    for (number, etag) in parts {
        xml.push_str("<Part><PartNumber>");
        xml.push_str(&number.to_string());
        xml.push_str("</PartNumber><ETag>");
        xml.push_str(&escape_xml_text(etag));
        xml.push_str("</ETag></Part>");
    }
    xml.push_str("</CompleteMultipartUpload>");
    Ok(xml)
}

fn escape_xml_text(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            _ => escaped.push(character),
        }
    }
    escaped
}

pub(crate) fn validate_upload_id(upload_id: &str) -> OssResult<()> {
    if upload_id.is_empty()
        || upload_id.len() > MAX_UPLOAD_ID_BYTES
        || upload_id.chars().any(|character| {
            character.is_control() || matches!(character, '<' | '>' | '&' | '"' | '\'')
        })
    {
        return Err(OssError::Config(
            "multipart upload_id 非法或超过上限".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_etag(etag: &str) -> OssResult<()> {
    if etag.is_empty() || etag.len() > MAX_ETAG_BYTES || etag.chars().any(char::is_control) {
        return Err(OssError::Config("multipart ETag 非法或超过上限".into()));
    }
    Ok(())
}

pub(crate) fn validate_part_number(part_number: u32) -> OssResult<()> {
    if part_number == 0 || part_number > MAX_PART_NUMBER {
        return Err(OssError::Config(format!(
            "multipart part_number 必须在 1..={MAX_PART_NUMBER} 范围内"
        )));
    }
    Ok(())
}

pub(crate) fn validate_complete_parts(parts: &[(u32, String)]) -> OssResult<()> {
    if parts.is_empty() || parts.len() > MAX_MULTIPART_PARTS {
        return Err(OssError::Config(format!(
            "complete_multipart part 数必须在 1..={MAX_MULTIPART_PARTS} 范围内"
        )));
    }
    let mut seen = HashSet::with_capacity(parts.len());
    for (part_number, etag) in parts {
        validate_part_number(*part_number)?;
        validate_etag(etag)?;
        if !seen.insert(*part_number) {
            return Err(OssError::Config(format!(
                "complete_multipart 含重复 part_number={part_number}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_delete_result_handles_self_closing_cdata_and_errors() {
        let empty = parse_delete_result("<DeleteResult/>").expect("自闭合根元素有效");
        assert!(empty.deleted.is_empty() && empty.errors.is_empty());

        let cdata = parse_delete_result(
            "<DeleteResult><Deleted><Key><![CDATA[a&b.txt]]></Key></Deleted></DeleteResult>",
        )
        .expect("CDATA 应正常解码");
        assert_eq!(cdata.deleted, vec!["a&b.txt"]);

        let xml = build_delete_multiple_objects_xml(&["a&b".to_owned(), "dir/<x>".to_owned()]);
        assert!(xml.contains("<Key>a&amp;b</Key>"));
        assert!(xml.contains("<Key>dir/&lt;x&gt;</Key>"));

        assert!(matches!(
            parse_delete_result("<Other/>"),
            Err(OssError::Serialization(_))
        ));
        assert!(matches!(
            parse_delete_result("<DeleteResult><Deleted>"),
            Err(OssError::Serialization(_))
        ));
    }
}
