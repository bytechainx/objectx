//! 与真连矩阵同跑的纯 API 检查。

use chrono::Utc;
use objectx::s3::{
    build_delete_objects_body, canonical_query_string, canonical_request, date_stamp,
    parse_delete_objects, parse_list_objects_v2, percent_encode, sha256_hex, signing_key,
    DownloadOptions, ObjectKey, ObjectMeta, PresignOptions, UploadOptions, EMPTY_PAYLOAD_SHA256,
};

/// 纯项与构建器顺带断言（无网络行为；随 live 套件一起跑保证矩阵完整）。
#[test]
#[ignore = "需要 FOUNDATIONX_OBJECTX_S3_* 环境变量（与其他 live 用例同一套件运行）"]
fn live_pure_helpers_and_builders() {
    // ObjectKey：校验 / Display / AsRef / TryFrom。
    let key = ObjectKey::new("dir/键.txt").expect("多字节合法键");
    assert_eq!(key.as_str(), "dir/键.txt");
    assert_eq!(key.to_string(), "dir/键.txt");
    assert_eq!(key.as_ref(), "dir/键.txt");
    assert_eq!(
        ObjectKey::try_from("k").expect("合法键"),
        ObjectKey::new("k").expect("合法键")
    );
    for bad in ["", "/lead", "../up", "a\rb"] {
        assert!(ObjectKey::new(bad).is_err(), "{bad:?} 必须被拒绝");
    }

    // ObjectMeta 构建器。
    let meta = ObjectMeta::new("k")
        .with_size(3)
        .with_etag("e")
        .with_last_modified("t")
        .with_content_type("c");
    assert_eq!(meta.key, "k");
    assert_eq!(meta.size, 3);
    assert_eq!(meta.etag.as_deref(), Some("e"));
    assert_eq!(meta.last_modified.as_deref(), Some("t"));
    assert_eq!(meta.content_type.as_deref(), Some("c"));

    // DownloadOptions / UploadOptions / PresignOptions 帮助器。
    assert_eq!(
        DownloadOptions::with_range(0, 9).range_header().as_deref(),
        Some("bytes=0-9")
    );
    assert!(DownloadOptions::with_range(9, 0).range_header().is_none());
    assert_eq!(
        UploadOptions::default()
            .with_content_type("text/plain")
            .content_type
            .as_deref(),
        Some("text/plain")
    );
    let uploaded = UploadOptions::default().push_metadata("a", "b");
    assert_eq!(
        uploaded.metadata.as_deref(),
        Some([("a".to_owned(), "b".to_owned())].as_slice())
    );
    assert_eq!(PresignOptions::default().method, "GET");
    assert_eq!(PresignOptions::default().expires_in_secs, 3_600);
    assert_eq!(PresignOptions::put(9).method, "PUT");
    assert_eq!(PresignOptions::get(9).expires_in_secs, 9);
    assert!(PresignOptions::get(9).at(Utc::now()).now.is_some());

    // SigV4 纯原语。
    assert_eq!(sha256_hex(b""), EMPTY_PAYLOAD_SHA256);
    assert_eq!(percent_encode("a b", true), "a%20b");
    assert_eq!(percent_encode("a/b", false), "a/b");
    assert_eq!(date_stamp("20260923T000000Z"), "20260923");
    let first = signing_key("secret", "20260923", "ap-northeast-1", "s3");
    assert_eq!(first.len(), 32);
    assert_eq!(
        first,
        signing_key("secret", "20260923", "ap-northeast-1", "s3"),
        "同输入必须同输出"
    );
    let canonical = canonical_request(
        "GET",
        "/k",
        &[("a", "1")],
        &[("host", "h")],
        EMPTY_PAYLOAD_SHA256,
    );
    assert!(canonical.canonical_request.starts_with("GET\n/k\n"));
    assert!(canonical.signed_headers.contains("host"));
    assert_eq!(
        canonical_query_string(&[("b", "2"), ("a", "1")]),
        "a=1&b=2",
        "查询串必须按键排序"
    );

    // XML 纯函数：仅纯断言（网络面在 live_batch_objects_roundtrip）。
    let keys = [
        ObjectKey::new("x&y").expect("合法键"),
        ObjectKey::new("z").expect("合法键"),
    ];
    let body = build_delete_objects_body(&keys);
    assert!(body.starts_with("<?xml"), "{body}");
    assert!(body.contains("<Key>x&amp;y</Key>"), "{body}");
    assert!(body.contains("<Key>z</Key>"), "{body}");
    let parsed = parse_delete_objects(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>a.txt</Key></Deleted>
</DeleteResult>"#,
    )
    .expect("解析必须成功");
    assert_eq!(parsed.deleted, ["a.txt".to_owned()]);
    assert!(
        parsed.errors.is_empty(),
        "批量删除响应错误列表必须为空: {:?}",
        parsed.errors
    );

    // parse_list_objects_v2 纯路径（真实响应已由 live_list 用例经客户端覆盖）。
    let listed = parse_list_objects_v2(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>a%20b.txt</Key><Size>3</Size></Contents>
  <EncodingType>url</EncodingType>
</ListBucketResult>"#,
    )
    .expect("解析必须成功");
    assert!(!listed.is_truncated);
    assert_eq!(listed.keys.len(), 1);
    assert_eq!(
        listed.keys[0].key, "a b.txt",
        "encoding-type=url 必须百分号解码"
    );
}
