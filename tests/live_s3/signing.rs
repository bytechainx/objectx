//! 预签名与手写 SigV4 的真实请求。

use bytes::Bytes;
use chrono::{DateTime, Utc};
use objectx::s3::{
    authorization_header, date_stamp, presign_get, presign_put, presign_url, sign_request,
    ObjectKey, PresignOptions, S3Client, S3Config, SignRequest, UploadOptions,
    EMPTY_PAYLOAD_SHA256, HARD_MAX_PRESIGN_EXPIRES_SECS, PRESIGN_SIGNED_HEADERS, S3_SERVICE,
};

use super::{cleanup, env_config, unique_dir};

fn http_client(config: &S3Config) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_millis(config.request_timeout_ms));
    if let Some(path) = config.tls_ca_file.as_deref() {
        let pem = std::fs::read(path).expect("读取测试端点的 CA PEM");
        let certificates = reqwest::Certificate::from_pem_bundle(&pem).expect("解析 CA PEM");
        assert!(!certificates.is_empty(), "CA PEM 必须包含证书");
        for certificate in certificates {
            builder = builder.add_root_certificate(certificate);
        }
    }
    builder.build().expect("构造裸 HTTP 测试客户端")
}

fn mangle_signature(signed_url: &str) -> url::Url {
    let mut url = url::Url::parse(signed_url).expect("预签名 URL 必须合法");
    let original = url.query().expect("预签名 URL 必须含查询参数");
    let marker = "X-Amz-Signature=";
    let start = original.find(marker).expect("预签名 URL 必须含签名") + marker.len();
    let replacement = if original.as_bytes()[start] == b'0' {
        "1"
    } else {
        "0"
    };
    let mut query = original.to_owned();
    query.replace_range(start..=start, replacement);
    url.set_query(Some(&query));
    url
}

/// 预签名 URL 端到端：presign_put 裸 PUT、presign_get 裸 GET、presign_url、
/// 篡改签名 403、过期签名 403。HTTP 请求复用 crate 既有 reqwest 依赖
///（未新增任何 dev-dependencies）。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_presign_get_put_roundtrip() {
    let config = env_config();
    let client = S3Client::connect(config.clone())
        .await
        .expect("connect 必须成功");
    let dir = unique_dir("presign");
    let key_str = format!("{dir}presigned.txt");
    let key = ObjectKey::new(&key_str).expect("合法键");

    // presign_put：无任何凭据头的裸 PUT 必须被服务端接受。
    let put_url = presign_put(&config, &key, 300).expect("生成 PUT 预签名必须成功");
    assert!(put_url.contains("X-Amz-Signature="));
    assert!(put_url.contains("X-Amz-Expires=300"));
    let http = http_client(&config);
    let put_response = http
        .put(&put_url)
        .body(b"presigned-by-put-url".to_vec())
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .expect("预签名 PUT 必须发出");
    assert_eq!(
        put_response.status(),
        reqwest::StatusCode::OK,
        "预签名 PUT 必须被接受"
    );

    // 经签名客户端回读校验：内容逐字节一致。
    let stored = client.get_object_bytes(&key).await.expect("回读必须成功");
    assert_eq!(stored, Bytes::from_static(b"presigned-by-put-url"));

    // presign_get：无凭据头的裸 GET 下载。
    let get_url = presign_get(&config, &key, 300).expect("生成 GET 预签名必须成功");
    let get_response = http
        .get(&get_url)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .expect("预签名 GET 必须发出");
    assert_eq!(get_response.status(), reqwest::StatusCode::OK);
    let body = get_response.bytes().await.expect("响应体必须可读");
    assert_eq!(&body[..], b"presigned-by-put-url");

    // presign_url + PresignOptions::get 走默认时钟，同样可用。
    let via_options =
        presign_url(&config, &key, &PresignOptions::get(300)).expect("presign_url 必须成功");
    let response = http
        .get(&via_options)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .expect("请求必须发出");
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    // 篡改签名：服务端必须拒绝（403）。
    let mangled = mangle_signature(&get_url);
    let rejected = http
        .get(mangled)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .expect("请求必须发出");
    assert_eq!(
        rejected.status(),
        reqwest::StatusCode::FORBIDDEN,
        "篡改签名不得被接受"
    );

    // 过期签名：签名时刻 10 分钟前、有效期 60 秒 → 服务端必须拒绝（403）。
    let stale: DateTime<Utc> = Utc::now() - chrono::Duration::minutes(10);
    let expired_url = presign_url(&config, &key, &PresignOptions::get(60).at(stale))
        .expect("生成过期预签名必须成功");
    let expired = http
        .get(&expired_url)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .expect("请求必须发出");
    assert_eq!(
        expired.status(),
        reqwest::StatusCode::FORBIDDEN,
        "过期预签名不得被接受"
    );

    // 常量顺带断言。
    assert_eq!(PRESIGN_SIGNED_HEADERS, "host");
    assert_eq!(HARD_MAX_PRESIGN_EXPIRES_SECS, 604_800);

    cleanup(&client, &[key]).await;
}

/// SigV4 原语端到端：用公开的 sign_request / canonical_uri_for_key /
/// authorization_header 手工签名，裸 HTTP 请求被真实 AWS 接受。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_sign_request_manual_roundtrip() {
    let config = env_config();
    let client = S3Client::connect(config.clone())
        .await
        .expect("connect 必须成功");
    let dir = unique_dir("sign");
    let key_str = format!("{dir}manual-sign.txt");
    let key = ObjectKey::new(&key_str).expect("合法键");
    client
        .put_object(
            &key,
            Bytes::from_static(b"manual-sigv4-body"),
            &UploadOptions::default(),
        )
        .await
        .expect("预置对象必须成功");

    // 签名 URI 来自真实对象 URL，包含 path-style 寻址的桶名前缀。
    let object_url = url::Url::parse(&config.object_url(&key)).expect("合法对象 URL");
    let host = &object_url[url::Position::BeforeHost..url::Position::AfterPort];
    let amz_date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let mut headers = vec![
        ("host", host),
        ("x-amz-content-sha256", EMPTY_PAYLOAD_SHA256),
        ("x-amz-date", amz_date.as_str()),
    ];
    if let Some(token) = config.session_token.as_deref() {
        headers.push(("x-amz-security-token", token));
    }
    let request = SignRequest {
        method: "GET",
        canonical_uri: object_url.path(),
        query: &[],
        headers: &headers,
        payload_hash: EMPTY_PAYLOAD_SHA256,
        amz_date: &amz_date,
        region: &config.region,
        service: S3_SERVICE,
        access_key_id: &config.access_key_id,
        secret_access_key: &config.access_key_secret,
    };
    let signature = sign_request(&request);
    assert!(signature
        .authorization
        .starts_with("AWS4-HMAC-SHA256 Credential="));
    assert!(signature.signed_headers.contains("host"));
    assert!(signature
        .signed_headers
        .contains("x-amz-content-sha256;x-amz-date"));
    assert!(signature.string_to_sign.starts_with("AWS4-HMAC-SHA256\n"));
    assert_eq!(signature.signature.len(), 64);

    let http = http_client(&config);
    let mut request = http
        .get(object_url.as_str())
        .header("authorization", &signature.authorization);
    for (name, value) in headers {
        request = request.header(name, value);
    }
    let response = request
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .expect("手工签名请求必须发出");
    assert_eq!(
        response.status(),
        reqwest::StatusCode::OK,
        "真实 AWS 必须接受手工签名"
    );
    let body = response.bytes().await.expect("响应体必须可读");
    assert_eq!(&body[..], b"manual-sigv4-body");

    // authorization_header 纯函数与 sign_request 的 Authorization 输出一致。
    let scope_date = date_stamp(&amz_date);
    let manual = authorization_header(
        &config.access_key_id,
        scope_date,
        &config.region,
        S3_SERVICE,
        &signature.signed_headers,
        &signature.signature,
    );
    assert_eq!(manual, signature.authorization);

    cleanup(&client, &[key]).await;
}
