#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
#![expect(
    clippy::doc_markdown,
    reason = "在线集成测试文档注释包含大量方法与用例名，保持原文便于与清单对照"
)]
//! `S3Client` 真连 AWS S3 或兼容服务。所有用例默认跳过，只能使用专用测试桶。
//!
//! 注入 `FOUNDATIONX_OBJECTX_S3_BUCKET`、`FOUNDATIONX_OBJECTX_S3_ACCESS_KEY_ID`、
//! `FOUNDATIONX_OBJECTX_S3_ACCESS_KEY_SECRET` 后，将 `OBJECTX_LIVE_S3_TEST_BUCKET` 设为同一个测试桶名：
//!
//! ```bash
//! OBJECTX_LIVE_S3_TEST_BUCKET="$FOUNDATIONX_OBJECTX_S3_BUCKET" \
//!   cargo test --locked --test live_s3 -- --ignored --test-threads=1
//! ```
//!
//! AWS 可按需设置 `REGION` 与 `SESSION_TOKEN`（同前缀）。MinIO 设置 `ENDPOINT` 和
//! `FORCE_PATH_STYLE=1`，私有 CA 用 `TLS_CA_FILE`。对于本机明文 HTTP 的 MinIO，流式 PUT
//! 和预签名 PUT 还需 `ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP=1`。
//! 先创建测试桶，并授予桶探测、列举和对象读写删权限。测试对象和清扫范围均限定在
//! `bytechainx-e2e/<pid>-<nanos>/`。若需复用本机配置，可用元仓的
//! `scripts/lib/config-file.mjs --shell-export` 加载专用测试账号 TOML。
//!
//! 覆盖矩阵（公开面 → 执行用例）：
//!
//! - 配置面（`from_env`/`from_toml`/`validate`/`builder`/端点推导/Debug 脱敏）
//!   → `live_config_from_env_toml_builder_and_endpoints`
//! - 建连与探活（`new`/`connect`/`connect_from_env`/`config`/`ping`/`health_check`/
//!   `clone`/`Debug`）→ `live_client_connect_ping_health`
//! - 数据面（`put_object`/`get_object` 流式 + range/`get_object_bytes`/
//!   `head_object`/`delete_object` 幂等 + 404 负向）→
//!   `live_put_get_head_delete_roundtrip`
//! - 批量数据面（`put_objects`/`get_objects` 扇出逐项往返 + `delete_objects`
//!   协议删除与逐键结果合并、range 选项逐项生效）→ `live_batch_objects_roundtrip`
//! - 流式上传（`byte_stream_from_bytes`/`put_object_stream`，含与不带
//!   `content_length`）→ `live_put_object_stream`
//! - 列举（`list_objects_v2` 前缀限定 + 分页 + `max_keys` 收敛；真实 XML 经
//!   `parse_list_objects_v2` 解析）→ `live_list_objects_pagination`
//! - 预签名（`presign_put`/`presign_get`/`presign_url`/`PresignOptions`：裸 PUT /
//!   裸 GET / 篡改签名 403 / 过期签名 403）→ `live_presign_get_put_roundtrip`
//! - SigV4 原语（`sign_request`/`SignRequest`/`Signature`/
//!   `authorization_header` 手工签名被真实服务接受）→
//!   `live_sign_request_manual_roundtrip`
//! - 重试与错误面（`with_retry` 三条路径/`with_retry_deadline` 成功与超时/
//!   `backoff_delay`/`default_retry_config`/`is_retryable`/`is_s3_retryable`/
//!   `S3Error::Display`）→ `live_retry_and_error_surface`
//! - 纯项（`ObjectKey`/`ObjectMeta`/`UploadOptions`/`DownloadOptions` 构建器、
//!   SigV4 纯函数、`build_delete_objects_body`/`parse_delete_objects`、
//!   `parse_list_objects_v2` 纯路径）→ `live_pure_helpers_and_builders`
//! - 批量删除网络面由 `delete_objects` 承载（`Content-MD5` 由 `md-5` 依赖计算），
//!   逐键 XML 断言仍在 `live_pure_helpers_and_builders`；multipart 上传同样
//!   **无公开 API**，故无对应用例。
//! - 清扫兜底 → `z_live_cleanup_sweep_no_residual`（按用例名排序时置于末尾）

#[path = "live_s3/pure.rs"]
mod pure;
#[path = "live_s3/signing.rs"]
mod signing;

use std::cell::Cell;
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::{stream, StreamExt};
use objectx::s3::{
    aws_endpoint_for_region, backoff_delay, default_retry_config, is_s3_retryable, sha256_hex,
    with_retry, with_retry_deadline, DownloadOptions, ObjectKey, RetryConfig, S3Client, S3Config,
    S3ConfigBuilder, S3Error, S3Health, UploadOptions, MAX_LIST_KEYS, S3_SERVICE,
};

/// 当前时刻的纳秒数（用于构造进程内唯一前缀）。
fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("系统时间应晚于 UNIX_EPOCH")
        .as_nanos()
}

/// 清扫前缀包含本次运行的时间戳，避免 PID 复用时碰到以前的对象。
fn run_prefix() -> &'static str {
    static RUN_PREFIX: OnceLock<String> = OnceLock::new();
    RUN_PREFIX.get_or_init(|| format!("bytechainx-e2e/{}-{}/", std::process::id(), nanos()))
}

fn unique_dir(use_case: &str) -> String {
    format!("{}{use_case}/", run_prefix())
}

/// 所有真连请求须经专用测试桶确认。
fn env_config() -> S3Config {
    let config = S3Config::from_env().expect("FOUNDATIONX_OBJECTX_S3_* 必须已注入");
    let test_bucket = std::env::var("OBJECTX_LIVE_S3_TEST_BUCKET")
        .expect("OBJECTX_LIVE_S3_TEST_BUCKET 必须显式指定专用测试桶");
    assert_eq!(config.bucket, test_bucket, "S3 配置必须指向专用测试桶");
    config
}

/// 尽力清理：只删除本用例先拼好变量的自建键。
async fn cleanup(client: &S3Client, keys: &[ObjectKey]) {
    for key in keys {
        let _ = client.delete_object(key).await;
    }
}

/// 列出本进程前缀下的全部键并逐键删除（删除前逐键校验落在本进程前缀内），
/// 返回删除数。
async fn sweep_run_prefix(client: &S3Client) -> usize {
    let mut deleted = 0;
    loop {
        // 从第一页重查，避免中途删除使兼容服务的分页游标失效。
        let page = client
            .list_objects_v2(Some(run_prefix()), None, None)
            .await
            .expect("清扫前的列举必须成功");
        for meta in &page.keys {
            assert!(meta.key.starts_with(run_prefix()), "清扫范围超出本次运行");
            let key = ObjectKey::new(meta.key.as_str()).expect("服务端返回的键必须合法");
            client.delete_object(&key).await.expect("清扫删除必须成功");
            deleted += 1;
        }
        if !page.is_truncated {
            return deleted;
        }
        assert!(!page.keys.is_empty(), "截断的清扫页必须包含对象");
    }
}

/// 配置面：from_env（真实环境变量）/ from_toml / validate / builder / 端点推导与脱敏。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_config_from_env_toml_builder_and_endpoints() {
    let config = env_config();
    assert!(!config.bucket.is_empty(), "环境变量必须提供 bucket");
    assert!(!config.region.is_empty(), "环境变量必须提供 region");
    config.validate().expect("环境变量配置必须通过完整校验");
    if config.endpoint.is_none() {
        assert_eq!(
            config.effective_endpoint(),
            aws_endpoint_for_region(&config.region)
        );
    }
    let bucket_url = config.bucket_url();
    let endpoint = url::Url::parse(&config.effective_endpoint()).expect("合法 endpoint");
    let bucket = url::Url::parse(&bucket_url).expect("合法桶 URL");
    assert_eq!(bucket.scheme(), endpoint.scheme());
    let endpoint_host = endpoint.host_str().expect("端点必须有主机名");
    if config.force_path_style {
        assert_eq!(bucket.host_str(), Some(endpoint_host));
        assert_eq!(bucket.path(), format!("/{}", config.bucket));
    } else {
        assert_eq!(
            bucket.host_str(),
            Some(format!("{}.{endpoint_host}", config.bucket).as_str())
        );
    }
    let endpoint = config.effective_endpoint();
    let key = ObjectKey::new("dir/a b.txt").expect("合法键");
    let object_url = config.object_url(&key);
    assert!(object_url.starts_with(&bucket_url), "{object_url}");
    assert!(object_url.ends_with("/dir/a%20b.txt"), "{object_url}");
    assert_eq!(config.service(), S3_SERVICE);

    // builder 全链：以真实配置重建并覆盖非凭据项。
    let rebuilt = S3ConfigBuilder::from_config(config.clone())
        .max_in_flight(8)
        .max_retries(2)
        .user_agent("s3x-live-e2e/1")
        .build()
        .expect("builder 重建必须成功");
    assert_eq!(rebuilt.bucket, config.bucket);
    assert_eq!(rebuilt.region, config.region);
    assert_eq!(rebuilt.access_key_id, config.access_key_id);
    assert_eq!(rebuilt.access_key_secret, config.access_key_secret);
    assert_eq!(rebuilt.max_in_flight, 8);
    assert_eq!(rebuilt.max_retries, 2);
    assert_eq!(rebuilt.user_agent, "s3x-live-e2e/1");

    // 敏感字段绝不进入 Debug 输出。
    let rendered = format!("{rebuilt:?}");
    assert!(rendered.contains("***"));
    assert!(!rendered.contains(&config.access_key_secret));
    assert!(rendered.contains(&config.access_key_id), "{rendered}");

    // from_toml：真实取值可经 TOML 表达；凭据键必须被拒绝（不回显取值）。
    let toml_text = format!(
        "bucket = \"{}\"\nregion = \"{}\"\nendpoint = \"{}\"\naccess_key_id = \"{}\"\n",
        config.bucket, config.region, endpoint, config.access_key_id
    );
    let parsed = S3Config::from_toml(&toml_text).expect("TOML 解析必须成功");
    assert_eq!(parsed.bucket, config.bucket);
    let full = S3ConfigBuilder::from_config(parsed)
        .access_key_secret(&config.access_key_secret)
        .build()
        .expect("注入凭据后必须通过完整校验");
    full.validate().expect("完整校验必须成功");
    assert!(
        S3Config::from_toml("bucket = \"b\"\naccess_key_secret = \"x\"\n").is_err(),
        "TOML 不得携带 secret"
    );

    // S3Client::new 只做校验与构造（不发网络请求）；config() 返回副本。
    let client = S3Client::new(full).expect("同步构造必须成功");
    assert_eq!(client.config().bucket, config.bucket);
}

/// 建连与探活：connect / connect_from_env / ping / health_check / clone / Debug。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_client_connect_ping_health() {
    let client = S3Client::connect(env_config())
        .await
        .expect("connect 必须成功（不发网络请求）");
    client.ping().await.expect("真实桶 HEAD 探测必须成功");

    let from_env = S3Client::connect_from_env()
        .await
        .expect("connect_from_env 必须成功");
    from_env.ping().await.expect("ping 必须成功");
    assert!(
        from_env
            .bucket_exists()
            .await
            .expect("专用测试桶的 HEAD 必须通过鉴权"),
        "专用测试桶必须已创建"
    );

    let health: S3Health = client.health_check().await.expect("健康检查恒为 Ok");
    assert!(health.healthy, "真实桶必须健康");
    assert_eq!(health.bucket, client.config().bucket);
    assert_eq!(health.endpoint, client.config().effective_endpoint());
    assert!(
        health.latency_ms < 10_000,
        "RTT 应有界: {}ms",
        health.latency_ms
    );

    // Debug 不含 secret；clone 共享同一份配置与连接池。
    let debug = format!("{client:?}");
    assert!(debug.contains(&client.config().bucket), "{debug}");
    assert!(!debug.contains(&client.config().access_key_secret));
    let cloned = client.clone();
    assert_eq!(cloned.config().bucket, client.config().bucket);
    cloned.ping().await.expect("克隆句柄必须同样可用");
}

/// 数据面主链路：put / get（流式 + range）/ get_object_bytes / head / delete，
/// 附 404 负向与幂等删除。对象键全部先拼好变量。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_put_get_head_delete_roundtrip() {
    let client = S3Client::connect(env_config())
        .await
        .expect("connect 必须成功");
    let dir = unique_dir("roundtrip");
    let key_str = format!("{dir}a.txt");
    let key_missing_str = format!("{dir}missing.txt");
    let key = ObjectKey::new(&key_str).expect("合法键");
    let key_missing = ObjectKey::new(&key_missing_str).expect("合法键");

    // put：content_type + 自定义元数据 + 存储类别（服务端真实接受并入库）。
    let body = Bytes::from_static(b"bytechainx-e2e-roundtrip-0123456789");
    let options = UploadOptions::default()
        .with_content_type("text/plain")
        .with_storage_class("STANDARD")
        .push_metadata("team", "bytechainx-e2e");
    let put_meta = client
        .put_object(&key, body.clone(), &options)
        .await
        .expect("上传必须成功");
    assert_eq!(put_meta.key, key_str);
    assert_eq!(put_meta.size, u64::try_from(body.len()).unwrap_or(u64::MAX));
    assert!(put_meta.etag.is_some(), "上传响应必须带 ETag");
    assert_eq!(put_meta.content_type.as_deref(), Some("text/plain"));

    // head：ETag / last_modified / content_type / size 与上传一致。
    let head = client.head_object(&key).await.expect("HEAD 必须成功");
    assert_eq!(head.key, key_str);
    assert_eq!(head.size, u64::try_from(body.len()).unwrap_or(u64::MAX));
    assert_eq!(head.etag, put_meta.etag);
    assert!(head.last_modified.is_some(), "HEAD 必须返回 Last-Modified");
    assert_eq!(head.content_type.as_deref(), Some("text/plain"));

    // get 全量：元数据 + 字节流逐块消费（流结束后可重复 poll 由单测覆盖）。
    let (meta, mut stream) = client
        .get_object(&key, &DownloadOptions::default())
        .await
        .expect("下载必须成功");
    assert_eq!(meta.key, key_str);
    assert_eq!(meta.size, u64::try_from(body.len()).unwrap_or(u64::MAX));
    assert_eq!(meta.etag, put_meta.etag);
    let mut collected = Vec::new();
    while let Some(chunk) = stream.next().await {
        collected.extend_from_slice(&chunk.expect("流式读取不得出错"));
    }
    assert_eq!(collected, body.to_vec());

    // get_object_bytes：便捷读全量，逐字节一致。
    let bytes = client.get_object_bytes(&key).await.expect("读全量必须成功");
    assert_eq!(bytes, body);

    // range 下载：bytes=2-5 → 闭区间 4 字节，与请求体的第 2..=5 字节一致。
    let (_, mut range_stream) = client
        .get_object(&key, &DownloadOptions::with_range(2, 5))
        .await
        .expect("范围下载必须成功");
    let mut ranged = Vec::new();
    while let Some(chunk) = range_stream.next().await {
        ranged.extend_from_slice(&chunk.expect("范围流不得出错"));
    }
    assert_eq!(ranged.as_slice(), &body[2..=5]);

    // 负向：缺失对象 → Backend 404 / NoSuchKey（真实错误体经 parse_error_code_message
    // 解析），且不可重试；head 同样报错。
    let error = client
        .get_object_bytes(&key_missing)
        .await
        .expect_err("缺失对象必须报错");
    match &error {
        S3Error::Backend { status, code, .. } => {
            assert_eq!(*status, 404);
            assert_eq!(code.as_deref(), Some("NoSuchKey"), "{error}");
        }
        other => panic!("意外的错误类型: {other:?}"),
    }
    assert!(!error.is_retryable());
    assert!(
        client.head_object(&key_missing).await.is_err(),
        "HEAD 缺失对象必须报错"
    );

    // delete：先删存在的键，再验证幂等（S3 对缺失键同样返回成功）。
    client.delete_object(&key).await.expect("删除必须成功");
    client.delete_object(&key).await.expect("删除必须幂等");
    assert!(
        client.get_object_bytes(&key).await.is_err(),
        "删除后不得再读到"
    );

    cleanup(&client, &[key, key_missing]).await;
}

/// 批量数据面：`put_objects` / `get_objects` 扇出逐项往返 + `delete_objects`
/// 协议删除与逐键结果合并。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_batch_objects_roundtrip() {
    let client = S3Client::connect(env_config())
        .await
        .expect("connect 必须成功");
    let dir = unique_dir("batch");
    let names = ["a.txt", "b.txt", "c.txt"];
    let keys: Vec<ObjectKey> = names
        .iter()
        .map(|name| ObjectKey::new(format!("{dir}{name}")).expect("合法键"))
        .collect();
    let bodies: Vec<Bytes> = names
        .iter()
        .enumerate()
        .map(|(index, _)| Bytes::from(format!("batch payload {index}").into_bytes()))
        .collect();
    let items: Vec<(ObjectKey, Bytes)> = keys.iter().cloned().zip(bodies.iter().cloned()).collect();

    let puts = client.put_objects(&items, &UploadOptions::default()).await;
    assert_eq!(puts.len(), keys.len());
    for (item, (key, body)) in puts.iter().zip(items.iter()) {
        assert_eq!(item.key, key.as_str());
        let meta = item.result.as_ref().expect("批量 put 必须成功");
        assert_eq!(meta.size, u64::try_from(body.len()).unwrap_or(u64::MAX));
    }

    let gets = client.get_objects(&keys, &DownloadOptions::default()).await;
    assert_eq!(gets.len(), keys.len());
    for (item, body) in gets.iter().zip(bodies.iter()) {
        let (_, fetched) = item.result.as_ref().expect("批量 get 必须成功");
        assert_eq!(fetched, body);
    }

    // range 选项对批量逐项生效：bytes=0-3 → 闭区间 4 字节。
    let ranged = client
        .get_objects(&keys, &DownloadOptions::with_range(0, 3))
        .await;
    for (item, body) in ranged.iter().zip(bodies.iter()) {
        let (_, fetched) = item.result.as_ref().expect("范围批量 get 必须成功");
        assert_eq!(fetched.as_ref(), &body[..4]);
    }

    let deleted = client
        .delete_objects(&keys)
        .await
        .expect("批量删除必须成功");
    assert_eq!(deleted.deleted.len(), keys.len());
    assert!(deleted.errors.is_empty(), "逐键错误必须为空: {deleted:?}");
    for key in &keys {
        assert!(
            client.get_object_bytes(key).await.is_err(),
            "批量删除后不得再读到 {key}"
        );
    }

    cleanup(&client, &keys).await;
}

/// 流式上传：带 Content-Length 验证 SHA-256 与 ETag，未知长度按服务端响应验证。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_put_object_stream() {
    let client = S3Client::connect(env_config())
        .await
        .expect("connect 必须成功");
    let dir = unique_dir("stream");
    let key_str = format!("{dir}blob.bin");
    let key_chunked_str = format!("{dir}chunked.bin");
    let key = ObjectKey::new(&key_str).expect("合法键");
    let key_chunked = ObjectKey::new(&key_chunked_str).expect("合法键");

    // 三个连续数据块走一次 PUT，并在读回后独立校验大小、ETag 和 SHA-256。
    let payload = Bytes::from(vec![7u8; 64 * 1024]);
    let expected_size = u64::try_from(payload.len()).expect("长度可表示为 u64");
    let chunks = [
        payload.slice(..8192),
        payload.slice(8192..32768),
        payload.slice(32768..),
    ];
    let meta = client
        .put_object_stream(
            &key,
            Box::pin(stream::iter(chunks.map(Ok))),
            &UploadOptions::default().with_content_type("application/octet-stream"),
            Some(expected_size),
        )
        .await
        .expect("流式上传必须成功");
    assert_eq!(meta.size, expected_size);
    assert!(meta.etag.is_some());
    let head = client.head_object(&key).await.expect("流式对象 HEAD");
    assert_eq!(head.etag, meta.etag);
    assert_eq!(head.size, expected_size);
    let downloaded = client.get_object_bytes(&key).await.expect("下载必须成功");
    assert_eq!(sha256_hex(&downloaded), sha256_hex(&payload));

    let chunked = Bytes::from_static(b"chunked-body");
    let result = client
        .put_object_stream(
            &key_chunked,
            Box::pin(stream::once(std::future::ready(Ok(chunked.clone())))),
            &UploadOptions::default(),
            None,
        )
        .await;
    match result {
        Ok(meta) => {
            assert_eq!(meta.size, 0, "0 表示调用方未提供长度");
            assert_eq!(
                client
                    .get_object_bytes(&key_chunked)
                    .await
                    .expect("读回无长度上传"),
                chunked
            );
        }
        Err(S3Error::Backend {
            status: 411 | 501, ..
        }) => {
            assert!(matches!(
                client.head_object(&key_chunked).await,
                Err(S3Error::Backend { status: 404, .. })
            ));
        }
        Err(error) => panic!("不带 Content-Length 的 PUT 返回非预期错误：{error:?}"),
    }

    cleanup(&client, &[key, key_chunked]).await;
}

/// ListObjectsV2：前缀限定 + max_keys=1 分页翻完 + max_keys 超界收敛；
/// 真实响应 XML 经 crate 内的 parse_list_objects_v2 解码返回。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_list_objects_pagination() {
    let client = S3Client::connect(env_config())
        .await
        .expect("connect 必须成功");
    let dir = unique_dir("list");
    let names = ["a.txt", "b.txt", "c.txt"];
    let mut keys = Vec::new();
    for (i, name) in names.iter().enumerate() {
        let key_str = format!("{dir}{name}");
        let key = ObjectKey::new(&key_str).expect("合法键");
        client
            .put_object(
                &key,
                Bytes::from(format!("page-{i}")),
                &UploadOptions::default(),
            )
            .await
            .expect("预置对象必须成功");
        keys.push(key);
    }

    // 分页：每页 1 条，沿 continuation token 翻到 is_truncated=false。
    let mut seen: Vec<String> = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page = client
            .list_objects_v2(Some(&dir), token.as_deref(), Some(1))
            .await
            .expect("列举必须成功");
        assert!(page.keys.len() <= 1, "max_keys=1 时每页至多 1 条");
        for meta in &page.keys {
            assert!(
                meta.key.starts_with(&dir),
                "只允许看到自己前缀内的键: {}",
                meta.key
            );
            seen.push(meta.key.clone());
        }
        if !page.is_truncated {
            assert!(page.next_continuation_token.is_none());
            break;
        }
        token = Some(page.next_continuation_token.expect("截断页必须提供游标"));
    }
    let mut expected: Vec<String> = names.iter().map(|name| format!("{dir}{name}")).collect();
    expected.sort();
    seen.sort();
    assert_eq!(seen, expected, "分页累计必须不重不漏");

    // max_keys 超界值由 crate 收敛到 MAX_LIST_KEYS 后服务端接受。
    let big = client
        .list_objects_v2(Some(&dir), None, Some(MAX_LIST_KEYS + 5))
        .await
        .expect("超界 max_keys 必须被收敛后接受");
    assert!(big.keys.len() <= names.len());
    assert!(big.keys.iter().all(|meta| meta.key.starts_with(&dir)));

    cleanup(&client, &keys).await;
}

/// 重试与错误面：with_retry 三条路径（成功 / 不可重试即停 / 可重试到上限）、
/// with_retry_deadline 成功与超时、backoff_delay / default_retry_config /
/// is_retryable / is_s3_retryable / S3Error::Display。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn live_retry_and_error_surface() {
    let client = S3Client::connect(env_config())
        .await
        .expect("connect 必须成功");
    let dir = unique_dir("retry");
    let key_str = format!("{dir}probe.txt");
    let key_missing_str = format!("{dir}missing.txt");
    let key = ObjectKey::new(&key_str).expect("合法键");
    let key_missing = ObjectKey::new(&key_missing_str).expect("合法键");
    client
        .put_object(
            &key,
            Bytes::from_static(b"retry-probe"),
            &UploadOptions::default(),
        )
        .await
        .expect("预置对象必须成功");

    let fast = RetryConfig::new(3, 1).with_jitter_ratio(0.0);
    assert!(fast.validate().is_ok());

    // 成功路径读取已签名上传的对象，避免将探活的权限容忍误判成凭据有效。
    let readback = with_retry(&fast, "live-get", || async {
        client.get_object_bytes(&key).await
    })
    .await
    .expect("with_retry 成功路径必须成功");
    assert_eq!(readback, Bytes::from_static(b"retry-probe"));

    // 不可重试错误（真实 404）：立即返回，只尝试一次。
    let attempts_404 = Cell::new(0u32);
    let result = with_retry(&fast, "live-404", || {
        attempts_404.set(attempts_404.get() + 1);
        async { client.get_object_bytes(&key_missing).await }
    })
    .await;
    assert!(result.is_err(), "缺失对象必须报错");
    assert_eq!(attempts_404.get(), 1, "不可重试错误必须只尝试一次");

    // 可重试错误：重试到上限后返回最后错误。
    let attempts_flaky = Cell::new(0u32);
    let result = with_retry(&fast, "live-flaky", || {
        attempts_flaky.set(attempts_flaky.get() + 1);
        async { Err::<Bytes, S3Error>(S3Error::Connection("模拟瞬时故障".to_owned())) }
    })
    .await;
    assert!(matches!(result, Err(S3Error::Connection(_))));
    assert_eq!(
        attempts_flaky.get(),
        fast.max_attempts,
        "可重试错误必须重试到上限"
    );

    // with_retry_deadline：成功路径。
    with_retry_deadline(&fast, "live-ping-dl", Duration::from_secs(30), || async {
        client.ping().await
    })
    .await
    .expect("deadline 内必须成功");

    // 挂起的操作由 deadline 取消，断言与时钟分辨率及网络延迟无关。
    let error = with_retry_deadline(
        &fast,
        "live-timeout",
        Duration::from_millis(5),
        std::future::pending::<Result<Bytes, S3Error>>,
    )
    .await
    .expect_err("挂起的操作必须超时");
    assert!(matches!(error, S3Error::Timeout(_)), "{error:?}");

    // 纯函数顺带断言：退避封顶、默认配置有效、可重试判定。
    let default = default_retry_config();
    assert!(default.validate().is_ok());
    assert!(backoff_delay(&default, 1) <= Duration::from_millis(default.max_delay_ms));
    assert!(backoff_delay(&default, u32::MAX) <= Duration::from_millis(default.max_delay_ms));
    assert!(is_s3_retryable(&S3Error::Connection("x".into())));
    assert!(!is_s3_retryable(&S3Error::Config("x".into())));

    // 真实 404 错误：is_retryable 判永久故障；Display 含状态码与错误码、不含 secret。
    let not_found = client
        .get_object_bytes(&key_missing)
        .await
        .expect_err("缺失对象必须报错");
    assert!(!is_s3_retryable(&not_found));
    assert!(!not_found.is_retryable());
    let rendered = not_found.to_string();
    assert!(rendered.contains("404"), "{rendered}");
    assert!(rendered.contains("NoSuchKey"), "{rendered}");
    assert!(!rendered.contains(&client.config().access_key_secret));

    cleanup(&client, &[key, key_missing]).await;
}

/// 收尾清扫：列出本进程前缀下的全部键逐键删除，复查断言无残留。
#[tokio::test]
#[ignore = "需要真实 AWS S3 与 FOUNDATIONX_OBJECTX_S3_* 环境变量"]
async fn z_live_cleanup_sweep_no_residual() {
    let client = S3Client::connect(env_config())
        .await
        .expect("connect 必须成功");
    let deleted = sweep_run_prefix(&client).await;

    let leftover = client
        .list_objects_v2(Some(run_prefix()), None, Some(1))
        .await
        .expect("复查列举必须成功");
    assert!(
        leftover.keys.is_empty() && !leftover.is_truncated,
        "清扫后不得有残留（本次清扫删除 {deleted} 个对象）"
    );
}
