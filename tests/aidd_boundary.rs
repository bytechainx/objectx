#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
#![expect(
    clippy::doc_markdown,
    reason = "文件头含机器解析的 AIDD 元数据行，需保持原文不插入反引号"
)]
//! AIDD 对抗 / 边界用例（特性 002），合并自 oss_aidd_boundary.rs 与 s3_aidd_boundary.rs，minio 边界见 mod minio。
//!
//! // AIDD: secret 经 Debug/错误/预签名 URL 三条路径不外泄 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §4 凭据脱敏 | 结论=保留
//! // AIDD: 远程明文 HTTP endpoint | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §4 强制 HTTPS | 结论=保留
//! // AIDD: ObjectKey 路径穿越与超长 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 对象键校验 | 结论=保留
//! // AIDD: 超限对象大小 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 资源上界 | 结论=保留
//! // AIDD: 鉴权降级文案多形态 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §4 4xx 不重试 | 结论=保留
//! // AIDD: 不可达端点与已关闭客户端 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 超时/生命周期 | 结论=保留
//! // AIDD: 签名向量与资源归一 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 单一签名入口 | 结论=保留
//! // AIDD: 分片切分边界 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 split_parts 唯一 | 结论=保留
//! // AIDD: 对象键 1024/1025 字节与 Unicode 边界 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 键上限 | 结论=保留
//! // AIDD: 桶名 2/3/63/64 字节边界 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 桶名约束 | 结论=保留
//! // AIDD: 预签名有效期极值 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 有效期收敛 | 结论=保留
//! // AIDD: 凭据四出口不外泄 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §4 凭据脱敏 | 结论=保留
//! // AIDD: 服务端超长错误消息 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 错误截断 | 结论=保留
//! // AIDD: 瞬时错误码优先于状态码 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 重试分类 | 结论=保留
//! // AIDD: 不可达端点数据面 fail-closed | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §4 鉴权/连通语义 | 结论=保留
//! // AIDD: 百分号编码与规范化 URI | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 编码规则 | 结论=保留
//! // AIDD: MinioConfig Debug 不回显 access_key_secret | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §4 凭据脱敏 | 结论=保留
//! // AIDD: MinioConfig 非法数值/布尔环境变量 fail-closed | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §2 配置加载语义 | 结论=保留
//! // AIDD: MinioConfig::from_toml 拒绝凭据字段 | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §4 凭据注入 | 结论=保留
//! // AIDD: 批量删除非法 key 前置 fail-closed | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §2 批量数据面约定 | 结论=保留
//! // AIDD: OssPool 批量统计不双计 | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §2 统计与连接池 | 结论=保留

mod oss {
    use std::time::Duration;

    use bytes::Bytes;
    use objectx::oss::{
        canonicalized_resource, presign_url, sign_v1, split_parts, ObjectKey, OssClient, OssConfig,
        OssError, PresignOptions, MAX_OBJECT_KEY_BYTES,
    };

    fn builder() -> objectx::oss::OssConfigBuilder {
        OssConfig::builder()
            .bucket("demo-bucket")
            .access_key_id("LTAI5tExample")
            .access_key_secret("super-secret-value")
    }

    /// 对抗：secret 只进签名计算——Debug、错误消息、预签名 URL 三条出口都不得回显。
    #[test]
    fn secret_never_leaks_from_any_surface() {
        let config = builder()
            .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
            .security_token("sts-token-value")
            .build()
            .unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains("super-secret-value"), "{debug}");
        assert!(!debug.contains("sts-token-value"), "{debug}");

        let client = OssClient::new(config).expect("客户端");
        let url = client
            .presign_url("dir/object.txt", &PresignOptions::default())
            .expect("预签名");
        assert!(!url.contains("super-secret-value"), "{url}");
        assert!(url.contains("Signature="), "{url}");

        // 错误消息不携带 secret 字段名之外的任何凭据内容。
        for error in [
            OssError::Connection("oss GET network: connection reset".into()),
            OssError::Backend("HTTP 403".into()),
            OssError::Config("bad".into()),
        ] {
            let rendered = error.to_string();
            assert!(!rendered.contains("super-secret-value"), "{rendered}");
        }
    }

    /// 对抗：远程明文 HTTP 必须 fail-closed；loopback HTTP 是唯一例外。
    /// 预签名 URL 更严格——一律要求 `https://`。
    #[test]
    fn plain_http_is_rejected_outside_loopback() {
        for endpoint in ["http://oss.example.com", "http://10.0.0.1:9000"] {
            assert!(
                builder().endpoint(endpoint).build().is_err(),
                "{endpoint} 必须拒绝"
            );
        }
        for endpoint in ["http://localhost:9000", "http://127.0.0.1:9000"] {
            builder()
                .endpoint(endpoint)
                .build()
                .unwrap_or_else(|error| panic!("{endpoint} 应允许：{error}"));
        }

        let error = presign_url(
            "http://localhost:9000",
            "demo-bucket",
            "k",
            "id",
            "sec",
            &PresignOptions::default(),
        )
        .expect_err("预签名不接受明文 HTTP");
        assert!(matches!(error, OssError::Config(_)));
        assert!(error.to_string().contains("https"), "{error}");
    }

    /// 对抗：对象键是唯一入口，路径穿越 / 超长 / 控制字符 / 前导斜杠全部拒绝。
    #[test]
    fn object_key_rejects_traversal_and_oversized_input() {
        let too_long = "k".repeat(MAX_OBJECT_KEY_BYTES + 1);
        for bad in [
            "",
            "   ",
            "/leading",
            "..",
            "a/../../etc/passwd",
            "line\nbreak",
            "ansi\u{1b}[31m",
            too_long.as_str(),
        ] {
            assert!(ObjectKey::new(bad).is_err(), "非法 key {bad:?} 必须拒绝");
        }
        // 合法键：保留原样（含非 ASCII 与空白以外的字符）。
        let ok = ObjectKey::new("dir/子目录/object v1.txt").expect("合法键");
        assert_eq!(ok.as_str(), "dir/子目录/object v1.txt");
    }

    /// 对抗：对象大小超过配置上限时在发请求前拒绝，且归类为不可重试的本地配置错误。
    #[tokio::test]
    async fn oversized_object_is_rejected_before_network() {
        let client = OssClient::new(
            builder()
                .endpoint("http://localhost:1") // 必然不可达；请求若发出则错误类型会是 Connection/Timeout
                .max_object_bytes(8)
                .max_buffer_bytes(16)
                .build()
                .unwrap(),
        )
        .unwrap();

        let error = client
            .put_object("k", Bytes::from(vec![0_u8; 9]))
            .await
            .expect_err("超限必须拒绝");
        assert!(matches!(error, OssError::Config(_)), "{error:?}");
        assert!(!error.is_retryable(), "本地校验错误不可重试");

        // 恰好等于上限：允许（会走到网络层，因此以网络失败告终，但不是 Config）。
        let error = client
            .put_object("k", Bytes::from(vec![0_u8; 8]))
            .await
            .expect_err("端点不可达");
        assert!(!matches!(error, OssError::Config(_)), "{error:?}");
    }

    /// 对抗：鉴权/权限文案有多种形态，大小写不同也必须判为不可重试。
    #[test]
    fn auth_failure_never_retries() {
        for message in [
            "oss GET auth/forbidden status=403",
            "HTTP unauthorized",
            "403 Forbidden",
            "FORBIDDEN",
            "Auth/Forbidden",
        ] {
            let error = OssError::Connection(message.into());
            assert!(!error.is_retryable(), "{message} 不得重试");
        }
        // 非鉴权的连接类错误仍可重试。
        assert!(OssError::Connection("oss PUT server status=503".into()).is_retryable());
    }

    /// 对抗：不可达端点是「可重试的瞬时故障」，已关闭客户端是「本地生命周期拒绝」——
    /// 两者分类必须区分，不能合并成同一个错误。
    #[tokio::test]
    async fn unreachable_and_closed_client_are_distinct() {
        let unreachable = OssClient::new(builder().endpoint("http://localhost:1").build().unwrap())
            .expect("构造不联网");
        let error = unreachable.ping().await.expect_err("不可达必须失败");
        assert!(
            matches!(error, OssError::Connection(_) | OssError::Timeout(_)),
            "{error:?}"
        );
        assert!(error.is_retryable(), "网络故障可重试");

        let closed = OssClient::new(builder().endpoint("http://localhost:1").build().unwrap())
            .expect("构造不联网");
        closed.close();
        assert!(closed.is_closed());
        let error = closed.ping().await.expect_err("关闭后必须拒绝");
        assert!(matches!(error, OssError::Unsupported(_)), "{error:?}");
        assert!(!error.is_retryable(), "本地拒绝不可重试");
        assert!(closed.get_object("k").await.is_err());
        assert!(closed.delete_object("k").await.is_err());
        // 批量数据面同样 fail-closed：扇出逐项落 Err，delete_objects 整体 Err。
        let puts = closed
            .put_objects(
                &[("k", Bytes::from_static(b"x"))],
                &objectx::oss::UploadOptions::default(),
            )
            .await;
        assert!(puts[0].result.is_err());
        let gets = closed.get_objects(&["k"]).await;
        assert!(gets[0].result.is_err());
        assert!(closed.delete_objects(&["k"]).await.is_err());
        let health = closed.health_check().await;
        assert!(health.is_err(), "生命周期拒绝必须 Err 而不是「不可用」结论");
    }

    /// 对抗：签名向量（HMAC-SHA1）与资源规范化——空 key、前导斜杠、子资源排序。
    #[test]
    fn sign_v1_vector_and_resource_normalization() {
        assert_eq!(
            sign_v1(
                "secret",
                "PUT",
                "",
                "application/octet-stream",
                "Thu, 01 Jan 1970 00:00:00 GMT",
                "",
                "/bucket/key",
            ),
            "i2eNP/BLD/pc/CxWss90UYPvKI4="
        );

        // 空 key 归一到 bucket 根；前导 `/` 被归一掉，不会产生 `//`。
        assert_eq!(canonicalized_resource("b", ""), "/b/");
        assert_eq!(canonicalized_resource("b", "/k"), "/b/k");
        assert_eq!(canonicalized_resource("b", "//k"), "/b/k");

        // 方法参与签名：GET 与 PUT 的同资源签名必须不同。
        let resource = canonicalized_resource("b", "k");
        assert_ne!(
            sign_v1("s", "GET", "", "", "d", "", &resource),
            sign_v1("s", "PUT", "", "", "d", "", &resource)
        );
    }

    /// 对抗：分片切分的空输入 / 零分片 / 超大分片边界，且不产生空片。
    #[test]
    fn split_parts_boundaries() {
        assert!(split_parts(b"", 4).is_empty(), "空数据不得产生分片");
        assert_eq!(split_parts(b"abc", 0).len(), 1, "part_size=0 按整段单片");
        assert_eq!(split_parts(b"abc", 3).len(), 1);
        assert_eq!(split_parts(b"abc", 4).len(), 1, "分片大于数据时单片");
        assert_eq!(split_parts(b"abcdef", 2).len(), 3);
        assert_eq!(
            split_parts(b"abcdef", 4)
                .iter()
                .map(|part| part.len())
                .collect::<Vec<_>>(),
            vec![4, 2]
        );

        // 预签名默认有效期是 1 小时，且方法参与签名。
        let options = PresignOptions::default();
        assert_eq!(options.method, "GET");
        assert_eq!(options.expires, Duration::from_secs(3600));
        let put = PresignOptions {
            method: "PUT".into(),
            ..PresignOptions::default()
        };
        let get_url =
            presign_url("https://oss.example.com", "b", "k", "id", "sec", &options).unwrap();
        let put_url = presign_url("https://oss.example.com", "b", "k", "id", "sec", &put).unwrap();
        assert_ne!(get_url, put_url, "方法不同则签名必须不同");
    }

    #[tokio::test]
    async fn batch_delete_invalid_key_fail_closed() {
        let cfg = OssConfig::builder()
            .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
            .bucket("demo-bucket")
            .access_key_id("id")
            .access_key_secret("sec")
            .build()
            .expect("config");
        let client = OssClient::new(cfg).expect("client");
        let err = client
            .delete_objects(&["ok.txt", "bad\nkey"])
            .await
            .expect_err("控制字符 key 必须前置 fail-closed");
        assert!(matches!(err, OssError::Config(_)), "{err:?}");
    }

    #[tokio::test]
    async fn oss_pool_batch_stats_no_double_count() {
        let cfg = OssConfig::builder()
            .endpoint("http://localhost:1")
            .bucket("demo-bucket")
            .access_key_id("id")
            .access_key_secret("sec")
            .build()
            .expect("config");
        let pool = objectx::oss::OssPool::new(cfg).expect("pool");
        pool.close();
        let puts = pool
            .put_objects(
                &[
                    ("k1", Bytes::from_static(b"1")),
                    ("k2", Bytes::from_static(b"2")),
                ],
                &objectx::oss::UploadOptions::default(),
            )
            .await;
        assert_eq!(puts.len(), 2);
        assert!(puts
            .iter()
            .all(|item| matches!(item.result, Err(OssError::Unsupported(_)))));
        let stats = pool.stats();
        assert_eq!(stats.puts_ok, 0);
        assert_eq!(stats.puts_err, 2, "2 项失败不得被外层再加 1 次：{stats:?}");
    }
}

mod s3 {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    use objectx::s3::{
        canonical_query_string, canonical_uri_for_key, percent_encode, presign_get, sha256_hex,
        DownloadOptions, ObjectKey, S3Client, S3Config, S3Error, SignRequest, UploadOptions,
        EMPTY_PAYLOAD_SHA256, HARD_MAX_PRESIGN_EXPIRES_SECS, MAX_BUCKET_NAME_LEN,
        MAX_ERROR_MESSAGE_CHARS, MAX_OBJECT_KEY_BYTES, MAX_RETRY_ATTEMPTS, UNSIGNED_PAYLOAD,
    };

    const AK_ID: &str = "AKIAIOSFODNN7EXAMPLE";
    const AK_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

    fn builder() -> objectx::s3::S3ConfigBuilder {
        S3Config::builder()
            .bucket("examplebucket")
            .access_key_id(AK_ID)
            .access_key_secret(AK_SECRET)
    }

    fn config(endpoint: &str) -> S3Config {
        builder()
            .endpoint(endpoint)
            .force_path_style(true)
            .request_timeout(Duration::from_millis(300))
            .connect_timeout(Some(Duration::from_millis(300)))
            .max_retries(1)
            .build()
            .expect("测试配置必须有效")
    }

    /// 起一个本地一次性 HTTP 服务，最多处理 `connections` 个请求，返回 `http://addr`。
    fn serve(status_line: &'static str, body: &'static str, connections: usize) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("绑定本地端口必须成功");
        let addr = listener.local_addr().expect("读取本地地址");
        let _server = std::thread::spawn(move || {
            for _ in 0..connections {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                let mut buffer = [0_u8; 2048];
                let _ = stream.read(&mut buffer);
                let response = format!(
                    "{status_line}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            }
        });
        format!("http://{addr}")
    }

    /// 边界：对象键的字节上界是闭区间，且 Unicode 按字节计数。
    #[test]
    fn object_key_byte_boundaries() {
        let exactly_max = "k".repeat(MAX_OBJECT_KEY_BYTES);
        let key = ObjectKey::new(exactly_max).expect("1024 字节必须合法");
        assert_eq!(key.as_str().len(), MAX_OBJECT_KEY_BYTES);

        let too_long = "k".repeat(MAX_OBJECT_KEY_BYTES + 1);
        assert!(ObjectKey::new(too_long).is_err(), "1025 字节必须拒绝");

        // 多字节字符按 UTF-8 字节数计数：342 个 3 字节字符 = 1026 字节 > 1024。
        let multibyte_overflow = "中".repeat(MAX_OBJECT_KEY_BYTES / 3 + 1);
        assert!(
            ObjectKey::new(multibyte_overflow).is_err(),
            "多字节字符必须按字节数判定"
        );
        assert!(ObjectKey::new("中".repeat(300)).is_ok(), "900 字节合法");

        for bad in ["", "/a", "..", "a/../b", "a\nb", "a\u{0}b"] {
            assert!(ObjectKey::new(bad).is_err(), "{bad:?} 必须拒绝");
        }
    }

    /// 边界：桶名长度闭区间 3..=63，且形态受校验。
    #[test]
    fn bucket_name_boundaries() {
        let with_bucket = |bucket: String| {
            builder()
                .bucket(bucket)
                .build()
                .map(|config| config.bucket.len())
        };
        assert!(with_bucket("ab".to_owned()).is_err(), "2 字节过短");
        assert_eq!(with_bucket("abc".to_owned()).unwrap(), 3);
        assert_eq!(with_bucket("a".repeat(MAX_BUCKET_NAME_LEN)).unwrap(), 63);
        assert!(
            with_bucket("a".repeat(MAX_BUCKET_NAME_LEN + 1)).is_err(),
            "64 字节过长"
        );
        // 形态：不允许大写与下划线（S3 桶名规则）。
        assert!(with_bucket("Bad_Bucket".to_owned()).is_err());
    }

    /// 对抗：预签名有效期的两端极值必须被收敛，而不是原样透传。
    #[test]
    fn presign_expiry_extremes_are_converged() {
        let config = builder().build().expect("AWS 默认端点");
        let key = ObjectKey::new("k").expect("合法键");
        let expires_of = |url: String| -> u64 {
            url::Url::parse(&url)
                .expect("URL 合法")
                .query_pairs()
                .find(|(name, _)| name == "X-Amz-Expires")
                .map(|(_, value)| value.parse::<u64>().expect("数字"))
                .expect("必须含 X-Amz-Expires")
        };
        assert_eq!(expires_of(presign_get(&config, &key, 0).unwrap()), 1);
        assert_eq!(
            expires_of(presign_get(&config, &key, u64::MAX).unwrap()),
            HARD_MAX_PRESIGN_EXPIRES_SECS
        );
        assert_eq!(expires_of(presign_get(&config, &key, 1).unwrap()), 1);
        assert_eq!(
            expires_of(presign_get(&config, &key, HARD_MAX_PRESIGN_EXPIRES_SECS).unwrap()),
            HARD_MAX_PRESIGN_EXPIRES_SECS
        );
    }

    /// 对抗：secret / session token 不得从 Debug、TOML、URL、`SignRequest` 四条出口外泄。
    #[test]
    fn credentials_never_leak_from_any_surface() {
        let config = builder()
            .session_token("session-token-value")
            .build()
            .unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains(AK_SECRET), "{debug}");
        assert!(!debug.contains("session-token-value"), "{debug}");
        // Access Key ID 非敏感，按文档保持可读（只有 secret 与 token 脱敏）。
        assert!(debug.contains(AK_ID), "{debug}");
        assert!(debug.contains("***"), "{debug}");

        for line in [
            "bucket = \"examplebucket\"\naccess_key_secret = \"leaked-secret-value\"\n",
            "bucket = \"examplebucket\"\nsession_token = \"leaked-token-value\"\n",
        ] {
            let error = S3Config::from_toml(line).expect_err("敏感键必须拒绝");
            let rendered = error.to_string();
            assert!(!rendered.contains("leaked-secret-value"), "{rendered}");
            assert!(!rendered.contains("leaked-token-value"), "{rendered}");
        }

        // 预签名 URL 携带会话令牌（这是它能被第三方使用的必要条件），但绝不携带 secret。
        let url = presign_get(&config, &key_for("k"), 60).unwrap();
        assert!(!url.contains(AK_SECRET), "{url}");
        assert!(
            url.contains("X-Amz-Security-Token=session-token-value"),
            "{url}"
        );

        // `SignRequest` 的 Debug 固定渲染 secret 为 `***`。
        let request = SignRequest {
            method: "GET",
            canonical_uri: "/k",
            query: &[],
            headers: &[("host", "examplebucket.s3.us-east-1.amazonaws.com")],
            payload_hash: UNSIGNED_PAYLOAD,
            amz_date: "20130524T000000Z",
            region: "us-east-1",
            service: objectx::s3::S3_SERVICE,
            access_key_id: AK_ID,
            secret_access_key: AK_SECRET,
        };
        let rendered = format!("{request:?}");
        assert!(!rendered.contains(AK_SECRET), "{rendered}");
        assert!(rendered.contains("***"), "{rendered}");
    }

    fn key_for(value: &str) -> ObjectKey {
        ObjectKey::new(value).expect("合法键")
    }

    /// 对抗：服务端返回超长错误消息时必须按上限截断，不得把整段响应灌进日志。
    #[tokio::test]
    async fn oversized_error_message_is_truncated() {
        let body: &'static str = Box::leak(
            format!(
                "<Error><Code>AccessDenied</Code><Message>{}</Message></Error>",
                "M".repeat(MAX_ERROR_MESSAGE_CHARS * 2)
            )
            .into_boxed_str(),
        );
        let endpoint = serve("HTTP/1.1 403 Forbidden", body, 2);
        let client = S3Client::new(config(&endpoint)).expect("同步构造");
        let error = client
            .get_object_bytes(&key_for("k"))
            .await
            .expect_err("403 必须失败");
        match &error {
            S3Error::Backend {
                status, message, ..
            } => {
                assert_eq!(*status, 403);
                let length = message.chars().count();
                assert!(
                    length <= MAX_ERROR_MESSAGE_CHARS + 1,
                    "错误消息必须被截断，实际 {length} 字符"
                );
            }
            other => panic!("意外的错误类型: {other:?}"),
        }
    }

    /// 对抗：重试判定必须「错误码优先于状态码」，否则 AWS 的 `RequestTimeout`（HTTP 400）会被漏判。
    #[test]
    fn retry_classification_prefers_error_code() {
        let backend = |status: u16, code: Option<&str>| S3Error::Backend {
            status,
            code: code.map(str::to_owned),
            message: "m".to_owned(),
        };

        assert!(backend(400, Some("RequestTimeout")).is_retryable());
        assert!(backend(403, Some("SlowDown")).is_retryable());
        assert!(!backend(400, Some("InvalidRequest")).is_retryable());
        assert!(!backend(400, None).is_retryable());
        assert!(backend(408, None).is_retryable());
        assert!(backend(429, None).is_retryable());
        assert!(backend(503, None).is_retryable());
        assert!(!backend(404, Some("NoSuchKey")).is_retryable());
        assert!(!backend(401, None).is_retryable());

        // 重试次数有上限，携带瞬时错误码的 4xx 不会无限重试。
        assert_eq!(MAX_RETRY_ATTEMPTS, objectx::s3::HARD_MAX_RETRIES);
        assert!(objectx::s3::RetryConfig::new(MAX_RETRY_ATTEMPTS + 1, 10)
            .validate()
            .is_err());
        assert!(objectx::s3::RetryConfig::new(1, 10).validate().is_ok());
    }

    /// 对抗：不可达端点上所有数据面操作 fail-closed（返回 Err 且可重试），
    /// 而「可达但无权限」（403）必须判定为可达。
    #[tokio::test]
    async fn unreachable_data_plane_fails_closed() {
        let client = S3Client::new(config("http://127.0.0.1:1")).expect("同步构造");
        let key = key_for("k");

        for label in [
            "put_object",
            "get_object_bytes",
            "delete_object",
            "head_object",
        ] {
            let error = match label {
                "put_object" => client
                    .put_object(
                        &key,
                        bytes::Bytes::from_static(b"x"),
                        &UploadOptions::default(),
                    )
                    .await
                    .err(),
                "get_object_bytes" => client.get_object_bytes(&key).await.err(),
                "delete_object" => client.delete_object(&key).await.err(),
                _ => client.head_object(&key).await.err(),
            }
            .unwrap_or_else(|| panic!("{label} 对不可达端点必须返回 Err"));
            assert!(
                matches!(error, S3Error::Connection(_) | S3Error::Timeout(_)),
                "{label}: {error:?}"
            );
            assert!(error.is_retryable(), "{label} 的网络故障应可重试");
        }

        // 批量扇出：每项独立落 Err（连接类、可重试），单点失败不中断整体。
        let keys = [key_for("batch-a"), key_for("batch-b")];
        let puts = client
            .put_objects(
                &[
                    (keys[0].clone(), bytes::Bytes::from_static(b"x")),
                    (keys[1].clone(), bytes::Bytes::from_static(b"y")),
                ],
                &UploadOptions::default(),
            )
            .await;
        assert_eq!(puts.len(), keys.len());
        for item in &puts {
            let error = item.result.as_ref().expect_err("批量 put 必须逐项失败");
            assert!(
                matches!(error, S3Error::Connection(_) | S3Error::Timeout(_)),
                "{error:?}"
            );
            assert!(error.is_retryable(), "{error:?}");
        }
        let gets = client.get_objects(&keys, &DownloadOptions::default()).await;
        assert_eq!(gets.len(), keys.len());
        for item in &gets {
            let error = item.result.as_ref().expect_err("批量 get 必须逐项失败");
            assert!(
                matches!(error, S3Error::Connection(_) | S3Error::Timeout(_)),
                "{error:?}"
            );
        }
        let error = client
            .delete_objects(&keys)
            .await
            .expect_err("批量删除必须失败");
        assert!(
            matches!(error, S3Error::Connection(_) | S3Error::Timeout(_)),
            "{error:?}"
        );
        assert!(error.is_retryable(), "{error:?}");

        assert!(client.list_objects_v2(None, None, None).await.is_err());
        assert!(client.ping().await.is_err());

        // 403 = 端点可达但凭据无权限：ping 成功。
        let forbidden = serve("HTTP/1.1 403 Forbidden", "", 2);
        let client = S3Client::new(config(&forbidden)).expect("同步构造");
        client.ping().await.expect("403 视为可达");
        assert!(client.health_check().await.expect("结构化结果").healthy);
    }

    /// 对抗：百分号编码与规范化 URI 的边界——保留字符、斜杠策略、非 ASCII、查询串排序。
    #[test]
    fn percent_encoding_and_canonical_uri_boundaries() {
        // 非保留字符（AWS 全集）必须原样保留。
        assert_eq!(
            percent_encode("ABCDEFGHIJKLMNOPQRSTUVWXYZ", true),
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        );
        assert_eq!(
            percent_encode("abcdefghijklmnopqrstuvwxyz", true),
            "abcdefghijklmnopqrstuvwxyz"
        );
        assert_eq!(percent_encode("0123456789-_.~", true), "0123456789-_.~");

        // 保留字符按大写十六进制编码；斜杠由 flag 决定是否编码。
        assert_eq!(percent_encode(" ", true), "%20");
        assert_eq!(percent_encode("+", true), "%2B");
        assert_eq!(percent_encode("=", true), "%3D");
        assert_eq!(percent_encode("#", true), "%23");
        assert_eq!(percent_encode("?", true), "%3F");
        assert_eq!(percent_encode("/", false), "/");
        assert_eq!(percent_encode("/", true), "%2F");
        assert_eq!(percent_encode("中", true), "%E4%B8%AD");

        // 规范化 URI：S3 规则不做二次编码（编码后的 `%` 不再被编码）。
        let key = key_for("dir/a b+c#d.txt");
        assert_eq!(canonical_uri_for_key(&key), "/dir/a%20b%2Bc%23d.txt");

        // 查询串按编码后键值排序。
        assert_eq!(
            canonical_query_string(&[
                ("list-type", "2"),
                ("encoding-type", "url"),
                ("prefix", "a b")
            ]),
            "encoding-type=url&list-type=2&prefix=a%20b"
        );

        // 空载荷摘要与 AWS 已知值一致（常量不得被改写）。
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(sha256_hex(b""), EMPTY_PAYLOAD_SHA256);
    }
}

mod minio {
    //! MinIO 后端 AIDD 边界用例（特性 002）：候选由 AI 生成，
    //! 逐条人工复核后仅保留「结论=保留」项；全部离线；
    //! 复核行登记在文件头总表。

    use objectx::minio::MinioConfig;
    use objectx::minio::{
        ENV_ACCESS_KEY_ID, ENV_ACCESS_KEY_SECRET, ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET,
        ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT, ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT,
        ENV_MAX_RETRIES, ENV_REGION, ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN, ENV_USER_AGENT,
    };
    use objectx::s3::S3Error;

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    const ALL_ENV: [&str; 13] = [
        ENV_ENDPOINT,
        ENV_REGION,
        ENV_BUCKET,
        ENV_ACCESS_KEY_ID,
        ENV_ACCESS_KEY_SECRET,
        ENV_SESSION_TOKEN,
        ENV_FORCE_PATH_STYLE,
        ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP,
        ENV_REQUEST_TIMEOUT_MS,
        ENV_CONNECT_TIMEOUT_MS,
        ENV_MAX_RETRIES,
        ENV_MAX_IN_FLIGHT,
        ENV_USER_AGENT,
    ];

    fn env_guard() -> std::sync::MutexGuard<'static, ()> {
        let guard = ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for key in ALL_ENV {
            std::env::remove_var(key);
        }
        guard
    }

    fn valid_config() -> MinioConfig {
        MinioConfig::builder()
            .bucket("probe-bucket")
            .access_key_id("probe-key")
            .access_key_secret("probe-secret")
            .build()
            .expect("必填项齐全应构建成功")
    }

    #[test]
    fn minio_debug_redacts_secret() {
        let rendered = format!("{:?}", valid_config());
        assert!(!rendered.contains("probe-secret"), "Debug 不得回显 secret");
        assert!(rendered.contains("***"), "Debug 应脱敏占位");
    }

    #[test]
    fn minio_env_invalid_number_and_bool_rejected() {
        let _guard = env_guard();
        std::env::set_var(ENV_BUCKET, "env-bucket");
        std::env::set_var(ENV_ACCESS_KEY_ID, "env-key");
        std::env::set_var(ENV_ACCESS_KEY_SECRET, "env-secret");

        std::env::set_var(ENV_MAX_RETRIES, "not-a-number");
        let num_err = MinioConfig::from_env().expect_err("非法数值必须返回 S3Error::Config");
        assert!(matches!(num_err, S3Error::Config(_)), "{num_err:?}");
        assert!(
            !num_err.to_string().contains("not-a-number"),
            "不得回显非法 env 取值"
        );

        std::env::remove_var(ENV_MAX_RETRIES);
        std::env::set_var(ENV_FORCE_PATH_STYLE, "definitely-not-bool");
        let bool_err = MinioConfig::from_env().expect_err("非法布尔必须返回 S3Error::Config");
        assert!(matches!(bool_err, S3Error::Config(_)), "{bool_err:?}");
        assert!(!bool_err.to_string().contains("definitely-not-bool"));
    }

    #[test]
    fn minio_from_toml_rejects_secrets() {
        for bad in [
            "bucket = \"b\"\naccess_key_id = \"id\"\naccess_key_secret = \"sec\"\n",
            "bucket = \"b\"\naccess_key_id = \"id\"\nsession_token = \"tok\"\n",
        ] {
            let err = MinioConfig::from_toml(bad).expect_err("TOML 凭据字段必须拒绝");
            assert!(matches!(err, S3Error::Config(_)), "{err:?}");
        }
    }
}
