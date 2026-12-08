#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
#![expect(
    clippy::doc_markdown,
    reason = "文件头含机器解析的 TDD-PROBE 映射行，需保持原文不插入反引号"
)]
//! TDD 行为契约（特性 002）：objectx 单 crate 三后端（oss / s3 / minio），合并自 oss_tdd_contracts.rs 与 s3_tdd_contracts.rs，minio 探针见 mod minio。
//!
//! // TDD-PROBE: OssConfig::from_env | 变异：必填环境变量缺失时回落到默认值 | 红=from_env_fails_closed_on_missing_credentials | 绿=from_env_fails_closed_on_missing_credentials
//! // TDD-PROBE: OssConfig::from_toml | 变异：TOML 中的 access_key_secret 被接受 | 红=from_toml_rejects_credentials | 绿=from_toml_rejects_credentials
//! // TDD-PROBE: OssConfig::validate | 变异：远程明文 HTTP endpoint 被放行 | 红=validate_forces_https_and_hard_caps | 绿=validate_forces_https_and_hard_caps
//! // TDD-PROBE: OssClient::new | 变异：非法配置也能构造客户端 | 红=client_new_is_sync_and_fail_fast | 绿=client_new_is_sync_and_fail_fast
//! // TDD-PROBE: OssClient::ping | 变异：200 响应被当作探活失败 | 红=ping_reports_reachability | 绿=ping_reports_reachability
//! // TDD-PROBE: OssClient::put_object | 变异：超限对象放行上传 | 红=put_object_round_trip_and_size_guard | 绿=put_object_round_trip_and_size_guard
//! // TDD-PROBE: OssClient::get_object | 变异：404 被当作成功返回空体 | 红=get_object_reads_body_and_surfaces_404 | 绿=get_object_reads_body_and_surfaces_404
//! // TDD-PROBE: OssClient::delete_object | 变异：404 不再视为幂等成功 | 红=delete_object_is_idempotent | 绿=delete_object_is_idempotent
//! // TDD-PROBE: OssClient::delete_objects | 变异：DeleteMultipleObjects 漏发 Content-MD5 或吞掉逐键错误 | 红=delete_objects_sends_md5_and_merges_result | 绿=delete_objects_sends_md5_and_merges_result
//! // TDD-PROBE: OssClient::delete_objects | 变异：非法 key 不再前置整体拒绝 | 红=delete_objects_rejects_invalid_key_before_network | 绿=delete_objects_rejects_invalid_key_before_network
//! // TDD-PROBE: OssClient::put_objects | 变异：批量结果顺序与请求不一致 | 红=put_get_objects_fan_out_per_item | 绿=put_get_objects_fan_out_per_item
//! // TDD-PROBE: OssClient::get_objects | 变异：批量结果顺序与请求不一致 | 红=put_get_objects_fan_out_per_item | 绿=put_get_objects_fan_out_per_item
//! // TDD-PROBE: OssPool::put_objects | 变异：批量上传统计双计或顺序错乱 | 红=oss_pool_batch_stats_and_order | 绿=oss_pool_batch_stats_and_order
//! // TDD-PROBE: OssPool::get_objects | 变异：批量下载统计双计或顺序错乱 | 红=oss_pool_batch_stats_and_order | 绿=oss_pool_batch_stats_and_order
//! // TDD-PROBE: OssPool::delete_objects | 变异：池化批量删除吞掉逐键错误 | 红=oss_pool_delete_objects_merges_and_counts | 绿=oss_pool_delete_objects_merges_and_counts
//! // TDD-PROBE: sign_v1 | 变异：签名串少一个换行分隔符 | 红=sign_v1_matches_known_vector | 绿=sign_v1_matches_known_vector
//! // TDD-PROBE: OssError::is_retryable | 变异：鉴权失败降级也被判可重试 | 红=error_is_retryable_by_classification | 绿=error_is_retryable_by_classification
//! // TDD-PROBE: S3Config::from_env | 变异：必填环境变量缺失时回落到默认值 | 红=from_env_requires_credentials | 绿=from_env_requires_credentials
//! // TDD-PROBE: S3Config::from_toml | 变异：TOML 中的 access_key_secret 被接受 | 红=from_toml_rejects_secret_keys | 绿=from_toml_rejects_secret_keys
//! // TDD-PROBE: S3Config::validate | 变异：桶名长度上界被放宽 | 红=validate_enforces_shape_and_bounds | 绿=validate_enforces_shape_and_bounds
//! // TDD-PROBE: S3Client::new | 变异：非法配置也能构造客户端 | 红=client_new_and_connect_do_not_network | 绿=client_new_and_connect_do_not_network
//! // TDD-PROBE: S3Client::connect | 变异：connect 发起网络请求 | 红=client_new_and_connect_do_not_network | 绿=client_new_and_connect_do_not_network
//! // TDD-PROBE: S3Client::ping | 变异：403 被当作不可达 | 红=ping_distinguishes_reachable_from_forbidden | 绿=ping_distinguishes_reachable_from_forbidden
//! // TDD-PROBE: S3Client::put_object | 变异：上传返回的元数据 size 恒为 0 | 红=put_object_returns_metadata | 绿=put_object_returns_metadata
//! // TDD-PROBE: S3Client::get_object_bytes | 变异：404 被当作成功返回空体 | 红=get_object_bytes_surfaces_404 | 绿=get_object_bytes_surfaces_404
//! // TDD-PROBE: S3Client::list_objects_v2 | 变异：列举结果丢弃全部 key | 红=list_objects_v2_parses_keys | 绿=list_objects_v2_parses_keys
//! // TDD-PROBE: S3Client::delete_objects | 变异：DeleteObjects 响应逐键错误被吞掉 | 红=delete_objects_posts_and_merges | 绿=delete_objects_posts_and_merges
//! // TDD-PROBE: S3Client::put_objects | 变异：批量结果顺序与请求不一致 | 红=put_get_objects_fan_out_per_item | 绿=put_get_objects_fan_out_per_item
//! // TDD-PROBE: S3Client::get_objects | 变异：非法 range 不再逐项落 Err | 红=get_objects_surfaces_per_item_errors | 绿=get_objects_surfaces_per_item_errors
//! // TDD-PROBE: ObjectKey::new | 变异：接受 `..` 路径片段 | 红=object_key_rejects_traversal | 绿=object_key_rejects_traversal
//! // TDD-PROBE: presign_get | 变异：有效期不再收敛到上限 | 红=presign_get_signs_and_clamps_expiry | 绿=presign_get_signs_and_clamps_expiry
//! // TDD-PROBE: S3Error::is_retryable | 变异：瞬时错误码不再优先于状态码 | 红=error_is_retryable_matrix | 绿=error_is_retryable_matrix
//! // TDD-PROBE: MinioConfig::from_env | 变异：缺失必填凭据时回落默认值放行 | 红=minio_from_env_requires_credentials | 绿=minio_from_env_requires_credentials
//! // TDD-PROBE: MinioConfig::validate | 变异：非法的空 bucket 配置也被放行 | 红=minio_validate_and_from_toml_enforce_contracts | 绿=minio_validate_and_from_toml_enforce_contracts
//! // TDD-PROBE: MinioConfig::from_toml | 变异：TOML 含 access_key_secret 被静默放行 | 红=minio_validate_and_from_toml_enforce_contracts | 绿=minio_validate_and_from_toml_enforce_contracts
//! // TDD-PROBE: MinioConfig::builder | 变异：默认 endpoint 指向非 loopback | 红=minio_builder_defaults_are_local | 绿=minio_builder_defaults_are_local
//! // TDD-PROBE: MinioClient::new | 变异：非法配置也能构造客户端 | 红=minio_client_new_and_connect_do_not_network | 绿=minio_client_new_and_connect_do_not_network
//! // TDD-PROBE: MinioClient::connect | 变异：connect 发起网络请求 | 红=minio_client_new_and_connect_do_not_network | 绿=minio_client_new_and_connect_do_not_network
//! // TDD-PROBE: MinioClient::connect_from_env | 变异：环境变量缺失或非法数值回落默认 | 红=minio_connect_from_env_fails_closed_on_invalid | 绿=minio_connect_from_env_fails_closed_on_invalid
//! // TDD-PROBE: MinioClient::ping | 变异：挂起端点被当作可达 | 红=minio_ping_surfaces_unreachable | 绿=minio_ping_surfaces_unreachable
//! // TDD-PROBE: MinioClient::put_objects | 变异：批量上传结果顺序或逐项成败错乱 | 红=minio_batch_put_get_delete_roundtrip | 绿=minio_batch_put_get_delete_roundtrip
//! // TDD-PROBE: MinioClient::get_objects | 变异：批量下载未保留逐项键与载荷 | 红=minio_batch_put_get_delete_roundtrip | 绿=minio_batch_put_get_delete_roundtrip
//! // TDD-PROBE: MinioClient::delete_objects | 变异：MinIO 批量删除吞掉逐键错误 | 红=minio_batch_put_get_delete_roundtrip | 绿=minio_batch_put_get_delete_roundtrip

mod oss {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
    use std::sync::{Arc, Mutex, MutexGuard};
    use std::time::Duration;

    use bytes::Bytes;
    use objectx::oss::{
        authorization_header, canonicalized_resource, is_oss_retryable, sign_v1, split_parts,
        OssClient, OssConfig, OssError, OssPool, UploadOptions, ENV_ACCESS_KEY_ID,
        ENV_ACCESS_KEY_SECRET, ENV_ACQUIRE_TIMEOUT_MS, ENV_BUCKET, ENV_ENDPOINT,
        ENV_MAX_BUFFER_BYTES, ENV_MAX_ERROR_BODY_BYTES, ENV_MAX_IN_FLIGHT, ENV_MAX_OBJECT_BYTES,
        ENV_OPERATION_DEADLINE_MS, ENV_REGION, ENV_REQUEST_TIMEOUT_MS, HARD_MAX_BUFFER_BYTES,
        HARD_MAX_IN_FLIGHT, HARD_MAX_OBJECT_BYTES, MAX_DELETE_OBJECTS,
    };

    /// 环境变量是进程级共享状态：本文件的 env 用例必须串行。
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    const MANAGED_KEYS: [&str; 12] = [
        ENV_ENDPOINT,
        ENV_BUCKET,
        ENV_ACCESS_KEY_ID,
        ENV_ACCESS_KEY_SECRET,
        ENV_REGION,
        ENV_REQUEST_TIMEOUT_MS,
        ENV_OPERATION_DEADLINE_MS,
        ENV_ACQUIRE_TIMEOUT_MS,
        ENV_MAX_IN_FLIGHT,
        ENV_MAX_OBJECT_BYTES,
        ENV_MAX_BUFFER_BYTES,
        ENV_MAX_ERROR_BODY_BYTES,
    ];

    fn env_guard() -> MutexGuard<'static, ()> {
        ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn clear_env() {
        for key in MANAGED_KEYS {
            std::env::remove_var(key);
        }
    }

    fn base_builder() -> objectx::oss::OssConfigBuilder {
        OssConfig::builder()
            .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
            .bucket("demo-bucket")
            .access_key_id("LTAI5tExample")
            .access_key_secret("secret")
    }

    /// 解析客户端实际连接的主机名（`{bucket}.localhost`，虚拟主机风格）的全部地址。
    ///
    /// `*.localhost` 依赖上游 DNS 的 wildcard 应答，CI 容器不保证具备（2026-11-16 GitLab
    /// CI 实测 `demo-bucket.localhost` 解析失败）；解析失败时尝试向 `/etc/hosts` 追加
    /// 回环映射（容器内通常以 root 运行）后重试，仍失败则 panic，错误信息直接指向环境前提。
    fn resolve_client_host() -> Vec<SocketAddr> {
        const CLIENT_HOST: &str = "demo-bucket.localhost";
        if let Ok(addrs) = (CLIENT_HOST, 0).to_socket_addrs() {
            let mut resolved: Vec<SocketAddr> = addrs.collect();
            resolved.sort_unstable();
            resolved.dedup();
            if !resolved.is_empty() {
                return resolved;
            }
        }
        register_loopback(CLIENT_HOST);
        let mut resolved: Vec<SocketAddr> = (CLIENT_HOST, 0)
            .to_socket_addrs()
            .expect("demo-bucket.localhost 必须可解析（DNS wildcard 与 /etc/hosts 登记均失败）")
            .collect();
        resolved.sort_unstable();
        resolved.dedup();
        resolved
    }

    /// 尽力向 `/etc/hosts` 追加 `127.0.0.1 <name>`；无权限或已存在时静默跳过。
    fn register_loopback(name: &str) {
        use std::io::Write;
        let Ok(existing) = std::fs::read_to_string("/etc/hosts") else {
            return;
        };
        if existing
            .lines()
            .flat_map(|line| line.split_whitespace())
            .any(|token| token == name)
        {
            return;
        }
        if let Ok(mut file) = std::fs::OpenOptions::new().append(true).open("/etc/hosts") {
            let _ = writeln!(file, "127.0.0.1 {name}");
        }
    }

    /// 在同一端口上绑齐 `addrs` 的全部地址；个别地址上该端口被占时整体换端口重试，
    /// 避免留下「解析列表里有、但实际没监听」的地址族。
    fn bind_same_port(addrs: &[SocketAddr]) -> (Vec<TcpListener>, u16) {
        for _ in 0..32 {
            let first = TcpListener::bind(addrs[0])
                .unwrap_or_else(|e| panic!("绑定 {:?} 失败: {e}", addrs[0]));
            let port = first.local_addr().expect("addr").port();
            let mut listeners = vec![first];
            let mut complete = true;
            for addr in addrs.iter().skip(1) {
                let mut with_port = *addr;
                with_port.set_port(port);
                if let Ok(extra) = TcpListener::bind(with_port) {
                    listeners.push(extra);
                } else {
                    complete = false;
                    break;
                }
            }
            if complete {
                return (listeners, port);
            }
        }
        panic!("无法在同一端口绑齐 {addrs:?}");
    }

    /// 起一个本地一次性 HTTP 服务，最多处理 `connections` 个请求，返回 `http://localhost:<port>`。
    ///
    /// 客户端使用 OSS 虚拟主机风格（`{bucket}.{host}`），IP endpoint 会被拒绝，
    /// 因此 endpoint 的 host 必须是一个**可解析名**（这里是 `localhost`）——
    /// **绑定的地址家族必须跟随解析结果，不能硬编码**：
    /// 2026-09-22 实测本机 `getent hosts localhost` 给出 `::1`，而 `getaddrinfo`
    /// （`std::net::ToSocketAddrs` 走的也是它）只给出 `127.0.0.1`，两套工具不一致；
    /// 旧实现硬编码绑 `[::1]`，等于把可用性押在客户端栈的隐式回退上。
    ///
    /// 现实现：解析客户端实际连接的主机名 → 在**同一端口**上绑齐全部解析地址
    /// （个别地址上该端口被占时整体换端口重试），并把解析列表写进 panic 消息，
    /// 使失败可直接指向根因。
    /// 服务线程随句柄被丢弃而分离；进程退出时自然结束，不阻塞用例。
    fn serve(status_line: &'static str, body: &'static str, connections: usize) -> String {
        // 桩绑定地址取自 `resolve_client_host()`（含 /etc/hosts 兜底登记）。
        let resolved = resolve_client_host();
        let (listeners, port) = bind_same_port(&resolved);

        for listener in listeners {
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
        }

        format!("http://localhost:{port}")
    }

    /// loopback HTTP 是唯一允许的明文端点（本地开发；IP endpoint 不支持虚拟主机风格）。
    fn loopback_client(endpoint: &str) -> OssClient {
        let config = base_builder()
            .endpoint(endpoint)
            .request_timeout(Duration::from_millis(400))
            .operation_deadline(Duration::from_secs(1))
            .build()
            .expect("loopback 配置必须有效");
        OssClient::new(config).expect("客户端构造必须成功")
    }

    /// `OssConfig::from_env`：必填项缺失即 fail-closed，且错误消息点名缺失变量。
    #[test]
    fn from_env_fails_closed_on_missing_credentials() {
        let _guard = env_guard();
        clear_env();

        let error = OssConfig::from_env().expect_err("缺 endpoint 必须失败");
        assert!(matches!(error, OssError::Config(_)));
        assert!(error.to_string().contains(ENV_ENDPOINT), "{error}");

        std::env::set_var(ENV_ENDPOINT, "https://oss-cn-hangzhou.aliyuncs.com");
        std::env::set_var(ENV_BUCKET, "env-bucket");
        std::env::set_var(ENV_ACCESS_KEY_ID, "env-id");
        std::env::set_var(ENV_ACCESS_KEY_SECRET, "env-secret");
        let config = OssConfig::from_env().expect("四项必填齐备即成功");
        assert_eq!(config.bucket, "env-bucket");
        assert_eq!(config.region, "ap-northeast-1", "region 未设置时取默认值");

        // 非数字与越界都必须报错，而不是静默取默认值。
        std::env::set_var(ENV_MAX_IN_FLIGHT, "not-a-number");
        assert!(OssConfig::from_env().is_err());
        std::env::set_var(ENV_MAX_IN_FLIGHT, (HARD_MAX_IN_FLIGHT + 1).to_string());
        let error = OssConfig::from_env().expect_err("超过硬上界必须失败");
        assert!(error.to_string().contains("max_in_flight"), "{error}");

        clear_env();
    }

    /// `OssConfig::from_toml`：凭据字段一律拒绝；非凭据字段可解析，凭据仍从环境变量合并。
    #[test]
    fn from_toml_rejects_credentials() {
        let _guard = env_guard();
        clear_env();

        let with_key_id = r#"
schema_version = 1

[oss]
endpoint = "https://oss.example.com"
bucket = "demo-bucket"
access_key_id = "LTAI..."
"#;
        let error = OssConfig::from_toml(with_key_id).expect_err("access_key_id 必须拒绝");
        assert!(error.to_string().contains("access_key_id"), "{error}");

        let root_level = r#"
schema_version = 1
access_key_secret = "secret"

[oss]
endpoint = "https://oss.example.com"
bucket = "demo-bucket"
"#;
        let error = OssConfig::from_toml(root_level).expect_err("根级 secret 必须拒绝");
        assert!(error.to_string().contains("access_key_secret"), "{error}");

        let malformed = OssConfig::from_toml("this is not = = toml").expect_err("语法错误");
        assert!(matches!(malformed, OssError::Serialization(_)));

        // 合法 TOML + 环境变量凭据：可构造，且 TOML 提供调参基线。
        std::env::set_var(ENV_ACCESS_KEY_ID, "env-id");
        std::env::set_var(ENV_ACCESS_KEY_SECRET, "env-secret");
        let valid = r#"
schema_version = 1

[oss]
endpoint = "https://oss-cn-hangzhou.aliyuncs.com"
bucket = "toml-bucket"
request_timeout_ms = 2000
operation_deadline_ms = 4000
"#;
        let config = OssConfig::from_toml(valid).expect("toml + env");
        assert_eq!(config.bucket, "toml-bucket");
        assert_eq!(config.access_key_id, "env-id");
        assert_eq!(config.request_timeout, Duration::from_millis(2000));

        clear_env();
    }

    /// `OssConfig::validate`：远程强制 HTTPS、loopback 例外、资源上界落在 `1..=HARD_MAX_*`。
    #[test]
    fn validate_forces_https_and_hard_caps() {
        // 远程明文 HTTP 必须拒绝；loopback HTTP 允许。
        assert!(base_builder()
            .endpoint("http://oss.example.com")
            .build()
            .unwrap_err()
            .to_string()
            .contains("HTTPS"));
        base_builder()
            .endpoint("http://localhost:9000")
            .build()
            .expect("loopback http 允许");
        base_builder()
            .endpoint("http://127.0.0.1:9000")
            .build()
            .expect("loopback ip 允许");

        // endpoint 不允许 userinfo / path / query。
        for endpoint in [
            "https://user:pass@oss.example.com",
            "https://oss.example.com/path",
            "https://oss.example.com/?x=1",
        ] {
            assert!(
                base_builder().endpoint(endpoint).build().is_err(),
                "{endpoint} 必须被拒绝"
            );
        }

        // 必填项非空。
        assert!(base_builder().bucket("").build().is_err());
        assert!(base_builder().access_key_secret(" ").build().is_err());

        // 超时/deadline 为正，且 deadline >= request_timeout。
        assert!(base_builder()
            .acquire_timeout(Duration::ZERO)
            .build()
            .is_err());
        assert!(base_builder()
            .request_timeout(Duration::from_secs(10))
            .operation_deadline(Duration::from_secs(1))
            .build()
            .is_err());

        // 硬上界：越界拒绝、恰好等于硬上界放行。
        assert!(base_builder()
            .max_in_flight(HARD_MAX_IN_FLIGHT + 1)
            .build()
            .is_err());
        assert!(base_builder()
            .max_object_bytes(HARD_MAX_OBJECT_BYTES + 1)
            .build()
            .is_err());
        assert!(base_builder()
            .max_buffer_bytes(HARD_MAX_BUFFER_BYTES + 1)
            .build()
            .is_err());
        base_builder()
            .max_in_flight(HARD_MAX_IN_FLIGHT)
            .build()
            .expect("恰好等于硬上界合法");

        // object 上限可大于 buffer 上限：对象总大小与单次内存缓冲相互独立，
        // 流式路径（put_stream/get_stream）承载 TB 级对象不依赖 buffer 上界。
        base_builder()
            .max_object_bytes(4096)
            .max_buffer_bytes(1024)
            .build()
            .expect("object > buffer 合法");

        // validate() 与 build() 结论一致。
        let ok = base_builder().build().unwrap();
        ok.validate().expect("已构造的配置必须通过 validate");
        OssConfig::default()
            .validate()
            .expect_err("默认配置缺必填项");
    }

    /// `OssClient::new`：同步构造、不联网、非法配置 fail-fast。
    #[test]
    fn client_new_is_sync_and_fail_fast() {
        // 不可达端点也能同步构造（构造阶段不发网络请求）。
        let client = OssClient::new(
            base_builder()
                .endpoint("http://localhost:1")
                .build()
                .unwrap(),
        )
        .expect("构造不联网，必须成功");
        assert_eq!(client.config().bucket, "demo-bucket");
        assert!(!client.is_closed());

        // 非法配置（缺 endpoint）必须构造失败。
        assert!(OssClient::new(OssConfig::default()).is_err());
        let bad = OssConfig::builder()
            .endpoint("http://remote.example.com")
            .bucket("b")
            .access_key_id("id")
            .access_key_secret("sec")
            .build()
            .unwrap_err();
        assert!(matches!(bad, OssError::Config(_)));
    }

    /// `OssClient::ping`：按状态码判定可达性——200/403 可达，网络失败/5xx 不可达。
    #[tokio::test]
    async fn ping_reports_reachability() {
        let endpoint = serve("HTTP/1.1 200 OK", "", 4);
        let client = loopback_client(&endpoint);
        client.ping().await.expect("200 必须探活成功");
        let health = client.health_check().await.expect("健康检查是结构化结果");
        assert!(health.ready && health.bucket_accessible);

        // 不可达端点。
        let unreachable = loopback_client("http://localhost:1");
        let error = unreachable.ping().await.expect_err("不可达必须失败");
        assert!(
            matches!(error, OssError::Connection(_) | OssError::Timeout(_)),
            "{error:?}"
        );

        // 已关闭的客户端在本地即拒绝，且不可重试。
        let closed = loopback_client("http://localhost:1");
        closed.close();
        let error = closed.ping().await.expect_err("关闭后必须拒绝");
        assert!(matches!(error, OssError::Unsupported(_)));
        assert!(!error.is_retryable(), "本地生命周期拒绝不可重试");
    }

    /// `OssClient::put_object`：200 视为成功；超限对象与非法 key 在发请求前即拒绝。
    #[tokio::test]
    async fn put_object_round_trip_and_size_guard() {
        let endpoint = serve("HTTP/1.1 200 OK", "", 4);
        let client = loopback_client(&endpoint);
        client
            .put_object("dir/object.txt", Bytes::from_static(b"hello ossx"))
            .await
            .expect("200 必须视为上传成功");

        // 超过 max_object_bytes：本地前置校验，Config 分类且不可重试。
        let small = OssClient::new(
            base_builder()
                .endpoint("http://localhost:1")
                .max_object_bytes(4)
                .max_buffer_bytes(8)
                .build()
                .unwrap(),
        )
        .unwrap();
        let error = small
            .put_object("k", Bytes::from_static(b"12345"))
            .await
            .expect_err("超限必须拒绝");
        assert!(matches!(error, OssError::Config(_)), "{error:?}");
        assert!(!error.is_retryable());

        // 非法 key（含 `..`）在发请求前拒绝。
        let error = client
            .put_object("../escape", Bytes::from_static(b"v"))
            .await
            .expect_err("非法 key 必须拒绝");
        assert!(matches!(error, OssError::Config(_)), "{error:?}");
    }

    /// 同 [`serve`]，但可附加响应头并捕获请求原文（用于断言实际发出的头）。
    fn serve_capturing(
        status_line: &'static str,
        extra_headers: &'static str,
        body: &'static str,
        connections: usize,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let resolved = resolve_client_host();
        let (listeners, port) = bind_same_port(&resolved);
        let captured = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&captured);
        for listener in listeners {
            let sink = Arc::clone(&sink);
            let _server = std::thread::spawn(move || {
                for _ in 0..connections {
                    let Ok((mut stream, _)) = listener.accept() else {
                        break;
                    };
                    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                    let mut buffer = [0_u8; 4096];
                    let read = stream.read(&mut buffer).unwrap_or(0);
                    sink.lock()
                        .expect("捕获锁")
                        .push(String::from_utf8_lossy(&buffer[..read]).into_owned());
                    let response = format!(
                    "{status_line}\r\ncontent-length: {}\r\n{extra_headers}connection: close\r\n\r\n{body}",
                    body.len()
                );
                    let _ = stream.write_all(response.as_bytes());
                    let _ = stream.flush();
                }
            });
        }
        (format!("http://localhost:{port}"), captured)
    }

    /// `OssClient::put_object_with`：发送 `x-oss-forbid-overwrite`，并解析 `ETag`／`x-oss-version-id`。
    #[tokio::test]
    async fn put_object_with_sends_forbid_overwrite_and_returns_output() {
        let (endpoint, captured) = serve_capturing(
            "HTTP/1.1 200 OK",
            "etag: \"abc123\"\r\nx-oss-version-id: CAEQNhiBgMDJgZCA0BYiIDc4MGZ\r\n",
            "",
            1,
        );
        let client = loopback_client(&endpoint);
        let options = UploadOptions {
            forbid_overwrite: true,
            ..UploadOptions::default()
        };
        let output = client
            .put_object_with("dir/object.txt", Bytes::from_static(b"payload"), &options)
            .await
            .expect("200 必须视为上传成功");
        assert_eq!(output.etag.as_deref(), Some("abc123"));
        assert_eq!(
            output.version_id.as_deref(),
            Some("CAEQNhiBgMDJgZCA0BYiIDc4MGZ")
        );

        let request = captured.lock().expect("捕获锁").join("\n").to_lowercase();
        assert!(
            request.contains("x-oss-forbid-overwrite: true"),
            "请求未发送覆盖保护头：{request}"
        );
        assert!(
            !request.contains("if-match") && !request.contains("if-none-match"),
            "OSS PutObject 不支持条件头，不应发送：{request}"
        );
    }

    /// `OssClient::put_object_with`：同名已存在时 `409 FileAlreadyExists` 映射为不可重试的后端错误。
    #[tokio::test]
    async fn put_object_with_forbid_overwrite_surfaces_409() {
        let (endpoint, _captured) = serve_capturing(
            "HTTP/1.1 409 Conflict",
            "",
            "<Error><Code>FileAlreadyExists</Code></Error>",
            1,
        );
        let client = loopback_client(&endpoint);
        let options = UploadOptions {
            forbid_overwrite: true,
            ..UploadOptions::default()
        };
        let error = client
            .put_object_with("k", Bytes::from_static(b"v"), &options)
            .await
            .expect_err("409 必须失败");
        assert!(matches!(error, OssError::Backend(_)), "{error:?}");
        assert!(
            format!("{error}").contains("409") && format!("{error}").contains("FileAlreadyExists"),
            "{error}"
        );
        assert!(!error.is_retryable(), "409 不可重试");
    }

    /// `OssClient::get_object`：读取响应体；404 归类为远端错误且不可重试。
    #[tokio::test]
    async fn get_object_reads_body_and_surfaces_404() {
        let endpoint = serve("HTTP/1.1 200 OK", "hello ossx", 4);
        let client = loopback_client(&endpoint);
        let body = client
            .get_object("dir/object.txt")
            .await
            .expect("200 必须成功");
        assert_eq!(&body[..], b"hello ossx");

        let missing = serve("HTTP/1.1 404 Not Found", "", 2);
        let client = loopback_client(&missing);
        let error = client.get_object("absent").await.expect_err("404 必须失败");
        assert!(matches!(error, OssError::Backend(_)), "{error:?}");
        assert!(!error.is_retryable(), "404 是永久故障");
    }

    /// `OssClient::delete_object`：204/200/404 都视为删除成功（幂等）；5xx 可重试。
    #[tokio::test]
    async fn delete_object_is_idempotent() {
        let endpoint = serve("HTTP/1.1 204 No Content", "", 4);
        let client = loopback_client(&endpoint);
        client
            .delete_object("dir/gone.txt")
            .await
            .expect("204 成功");

        let missing = serve("HTTP/1.1 404 Not Found", "", 2);
        let client = loopback_client(&missing);
        client
            .delete_object("already-gone.txt")
            .await
            .expect("404 表示对象已不存在，删除幂等");

        // 5xx：可重试（默认重试配置最多 3 次尝试，服务端预留更多连接）。
        let flaky = serve("HTTP/1.1 500 Internal Server Error", "", 8);
        let client = loopback_client(&flaky);
        let error = client.delete_object("k").await.expect_err("500 必须失败");
        assert!(error.is_retryable(), "5xx 是瞬时故障：{error:?}");
    }

    /// `OssClient::delete_objects`：`DeleteMultipleObjects` 必须携带 `Content-MD5`
    /// 并把逐键 `<Deleted>` / `<Error>` 合并进结果。
    #[tokio::test]
    async fn delete_objects_sends_md5_and_merges_result() {
        let (endpoint, captured) = serve_capturing(
            "HTTP/1.1 200 OK",
            "",
            "<DeleteResult>\
<Deleted><Key>a.txt</Key></Deleted>\
<Error><Key>b.txt</Key><Code>AccessDenied</Code><Message>denied</Message></Error>\
<Error><Code>InternalError</Code><Message>boom</Message><Key>c.txt</Key></Error>\
</DeleteResult>",
            1,
        );
        let client = loopback_client(&endpoint);
        let result = client
            .delete_objects(&["a.txt", "b.txt", "c.txt"])
            .await
            .expect("DeleteMultipleObjects 必须成功");
        assert_eq!(result.deleted, vec!["a.txt"]);
        assert_eq!(result.errors.len(), 2);
        assert_eq!(result.errors[0].key, "b.txt");
        assert_eq!(result.errors[0].code, "AccessDenied");
        // `<Error>` 内字段顺序不固定：Code/Message 先于 Key 也必须合并完整。
        assert_eq!(result.errors[1].key, "c.txt");
        assert_eq!(result.errors[1].code, "InternalError");
        assert_eq!(result.errors[1].message, "boom");

        let request = captured.lock().expect("捕获锁").join("\n").to_lowercase();
        assert!(request.contains("post /?delete"), "{request}");
        assert!(request.contains("content-md5:"), "{request}");
        assert!(request.contains("<delete>"), "{request}");
        assert!(request.contains("<key>a.txt</key>"), "{request}");
        assert!(request.contains("authorization: oss "), "{request}");
    }

    /// `OssClient::delete_objects`：任一非法 key 在发请求前整体 fail-closed；
    /// 空输入不发请求直接返回空结果。
    #[tokio::test]
    async fn delete_objects_rejects_invalid_key_before_network() {
        let client = loopback_client("http://localhost:1");
        let error = client
            .delete_objects(&["ok.txt", "../escape"])
            .await
            .expect_err("任一非法 key 必须整体拒绝");
        assert!(matches!(error, OssError::Config(_)), "{error:?}");
        assert_eq!(
            client
                .delete_objects(&[])
                .await
                .expect("空输入不发请求")
                .deleted,
            Vec::<String>::new()
        );
    }

    /// `OssClient::put_objects` / `get_objects`：扇出逐项成败，结果顺序与请求一致。
    #[tokio::test]
    async fn put_get_objects_fan_out_per_item() {
        let endpoint = serve("HTTP/1.1 200 OK", "payload", 8);
        let client = loopback_client(&endpoint);
        let puts = client
            .put_objects(
                &[
                    ("a.txt", Bytes::from_static(b"1")),
                    ("b.txt", Bytes::from_static(b"2")),
                ],
                &UploadOptions::default(),
            )
            .await;
        assert_eq!(puts.len(), 2);
        assert_eq!(puts[0].key, "a.txt");
        assert_eq!(puts[1].key, "b.txt");
        assert!(puts.iter().all(|item| item.result.is_ok()));

        let gets = client.get_objects(&["a.txt", "b.txt"]).await;
        assert_eq!(gets.len(), 2);
        assert_eq!(gets[0].key, "a.txt");
        assert_eq!(gets[1].key, "b.txt");
        for item in &gets {
            let body = item.result.as_ref().expect("批量 get 必须成功");
            assert_eq!(&body[..], b"payload");
        }

        // 单项非法 key 与混合部分失败：合法项继续执行，非法项独立落 Config Err。
        let mixed = client
            .put_objects(
                &[
                    ("ok.txt", Bytes::from_static(b"1")),
                    ("../bad.txt", Bytes::from_static(b"2")),
                ],
                &UploadOptions::default(),
            )
            .await;
        assert_eq!(mixed.len(), 2);
        assert!(mixed[0].result.is_ok());
        assert!(matches!(mixed[1].result, Err(OssError::Config(_))));
    }

    fn serve_oss_queue(responses: Vec<(&'static str, String)>) -> String {
        use std::collections::VecDeque;
        let resolved = resolve_client_host();
        let (listeners, port) = bind_same_port(&resolved);
        let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
        for listener in listeners {
            let queue = Arc::clone(&queue);
            let _server = std::thread::spawn(move || loop {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let next = queue.lock().expect("queue").pop_front();
                let Some((status_line, body)) = next else {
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
            });
        }
        format!("http://localhost:{port}")
    }

    /// `OssPool::put_objects` / `get_objects`：每项独立计入 stats（不双计），混合部分失败各自独立。
    #[tokio::test]
    async fn oss_pool_batch_stats_and_order() {
        let endpoint = serve_oss_queue(vec![
            ("HTTP/1.1 200 OK", String::new()),
            ("HTTP/1.1 200 OK", String::new()),
            ("HTTP/1.1 403 Forbidden", "denied".to_owned()),
            ("HTTP/1.1 200 OK", "v1".to_owned()),
            ("HTTP/1.1 404 Not Found", "missing".to_owned()),
        ]);
        let config = base_builder()
            .endpoint(endpoint)
            .max_in_flight(1)
            .request_timeout(Duration::from_millis(400))
            .operation_deadline(Duration::from_secs(1))
            .build()
            .expect("config");
        let pool = OssPool::new(config).expect("pool");

        let puts = pool
            .put_objects(
                &[
                    ("p1.txt", Bytes::from_static(b"1")),
                    ("p2.txt", Bytes::from_static(b"2")),
                    ("p3.txt", Bytes::from_static(b"3")),
                    ("../bad.txt", Bytes::from_static(b"4")),
                ],
                &UploadOptions::default(),
            )
            .await;
        assert_eq!(puts.len(), 4);
        assert!(puts[0].result.is_ok());
        assert!(puts[1].result.is_ok());
        assert!(matches!(puts[2].result, Err(OssError::Backend(_))));
        assert!(matches!(puts[3].result, Err(OssError::Config(_))));
        let stats = pool.stats();
        assert_eq!(stats.puts_ok, 2, "puts_ok 不得双计：{stats:?}");
        assert_eq!(
            stats.puts_err, 1,
            "puts_err 只计网络阶段失败且不双计：{stats:?}"
        );

        let gets = pool.get_objects(&["g1.txt", "g2.txt"]).await;
        assert_eq!(gets.len(), 2);
        assert_eq!(gets[0].result.as_ref().expect("200"), &b"v1"[..]);
        assert!(matches!(gets[1].result, Err(OssError::Backend(_))));
        let stats = pool.stats();
        assert_eq!(stats.gets_ok, 1, "gets_ok 不得双计：{stats:?}");
        assert_eq!(stats.gets_err, 1, "gets_err 不得双计：{stats:?}");
    }

    /// `OssPool::delete_objects` 与 `OssClient::delete_objects`：自闭合 `<DeleteResult/>` 与 >1000 键分块失败。
    #[tokio::test]
    async fn oss_pool_delete_objects_merges_and_counts() {
        let empty_root_ep = serve("HTTP/1.1 200 OK", "<DeleteResult/>", 2);
        let pool = OssPool::new(
            base_builder()
                .endpoint(empty_root_ep)
                .request_timeout(Duration::from_millis(400))
                .operation_deadline(Duration::from_secs(1))
                .build()
                .expect("config"),
        )
        .expect("pool");
        let empty = pool
            .delete_objects(&["a.txt"])
            .await
            .expect("自闭合 <DeleteResult/> 必须解析成功");
        assert!(empty.deleted.is_empty() && empty.errors.is_empty());
        assert_eq!(pool.stats().deletes_ok, 1);

        // 1001 键拆分为 2 个 chunk：第一 chunk 200、第二 chunk 500（重试耗尽）→ 整体返回 Err。
        let mut responses = vec![(
            "HTTP/1.1 200 OK",
            "<DeleteResult><Deleted><Key>k0</Key></Deleted></DeleteResult>".to_owned(),
        )];
        for _ in 0..4 {
            responses.push(("HTTP/1.1 500 Internal Server Error", "boom".to_owned()));
        }
        let chunk_ep = serve_oss_queue(responses);
        let client = loopback_client(&chunk_ep);
        let keys: Vec<String> = (0..=MAX_DELETE_OBJECTS).map(|i| format!("k{i}")).collect();
        let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        let err = client
            .delete_objects(&key_refs)
            .await
            .expect_err("第二 chunk 失败时整体必须返回 Err");
        assert!(err.is_retryable(), "{err:?}");
    }

    /// `sign_v1`：OSS Signature V1（HMAC-SHA1）已知向量与纯函数形态。
    #[test]
    fn sign_v1_matches_known_vector() {
        // docs/API.md 与 rustdoc 示例中锁定的向量。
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

        // 任一字段变化都必须改变签名（无字段被吞掉）。
        let base = sign_v1("s", "GET", "", "", "d", "", "/b/k");
        assert_ne!(base, sign_v1("s", "PUT", "", "", "d", "", "/b/k"));
        assert_ne!(base, sign_v1("s2", "GET", "", "", "d", "", "/b/k"));
        assert_ne!(base, sign_v1("s", "GET", "", "", "d", "", "/b/k2"));
        assert_ne!(base, sign_v1("s", "GET", "", "", "d2", "", "/b/k"));

        // 拼装与资源规范化（纯函数，无需客户端）。
        assert_eq!(authorization_header("id", &base), format!("OSS id:{base}"));
        assert_eq!(canonicalized_resource("b", ""), "/b/");
        assert_eq!(canonicalized_resource("b", "/k"), "/b/k");
        assert_eq!(split_parts(b"abcdef", 2).len(), 3);
    }

    /// `OssError::is_retryable`：只有「连接类且非鉴权降级」可重试。
    #[test]
    fn error_is_retryable_by_classification() {
        assert!(is_oss_retryable(&OssError::Connection(
            "oss GET network: connection reset".into()
        )));
        assert!(OssError::Connection("oss PUT server status=500".into()).is_retryable());

        // 鉴权/权限降级是第二道防线：即使被归入 Connection 也不得重试。
        for message in [
            "oss GET auth/forbidden status=403",
            "HTTP unauthorized",
            "403 Forbidden",
        ] {
            let error = OssError::Connection(message.into());
            assert!(!error.is_retryable(), "{message} 不得重试");
            assert!(!is_oss_retryable(&error));
        }

        assert!(!OssError::Config("bad".into()).is_retryable());
        assert!(!OssError::Backend("HTTP 404".into()).is_retryable());
        assert!(!OssError::Serialization("xml".into()).is_retryable());
        assert!(!OssError::Timeout("slow".into()).is_retryable());
        assert!(!OssError::Unsupported("closed".into()).is_retryable());
        assert!(!OssError::Io(std::io::Error::other("disk")).is_retryable());
    }
}

mod s3 {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    use bytes::Bytes;
    use objectx::s3::{
        is_s3_retryable, presign_get, DownloadOptions, ListObjectsResult, ObjectKey, ObjectMeta,
        S3Client, S3Config, S3Error, UploadOptions, ENV_ACCESS_KEY_ID, ENV_ACCESS_KEY_SECRET,
        ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET, ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT,
        ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT, ENV_MAX_RETRIES, ENV_REGION,
        ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN, ENV_USER_AGENT, HARD_MAX_IN_FLIGHT,
        HARD_MAX_PRESIGN_EXPIRES_SECS, HARD_MAX_REQUEST_TIMEOUT_MS, HARD_MAX_RETRIES,
        MAX_BUCKET_NAME_LEN,
    };

    /// 环境变量是进程级共享状态：本文件的 env 用例必须串行。
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    const ALL_ENV: [&str; 13] = [
        ENV_ENDPOINT,
        ENV_REGION,
        ENV_BUCKET,
        ENV_ACCESS_KEY_ID,
        ENV_ACCESS_KEY_SECRET,
        ENV_SESSION_TOKEN,
        ENV_FORCE_PATH_STYLE,
        ENV_REQUEST_TIMEOUT_MS,
        ENV_CONNECT_TIMEOUT_MS,
        ENV_MAX_RETRIES,
        ENV_MAX_IN_FLIGHT,
        ENV_USER_AGENT,
        ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP,
    ];

    fn env_guard() -> std::sync::MutexGuard<'static, ()> {
        ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn clear_env() {
        for name in ALL_ENV {
            std::env::remove_var(name);
        }
    }

    const AK_ID: &str = "AKIAIOSFODNN7EXAMPLE";
    const AK_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

    /// path-style + loopback HTTP + 单次尝试：本地桩服务每次操作只处理 1 个连接。
    fn config(endpoint: &str) -> S3Config {
        S3Config::builder()
            .endpoint(endpoint)
            .bucket("examplebucket")
            .access_key_id(AK_ID)
            .access_key_secret(AK_SECRET)
            .force_path_style(true)
            .request_timeout(Duration::from_millis(300))
            .connect_timeout(Some(Duration::from_millis(300)))
            .max_retries(1)
            .build()
            .expect("测试配置必须有效")
    }

    /// 起一个本地一次性 HTTP 服务，最多处理 `connections` 个请求，返回 `http://addr`。
    ///
    /// 服务线程随句柄被丢弃而分离；进程退出时自然结束，不阻塞用例。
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

    const LIST_BODY: &str = concat!(
        "<ListBucketResult>",
        "<Name>examplebucket</Name>",
        "<IsTruncated>false</IsTruncated>",
        "<Contents><Key>a.txt</Key><Size>3</Size><ETag>\"e1\"</ETag></Contents>",
        "<Contents><Key>dir/b.txt</Key><Size>5</Size></Contents>",
        "</ListBucketResult>"
    );

    /// `S3Config::from_env`：必填项（桶与凭据）缺失即 fail-closed；存在时按前缀读取。
    #[test]
    fn from_env_requires_credentials() {
        let _guard = env_guard();
        clear_env();

        let error = S3Config::from_env().expect_err("缺凭据必须失败");
        assert!(matches!(error, S3Error::Config(_)), "{error:?}");

        std::env::set_var(ENV_BUCKET, "env-bucket");
        std::env::set_var(ENV_ACCESS_KEY_ID, "env-id");
        std::env::set_var(ENV_ACCESS_KEY_SECRET, "env-secret");
        let config = S3Config::from_env().expect("三项必填齐备即成功");
        assert_eq!(config.bucket, "env-bucket");
        assert_eq!(config.access_key_id, "env-id");
        assert_eq!(config.region, "us-east-1", "region 未设置时取默认值");
        assert!(!config.force_path_style);

        // 覆盖项走同一前缀。
        std::env::set_var(ENV_REGION, "eu-west-1");
        std::env::set_var(ENV_FORCE_PATH_STYLE, "true");
        std::env::set_var(ENV_MAX_RETRIES, "5");
        std::env::set_var(ENV_ENDPOINT, "https://minio.example.com:9000");
        let config = S3Config::from_env().expect("覆盖项合法");
        assert_eq!(config.region, "eu-west-1");
        assert!(config.force_path_style);
        assert_eq!(config.max_retries, 5);
        assert_eq!(
            config.effective_endpoint(),
            "https://minio.example.com:9000"
        );

        // 越界必须报错，而不是静默收敛。
        std::env::set_var(ENV_MAX_RETRIES, (HARD_MAX_RETRIES + 1).to_string());
        let error = S3Config::from_env().expect_err("超过硬上限必须失败");
        assert!(error.to_string().contains("max_retries"), "{error}");

        clear_env();
    }

    /// `S3Config::from_toml`：凭据字段被 `deny_unknown_fields` 拒绝；非凭据字段可解析。
    #[test]
    fn from_toml_rejects_secret_keys() {
        let secret_line = format!(
        "bucket = \"examplebucket\"\naccess_key_id = \"{AK_ID}\"\naccess_key_secret = \"{AK_SECRET}\"\n"
    );
        let error = S3Config::from_toml(&secret_line).expect_err("access_key_secret 必须拒绝");
        assert!(error.to_string().contains("TOML"), "{error}");

        let token_line = "bucket = \"examplebucket\"\nsession_token = \"t\"\n";
        assert!(
            S3Config::from_toml(token_line).is_err(),
            "session_token 也必须拒绝"
        );

        // 合法 TOML：只含非凭据字段，解析后可直接用于构造 builder。
        let parsed = S3Config::from_toml(
            "endpoint = \"https://minio.example.com:9000\"\nbucket = \"examplebucket\"\n\
         access_key_id = \"AKIDEXAMPLE\"\nregion = \"eu-west-1\"\nmax_retries = 2\n",
        )
        .expect("非凭据字段必须可解析");
        assert_eq!(parsed.bucket, "examplebucket");
        assert_eq!(parsed.region, "eu-west-1");
        assert_eq!(parsed.max_retries, 2);
        // from_toml 只校验形态，凭据仍需外部注入；补上 secret 后完整校验通过。
        let complete = objectx::s3::S3ConfigBuilder::from_config(parsed)
            .access_key_secret(AK_SECRET)
            .build()
            .expect("补齐凭据后必须有效");
        assert_eq!(complete.access_key_id, "AKIDEXAMPLE");

        let malformed = S3Config::from_toml("this is not = = toml").expect_err("语法错误");
        assert!(matches!(malformed, S3Error::Config(_)), "{malformed:?}");
    }

    /// `S3Config::validate`：endpoint / 桶名 / 超时 / 限额形态与硬上界。
    #[test]
    fn validate_enforces_shape_and_bounds() {
        let builder = || {
            S3Config::builder()
                .bucket("examplebucket")
                .access_key_id(AK_ID)
                .access_key_secret(AK_SECRET)
        };

        // 桶名长度闭区间 3..=63。
        builder().bucket("ab").build().expect_err("过短");
        builder()
            .bucket("a".repeat(MAX_BUCKET_NAME_LEN))
            .build()
            .expect("恰为 63 字节合法");
        builder()
            .bucket("a".repeat(MAX_BUCKET_NAME_LEN + 1))
            .build()
            .expect_err("过长");

        // endpoint 只支持 http/https，且不得含路径前缀或查询串。
        for endpoint in [
            "ftp://example.com",
            "https://example.com/prefix",
            "https://example.com/?x=1",
        ] {
            assert!(
                builder().endpoint(endpoint).build().is_err(),
                "{endpoint} 必须拒绝"
            );
        }
        builder()
            .endpoint("https://minio.example.com:9000")
            .build()
            .expect("合法 endpoint");
        // 未配置 endpoint 时推导 AWS 官方端点。
        let derived = builder().build().expect("合法配置");
        assert_eq!(
            derived.effective_endpoint(),
            "https://s3.us-east-1.amazonaws.com"
        );

        // 超时与限额的闭区间上界。
        assert!(builder()
            .request_timeout(Duration::from_millis(HARD_MAX_REQUEST_TIMEOUT_MS + 1))
            .build()
            .is_err());
        builder()
            .request_timeout(Duration::from_millis(HARD_MAX_REQUEST_TIMEOUT_MS))
            .build()
            .expect("恰为硬上界合法");
        assert!(builder().request_timeout(Duration::ZERO).build().is_err());
        assert!(builder().max_retries(0).build().is_err());
        assert!(builder().max_retries(HARD_MAX_RETRIES + 1).build().is_err());
        assert!(builder().max_in_flight(0).build().is_err());
        assert!(builder()
            .max_in_flight(HARD_MAX_IN_FLIGHT + 1)
            .build()
            .is_err());

        // 凭据非空；session_token 若配置则不得为空串。
        assert!(builder().access_key_id(" ").build().is_err());
        assert!(builder().access_key_secret("").build().is_err());
        assert!(builder().session_token("").build().is_err());
        builder()
            .session_token("t")
            .build()
            .expect("非空 token 合法");
    }

    /// `S3Client::new`（同步）与 `S3Client::connect`（异步）：只做校验与构造，不发网络请求。
    #[tokio::test]
    async fn client_new_and_connect_do_not_network() {
        // 不可达端点：两者都必须成功——连通性由 ping 显式承担。
        let client = S3Client::new(config("http://127.0.0.1:1")).expect("同步构造不联网");
        assert_eq!(client.config().bucket, "examplebucket");

        let connected = S3Client::connect(config("http://127.0.0.1:1"))
            .await
            .expect("connect 也不发网络请求");
        assert_eq!(connected.config().bucket, "examplebucket");

        // 非法配置：两者都必须 fail-fast。
        assert!(S3Client::new(S3Config::default()).is_err());
        assert!(S3Client::connect(S3Config::default()).await.is_err());

        let bad_endpoint = S3Config::builder()
            .endpoint("https://example.com/prefix")
            .bucket("examplebucket")
            .access_key_id(AK_ID)
            .access_key_secret(AK_SECRET)
            .build();
        assert!(bad_endpoint.is_err(), "endpoint 含路径前缀必须拒绝");
    }

    /// `S3Client::ping`：按状态码判定可达性——200 / 403 可达，404 不可重试，5xx 可重试。
    #[tokio::test]
    async fn ping_distinguishes_reachable_from_forbidden() {
        for status in ["HTTP/1.1 200 OK", "HTTP/1.1 403 Forbidden"] {
            let endpoint = serve(status, "", 2);
            let client = S3Client::new(config(&endpoint)).expect("同步构造");
            client
                .ping()
                .await
                .unwrap_or_else(|error| panic!("{status} 表示端点可达（403 仅无权限）：{error:?}"));
            assert!(client.health_check().await.expect("结构化结果").healthy);
        }

        let missing = serve("HTTP/1.1 404 Not Found", "", 2);
        let client = S3Client::new(config(&missing)).expect("同步构造");
        let error = client.ping().await.expect_err("404 必须失败");
        assert!(!error.is_retryable(), "404 不可重试：{error:?}");

        let failing = serve("HTTP/1.1 500 Internal Server Error", "", 2);
        let client = S3Client::new(config(&failing)).expect("同步构造");
        let error = client.ping().await.expect_err("500 必须失败");
        assert!(error.is_retryable(), "5xx 可重试：{error:?}");

        let unreachable = S3Client::new(config("http://127.0.0.1:1")).expect("同步构造");
        let error = unreachable.ping().await.expect_err("不可达必须失败");
        assert!(
            matches!(error, S3Error::Connection(_) | S3Error::Timeout(_)),
            "{error:?}"
        );
        assert!(error.is_retryable());
    }

    /// `S3Client::put_object`：上传成功后返回的元数据必须携带真实 key 与字节数。
    #[tokio::test]
    async fn put_object_returns_metadata() {
        let endpoint = serve("HTTP/1.1 200 OK", "", 2);
        let client = S3Client::new(config(&endpoint)).expect("同步构造");
        let key = ObjectKey::new("dir/object.txt").expect("合法键");
        let body = Bytes::from_static(b"hello s3x");

        let meta: ObjectMeta = client
            .put_object(&key, body.clone(), &UploadOptions::default())
            .await
            .expect("200 必须视为上传成功");
        assert_eq!(meta.key, "dir/object.txt");
        assert_eq!(
            meta.size,
            u64::try_from(body.len()).unwrap_or(u64::MAX),
            "元数据必须反映真实字节数"
        );
        assert!(meta.etag.is_none(), "响应未带 ETag 时应为 None");
    }

    /// `S3Client::get_object_bytes`：读取响应体；404 归类远端错误并提取 S3 错误码。
    #[tokio::test]
    async fn get_object_bytes_surfaces_404() {
        let endpoint = serve("HTTP/1.1 200 OK", "body-bytes", 2);
        let client = S3Client::new(config(&endpoint)).expect("同步构造");
        let key = ObjectKey::new("a.txt").expect("合法键");
        let bytes = client.get_object_bytes(&key).await.expect("200 必须成功");
        assert_eq!(&bytes[..], b"body-bytes");

        let missing = serve(
        "HTTP/1.1 404 Not Found",
        "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>",
        2,
    );
        let client = S3Client::new(config(&missing)).expect("同步构造");
        let error = client
            .get_object_bytes(&key)
            .await
            .expect_err("404 必须失败");
        match &error {
            S3Error::Backend {
                status,
                code,
                message,
            } => {
                assert_eq!(*status, 404);
                assert_eq!(code.as_deref(), Some("NoSuchKey"));
                assert!(message.contains("does not exist"), "{message}");
            }
            other => panic!("意外的错误类型: {other:?}"),
        }
        assert!(!error.is_retryable(), "404 不可重试");
    }

    /// `S3Client::list_objects_v2`：解析键与大小；`max_keys=0` 在发请求前即拒绝。
    #[tokio::test]
    async fn list_objects_v2_parses_keys() {
        let endpoint = serve("HTTP/1.1 200 OK", LIST_BODY, 2);
        let client = S3Client::new(config(&endpoint)).expect("同步构造");
        let result: ListObjectsResult = client
            .list_objects_v2(None, None, Some(10))
            .await
            .expect("200 必须解析成功");
        assert_eq!(result.keys.len(), 2);
        assert_eq!(result.keys[0].key, "a.txt");
        assert_eq!(result.keys[0].size, 3);
        assert_eq!(result.keys[0].etag.as_deref(), Some("e1"));
        assert_eq!(result.keys[1].key, "dir/b.txt");
        assert!(!result.is_truncated);

        // max_keys 为 0 属本地参数错误：不得发出请求（端点不可达也不会变成网络错误）。
        let offline = S3Client::new(config("http://127.0.0.1:1")).expect("同步构造");
        let error = offline
            .list_objects_v2(None, None, Some(0))
            .await
            .expect_err("max_keys=0 必须拒绝");
        assert!(matches!(error, S3Error::Config(_)), "{error:?}");
    }

    /// `S3Client::delete_objects`：`DeleteObjects` POST 合并 `<Deleted>` 与逐键 `<Error>`；
    /// 空输入不发请求。
    #[tokio::test]
    async fn delete_objects_posts_and_merges() {
        let body = concat!(
            "<DeleteResult>",
            "<Deleted><Key>a.txt</Key></Deleted>",
            "<Error><Key>b.txt</Key><Code>AccessDenied</Code><Message>denied</Message></Error>",
            "</DeleteResult>"
        );
        let endpoint = serve("HTTP/1.1 200 OK", body, 1);
        let client = S3Client::new(config(&endpoint)).expect("同步构造");
        let keys = [
            ObjectKey::new("a.txt").expect("合法键"),
            ObjectKey::new("b.txt").expect("合法键"),
        ];
        let result = client
            .delete_objects(&keys)
            .await
            .expect("DeleteObjects 必须成功");
        assert_eq!(result.deleted, vec!["a.txt"]);
        assert_eq!(result.errors.len(), 1);
        assert_eq!(result.errors[0].key, "b.txt");
        assert_eq!(result.errors[0].code, "AccessDenied");

        // 空输入不发请求：端点不可达也必须成功。
        let offline = S3Client::new(config("http://127.0.0.1:1")).expect("同步构造");
        let empty = offline
            .delete_objects(&[])
            .await
            .expect("空批量删除不发请求");
        assert!(empty.deleted.is_empty() && empty.errors.is_empty());
    }

    /// `S3Client::put_objects` / `get_objects`：扇出逐项成败，结果顺序与请求一致。
    #[tokio::test]
    async fn put_get_objects_fan_out_per_item() {
        let endpoint = serve("HTTP/1.1 200 OK", "payload", 8);
        let client = S3Client::new(config(&endpoint)).expect("同步构造");
        let items = [
            (
                ObjectKey::new("a.txt").expect("合法键"),
                Bytes::from_static(b"1"),
            ),
            (
                ObjectKey::new("b.txt").expect("合法键"),
                Bytes::from_static(b"2"),
            ),
        ];
        let puts = client.put_objects(&items, &UploadOptions::default()).await;
        assert_eq!(puts.len(), 2);
        assert_eq!(puts[0].key, "a.txt");
        assert_eq!(puts[1].key, "b.txt");
        assert!(puts.iter().all(|item| item.result.is_ok()));

        let keys = [
            ObjectKey::new("a.txt").expect("合法键"),
            ObjectKey::new("b.txt").expect("合法键"),
        ];
        let gets = client.get_objects(&keys, &DownloadOptions::default()).await;
        assert_eq!(gets.len(), 2);
        assert_eq!(gets[0].key, "a.txt");
        assert_eq!(gets[1].key, "b.txt");
        for item in &gets {
            let (_, body) = item.result.as_ref().expect("批量 get 必须成功");
            assert_eq!(&body[..], b"payload");
        }
    }

    /// `S3Client` 批量混合失败、>1000 键分块、POST ?delete + Content-MD5 抓包与并发背压。
    #[tokio::test]
    async fn s3_batch_mixed_failures_chunking_and_backpressure() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let active = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));

        let cap_clone = Arc::clone(&captured);
        let act_clone = Arc::clone(&active);
        let max_clone = Arc::clone(&max_seen);
        std::thread::spawn(move || {
            let mut idx = 0usize;
            for stream in listener.incoming().flatten() {
                idx += 1;
                let cur = act_clone.fetch_add(1, Ordering::SeqCst) + 1;
                max_clone.fetch_max(cur, Ordering::SeqCst);
                let mut stream = stream;
                let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                let mut buf = [0_u8; 4096];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                cap_clone.lock().expect("lock").push(req.clone());

                let (status, body) = if req.contains("?delete") {
                    if idx >= 6 {
                        ("HTTP/1.1 200 OK", "<DeleteResult/>")
                    } else {
                        (
                            "HTTP/1.1 200 OK",
                            "<DeleteResult><Deleted><Key>k0</Key></Deleted></DeleteResult>",
                        )
                    }
                } else if idx == 2 || idx == 4 {
                    (
                        "HTTP/1.1 404 Not Found",
                        "<Error><Code>NoSuchKey</Code></Error>",
                    )
                } else {
                    std::thread::sleep(Duration::from_millis(25));
                    ("HTTP/1.1 200 OK", "ok")
                };
                let resp = format!(
                    "{status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
                act_clone.fetch_sub(1, Ordering::SeqCst);
                if idx >= 7 {
                    break;
                }
            }
        });

        let mut cfg = config(&format!("http://{addr}"));
        cfg.max_in_flight = 2;
        let client = S3Client::new(cfg).expect("client");

        // 并发背压：4 个并发 put_objects 受 max_in_flight=2 限制。
        let items: Vec<(ObjectKey, Bytes)> = (0..4)
            .map(|i| {
                (
                    ObjectKey::new(format!("b/{i}.txt")).unwrap(),
                    Bytes::from_static(b"x"),
                )
            })
            .collect();
        let puts = client.put_objects(&items, &UploadOptions::default()).await;
        assert_eq!(puts.len(), 4);
        assert!(puts[0].result.is_ok());
        assert!(matches!(
            puts[1].result,
            Err(S3Error::Backend { status: 404, .. })
        ));
        assert!(
            max_seen.load(Ordering::SeqCst) <= 2,
            "并发不得突破 max_in_flight=2"
        );

        // 1001 键跨 chunk 合并 + 校验 POST ?delete 与 Content-MD5。
        let del_keys: Vec<ObjectKey> = (0..=objectx::s3::MAX_DELETE_OBJECTS)
            .map(|i| ObjectKey::new(format!("d/{i}")).unwrap())
            .collect();
        let merged = client
            .delete_objects(&del_keys)
            .await
            .expect("分块删除成功");
        assert_eq!(merged.deleted, vec!["k0"]);

        let reqs = captured.lock().expect("lock");
        let delete_reqs: Vec<&String> = reqs.iter().filter(|r| r.contains("?delete")).collect();
        assert_eq!(delete_reqs.len(), 2, "1001 键必须分 2 个 chunk 发送");
        for dr in delete_reqs {
            let lower = dr.to_ascii_lowercase();
            assert!(lower.starts_with("post "), "{dr}");
            assert!(lower.contains("content-md5:"), "{dr}");
        }
    }

    /// `S3Client::get_objects`：非法 range 逐项落 `Err`，不影响其它项。
    #[tokio::test]
    async fn get_objects_surfaces_per_item_errors() {
        let endpoint = serve("HTTP/1.1 200 OK", "payload", 4);
        let client = S3Client::new(config(&endpoint)).expect("同步构造");
        let keys = [
            ObjectKey::new("a.txt").expect("合法键"),
            ObjectKey::new("b.txt").expect("合法键"),
        ];
        // 起点大于终点：本地参数错误，每项独立为 Err，不发请求。
        let results = client
            .get_objects(&keys, &DownloadOptions::with_range(9, 0))
            .await;
        assert_eq!(results.len(), 2);
        for item in &results {
            let error = item.result.as_ref().expect_err("非法 range 必须逐项落 Err");
            assert!(matches!(error, S3Error::Config(_)), "{item:?}");
        }
    }

    /// `ObjectKey::new`：唯一合法对象键入口，构造期完成全部校验。
    #[test]
    fn object_key_rejects_traversal() {
        let too_long = "k".repeat(objectx::s3::MAX_OBJECT_KEY_BYTES + 1);
        for bad in [
            "",
            "/leading",
            "..",
            "a/../b",
            "line\nbreak",
            "ansi\u{1b}[31m",
            too_long.as_str(),
        ] {
            assert!(ObjectKey::new(bad).is_err(), "非法键 {bad:?} 必须拒绝");
        }
        let ok = ObjectKey::new("dir/子目录/object v1.txt").expect("合法键");
        assert_eq!(ok.as_str(), "dir/子目录/object v1.txt");
        assert_eq!(ok.as_ref(), "dir/子目录/object v1.txt");
        assert_eq!(ok.to_string(), "dir/子目录/object v1.txt");
    }

    /// `presign_get`：query-string 方式签名；有效期收敛到 `1..=7 天`；明文 HTTP 需显式放行。
    #[test]
    fn presign_get_signs_and_clamps_expiry() {
        let base = S3Config::builder()
            .bucket("examplebucket")
            .access_key_id(AK_ID)
            .access_key_secret(AK_SECRET)
            .build()
            .expect("AWS 默认端点");
        let key = ObjectKey::new("dir/test.txt").expect("合法键");

        let url = presign_get(&base, &key, 900).expect("预签名必须成功");
        assert!(
            url.starts_with("https://examplebucket.s3.us-east-1.amazonaws.com/dir/test.txt?"),
            "{url}"
        );
        let parsed = url::Url::parse(&url).expect("预签名 URL 合法");
        let params: std::collections::BTreeMap<String, String> = parsed
            .query_pairs()
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect();
        assert_eq!(params.get("X-Amz-Expires").map(String::as_str), Some("900"));
        assert_eq!(
            params.get("X-Amz-Algorithm").map(String::as_str),
            Some("AWS4-HMAC-SHA256")
        );
        assert!(params
            .get("X-Amz-Signature")
            .is_some_and(|signature| signature.len() == 64));
        assert!(!url.contains(AK_SECRET), "URL 不得携带 secret");

        // 有效期收敛：0 -> 1，极大 -> 7 天。
        let lower = url::Url::parse(&presign_get(&base, &key, 0).unwrap()).unwrap();
        let lower_expires = lower
            .query_pairs()
            .find(|(name, _)| name == "X-Amz-Expires")
            .map(|(_, value)| value.into_owned())
            .unwrap();
        assert_eq!(lower_expires, "1");
        let upper = url::Url::parse(&presign_get(&base, &key, u64::MAX).unwrap()).unwrap();
        let upper_expires = upper
            .query_pairs()
            .find(|(name, _)| name == "X-Amz-Expires")
            .map(|(_, value)| value.into_owned())
            .unwrap();
        assert_eq!(upper_expires, HARD_MAX_PRESIGN_EXPIRES_SECS.to_string());

        // 明文 HTTP endpoint：默认拒绝，显式放行后才可用。
        let plain = config("http://127.0.0.1:9000");
        let error = presign_get(&plain, &key, 60).expect_err("明文 HTTP 默认拒绝");
        assert!(matches!(error, S3Error::Config(_)), "{error:?}");
        let allowed = S3Config::builder()
            .endpoint("http://127.0.0.1:9000")
            .bucket("examplebucket")
            .access_key_id(AK_ID)
            .access_key_secret(AK_SECRET)
            .force_path_style(true)
            .allow_unsigned_payload_over_http(true)
            .build()
            .expect("显式放行");
        presign_get(&allowed, &key, 60).expect("显式放行后必须成功");
    }

    /// `S3Error::is_retryable`：错误码优先于状态码，其余按状态分类。
    #[test]
    fn error_is_retryable_matrix() {
        fn backend(status: u16, code: Option<&str>) -> S3Error {
            S3Error::Backend {
                status,
                code: code.map(str::to_owned),
                message: "m".to_owned(),
            }
        }

        for retryable in [
            S3Error::Connection("x".into()),
            S3Error::Io(std::io::Error::other("x")),
            S3Error::Timeout("x".into()),
            backend(500, None),
            backend(503, Some("ServiceUnavailable")),
            backend(429, None),
            backend(408, None),
            // 错误码优先：瞬时码挂在 3xx / 4xx 上同样可重试（AWS 的 RequestTimeout 是 400）。
            backend(400, Some("RequestTimeout")),
            backend(400, Some("SlowDown")),
            backend(403, Some("SlowDown")),
        ] {
            assert!(retryable.is_retryable(), "{retryable:?} 应可重试");
            assert!(is_s3_retryable(&retryable));
        }

        for permanent in [
            S3Error::Config("x".into()),
            S3Error::Serialization("x".into()),
            S3Error::Unsupported("x".into()),
            S3Error::InvalidObjectKey("x".into()),
            backend(400, Some("InvalidRequest")),
            backend(400, None),
            backend(401, None),
            backend(403, Some("SignatureDoesNotMatch")),
            backend(404, Some("NoSuchKey")),
            backend(409, None),
        ] {
            assert!(!permanent.is_retryable(), "{permanent:?} 不应可重试");
        }
    }
}

mod minio {
    //! MinIO 后端 TDD 探针（特性 002）：`MinioClient` 是 `S3Client` 的显式门面，
    //! 数据面正确性由 `mod s3` 探针承担；此处覆盖 MinIO 语义的配置加载、
    //! 构造不联网与探活失败面；对应 TDD-PROBE 行登记在文件头总表。

    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    use bytes::Bytes;
    use objectx::minio::{MinioClient, MinioConfig};
    use objectx::minio::{
        ENV_ACCESS_KEY_ID, ENV_ACCESS_KEY_SECRET, ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, ENV_BUCKET,
        ENV_CONNECT_TIMEOUT_MS, ENV_ENDPOINT, ENV_FORCE_PATH_STYLE, ENV_MAX_IN_FLIGHT,
        ENV_MAX_RETRIES, ENV_REGION, ENV_REQUEST_TIMEOUT_MS, ENV_SESSION_TOKEN, ENV_USER_AGENT,
    };
    use objectx::s3::{DownloadOptions, ObjectKey, S3Error, UploadOptions};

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
    fn minio_from_env_requires_credentials() {
        let _guard = env_guard();
        assert!(
            MinioConfig::from_env().is_err(),
            "缺失必填凭据必须 fail-closed"
        );
        std::env::set_var(ENV_BUCKET, "env-bucket");
        std::env::set_var(ENV_ACCESS_KEY_ID, "env-key");
        std::env::set_var(ENV_ACCESS_KEY_SECRET, "env-secret");
        let config = MinioConfig::from_env().expect("必填项齐全应成功");
        let inner = config.s3_config();
        assert_eq!(inner.endpoint.as_deref(), Some("http://localhost:9000"));
        assert_eq!(inner.region, "us-east-1");
        assert!(inner.force_path_style);
    }

    #[test]
    fn minio_builder_defaults_are_local() {
        let config = valid_config();
        let inner = config.s3_config();
        assert_eq!(inner.endpoint.as_deref(), Some("http://localhost:9000"));
        assert!(inner
            .endpoint
            .as_deref()
            .is_some_and(|e| e.contains("localhost") || e.contains("127.0.0.1")));
        assert_eq!(inner.region, "us-east-1");
        assert!(inner.force_path_style);
        config.validate().expect("合法配置应通过校验");
    }

    #[tokio::test]
    async fn minio_client_new_and_connect_do_not_network() {
        let client = MinioClient::new(valid_config()).expect("合法配置应构造成功");
        let client2 = MinioClient::connect(valid_config())
            .await
            .expect("connect 不联网应成功");
        assert_eq!(client.config().bucket, client2.config().bucket);
        // Deserialize 不经过 validate：非法配置必须在 new/connect 被拒（fail-closed）。
        let bad: MinioConfig =
            serde_json::from_str("{}").expect("空对象可反序列化（serde 不校验）");
        assert!(MinioClient::new(bad.clone()).is_err());
        assert!(MinioClient::connect(bad).await.is_err());
    }

    #[tokio::test]
    async fn minio_ping_surfaces_unreachable() {
        // 绑定 loopback 端口但不 accept：TCP 可连、HTTP 无响应；
        // 短超时 + 最小重试次数使 ping 必然失败，离线且确定。
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let port = listener.local_addr().expect("local_addr").port();
        let config = MinioConfig::builder()
            .endpoint(format!("http://127.0.0.1:{port}"))
            .bucket("probe-bucket")
            .access_key_id("probe-key")
            .access_key_secret("probe-secret")
            .request_timeout(Duration::from_millis(300))
            .max_retries(1)
            .build()
            .expect("合法配置应构建成功");
        let client = MinioClient::new(config).expect("构造成功");
        let err = client.ping().await.expect_err("挂起端点必须被判为不可达");
        assert!(
            !matches!(err, S3Error::Config(_)),
            "不应被本地 Config 拦截：{err:?}"
        );
        drop(listener);

        // 200 / 403 可达验证。
        for status in ["HTTP/1.1 200 OK", "HTTP/1.1 403 Forbidden"] {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
            let port = listener.local_addr().expect("addr").port();
            std::thread::spawn(move || {
                if let Ok((mut stream, _)) = listener.accept() {
                    let mut buf = [0_u8; 1024];
                    let _ = stream.read(&mut buf);
                    let resp =
                        format!("{status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                    let _ = stream.write_all(resp.as_bytes());
                }
            });
            let cfg = MinioConfig::builder()
                .endpoint(format!("http://127.0.0.1:{port}"))
                .bucket("probe-bucket")
                .access_key_id("probe-key")
                .access_key_secret("probe-secret")
                .max_retries(1)
                .build()
                .expect("config");
            MinioClient::new(cfg)
                .expect("client")
                .ping()
                .await
                .expect("200/403 均应判为可达");
        }
    }

    #[test]
    fn minio_validate_and_from_toml_enforce_contracts() {
        let empty: MinioConfig = serde_json::from_str("{}").expect("serde");
        assert!(matches!(empty.validate(), Err(S3Error::Config(_))));

        let parsed = MinioConfig::from_toml("bucket = \"demo\"\naccess_key_id = \"ak\"\n")
            .expect("合法 TOML 应解析");
        assert_eq!(parsed.s3_config().bucket, "demo");
        assert!(matches!(parsed.validate(), Err(S3Error::Config(_))));

        let bad_secret = MinioConfig::from_toml(
            "bucket = \"demo\"\naccess_key_id = \"ak\"\naccess_key_secret = \"sec\"\n",
        )
        .expect_err("TOML 含 secret 必须拒绝");
        assert!(matches!(bad_secret, S3Error::Config(_)));
    }

    #[test]
    fn minio_connect_from_env_fails_closed_on_invalid() {
        let _guard = env_guard();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime");
        assert!(matches!(
            rt.block_on(MinioClient::connect_from_env()),
            Err(S3Error::Config(_))
        ));

        std::env::set_var(ENV_BUCKET, "env-bucket");
        std::env::set_var(ENV_ACCESS_KEY_ID, "env-key");
        std::env::set_var(ENV_ACCESS_KEY_SECRET, "env-secret");
        std::env::set_var(ENV_MAX_RETRIES, "not-a-number");
        let err = rt
            .block_on(MinioClient::connect_from_env())
            .expect_err("非法数值环境变量必须 fail-closed");
        assert!(matches!(err, S3Error::Config(_)), "{err:?}");

        std::env::remove_var(ENV_MAX_RETRIES);
        std::env::set_var(ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, "maybe");
        let bool_err = rt
            .block_on(MinioClient::connect_from_env())
            .expect_err("非法布尔环境变量必须 fail-closed");
        assert!(matches!(bool_err, S3Error::Config(_)), "{bool_err:?}");

        std::env::set_var(ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP, "true");
        let client = rt
            .block_on(MinioClient::connect_from_env())
            .expect("合法环境变量应构造成功");
        assert!(client.config().allow_unsigned_payload_over_http);
    }

    #[tokio::test]
    async fn minio_batch_put_get_delete_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        std::thread::spawn(move || {
            let responses = [
                ("HTTP/1.1 200 OK", ""),
                ("HTTP/1.1 200 OK", ""),
                ("HTTP/1.1 200 OK", "m1"),
                ("HTTP/1.1 404 Not Found", "<Error><Code>NoSuchKey</Code></Error>"),
                (
                    "HTTP/1.1 200 OK",
                    "<DeleteResult><Deleted><Key>a.txt</Key></Deleted><Error><Key>b.txt</Key><Code>AccessDenied</Code><Message>denied</Message></Error></DeleteResult>",
                ),
            ];
            for (status, body) in responses {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let mut buf = [0_u8; 2048];
                let _ = stream.read(&mut buf);
                let resp = format!(
                    "{status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });

        let cfg = MinioConfig::builder()
            .endpoint(format!("http://{addr}"))
            .bucket("demo-bucket")
            .access_key_id("minioadmin")
            .access_key_secret("minioadmin")
            .max_in_flight(1)
            .max_retries(1)
            .build()
            .expect("config");
        let client = MinioClient::new(cfg).expect("client");

        let k1 = ObjectKey::new("a.txt").unwrap();
        let k2 = ObjectKey::new("b.txt").unwrap();
        let puts = client
            .put_objects(
                &[
                    (k1.clone(), Bytes::from_static(b"1")),
                    (k2.clone(), Bytes::from_static(b"2")),
                ],
                &UploadOptions::default(),
            )
            .await;
        assert_eq!(puts.len(), 2);
        assert_eq!(puts[0].key, "a.txt");
        assert_eq!(puts[1].key, "b.txt");
        assert!(puts.iter().all(|item| item.result.is_ok()));

        let gets = client
            .get_objects(&[k1.clone(), k2.clone()], &DownloadOptions::default())
            .await;
        assert_eq!(gets.len(), 2);
        assert_eq!(gets[0].key, "a.txt");
        assert_eq!(gets[1].key, "b.txt");
        assert_eq!(&gets[0].result.as_ref().expect("200").1[..], b"m1");
        assert!(matches!(
            gets[1].result,
            Err(S3Error::Backend { status: 404, .. })
        ));

        let del = client
            .delete_objects(&[k1, k2])
            .await
            .expect("delete_objects");
        assert_eq!(del.deleted, vec!["a.txt"]);
        assert_eq!(del.errors.len(), 1);
        assert_eq!(del.errors[0].key, "b.txt");
        assert_eq!(del.errors[0].code, "AccessDenied");
    }
}
