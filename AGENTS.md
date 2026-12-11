# objectx Agent 指南

> 本文件为 AI Agent 在本仓库工作时的入口指南。

## 项目定位

对象存储适配器，单 crate 三后端：`oss`（阿里云 OSS，Signature V1）、`s3`（AWS S3 /
S3 兼容，手写 SigV4）、`minio`（MinIO，包装 `s3` 客户端）。由原 `ossx` / `s3x`
两仓合并而来（工作区 `docs/decisions/DDR-047.md`）；零内部耦合，不依赖
kernel/contracts 等私有 crate。

## 技术栈

- Rust edition 2021, rust-version 1.88
- 关键依赖: `reqwest`（rustls-tls + stream）、`tokio`、`hmac`/`sha1`/`sha2`/`hex`、
  `percent-encoding`、`quick-xml`、`bytes`、`serde`、`serde_json`、`thiserror`、
  `tracing`、`chrono`、`base64`、`toml`、`url`、`futures-core`/`futures-util`
- 零内部耦合，不依赖 kernel/contracts 等私有 crate

## 代码结构

```text
src/
├── lib.rs      # 入口：模块声明 + public_api_surface 测试
├── minio.rs    # MinIO 后端公开门面
├── minio/
│   ├── builder.rs            # MinioConfigBuilder 链式构造
│   ├── client.rs             # MinioClient 委托 S3 客户端
│   ├── config.rs             # MinioConfig、默认值与 TOML 装载
│   ├── env.rs                # 环境变量常量与装载
│   └── tests.rs              # 配置与客户端行为测试
├── oss/        # 原 ossx 全部实现
│   ├── client.rs + client/   # OssClient 门面、endpoint/http/lifecycle/multipart/object/xml
│   ├── config.rs + config/   # OssConfig 门面、builder/envvars/tomlfile
│   ├── credential.rs         # CredentialProvider / StaticCredentialProvider
│   ├── error.rs              # OssError / OssResult
│   ├── pool.rs + pool/       # OssPool 门面、health/lifecycle/ops
│   ├── presign.rs            # presign_url / PresignOptions
│   ├── retry.rs              # RetryConfig / with_retry
│   ├── sign.rs               # sign_v1 / authorization_header / canonicalized_resource
│   ├── sts.rs                # StsCredentialProvider / StsConfig / AssumeRole
│   ├── types.rs              # ObjectKey / ObjectMeta / UploadOptions / DownloadOptions / ByteStream
│   └── mod.rs
└── s3/         # 原 s3x 全部实现
    ├── client.rs + client/   # S3Client 门面、api/inner
    ├── config.rs + config/   # S3Config 门面、builder/endpoint/env/validate
    ├── error.rs              # S3Error / S3Result
    ├── presign.rs            # presign_get / presign_put / presign_url
    ├── retry.rs              # RetryConfig / with_retry / backoff_delay
    ├── sign.rs               # sign_request / canonical_* / signing_key 等 SigV4 原语
    ├── types.rs              # ObjectKey / ObjectMeta / UploadOptions / DownloadOptions / ByteStream
    ├── xml.rs                # ListObjectsV2 / DeleteObjects / 错误响应 XML
    └── mod.rs
```

测试按后端分前缀：`tests/oss_*.rs`、`tests/s3_*.rs`，共享形态的离线 E2E 为
`tests/e2e_oss.rs` / `tests/e2e_s3.rs`，真连测试为 `tests/live_oss.rs` /
`tests/live_s3.rs`（`#[ignore]`）。基准为 `benches/hot_path_oss.rs` /
`benches/hot_path_s3.rs`。

## 开发约定

- 注释与文档使用简体中文；标识符保持英文
- 错误：各后端 `XxxError` thiserror 枚举 + `#[non_exhaustive]` + `XxxResult<T>` 别名
- 配置：结构体 + `builder()`/`from_env()`/`from_toml()` + `validate()` + fail-fast；
  环境变量前缀 `FOUNDATIONX_OBJECTX_OSS_` / `FOUNDATIONX_OBJECTX_S3_` /
  `FOUNDATIONX_OBJECTX_MINIO_`，使用 `ENV_*` 常量
- 凭据只能从 env 或 builder 注入，`from_toml` 拒绝 secret 键，
  `Debug` 输出与错误消息不回显 `AccessKeySecret` / `access_key_secret` / `session_token`
- 禁止裸 `unwrap()`（库代码）
- async tokio，禁止阻塞 I/O；`#![forbid(unsafe_code)]`；
  `#![deny(missing_docs)]`、`#![deny(unreachable_pub)]` 不得移除
- `oss` 远程 endpoint 强制 HTTPS，HTTP 仅允许 loopback 开发端点
- `s3` SigV4 改动必须通过 AWS 官方 `aws-sig-v4-test-suite` 已知向量测试
- 资源上界（对象大小、缓冲、并发、错误体）构建期校验并 clamp 到 `HARD_MAX_*`
- `minio` 只做配置收敛与客户端包装，禁止复制 `s3` 协议代码

## 门禁（P0）

```bash
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo package --no-verify
```

热路径基准（离线，无需对象存储服务）：

```bash
cargo bench --bench hot_path_oss -- --quick
cargo bench --bench hot_path_s3 -- --quick
```

## 相关文档

- 组织 Rust 规范：`~/org-config/rulesets/rust/RULES.md`
- API 文档：`docs/API.md`
- 标准与验收：`docs/标准.md`
- 术语与领域语言：`CONTEXT.md`
- 贡献指南：`CONTRIBUTING.md`
- 变更记录：`CHANGELOG.md`
- 基准测试：`benches/hot_path_oss.rs`、`benches/hot_path_s3.rs`
