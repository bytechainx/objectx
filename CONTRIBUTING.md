# CONTRIBUTING.md — 贡献指南（objectx）

本文件面向贡献者，汇总本地门禁与提交约定。
AI Agent 的工作约定另见 [`AGENTS.md`](./AGENTS.md)；术语与领域语言见 [`CONTEXT.md`](./CONTEXT.md)。

## 开发流程

- 本仓库是**独立的单 crate 仓库**，不依赖主工程及其内部 crate（`kernel` /
  `contracts` / `resiliencx` 等），全部依赖来自 crates.io 公开包。
- substantial 变更走 feature branch → MR → review → merge，**禁止直接 push `main`**。
- 提交信息遵循 Conventional Commits（`feat:` / `fix:` / `docs:` / `ci:` / `chore:` /
  `refactor:`），描述用简体中文。

## 本地门禁（P0）

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

元数据完整性门禁（**不发布 crates.io**，此命令只校验打包元数据）：

```bash
cargo package --no-verify --allow-dirty
```

热路径基准（离线，无需对象存储服务，可选）：

```bash
cargo bench --bench hot_path_oss -- --quick
cargo bench --bench hot_path_s3 -- --quick
```

## 本机前置：`*.localhost` 必须可解析（`oss` 后端）

`oss` 用**虚拟主机风格寻址**（`{bucket}.{host}`），故离线测试起的本地 HTTP 桩
要求 `{bucket}.localhost` 这类主机名**可解析**。`src/oss/client/endpoint.rs` 的
错误消息已注明「IP 端点不支持 OSS 虚拟主机风格，本地联调请用 `*.localhost`」。

部分解析器（如 glibc + `/etc/nsswitch.conf` 的 `files` 优先、无 systemd-resolved 时）
**不**按 RFC 6761 把 `*.localhost` 解析到回环，导致 `cargo test` 在
`tests/oss_*.rs` 等用例上报「连接失败」且桩收不到请求。

**修复**：在 `/etc/hosts` 补测试用到的 bucket 名（`bucket.localhost` 已有先例）：

```text
127.0.0.1 b.localhost
127.0.0.1 bucket.localhost
127.0.0.1 demo-bucket.localhost
127.0.0.1 e2e-bucket.localhost
127.0.0.1 unreachable-bucket.localhost
127.0.0.1 example-bucket.localhost
```

验证：`getent hosts demo-bucket.localhost` 应有输出。CI 按 RFC 6761 解析
`*.localhost`，故无此前置。

## 复用口径（不发布 crates.io）

- 本 crate **不发布到 crates.io**，仅以 Git 源码 / git 依赖形式复用。
- 文档与元数据中不得出现「可独立发布」「可直接 `cargo publish`」等表述，
  也不得放置 crates.io / docs.rs 徽章与外链。
- `Cargo.toml` 的 `documentation` 指向仓库 README。
- 消费方引入方式（README「安装」小节为准）：

  ```toml
  [dependencies]
  objectx = { git = "https://github.com/bytechainx/objectx" }
  ```

## 开发约定

- 注释、文档、错误消息使用**简体中文**；标识符保持英文。
- 错误类型：`thiserror` 枚举 + `#[non_exhaustive]` + `pub type XxxResult<T>` 别名
  （`OssResult` / `S3Result`）。
- 不在库代码里裸 `unwrap()`（`[lints.clippy]` 已 `deny` `unwrap_used` / `expect_used` /
  `panic`）。库内单测经 `src/lib.rs` 的 `#![cfg_attr(test, allow(...))]` 豁免，集成测试
  目标（`tests/*.rs`、`benches/*.rs`）经 `#![allow(...)]` 豁免。
- 所有 `pub` 项必须有中文 `///` 文档（`missing_docs` 已 `deny`）。
- 集成测试**必须离线运行**，不触碰真实网络；真连测试走 `#[ignore]` 的 `live_*` 层，
  须注入 `FOUNDATIONX_OBJECTX_*` 环境变量。
- MSRV 为 `1.88`，edition 2021；升级下界必须同步 `rust-version` 与 CI。
- `ObjectKey` 是唯一合法的对象键入口：构造时校验长度与字符，数据面方法只接受
  `ObjectKey`，禁止把裸 `String` 直接拼进 URL。
- 签名统一走各后端纯函数入口（`oss`：`sign_v1` / `authorization_header` /
  `canonicalized_resource*`；`s3`：`sign_request` / `canonical_*`），禁止手工构造
  `Authorization` 头。`s3` 签名改动必须通过 AWS 官方已知向量测试。
- 资源上界（对象大小、缓冲、并发、错误体）在构建期校验并 clamp 到 `HARD_MAX_*`；
  新增可变上界须同时更新常量与校验。
- `oss` 远程 endpoint 强制 HTTPS，HTTP 仅允许 loopback 开发端点；`s3` 明文 HTTP 上的
  `UNSIGNED-PAYLOAD` 默认拒绝。凭据只能经环境变量或 builder 注入，TOML 拒绝
  `access_key_secret` / `session_token`。
- `minio` 只做配置收敛与 `s3` 客户端包装，禁止复制协议代码。
- 公共 API 面由 `src/lib.rs` 的 `public_api_surface` 测试锁定，新增/删除导出必须同步
  该测试、`docs/API.md` 与 `docs/标准.md`。

## 提交前自检清单

- [ ] `cargo fmt --all -- --check` 通过
- [ ] `cargo clippy --all-targets -- -D warnings` 通过
- [ ] `cargo test --all-targets` 通过
- [ ] `cargo package --no-verify --allow-dirty` 通过
- [ ] 新增 `pub` 项都有中文 `///` 文档
- [ ] 文档中无「可独立发布」/ crates.io / docs.rs 表述
- [ ] 新增请求路径复用各后端签名入口，未手工构造 `Authorization` 头
