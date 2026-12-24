# Changelog — objectx

本文件记录 `objectx` 的用户可见变更，遵循 [Keep a Changelog](https://keepachangelog.com/)
与 [Semantic Versioning](https://semver.org/)。

`objectx` 由原 `ossx`（阿里云 OSS 适配器）与 `s3x`（AWS S3 / S3 兼容适配器）
合并而来，并新增 `minio` 显式第三后端（工作区 `docs/decisions/DDR-047.md`）。
合并后从 `0.1.0` 重新起算；前身仓的版本线不在本文件中延续。

## [Unreleased]

### 新增

- 批量数据面：`oss` / `s3` / `minio` 三后端新增 `put_objects` / `get_objects`
  （扇出逐项成败、结果顺序与请求一致）与 `delete_objects`（协议级批量删除：
  `oss` 走 `DeleteMultipleObjects`、`s3` 走 `DeleteObjects`，单次 ≤1000 键自动
  分块，`Content-MD5` 自动计算，逐键结果经 `DeleteObjectsResult` 合并）；
  `OssPool` 同步提供批量委托。新增公开类型 `BatchItem` / `DeleteError` /
  `DeleteObjectsResult` 与常量 `MAX_DELETE_OBJECTS`；`Cargo.toml` 新增 `md-5`
  依赖用于 `Content-MD5` 摘要。

### 变更

- `MinioConfig::from_env` 改为 fail-closed：非法布尔或数值环境变量返回 `S3Error::Config`（不再静默回落默认值），并补齐 `ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP` 读取与 `MinioConfig::from_toml`（拒绝 `access_key_secret` / `session_token`）。
- `oss` 后端 `normalize_key` 补齐控制字符校验；`OssPool::{put_objects,get_objects}` 修复批量计数双计（仅由单次数据面按逐项成败计一次）。
- `oss` / `s3` `DeleteResult` XML 解析支持自闭合 `<DeleteResult/>` 与 `<![CDATA[...]]>`；补齐三后端 `public_api_surface`、`tests/e2e_minio.rs` 与 `tests/live_minio.rs`。
- `Cargo.toml` 补 `[package.metadata.bytechainx]`（`module_id` / `owner` / `role` /
  `semantic_contract`），对齐工作区 COLA ontology 登记要求（特性 008 `CAO-001`）。
- `MinioConfig` 补 `validate()` 与 `serde::Deserialize` 实现（均委托底层
  `S3Config`），与 `OssConfig` / `S3Config` 对齐配置范式（特性 002 B1）。
- TDD / SDD / AIDD 三层测试合并为规范名 `tests/{tdd_contracts,sdd_spec,aidd_boundary}.rs`，
  按 `mod oss` / `mod s3` / `mod minio` 分节，补齐 MinIO 后端探针（特性 002 C 维）。

## [0.1.1] - 2026-12-24

### 新增

- S3 / MinIO 支持用户元数据透传、含下划线的元数据键与建桶原语（`4820b49`）。
- S3 / MinIO 增加按 `versionId` 固定版本回读能力（`e2cdedc`）。

### 维护

- 拆分 MinIO 与 OSS pool 模块，补充 S3 大对象、条件写和故障恢复测试（`45b5290`、`b897238`、`45c55d3`）。
- 清理测试凭据字面量并对齐 CI；chrono 书面例外期限更新至 2027-03-31（`56cf237`、`6cfa92c`）。

## [0.1.0] - 2026-12-03

### 新增

- `minio` 后端：`MinioConfig` / `MinioConfigBuilder` / `MinioClient`，MinIO 形态
  默认值（`DEFAULT_ENDPOINT` = `http://localhost:9000`）收敛后转成 `s3::S3Config`，
  数据面复用 `s3` 实现；环境变量前缀 `FOUNDATIONX_OBJECTX_MINIO_`。

### 变更

- 由 `ossx` / `s3x` 两仓合并为单 crate：`ossx` 实现整体迁入 `objectx::oss`，
  `s3x` 实现整体迁入 `objectx::s3`；环境变量前缀由 `FOUNDATIONX_OSSX_*` /
  `FOUNDATIONX_S3X_*` 统一为 `FOUNDATIONX_OBJECTX_OSS_*` /
  `FOUNDATIONX_OBJECTX_S3_*`（STS 为 `FOUNDATIONX_OBJECTX_OSS_STS_*`）。
- 测试与基准按后端分前缀：`tests/oss_*.rs` / `tests/s3_*.rs`、
  `benches/hot_path_oss.rs` / `benches/hot_path_s3.rs`。

### 继承自前身的既有变更（摘要）

以下条目继承自 `ossx` / `s3x` 的 Unreleased 与已发布版本，细节以两仓 CHANGELOG
为准：

- `oss`：`presign_url_with_token`（STS token 进预签名 URL）、`StsConfig` /
  `StsCredentialProvider` / `sts_config_from_env`（STS `AssumeRole` 自动刷新）、
  `LifecycleRule` 与 `put/get/delete_bucket_lifecycle`（bucket 生命周期规则）、
  `OssPool::put_stream` 边读边传。
- `s3`：`UploadOptions` 增加 `if_none_match` / `if_match`；`Cargo.lock` 中
  `rustls` 升至 `0.23.46` 关闭 `RUSTSEC-2026-0348` / `0349`；MSRV 上调至 `1.88`
  （依赖链 `icu_*` 要求）。
- 两仓共同：`deny.toml` 新增 `RUSTSEC-2026-0543`（chrono 停维护）书面例外，
  消除期限 2026-12-31。
