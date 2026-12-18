module: tests/
level: L2
parent: ../CLAUDE.md

- `e2e_s3.rs` — 离线 S3 公开 API 清单及回归测试，包含版本化上传和固定版本读取。
- `e2e_minio.rs` — 离线 MinIO 公开 API 清单及回归测试，验证同键版本覆盖、查询编码、非法参数、缺失版本与响应头不一致。
- `s3_metadata_and_bucket.rs` — 离线 HTTP 数据面测试，验证元数据、条件写与存储桶行为。
- `support/` — 可编排的本地 HTTP 测试夹具。见 [support/CLAUDE.md](support/CLAUDE.md)。
- `live_minio.rs` — 真实 MinIO 测试。配置 `OBJECTX_LIVE_MINIO_ENDPOINT`、`OBJECTX_LIVE_MINIO_ACCESS_KEY` 和 `OBJECTX_LIVE_MINIO_SECRET_KEY` 后，可运行 `cargo test --locked --test live_minio live_minio_pinned_version`。凭据需有创建临时桶、开启 Versioning、读写对象版本和清理资源的权限。
