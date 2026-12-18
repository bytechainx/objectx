module: src/
level: L2
parent: ../CLAUDE.md

members:
- lib.rs — crate 公开入口。
- oss/ — 阿里云 OSS 后端。
- s3.rs — S3 公开入口，导出版本化元数据与固定版本读回 API。见 [s3/CLAUDE.md](s3/CLAUDE.md)。
- minio.rs — MinIO 公开入口，配置与对象操作委托给 S3。见 [minio/CLAUDE.md](minio/CLAUDE.md)。
