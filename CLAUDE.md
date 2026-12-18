# objectx

module: objectx
level: L1

- `src/` 实现 OSS、S3 与 MinIO 对象存储客户端。S3 与 MinIO 共用 SigV4 和版本化数据面。见 [src/CLAUDE.md](src/CLAUDE.md)。
- `tests/` 提供离线 HTTP 测试与可选真机用例。见 [tests/CLAUDE.md](tests/CLAUDE.md)。
- 通用开发与质量门禁见 [AGENTS.md](AGENTS.md)。
