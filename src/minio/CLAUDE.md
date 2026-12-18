module: minio/
level: L2
parent: ../../AGENTS.md

members:
- builder.rs: 收集链式构造参数，将构造与校验委托给 S3。
- client.rs: 包装 S3 客户端，提供连接、存储桶、对象操作、版本化上传回执与固定版本 GET / HEAD。
- config.rs: 封装 S3 配置，定义 MinIO 默认值与 TOML 装载入口。
- env.rs: 定义环境变量名，将进程环境映射到配置构造器。
- tests.rs: 验证配置默认值、字段校验与存储桶探测行为。

// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
