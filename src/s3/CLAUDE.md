module: s3/
level: L2
parent: ../CLAUDE.md

members:
- client.rs — S3 客户端门面，校验版本查询参数并解析 `x-amz-version-id` 响应头。
- client/ — 请求发送与对象操作。见 [client/CLAUDE.md](client/CLAUDE.md)。
- types.rs — 定义对象键、普通和版本化元数据、读写选项与响应流。
- config.rs、config/ — 端点、区域、凭据、限制与寻址配置。
- error.rs、retry.rs — 错误分类与重试策略。
- sign.rs、presign.rs — SigV4 签名原语与预签名 URL。
- xml.rs — 列表、批量删除与错误响应的 XML 处理。
