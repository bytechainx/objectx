module: s3/client/
level: L2
parent: ../CLAUDE.md

members:
- api.rs — 连接、存储桶、对象读写与固定版本读取。GET 和 HEAD 固定读回均核对服务端版本头。
- batch.rs — 批量扇出读写与 `DeleteObjects` 批量删除协议。
- inner.rs — 请求发送、签名与并发许可。URL 和 SigV4 共用规范查询串编码。
