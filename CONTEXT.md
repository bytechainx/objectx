# objectx 上下文

本文件定义 `objectx` 与其使用方共享的核心词汇。它只记录领域含义与能力边界，
不记录具体实现、API 签名、存储或部署决定。

## 角色与边界

**后端（backend）**：`objectx` 内一个显式的对象存储协议实现单元——`oss`、`s3`、
`minio`。后端差异收敛在各自模块内，跨后端不共享签名代码。
_Avoid_: 驱动、provider（本仓库不做服务发现或路由选择）

**适配器**：把某个对象存储的 REST 协议收敛成稳定 Rust API 的库；只提供对象访问
原语，不含领域模型、业务编排或跨来源同步。
_Avoid_: 客户端 SDK（本仓库手写协议实现，不引入 `aws-sdk-s3` 一类 SDK）

**对象键（ObjectKey）**：构造时即校验长度与字符合法性的对象标识；它是各后端数据面
方法唯一接受的键类型。
_Avoid_: 路径字符串（裸 `String` 不承担校验，直接拼 URL 会绕过 fail-closed 关卡）

**客户端（Client）**：承载签名、请求发送、背压与重试的句柄（`OssClient` /
`S3Client` / `MinioClient`），可 `Clone` 且克隆共享内部状态；`connect` 只做校验
与构造，不发网络请求。
_Avoid_: 连接（本仓库无长连接概念，每次请求独立完成）

**连接池（OssPool）**：`oss` 后端对 `OssClient` 的池化视图，附健康与统计；
它不引入第二套请求实现。
_Avoid_: 连接复用（复用是手段；这里的边界是「多一层池化视图」）

## 签名与凭据

**Signature V1（`oss`）**：`Authorization: OSS <AccessKeyId>:<Signature>`，签名值为
`Base64(HMAC-SHA1(secret, StringToSign))`。
_Avoid_: 签名算法（要点是「哪一套协议」而非「用什么哈希」）

**SigV4（`s3` / `minio`）**：`AWS4-HMAC-SHA256` 的完整计算过程，遵守 S3 的
「规范化 URI 不做二次编码」等规则；手写实现，以 AWS 官方
`aws-sig-v4-test-suite` 向量为准。
_Avoid_: 鉴权（签名是构造证明的过程，鉴权是服务端给出通过或拒绝的结果）

**CanonicalizedResource（`oss`）**：`/{bucket}/{key}` 加上参与签名的子资源
（如 `uploads` / `partNumber` / `continuation-token`）；只有规范列出的子资源参与。
_Avoid_: 请求路径（CanonicalizedResource 含子资源且不含未列入的 query）

**CanonicalizedOSSHeaders（`oss`）**：所有 `x-oss-*` 头按小写名、字典序拼成的签名
片段；SSE 与 STS 令牌头都必须在此，漏签会被服务端判为 `SignatureDoesNotMatch`。
_Avoid_: 自定义头（只有 `x-oss-*` 前缀的头进入该片段）

**寻址风格（`s3` / `minio`）**：把 bucket 放在主机名（virtual-hosted）还是路径
（path-style）的决定；影响 URL 与签名，不改变对象语义。
_Avoid_: 端点（端点是 host 级别配置，寻址风格是 bucket 与 key 的拼接方式）

**预签名 URL**：把签名搬到 query 的临时 URL。`oss` 用
`OSSAccessKeyId` / `Expires` / `Signature`（`Expires` 取代 `Date` 参与签名）；
`s3` / `minio` 用 `X-Amz-*` 系列参数（`X-Amz-Expires` 有效期，上限 7 天）。
_Avoid_: 临时凭据（URL 里没有 secret，泄漏的是限定方法与期限的访问权）

**凭据提供者（CredentialProvider，`oss`）**：每次请求取一次凭据的抽象，用于承接
STS 或自建凭据服务轮换；换成动态实现不需要重建客户端。
_Avoid_: 凭据缓存（提供者不承诺缓存语义，缓存策略由实现方决定）

## 资源与生命周期

**分片上传（multipart，`oss`）**：把大对象切成受 `MIN_MULTIPART_PART_BYTES` /
`MAX_MULTIPART_PART_BYTES` / `MAX_MULTIPART_PARTS` 约束的分片顺序上传再合并的路径。
_Avoid_: 分块传输（multipart 是有状态的 init/upload/complete 协议）

**孤儿分片审计（MultipartOrphanAudit，`oss`）**：记录 abort 前中断的 upload 的有界
队列，容量 `ORPHAN_AUDIT_CAPACITY`，超限丢弃最旧记录。
_Avoid_: 垃圾回收（审计只提供可观测线索，回收由调用方决定）

**字节流（ByteStream）**：下载返回的字节流，只要求 `Send`、不承诺 `Sync`；它被单个
任务顺序消费。
_Avoid_: 缓冲区（流不承诺随机访问或可重放）

**整操作 deadline**：横跨重试的总时间上限，到期返回 `Timeout` 而不再放大重试。
_Avoid_: 请求超时（单请求超时只约束一次尝试）

**背压（`s3` / `minio`）**：`max_in_flight` 信号量覆盖整个请求生命周期——
`get_object` 返回的下载流继续持有并发额度直到消费完或丢弃。
_Avoid_: 限流（背压是本地并发上限，不是服务端配额管理）

## 错误与可靠性

**可重试错误**：可安全重放而不改变结果的瞬时失败（连接中断、远端 5xx、429 等）；
经各后端 `is_retryable` 判定。`s3` 侧错误码优先于状态码（`RequestTimeout` 用
HTTP 400 但仍可重试）。
_Avoid_: 服务端错误（4xx/5xx 不是判据，401 / 403 明确不可重试）

**指数退避 + 抖动**：第 n 次重试退避为 `min(base * 2^(n-1), max_delay)` 叠加抖动，
避免多实例同步重试造成惊群；尝试次数受 `MAX_RETRY_ATTEMPTS` / `HARD_MAX_RETRIES`
硬上界约束。
_Avoid_: 固定间隔（固定间隔在多实例下会形成同步脉冲）

**秘密脱敏**：`AccessKeySecret` / `access_key_secret` / `session_token` 只进入签名
计算，`Debug`、错误消息与 URL 一律不回显。
_Avoid_: 日志脱敏（脱敏覆盖所有对外可见面，不只是日志）
