# objectx 公开 API

**版本 / 角色**：`objectx 0.1.1` · 对象存储适配器，三个显式后端：`oss`（阿里云 OSS）、`s3`（AWS S3 / S3 兼容）、`minio`（MinIO）

后端在 crate 根以模块暴露：`objectx::oss`、`objectx::s3`、`objectx::minio`。
各后端的类型命名互不冲突（`OssClient` / `S3Client` / `MinioClient` 等），
签名算法不同，签名相关函数不通用。

## `oss` — 阿里云 OSS（Signature V1）

| 主题 | 类型 / 函数 | 说明 |
| --- | --- | --- |
| 错误 | `OssError`（`is_retryable`）、`OssResult` | thiserror 枚举；区分瞬时与永久故障 |
| 配置 | `OssConfig`、`OssConfigBuilder`、`ENV_*`、`HARD_MAX_*` | `builder()` / `from_env()` / `from_toml()` / `validate()`；前缀 `FOUNDATIONX_OBJECTX_OSS_` |
| 客户端 | `OssClient` | `put_object` / `get_object` / `head_object` / `delete_object` / `list_objects` / `put_objects` / `get_objects` / `delete_objects` / multipart / `put_bucket_lifecycle` / `ping` / `health_check` |
| 连接池 | `OssPool`、`OssHealth`、`OssPoolStats` | 池化句柄、健康状态与统计；批量方法同样委托数据面 |
| 批量 | `BatchItem`、`DeleteError`、`DeleteObjectsResult`、`MAX_DELETE_OBJECTS` | `put_objects`/`get_objects` 扇出逐项成败、`delete_objects` 走 `DeleteMultipleObjects`（单次 ≤1000 键自动分块，逐键结果合并） |
| 签名 | `sign_v1`、`authorization_header`、`canonicalized_resource`、`canonicalized_resource_with_subresources`、`split_parts` | OSS Signature V1 纯函数原语 |
| 预签名 | `presign_url`、`presign_url_with_token`、`PresignOptions` | query-string 方式签名的临时 URL |
| 凭据 | `CredentialProvider`、`OssCredentials`、`StaticCredentialProvider`、`StsCredentialProvider`、`StsConfig`、`sts_config_from_env` | 凭据轮换抽象与 STS `AssumeRole` 自动刷新 |
| 生命周期 | `LifecycleRule`、`LifecycleStatus` | bucket 生命周期规则（对象过期 / 未完成分片自动中止） |
| 数据形态 | `ObjectKey`、`ObjectMeta`、`PutObjectOutput`、`UploadOptions`、`DownloadOptions`、`ByteStream`、`byte_stream_from_bytes` | 已校验对象键、元数据、写入回执、读写选项与下载流 |
| 重试 | `RetryConfig`、`default_retry_config`、`is_oss_retryable`、`with_retry`、`with_retry_deadline` | 指数退避 + 抖动，可加总 deadline |
| Multipart 常量 | `MAX_MULTIPART_PARTS`、`MAX_MULTIPART_PART_BYTES`、`MIN_MULTIPART_PART_BYTES`、`MAX_OBJECT_KEY_BYTES`、`ORPHAN_AUDIT_CAPACITY`、`MultipartOrphanAudit` | 分片上界与孤儿分片审计 |

## `s3` — AWS S3 / S3 兼容（手写 SigV4）

| 主题 | 类型 / 函数 | 说明 |
| --- | --- | --- |
| 配置 | `S3Config` / `S3ConfigBuilder` | `from_env`（前缀 `FOUNDATIONX_OBJECTX_S3_`）/ `from_toml` / `validate` / `builder` / `effective_endpoint` / `bucket_url` / `object_url` |
| 端点 | `aws_endpoint_for_region` | AWS 官方区域端点推导 |
| 客户端 | `S3Client` | `new`（同步）/ `connect`（异步，只校验构造）/ `connect_from_env` / `ping` / `health_check` / `bucket_exists` / `create_bucket` / `ensure_bucket` + `put_object` / `put_object_stream` / `get_object` / `get_object_bytes` / `delete_object` / `head_object` / `list_objects_v2` / `put_objects` / `get_objects` / `delete_objects` |
| 批量 | `BatchItem`、`DeleteError`、`DeleteObjectsResult`、`MAX_DELETE_OBJECTS` | `put_objects`/`get_objects` 扇出逐项成败、`delete_objects` 走 `DeleteObjects`（单次 ≤1000 键自动分块，`Content-MD5` 自动计算，逐键结果合并） |
| 健康 | `S3Health` | `healthy` / `endpoint` / `bucket` / `latency_ms` |
| 对象键 | `ObjectKey` | 已校验：非空、无前导 `/`、无 `..`、无控制字符、≤ 1024 字节 |
| 数据形态 | `ObjectMeta`（含 `user_metadata`）/ `UploadOptions` / `DownloadOptions` / `ByteStream` / `byte_stream_from_bytes` | 元数据（透传 `x-amz-meta-*`）、读写选项与下载流 |
| 预签名 | `presign_get` / `presign_put` / `presign_url` / `PresignOptions` | query-string 签名临时 URL，有效期收敛到 1 秒 ~ 7 天 |
| 错误 | `S3Error`（`is_retryable`）/ `S3Result` | 错误消息只含 HTTP 状态码、S3 错误码与截断后的服务端消息 |
| 重试 | `RetryConfig` / `with_retry` / `with_retry_deadline` / `backoff_delay` / `is_s3_retryable` | 指数退避 + 抖动，可加总 deadline |
| SigV4 原语 | `sign_request` / `canonical_request` / `canonical_headers` / `canonical_query_string` / `canonical_uri_for_key` / `percent_encode` / `signing_key` / `hmac_sha256` / `sha256_hex` / `string_to_sign` / `credential_scope` / `date_stamp` / `authorization_header` | 纯函数，便于复用与验证；含 `UNSIGNED-PAYLOAD` 支持 |
| XML | `parse_list_objects_v2` / `ListObjectsResult` / `build_delete_objects_body` / `parse_delete_objects` / `parse_error_code_message` | ListObjectsV2 / 批量删除 / 错误响应解析 |
| 上界常量 | `MAX_ERROR_BODY_BYTES`（4096）/ `MAX_ERROR_MESSAGE_CHARS`（512）/ `MAX_LIST_KEYS`（1000）/ `MAX_DELETE_OBJECTS`（1000）/ `HARD_MAX_*` | 资源与错误体截断上界 |

### 寻址风格

- 默认 virtual-hosted：`{bucket}.{endpoint}/{key}`（与 AWS 一致）；
- `S3Config::force_path_style` 切换为 path-style：`{endpoint}/{bucket}/{key}`，
  用于带点号的桶名或 MinIO / Ceph 等自建网关。

## `minio` — MinIO（第三后端）

`minio` 不是「S3 兼容端点」的隐含用法，而是独立后端：`MinioConfig` 收敛 MinIO
形态默认值（`DEFAULT_ENDPOINT` = `http://localhost:9000`、`DEFAULT_REGION` =
`us-east-1`、默认 path-style）后转成 `s3::S3Config`，数据面复用 `s3` 实现。

| 主题 | 类型 / 函数 | 说明 |
| --- | --- | --- |
| 常量 | `DEFAULT_ENDPOINT` / `DEFAULT_REGION` / `ENV_*` | `ENV_*` 前缀 `FOUNDATIONX_OBJECTX_MINIO_`（含 `ENV_ALLOW_UNSIGNED_PAYLOAD_OVER_HTTP`） |
| 配置 | `MinioConfig` / `MinioConfigBuilder` | `builder()` / `from_env()` / `from_toml()` / `validate()` / `s3_config()` / `into_s3_config()` |
| 客户端 | `MinioClient` | `new` / `connect` / `connect_from_env` / `config` / `s3_client` / `bucket_exists` / `create_bucket` / `ensure_bucket` + 单对象方法 + `put_objects` / `get_objects`（返回 `Vec<BatchItem<...>>`）/ `delete_objects`（返回 `S3Result<DeleteObjectsResult>`） |

## 最小用法

```rust,no_run
use bytes::Bytes;
use objectx::oss::{OssClient, OssConfig};

# async fn run() -> Result<(), objectx::oss::OssError> {
let config = OssConfig::builder()
    .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
    .bucket("demo-bucket")
    .access_key_id("LTAI5tExample")
    .access_key_secret("your-access-key-secret")
    .build()?;
let client = OssClient::connect(config).await?; // 不发起网络请求
client.put_object("dir/object.txt", Bytes::from_static(b"hello objectx")).await?;
# Ok(())
# }
```

```rust,no_run
use bytes::Bytes;
use objectx::s3::{presign_get, ObjectKey, S3Client, S3Config, UploadOptions};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let config = S3Config::builder()
    .endpoint("https://minio.example.com:9000") // 省略则用 AWS 官方端点
    .region("us-east-1")
    .bucket("examplebucket")
    .access_key_id(std::env::var("FOUNDATIONX_OBJECTX_S3_ACCESS_KEY_ID")?)
    .access_key_secret(std::env::var("FOUNDATIONX_OBJECTX_S3_ACCESS_KEY_SECRET")?)
    .build()?;
let client = S3Client::connect(config).await?; // 不发网络请求
client.ping().await?;
let key = ObjectKey::new("reports/2026-09.csv")?;
client.put_object(&key, Bytes::from_static(b"a,b\n1,2\n"), &UploadOptions::default()).await?;
let bytes = client.get_object_bytes(&key).await?;
let url = presign_get(&client.config(), &key, 3600)?;
# Ok(())
# }
```

```rust,no_run
use bytes::Bytes;
use objectx::minio::{MinioClient, MinioConfig};
use objectx::s3::ObjectKey;

# async fn run() -> Result<(), objectx::s3::S3Error> {
let config = MinioConfig::builder()
    .endpoint("http://minio.example.com:9000")
    .bucket("demo-bucket")
    .access_key_id("minioadmin")
    .access_key_secret("your-secret")
    .build()?;
let client = MinioClient::connect(config).await?;
client.put_object(&ObjectKey::new("dir/object.txt")?, Bytes::from_static(b"hi"), &Default::default()).await?;
# Ok(())
# }
```

## 安全约定

- `AccessKeySecret` / `access_key_secret` / `session_token` 只出现在签名计算中，
  `Debug` 输出与错误消息均不回显（有回归测试锁定）；
- `oss` 远程 endpoint 强制 HTTPS，HTTP 仅允许 loopback 开发端点；
- `s3` 明文 HTTP 上的 `UNSIGNED-PAYLOAD` 默认拒绝，需显式放行；
- `oss` 对象大小和缓冲、各后端的并发和错误体上界见[标准](标准.md#3-资源治理)；
- 重试只发生在可安全重放的瞬时错误上，鉴权/权限失败立即返回。

## 能力边界

- 只做对象存储访问原语：对象 CRUD、批量读写删除（扇出逐项成败 + 协议级批量删除）、
  流式上传/下载、multipart（`oss`）、预签名 URL、健康检查；不含领域模型或业务编排。
- `connect` 只做校验与构造，不发网络请求；连通性用 `ping` 显式验证。
- `s3` SigV4 为手写实现，以 AWS 官方 `aws-sig-v4-test-suite` 已知向量测试为准；
  不覆盖 SigV4a、chunked transfer 签名等扩展。
- 预签名 URL 依赖本机时钟；有效期与过期语义以服务端为准。
- `oss` 对象总大小上界 `max_object_bytes`（硬上界 48.8 TB）与单次内存缓冲上界
  `max_buffer_bytes` 相互独立；TB 级对象走流式路径。
- `minio` 复用 `s3` 协议实现，仅提供 MinIO 形态默认值与独立配置面；S3 兼容网关的
  通用接入仍走 `s3` 后端 + `force_path_style`。
- `s3` / `minio` 的 `put_object_stream` 始终发送一次 `PutObject`。显式长度作为
  `Content-Length` 传递，客户端没有 5 GiB 阈值或自动分片，超限由后端判定。
  `MultipartUpload` 的创建、上传分片、完成和中止只在 `oss` 后端提供。
- `s3` / `minio` 原样返回条件写的 HTTP 412。调用方需读回并校验 SHA-256，才能区分
  同内容重放与异内容冲突。每个客户端使用一个 endpoint，可在收到成功的响应头前按策略
  重试 `GET`。响应流中断会将读取错误交给调用方，切换 endpoint 和按 `Range` 续读由
  调用方控制，拼接时仍需校验对象身份和内容。
