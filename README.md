# objectx

[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

对象存储异步适配器，**单 crate、三个显式后端**：`oss`（阿里云 OSS）、`s3`（AWS S3 /
S3 兼容）、`minio`（MinIO）。由原 `ossx` 与 `s3x` 两仓合并而来（见工作区
`docs/decisions/DDR-047.md`），MinIO 以独立第三后端身份接入，不是「S3 兼容端点」
的隐含用法。零内部框架依赖。

## 后端一览

| 后端 | 模块 | 客户端 | 签名 | 环境变量前缀 |
| --- | --- | --- | --- | --- |
| Aliyun OSS | `objectx::oss` | `OssClient` / `OssPool` | OSS Signature V1（HMAC-SHA1） | `FOUNDATIONX_OBJECTX_OSS_` |
| AWS S3 / 兼容 | `objectx::s3` | `S3Client` | AWS SigV4（手写，不依赖 aws-sdk） | `FOUNDATIONX_OBJECTX_S3_` |
| MinIO | `objectx::minio` | `MinioClient` | 复用 `s3`（SigV4） | `FOUNDATIONX_OBJECTX_MINIO_` |

## 特性

- **`oss` 数据面**：`put_object` / `get_object` / `head_object` / `delete_object` /
  `list_objects`（V2 + 翻页）、`put_objects` / `get_objects` / `delete_objects`、
  分片上传、bucket 生命周期规则、STS `AssumeRole` 凭据自动刷新、`OssPool` 连接池统计与批量委托、`put_stream` / `get_stream` 流式传输
- **`s3` 数据面**：`put_object` / `put_object_stream` / `get_object` /
  `get_object_bytes` / `delete_object` / `head_object` / `list_objects_v2` /
  `put_objects` / `get_objects` / `delete_objects` / `ping` / `health_check`；
  virtual-hosted（默认）与 path-style 双寻址
- **`minio` 数据面**：与 `s3` 同形（含 `put_objects` / `get_objects` / `delete_objects`），
  MinIO 形态默认值收敛在 `MinioConfig`，转成 `S3Config` 后复用 `s3` 实现
- **预签名 URL**：`oss` 的 `presign_url(_with_token)` 与 `s3` 的
  `presign_get` / `presign_put` / `presign_url`，有效期各有上界约束
- **治理**：并发信号量背压、单请求超时、整操作 deadline、指数退避 + 抖动重试、
  资源硬上限（`HARD_MAX_*`）
- **安全**：`Debug` 与错误消息均不回显 secret / session token；`oss` 远程 endpoint
  强制 HTTPS，`s3` 明文 HTTP 上的 `UNSIGNED-PAYLOAD` 默认拒绝
- **零内部耦合**：不依赖 `kernel` / `resiliencx` 等内部框架，全部走 crates.io 公开依赖

## 安装

本 crate **不发布到 crates.io**，通过 git 依赖引入：

```toml
[dependencies]
objectx = { git = "https://github.com/bytechainx/objectx" }
```

## 最小可运行示例

```rust,no_run
use bytes::Bytes;
use objectx::oss::{OssClient, OssConfig};

#[tokio::main]
async fn main() -> Result<(), objectx::oss::OssError> {
    let config = OssConfig::builder()
        .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
        .bucket("demo-bucket")
        .access_key_id("LTAI5tExample")
        .access_key_secret("your-access-key-secret")
        .build()?;

    let client = OssClient::connect(config).await?; // 不发起网络请求
    client.put_object("dir/object.txt", Bytes::from_static(b"hello objectx")).await?;
    let body = client.get_object("dir/object.txt").await?;
    client.ping().await?;
    client.delete_object("dir/object.txt").await?;
    Ok(())
}
```

```rust,no_run
use bytes::Bytes;
use objectx::s3::{presign_get, ObjectKey, S3Client, S3Config, UploadOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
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
    client
        .put_object(&key, Bytes::from_static(b"a,b\n1,2\n"), &UploadOptions::default())
        .await?;
    let url = presign_get(&client.config(), &key, 3600)?;
    Ok(())
}
```

```rust,no_run
use bytes::Bytes;
use objectx::minio::{MinioClient, MinioConfig};
use objectx::s3::ObjectKey;

#[tokio::main]
async fn main() -> Result<(), objectx::s3::S3Error> {
    let config = MinioConfig::builder()
        .endpoint("http://localhost:9000")
        .bucket("demo-bucket")
        .access_key_id("minioadmin")
        .access_key_secret("your-secret")
        .build()?;
    let client = MinioClient::connect(config).await?;
    client
        .put_object(&ObjectKey::new("dir/object.txt")?, Bytes::from_static(b"hi"), &Default::default())
        .await?;
    client.ping().await?;
    Ok(())
}
```

三后端的完整 API 表见 [`docs/API.md`](docs/API.md)；验收标准见
[`docs/标准.md`](docs/标准.md)。

## 环境变量

各后端 `from_env()` 读取独立前缀：`FOUNDATIONX_OBJECTX_OSS_*`（STS 为
`FOUNDATIONX_OBJECTX_OSS_STS_*`）、`FOUNDATIONX_OBJECTX_S3_*`、
`FOUNDATIONX_OBJECTX_MINIO_*`。完整变量表见 `docs/API.md` 与各模块 `ENV_*` 常量。

`from_toml()` 只接受**非 secret** 字段，凭据仍由环境变量或 builder 注入；
TOML 中出现 `access_key_secret` / `session_token` 会直接 fail-closed。

> **`oss` endpoint 必须是域名。** OSS 只支持虚拟主机风格访问
> （`https://{bucket}.{host}/{key}`），因此 `http://127.0.0.1:9000` 这类 IP 端点
> 会被拒绝并给出可操作提示；本地联调请使用 `*.localhost`。

## 签名说明

- **`oss` Signature V1**：`Authorization: OSS <AccessKeyId>:<Signature>`，
  `Signature = Base64(HMAC-SHA1(AccessKeySecret, StringToSign))`；
  `x-oss-*` 头与 multipart / ListObjects 子资源参与签名。
- **`s3` SigV4**：`AWS4-HMAC-SHA256` 头签名，规范化 URI 不做二次编码，
  查询串排序 + 百分号编码，头值折叠、同名头合并；以 AWS 官方
  `aws-sig-v4-test-suite` 已知向量为准。

## 重试与错误分类

各后端 `XxxError::is_retryable()` / `is_oss_retryable` / `is_s3_retryable` 把
「本地校验失败」「传输层可重试失败」「远端协议错误」分开：鉴权 / 权限失败（4xx）
立即返回不重试，只有可安全重放的瞬时错误（网络 / 超时 / 5xx / 429）参与指数
退避 + 抖动重试，次数有上限，整段操作受 deadline 限制。

## 门禁（P0）

```bash
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo package --no-verify
```

热路径基准（离线，无需对象存储服务）：

```bash
cargo bench --bench hot_path_oss -- --quick
cargo bench --bench hot_path_s3 -- --quick
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any
additional terms or conditions.
