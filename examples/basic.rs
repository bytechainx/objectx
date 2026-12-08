#![expect(
    clippy::print_stdout,
    reason = "示例程序需向标准输出打印三后端端点信息"
)]
//! 最小示例：构造三后端配置、客户端与预签名 URL（**不发起网络请求**，可直接运行）。
//!
//! ```bash
//! cargo run --example basic
//! ```

use objectx::minio::{MinioClient, MinioConfig};
use objectx::oss::{OssClient, OssConfig};
use objectx::s3::{S3Client, S3Config};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // oss 后端：生产环境请从环境变量装载（前缀 FOUNDATIONX_OBJECTX_OSS_）
    let oss_config = OssConfig::builder()
        .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
        .bucket("demo-bucket")
        .access_key_id("LTAI5tExample")
        .access_key_secret("your-access-key-secret")
        .max_in_flight(8)
        .build()?;
    let oss_client = OssClient::new(oss_config)?;
    println!("oss endpoint = {}", oss_client.config().endpoint);

    // s3 后端：endpoint 省略则用 AWS 官方端点
    let s3_config = S3Config::builder()
        .region("us-east-1")
        .bucket("examplebucket")
        .access_key_id("AKIAIOSFODNN7EXAMPLE")
        .access_key_secret("your-secret")
        .build()?;
    let s3_client = S3Client::new(s3_config)?;
    println!("s3 endpoint = {}", s3_client.config().effective_endpoint());

    // minio 后端：MinIO 形态默认值，数据面复用 s3 实现
    let minio_config = MinioConfig::builder()
        .endpoint("http://localhost:9000")
        .bucket("demo-bucket")
        .access_key_id("minioadmin")
        .access_key_secret("your-secret")
        .build()?;
    let minio_client = MinioClient::new(minio_config)?;
    println!(
        "minio endpoint = {}",
        minio_client.config().effective_endpoint()
    );

    Ok(())
}
