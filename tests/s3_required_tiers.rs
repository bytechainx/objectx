#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! 验收：六层测试入口文件必须存在且带机器可识别标记。
//! TDD / SDD / AIDD 三层为 objectx 合并后的规范名（特性 002 C 维），
//! 内部按 `mod oss` / `mod s3` / `mod minio` 分节覆盖三后端。

const ROOT: &str = env!("CARGO_MANIFEST_DIR");

fn must_contain(rel: &str, needles: &[&str]) {
    let text = std::fs::read_to_string(format!("{ROOT}/{rel}")).unwrap_or_else(|e| {
        panic!("{rel} 必须存在：{e}");
    });
    for needle in needles {
        assert!(text.contains(needle), "{rel} 必须包含标记 {needle:?}");
    }
}

#[test]
fn required_test_tiers_are_present() {
    must_contain(
        "tests/tdd_contracts.rs",
        &["TDD-PROBE:", "mod oss", "mod s3", "mod minio"],
    );
    must_contain(
        "tests/sdd_spec.rs",
        &["SPEC-MAP:", "mod oss", "mod s3", "mod minio"],
    );
    must_contain(
        "tests/aidd_boundary.rs",
        &["AIDD:", "mod oss", "mod s3", "mod minio"],
    );
    must_contain("tests/s3_object_key.rs", &["fn "]);
    must_contain("tests/s3_sigv4_vectors.rs", &["fn "]);
    must_contain("tests/s3_http_methods.rs", &["fn "]);
    must_contain("tests/s3_config_env.rs", &["fn "]);
    must_contain("benches/hot_path_s3.rs", &["fn main"]);
    must_contain("tests/e2e_s3.rs", &["E2E_MANIFEST"]);
    must_contain("tests/live_s3.rs", &["#[ignore"]);
    must_contain("Cargo.toml", &["[[bench]]", "hot_path"]);
}
