use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

struct CompileFailCase {
    name: &'static str,
    source: &'static str,
    expected: &'static str,
}

#[test]
fn stdexec_compile_fail_adaptor_shapes_are_rejected() {
    let cases = [
        CompileFailCase {
            name: "then_fail1",
            source: include_str!("ui/then_fail1.rs"),
            expected: "type mismatch in closure arguments",
        },
        CompileFailCase {
            name: "let_fail1",
            source: include_str!("ui/let_fail1.rs"),
            expected: "the trait bound `(): job_rs::Sender` is not satisfied",
        },
    ];

    for case in cases {
        assert_compile_fails(case);
    }
}

fn assert_compile_fails(case: CompileFailCase) {
    let crate_dir = prepare_case_crate(&case);
    let manifest_path = crate_dir.join("Cargo.toml");
    let target_dir = crate_dir.join("target");
    let output = Command::new(cargo_bin())
        .arg("check")
        .arg("--quiet")
        .arg("--manifest-path")
        .arg(&manifest_path)
        .arg("--target-dir")
        .arg(&target_dir)
        .output()
        .expect("cargo check should run");

    assert!(
        !output.status.success(),
        "{} should fail to compile",
        case.name
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(case.expected),
        "{} stderr should contain {:?}, got:\n{}",
        case.name,
        case.expected,
        stderr
    );

    let _ = fs::remove_dir_all(crate_dir);
}

fn prepare_case_crate(case: &CompileFailCase) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "job_rs_compile_fail_{}_{}",
        std::process::id(),
        case.name
    ));
    let src = root.join("src");
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&src).expect("compile-fail temp crate should be created");
    fs::write(root.join("Cargo.toml"), manifest(case.name)).expect("Cargo.toml should be written");
    fs::write(src.join("main.rs"), case.source).expect("main.rs should be written");
    root
}

fn manifest(name: &str) -> String {
    let crate_path = Path::new(env!("CARGO_MANIFEST_DIR"));
    format!(
        r#"[package]
name = "job_rs_ui_{name}"
version = "0.0.0"
edition = "2024"

[dependencies]
job_rs = {{ path = {path:?} }}
"#,
        path = crate_path.display().to_string()
    )
}

fn cargo_bin() -> OsString {
    std::env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"))
}
