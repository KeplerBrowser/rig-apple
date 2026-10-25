use std::{env, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=native/Bridge.swift");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("macos") {
        return;
    }
    let arch = match env::var("CARGO_CFG_TARGET_ARCH").unwrap().as_str() {
        "aarch64" => "arm64",
        "x86_64" => "x86_64",
        other => panic!("unsupported macOS architecture: {other}"),
    };
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let helper = out.join("rig-apple-helper");
    let status = Command::new("xcrun")
        .args([
            "--sdk",
            "macosx",
            "swiftc",
            "-parse-as-library",
            "-swift-version",
            "6",
            "-warnings-as-errors",
            "-O",
            "-target",
            &format!("{arch}-apple-macosx26.0"),
            "-module-cache-path",
        ])
        .arg(out.join("swift-module-cache"))
        .args(["native/Bridge.swift", "-o"])
        .arg(&helper)
        .status()
        .expect("building the Apple helper requires Xcode with Foundation Models");
    assert!(status.success(), "Swift helper compilation failed");
    println!(
        "cargo:rustc-env=RIG_APPLE_BUILT_HELPER={}",
        helper.display()
    );
}
