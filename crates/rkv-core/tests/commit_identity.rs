use std::path::PathBuf;
use std::process::Command;

#[test]
fn commit_identity_self_test() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root");
    let script = root.join("scripts/check-commit-identity.sh");
    let output = Command::new("bash")
        .arg(&script)
        .arg("--self-test")
        .current_dir(&root)
        .output()
        .expect("run scripts/check-commit-identity.sh --self-test");
    assert!(
        output.status.success(),
        "identity self-test failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
