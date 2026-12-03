//! factum-sealed builds with no C compiler, for every target (ADR 0021):
//! nothing in its tree is `cc`.

use std::process::Command;

#[test]
fn its_tree_has_no_cc_for_any_target() {
    let out = Command::new(env!("CARGO"))
        .args(["tree", "-q", "-p", "factum-sealed", "-e", "build,normal"])
        .args(["--target", "all", "-i", "cc"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo tree runs");
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        said.contains("did not match any packages"),
        "factum-sealed's tree has cc:\n{said}"
    );
}
