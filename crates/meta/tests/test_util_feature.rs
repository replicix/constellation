//! `test-util` (fault injection, and a store fault that may panic instead of
//! aborting) is never in a build of the daemon: with the workspace's resolver
//! a feature a dev-dependency asks for stays out of `cargo build`, so it is
//! enough that no other dependency or feature list asks for it.

use std::path::Path;

#[test]
fn only_dev_dependencies_ask_for_test_util() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let workspace = std::fs::read_to_string(root.join("Cargo.toml")).unwrap();
    assert!(workspace.contains("resolver = \"2\""));
    let mut asked = 0;
    let crates = std::fs::read_dir(root.join("crates")).unwrap();
    let manifests = crates.map(|c| c.unwrap().path().join("Cargo.toml"));
    for path in manifests.chain([root.join("Cargo.toml")]) {
        let Ok(manifest) = std::fs::read_to_string(&path) else {
            continue;
        };
        let mut section = "";
        for line in manifest.lines().map(str::trim) {
            if line.starts_with('[') {
                section = line;
            }
            if line.starts_with('#') || !line.contains("test-util") {
                continue;
            }
            let dev = section.contains("dev-dependencies");
            let declares = section == "[features]" && line.starts_with("test-util =");
            assert!(dev || declares, "{}: {section} {line}", path.display());
            asked += u32::from(dev);
        }
    }
    assert!(
        asked > 0,
        "found no use of it: the test looks in the wrong place"
    );
}
