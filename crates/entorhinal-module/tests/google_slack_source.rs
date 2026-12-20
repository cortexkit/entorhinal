use entorhinal_catalog::sha256_hex;
use std::{fs, path::Path};

#[test]
fn google_slack_check_source_is_byte_exact() {
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/plugin-check-google-slack-v1");
    let sums = fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        sha256_hex(sums.as_bytes()),
        "4dc5272052bd3527bfbb0dcece12066d91eefa729b285a17c8d509a862f882f1"
    );
    for line in sums.lines() {
        let (expected, path) = line.split_once("  ").unwrap();
        assert_eq!(
            sha256_hex(fs::read(dir.join(path)).unwrap()),
            expected,
            "{path}"
        );
    }
}
