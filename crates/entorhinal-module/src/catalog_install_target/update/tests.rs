use super::*;

#[test]
fn catalog_update_matches_independent_golden_diff() {
    let unchanged: &[u8] = b"unchanged\n";
    let old = BTreeMap::from([
        ("binary.txt".into(), &b"text\n"[..]),
        ("change.txt".into(), &b"first\r\nold\r\nlast\r\n"[..]),
        ("nonewline.txt".into(), &b"before"[..]),
        ("remove.txt".into(), &b"removed\n"[..]),
        ("same.txt".into(), unchanged),
    ]);
    let new = BTreeMap::from([
        ("add.txt".into(), &b"added\n"[..]),
        ("binary.txt".into(), &b"\xff"[..]),
        ("change.txt".into(), &b"first\r\nnew\r\nlast\r\n"[..]),
        ("nonewline.txt".into(), &b"after"[..]),
        ("same.txt".into(), unchanged),
    ]);
    let golden: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/catalog-update-v1/golden-diff.json"
    ))
    .unwrap();
    let uses = UseSummary {
        users: vec![],
        total: 0,
        digest: sha256_hex(b"[]"),
        by_package: BTreeMap::new(),
    };
    let actual = Comparison::new(&old, &new, uses).unwrap();
    assert_eq!(json!(actual.diff), golden["diff"]);
    assert_eq!(actual.digest, golden["diff_sha256"]);
}
