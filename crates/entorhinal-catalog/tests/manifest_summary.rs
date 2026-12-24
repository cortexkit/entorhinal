//! `summary` length and character checks apply only when publishing.
use ed25519_dalek::{Signer, SigningKey};
use entorhinal_catalog::{
    archive::{self, Member},
    hex, jcs, publish,
    publish::PublisherRefusal,
    record::{self, Trust},
    sha256_hex, signing_input,
    statements::ScopeKey,
    Refusal, RefusalCode,
};
use serde_json::{json, Value};

struct SignedPackage {
    manifest_bytes: Vec<u8>,
    archive_bytes: Vec<u8>,
    record_text: String,
    signature: String,
    public_key: String,
}

fn signed_package(summary: &str) -> SignedPackage {
    let prompt = b"# Summary test persona\n";
    let manifest: Value = json!({
        "schema": "ck-package/v1",
        "name": "@example/persona-summary",
        "version": "1.0.0",
        "kind": "persona",
        "summary": summary,
        "license": "MIT",
        "source": "https://example.invalid/persona",
        "requires": {"capabilities": [], "packages": {}},
        "files": [{
            "path": "PROMPT.md",
            "sha256": sha256_hex(prompt),
            "bytes": prompt.len(),
        }],
        "body": {
            "prompt": "PROMPT.md",
            "capabilities": [],
            "flows": [],
            "skills": [],
        },
    });
    let manifest_bytes = jcs::to_string(&manifest).unwrap().into_bytes();
    let archive_bytes = archive::write(&[
        Member::regular("ck.json", &manifest_bytes),
        Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();

    let signer = SigningKey::from_bytes(&[7u8; 32]);
    let public_key = hex(&signer.verifying_key().to_bytes());
    let record = json!({
        "schema": "ck-record/v1",
        "name": manifest["name"],
        "version": manifest["version"],
        "manifest_sha256": sha256_hex(&manifest_bytes),
        "archive_sha256": sha256_hex(&archive_bytes),
        "archive_bytes": archive_bytes.len() as u64,
        "public_key": public_key,
        "log_head": null,
    });
    let record_text = jcs::to_string(&record).unwrap();
    let signature = hex(&signer
        .sign(&signing_input("ck-record/v1", &record_text))
        .to_bytes());

    SignedPackage {
        manifest_bytes,
        archive_bytes,
        record_text,
        signature,
        public_key,
    }
}

fn assert_publish_refused(pkg: &SignedPackage) {
    let expected = Refusal::field(RefusalCode::ManifestInvalid, "summary");
    let err = publish::check(&pkg.archive_bytes, "@example")
        .err()
        .expect("publish pre-check must refuse summary");
    assert_eq!(err, expected, "publish::check refusal");
    assert_eq!(
        serde_json::to_value(&err).unwrap(),
        json!({"code": "manifest_invalid", "field": "summary"})
    );

    // Pre-upload publisher check: entorhinal-module runs this before showing the
    // operator confirmation prompt and before any vault signing call.
    match publish::check_for_publisher(&pkg.archive_bytes, "@example") {
        Err(PublisherRefusal::Catalog(err)) => {
            assert_eq!(err.code, RefusalCode::ManifestInvalid);
            assert_eq!(err.code.as_str(), "manifest_invalid");
            assert_eq!(err.field.as_deref(), Some("summary"));
        }
        Err(other) => panic!("unexpected publisher refusal variant: {other:?}"),
        Ok(_) => panic!("check_for_publisher accepted refused summary"),
    }
}

fn assert_publish_ok(pkg: &SignedPackage, expected_summary: &str) {
    let checked = publish::check(&pkg.archive_bytes, "@example")
        .expect("publish pre-check must accept summary");
    assert_eq!(checked.manifest.summary, expected_summary);

    let (checked, ability) = publish::check_for_publisher(&pkg.archive_bytes, "@example")
        .expect("publisher pre-check must accept summary");
    assert_eq!(checked.manifest.summary, expected_summary);
    assert!(ability.is_none());
}

fn assert_read_ok(pkg: &SignedPackage, expected_summary: &str) {
    let parsed = record::parse_manifest(&pkg.manifest_bytes)
        .expect("parse_manifest (publish == false) must accept summary");
    assert_eq!(parsed.summary, expected_summary);

    // Full signed record + archive verification uses validate_manifest(..., false).
    let keys = [ScopeKey {
        public_key: pkg.public_key.clone(),
        valid_from: "2026-01-01T00:00:00Z".into(),
        valid_until: None,
        revocation: None,
    }];
    let trust = Trust {
        keys: &keys,
        published_at: None,
    };
    let verified = record::verify_record(
        &pkg.record_text,
        &pkg.signature,
        &pkg.manifest_bytes,
        &pkg.archive_bytes,
        &trust,
    )
    .expect("verify_record (publish == false) must accept summary");
    assert_eq!(verified.manifest.summary, expected_summary);
}

#[test]
fn manifest_summary_empty_refused_at_publish_and_on_read() {
    let pkg = signed_package("");
    assert_publish_refused(&pkg);
    assert_eq!(
        record::parse_manifest(&pkg.manifest_bytes).err(),
        Some(Refusal::field(
            RefusalCode::ManifestInvalid,
            "summary/license"
        ))
    );

    // The lower byte boundary itself (1 byte) is valid at publish.
    let one = signed_package("x");
    assert_publish_ok(&one, "x");
    assert_read_ok(&one, "x");
}

#[test]
fn manifest_summary_thousand_bytes_accepted_at_publish() {
    let ascii = "a".repeat(1_000);
    assert_eq!(ascii.len(), 1_000);
    let pkg = signed_package(&ascii);
    assert_publish_ok(&pkg, &ascii);
    assert_read_ok(&pkg, &ascii);

    // 500 two-byte characters land exactly on 1,000 UTF-8 bytes.
    let two_byte = "é".repeat(500);
    assert_eq!(two_byte.len(), 1_000);
    let pkg = signed_package(&two_byte);
    assert_publish_ok(&pkg, &two_byte);
    assert_read_ok(&pkg, &two_byte);

    // A three-byte character ends exactly at byte 1,000.
    let multibyte_end = format!("{}€", "a".repeat(997));
    assert_eq!(multibyte_end.len(), 1_000);
    let pkg = signed_package(&multibyte_end);
    assert_publish_ok(&pkg, &multibyte_end);
    assert_read_ok(&pkg, &multibyte_end);

    // A four-byte character ends exactly at byte 1,000.
    let four_byte_end = format!("{}😀", "a".repeat(996));
    assert_eq!(four_byte_end.len(), 1_000);
    let pkg = signed_package(&four_byte_end);
    assert_publish_ok(&pkg, &four_byte_end);
    assert_read_ok(&pkg, &four_byte_end);
}

#[test]
fn manifest_summary_thousand_one_bytes_refused_at_publish_accepted_on_read() {
    let ascii = "a".repeat(1_001);
    assert_eq!(ascii.len(), 1_001);
    let pkg = signed_package(&ascii);
    assert_publish_refused(&pkg);
    assert_read_ok(&pkg, &ascii);

    // Byte 1,000 falls inside a three-byte character: 1,001 bytes total, never
    // sliced on a char boundary by the check.
    let multibyte_overflow = format!("{}€", "a".repeat(998));
    assert_eq!(multibyte_overflow.len(), 1_001);
    let pkg = signed_package(&multibyte_overflow);
    assert_publish_refused(&pkg);
    assert_read_ok(&pkg, &multibyte_overflow);

    // The limit counts UTF-8 bytes, not characters.
    let multibyte_chars = "é".repeat(501);
    assert_eq!(multibyte_chars.chars().count(), 501);
    assert!(multibyte_chars.len() > 1_000);
    let pkg = signed_package(&multibyte_chars);
    assert_publish_refused(&pkg);
    assert_read_ok(&pkg, &multibyte_chars);
}

#[test]
fn manifest_summary_disallowed_characters_refused_at_publish_accepted_on_read() {
    for ch in [
        '\n', '\r', '\0', '\u{2028}', '\u{2029}', '\u{202E}', // required cases
        '\t', '\u{0007}', '\u{007F}', '\u{0085}', '\u{061C}', '\u{200E}', '\u{200F}', '\u{202A}',
        '\u{202B}', '\u{202C}', '\u{202D}', '\u{2066}', '\u{2067}', '\u{2068}', '\u{2069}',
    ] {
        let summary = format!("Before{ch}after");
        let pkg = signed_package(&summary);
        assert_publish_refused(&pkg);
        assert_read_ok(&pkg, &summary);
    }
}

#[test]
fn manifest_summary_edge_whitespace_matches_title_rule() {
    // `title` uses defaults::is_display_text, which also refuses ECMAScript trim
    // whitespace at the edges; the publish pre-check shares that helper.
    for summary in [
        " summary",
        "summary ",
        "\u{00A0}summary",
        "summary\u{3000}",
        "\u{FEFF}summary",
    ] {
        let pkg = signed_package(summary);
        assert_publish_refused(&pkg);
        assert_read_ok(&pkg, summary);
    }
    // Interior ordinary spaces are fine.
    let normal = signed_package("A normal summary with spaces.");
    assert_publish_ok(&normal, "A normal summary with spaces.");
    assert_read_ok(&normal, "A normal summary with spaces.");
}

#[test]
fn manifest_summary_non_string_and_license_rules_unchanged() {
    // Non-string summary still refuses on read and publish with field "summary".
    for value in [Value::Null, json!(42), json!([]), json!({})] {
        let mut manifest: Value =
            serde_json::from_slice(&signed_package("ok").manifest_bytes).unwrap();
        manifest["summary"] = value;
        let bytes = jcs::to_string(&manifest).unwrap().into_bytes();
        let err = record::parse_manifest(&bytes).unwrap_err();
        assert_eq!(err.code, RefusalCode::ManifestInvalid);
        assert_eq!(err.field.as_deref(), Some("summary"));

        let prompt = b"# Summary test persona\n";
        let archive = archive::write(&[
            Member::regular("ck.json", &bytes),
            Member::regular("PROMPT.md", prompt),
        ])
        .unwrap();
        let err = publish::check(&archive, "@example").err().unwrap();
        assert_eq!(err.code, RefusalCode::ManifestInvalid);
        assert_eq!(err.field.as_deref(), Some("summary"));
    }

    // Empty license still refuses on read and publish as before.
    let mut manifest: Value = serde_json::from_slice(&signed_package("ok").manifest_bytes).unwrap();
    manifest["license"] = json!("");
    let bytes = jcs::to_string(&manifest).unwrap().into_bytes();
    let err = record::parse_manifest(&bytes).unwrap_err();
    assert_eq!(err.code, RefusalCode::ManifestInvalid);
    assert_eq!(err.field.as_deref(), Some("summary/license"));
}
