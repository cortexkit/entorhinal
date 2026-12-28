use std::{collections::BTreeMap, fs, path::Path};

use ed25519_dalek::{Signer, SigningKey};
use entorhinal_catalog::{
    self as c,
    archive::{self, Member},
    changelog::{CHANGELOG_FILE, MEMORY_CHANGELOG_CAPABILITY},
    publish, record,
    statements::ScopeKey,
};
use serde_json::{json, Value};

use super::{assert_wire, cases, text, vectors};

const KINDS: [&str; 7] = [
    "persona",
    "role",
    "skill",
    "plugin",
    "ability",
    "flow",
    "memory-profile",
];
const BASE: &str = "1.0.0";
const NEXT: &str = "1.0.1";
const NOTES: &[u8] = b"## 1.0.1\n- Clarify the example.\n\n## 1.0.0\n- Initial release.\n";
// Real minimal WASM module exporting `memory`, `ck_alloc`, and `ck_invoke`
// (from cortexkit/cerebellum v0.3.0 package-v1 valid-reach sample, SHA-256
// 29657f691bf3f5cda17c0bcfce63afd27ee2afb541d4794736e071c7a5dc2258).
const ABILITY_WASM: &[u8] = &[
    0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x0e, 0x02, 0x60, 0x01, 0x7f, 0x01, 0x7f,
    0x60, 0x04, 0x7f, 0x7f, 0x7f, 0x7f, 0x01, 0x7e, 0x03, 0x03, 0x02, 0x00, 0x01, 0x05, 0x03, 0x01,
    0x00, 0x01, 0x06, 0x06, 0x01, 0x7f, 0x01, 0x41, 0x10, 0x0b, 0x07, 0x21, 0x03, 0x06, 0x6d, 0x65,
    0x6d, 0x6f, 0x72, 0x79, 0x02, 0x00, 0x08, 0x63, 0x6b, 0x5f, 0x61, 0x6c, 0x6c, 0x6f, 0x63, 0x00,
    0x00, 0x09, 0x63, 0x6b, 0x5f, 0x69, 0x6e, 0x76, 0x6f, 0x6b, 0x65, 0x00, 0x01, 0x0a, 0x12, 0x02,
    0x0b, 0x00, 0x23, 0x00, 0x23, 0x00, 0x20, 0x00, 0x6a, 0x24, 0x00, 0x0b, 0x04, 0x00, 0x42, 0x09,
    0x0b, 0x0b, 0x0f, 0x01, 0x00, 0x41, 0x00, 0x0b, 0x09, 0x7b, 0x22, 0x6f, 0x6b, 0x22, 0x3a, 0x7b,
    0x7d, 0x7d,
];

struct Fixture {
    ck: Value,
    members: BTreeMap<&'static str, Vec<u8>>,
}

impl Fixture {
    fn new(kind: &str, version: &str) -> Self {
        let prompt = || [("PROMPT.md", b"Read the example.\n".to_vec())];
        let (slug, body, members): (_, _, BTreeMap<_, _>) = match kind {
            "persona" => ("persona-demo", json!({"prompt":"PROMPT.md","capabilities":[],"skills":[],"flows":[]}), prompt().into()),
            "role" => ("role-demo", json!({"prompt":"PROMPT.md","implements":"prefrontal/reader@1","capabilities":["code.read/v1"]}), prompt().into()),
            "skill" => ("skill-demo", json!({"entry":"SKILL.md","audience":"user","scripts":[]}),
                [("SKILL.md", b"---\nname: demo\ndescription: Read the example.\n---\n\nRead the example.\n".to_vec())].into()),
            "plugin" => ("plugin-demo", json!({"skills":[],"flows":[]}),
                [("plugin.json", br#"{"$schema":"https://agent-plugins.org/schemas/1.1.0/plugin.schema.json","name":"demo"}"#.to_vec())].into()),
            "ability" => {
                let mut ability: Value = serde_json::from_slice(include_bytes!(
                    "../vectors/app-commands-v1/valid-manifest-ordinary/input.json"
                )).unwrap();
                ability["version"] = json!(version);
                ("ability-demo-read", json!({
                    "ability":{"module":"ability.wasm","manifest":"ability.json","namespace":"demo_read",
                        "actions":{"reads":1,"acts":0},"platforms":["linux","macos"]},
                    "capability":{"tag":"ability:acme.demo_read/v1","title":"Demo reader",
                        "summary":"Read an example.","guide":"GUIDE.md"}
                }), [
                    ("ability.wasm", ABILITY_WASM.to_vec()),
                    ("ability.json", serde_json::to_vec(&ability).unwrap()),
                    ("GUIDE.md", b"# demo_read\n\nUse read to read an example.\n".to_vec()),
                ].into())
            }
            "flow" => ("flow-demo", json!({"manifest":"flow.json","script":"flow.js"}), [
                ("flow.json", br#"{"format":1,"id":"acme--flow-demo","version":3,"purpose":"Test-vector flow","trigger":{"schedule":{"interval":"1h"}},"explanation":"Checks the example once an hour."}"#.to_vec()),
                ("flow.js", b"// Test-vector flow script.\n".to_vec()),
            ].into()),
            "memory-profile" => ("memory-profile-demo", json!({"schema":"mc/memory-profile@1","role":"project",
                "abstract":false,"extends":"@cortexkit/memory-base","serves":["@example/domain-project"]}), BTreeMap::new()),
            _ => panic!("unknown fixture kind {kind}"),
        };
        let packages = if kind == "memory-profile" {
            json!({"@cortexkit/memory-base": "^1"})
        } else {
            json!({})
        };
        let ck = json!({
            "schema":"ck-package/v1", "name":format!("@acme/{slug}"), "kind":kind, "version":version,
            "title":"Demo", "summary":"A changelog fixture.", "license":"MIT", "source":"https://example.invalid/",
            "requires":{"capabilities":[],"packages":packages}, "body":body,
        });
        Self { ck, members }
    }

    fn notes(&mut self, bytes: &[u8], memory_capability: bool) {
        self.members.insert(CHANGELOG_FILE, bytes.to_vec());
        if self.ck["kind"] == "memory-profile" && memory_capability {
            self.ck["requires"]["capabilities"] = json!([MEMORY_CHANGELOG_CAPABILITY]);
        }
    }

    fn build(mut self) -> Vec<u8> {
        self.ck["files"] = json!(self
            .members
            .iter()
            .map(|(path, bytes)| json!({
                "path":path,"sha256":c::sha256_hex(bytes),"bytes":bytes.len(),
            }))
            .collect::<Vec<_>>());
        pack(
            &self.ck,
            self.members
                .iter()
                .map(|(path, bytes)| (*path, bytes.as_slice())),
        )
    }
}

fn pack<'a>(ck: &Value, members: impl IntoIterator<Item = (&'a str, &'a [u8])>) -> Vec<u8> {
    let ck = c::jcs::to_string(ck).unwrap();
    let mut files = vec![Member::regular("ck.json", ck.as_bytes())];
    files.extend(
        members
            .into_iter()
            .map(|(path, bytes)| Member::regular(path, bytes)),
    );
    archive::write(&files).unwrap()
}

fn set_body(fixture: &mut Fixture, pointer: &str, value: Value) {
    let (parent, field) = pointer.rsplit_once('/').unwrap();
    fixture.ck["body"].pointer_mut(parent).unwrap()[field] = value;
}

fn verify(archive: &[u8]) -> record::VerifiedPackage {
    let members = archive::read(archive).unwrap();
    let ck = members["ck.json"];
    let manifest: record::Manifest = serde_json::from_slice(ck).unwrap();
    let key = SigningKey::from_bytes(&[17; 32]);
    let public_key = c::hex(&key.verifying_key().to_bytes());
    // Build the authenticated record independently of publish validation so
    // fixtures can model older archives that used CHANGELOG.md as a body file.
    let record = record::Record {
        schema: "ck-record/v1".into(),
        name: manifest.name,
        version: manifest.version,
        manifest_sha256: c::sha256_hex(ck),
        archive_sha256: c::sha256_hex(archive),
        archive_bytes: archive.len() as u64,
        public_key: public_key.clone(),
        log_head: Value::Null,
        flow_version: (manifest.kind == c::Kind::Flow).then_some(3),
    };
    let canonical = c::jcs::to_string(&serde_json::to_value(record).unwrap()).unwrap();
    let signature = c::hex(
        &key.sign(&c::signing_input("ck-record/v1", &canonical))
            .to_bytes(),
    );
    record::verify_record(
        &canonical,
        &signature,
        ck,
        archive,
        &record::Trust {
            keys: &[ScopeKey {
                public_key,
                valid_from: "2026-01-01T00:00:00Z".into(),
                valid_until: None,
                revocation: None,
            }],
            published_at: Some("2026-12-28T00:00:00Z"),
        },
    )
    .unwrap()
}

#[test]
fn per_kind_changelog_archive_pairs_publish_and_verify() {
    let export = std::env::var_os("ENTO_WRITE_CHANGELOG_ARCHIVES");
    if let Some(dir) = export.as_ref() {
        fs::create_dir_all(dir).unwrap();
    }
    for kind in KINDS {
        let before = Fixture::new(kind, BASE).build();
        let mut fixture = Fixture::new(kind, NEXT);
        fixture.notes(NOTES, true);
        let after = fixture.build();
        for (version, bytes, has_notes) in [(BASE, &before, false), (NEXT, &after, true)] {
            let checked = publish::check(bytes, "@acme")
                .unwrap_or_else(|e| panic!("{kind} {version}: {e:?}"));
            let verified = verify(bytes);
            let members = archive::read(bytes).unwrap();
            assert_eq!(checked.manifest.kind, verified.manifest.kind, "{kind}");
            assert_eq!(verified.record.version, version, "{kind}");
            assert_eq!(
                checked.manifest_sha256, verified.record.manifest_sha256,
                "{kind}"
            );
            assert_eq!(
                checked.archive_sha256, verified.record.archive_sha256,
                "{kind}"
            );
            let notes = record::extract_verified_changelog(&verified.manifest, &members);
            assert_eq!(notes.is_some(), has_notes, "{kind}");
            if let Some(notes) = notes {
                assert_eq!(notes.sections()[0].version, NEXT);
                assert_eq!(notes.sections()[1].version, BASE);
                assert_eq!(members[CHANGELOG_FILE], NOTES);
            }
            if let Some(dir) = export.as_ref() {
                fs::write(Path::new(dir).join(format!("{kind}-{version}.tar")), bytes).unwrap();
            }
        }
        if kind == "flow" {
            let old = archive::read(&before).unwrap();
            let new = archive::read(&after).unwrap();
            assert_eq!(old["flow.json"], new["flow.json"]);
            assert_eq!(old["flow.js"], new["flow.js"]);
            let old_ck: Value = serde_json::from_slice(old["ck.json"]).unwrap();
            let mut new_ck: Value = serde_json::from_slice(new["ck.json"]).unwrap();
            new_ck["version"] = json!(BASE);
            new_ck["files"]
                .as_array_mut()
                .unwrap()
                .retain(|file| file["path"] != CHANGELOG_FILE);
            assert_eq!(old_ck, new_ck);
        }
    }
}

#[test]
fn changelog_publish_reservation_vectors() {
    for case in cases(&vectors(), "publish") {
        let mut fixture = Fixture::new(text(&case["kind"]), NEXT);
        if let Some(key) = case["remove"].as_str() {
            fixture.ck["body"]
                .as_object_mut()
                .unwrap()
                .remove(key)
                .unwrap();
        }
        if let Some(assignments) = case["set"].as_object() {
            for (pointer, value) in assignments {
                set_body(&mut fixture, pointer, value.clone());
            }
        }
        if case["changelog"] != false {
            fixture.notes(NOTES, case["capability"] != false);
        }
        assert_wire(
            publish::check(&fixture.build(), "@acme").err(),
            &case["refusal"],
            text(&case["name"]),
        );
    }
}

#[test]
fn published_changelog_validation_runs_after_file_and_kind_checks() {
    let mut broken = Fixture::new("flow", NEXT);
    broken.notes(b"Malformed", true);
    broken
        .members
        .insert("flow.json", br#"{"id":"unexpected","version":3}"#.to_vec());
    let bytes = broken.build();
    let members = archive::read(&bytes).unwrap();
    let mut manifest: Value = serde_json::from_slice(members["ck.json"]).unwrap();
    let files = manifest["files"].as_array_mut().unwrap();
    let notes = files
        .iter_mut()
        .find(|f| f["path"] == CHANGELOG_FILE)
        .unwrap();
    notes["sha256"] = json!("0".repeat(64));
    let bad_digest = pack(
        &manifest,
        members
            .iter()
            .filter(|(p, _)| p.as_str() != "ck.json")
            .map(|(p, b)| (p.as_str(), *b)),
    );
    assert_wire(
        publish::check(&bad_digest, "@acme").err(),
        &json!({"code":"files_mismatch","field":"CHANGELOG.md"}),
        "file digest first",
    );
    assert_wire(
        publish::check(&bytes, "@acme").err(),
        &json!({"code":"flow_id_mismatch","field":"flow.json id"}),
        "flow identity first",
    );

    for kind in KINDS {
        let mut fixture = Fixture::new(kind, NEXT);
        fixture.notes(b"Malformed", true);
        let bytes = fixture.build();
        let Err(publish::PublisherRefusal::Catalog(error)) =
            publish::check_for_publisher(&bytes, "@acme")
        else {
            panic!("{kind} must report the catalog changelog refusal")
        };
        assert_wire(
            error,
            &json!({"code":"changelog_invalid","field":"1","reason":"preamble"}),
            kind,
        );
    }
}

#[test]
fn verified_archives_ignore_legacy_changelogs_instead_of_refusing_install() {
    for (kind, body_ref) in [
        ("persona", Some("/prompt")),
        ("ability", Some("/capability/guide")),
        ("flow", Some("/script")),
        ("memory-profile", Some("/definition_file")),
        ("role", None),
    ] {
        let mut fixture = Fixture::new(kind, NEXT);
        if let Some(pointer) = body_ref {
            set_body(&mut fixture, pointer, json!(CHANGELOG_FILE));
        }
        fixture.notes(
            if body_ref.is_some() {
                NOTES
            } else {
                b"Malformed"
            },
            true,
        );
        let bytes = fixture.build();
        let verified = verify(&bytes);
        assert!(
            record::extract_verified_changelog(&verified.manifest, &archive::read(&bytes).unwrap())
                .is_none(),
            "{kind}"
        );
    }
    let mut fixture = Fixture::new("memory-profile", NEXT);
    fixture.notes(NOTES, false);
    let bytes = fixture.build();
    let verified = verify(&bytes);
    assert!(record::extract_verified_changelog(
        &verified.manifest,
        &archive::read(&bytes).unwrap()
    )
    .is_some());
}
