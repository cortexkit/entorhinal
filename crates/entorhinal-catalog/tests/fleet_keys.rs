use cortexkit_trust::{
    CatalogKind, HistoryEvidence, Purpose, RefusalKind, TrustRoot, VerifiedKeyList,
};
use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use entorhinal_catalog as c;
use entorhinal_catalog::archive::{self, Member};
use entorhinal_catalog::key_list::{
    apply_registry_key_with_list, catalog_record_digest, verify_defaults_with_list,
    verify_key_cert_with_list, verify_tombstone_with_list, KeyUse,
};
use entorhinal_catalog::registry::{self, KeyApply, RegistryKeys, RegistryRoot};
use entorhinal_catalog::status::{Pin, State};
use entorhinal_catalog::{bundle, Refusal, RefusalCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const VECTORS: &str = include_str!("vectors/fleet-keys-v1/vectors.json");
const SUMS: &str = include_str!("vectors/fleet-keys-v1/SHA256SUMS");
const FLEET_TEST_ROOT: &str = "fleet-test-root-1";
const REGISTRY: &str = "https://catalog.cortexkit.io";
const ROOT_ID: &str = "root-catalog-test";
const ISSUER_ID: &str = "issuer-catalog-test";
const NOW: &str = "2026-12-01T00:00:00Z";
const NAME: &str = "@cortexkit/starter-skill";
const VERSION: &str = "1.0.0";

fn s(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn catalog_kind(kind: &str) -> CatalogKind {
    match kind {
        "defaults" => CatalogKind::Defaults,
        "registry-key" => CatalogKind::RegistryKey,
        "tombstone" => CatalogKind::Tombstone,
        "publisher-cert" => CatalogKind::PublisherCert,
        _ => panic!("unknown catalog kind {kind}"),
    }
}

#[test]
fn fleet_cloud_vectors_and_catalog_lookups() {
    assert_eq!(format!("{}  vectors.json\n", c::sha256_hex(VECTORS)), SUMS);
    let vectors: Value = serde_json::from_str(VECTORS).unwrap();
    assert_eq!(vectors["trust"]["key_id"], FLEET_TEST_ROOT);
    let root = TrustRoot {
        key_id: FLEET_TEST_ROOT.into(),
        public_key: VerifyingKey::from_bytes(
            &c::decode_hex(s(&vectors["trust"]["public_key"])).unwrap(),
        )
        .unwrap(),
    };
    let verify_vector =
        |name: &str| cortexkit_trust::verify(s(&vectors["envelopes"][name]).as_bytes(), &root);
    let checks = vectors["checks"].as_array().unwrap();
    assert_eq!(
        checks.len(),
        vectors["envelopes"].as_object().unwrap().len()
    );
    for check in checks {
        let name = s(&check["name"]);
        let result = verify_vector(name);
        match s(&check["expected"]) {
            "valid" => assert_eq!(
                result
                    .unwrap_or_else(|e| panic!("{name}: {e}"))
                    .document_digest_hex(),
                check["sha256"],
                "{name}"
            ),
            "reject" => assert!(result.is_err(), "{name}"),
            expected => panic!("unknown expectation {expected}"),
        }
    }

    for case in vectors["uses"].as_array().unwrap() {
        let purpose = match s(&case["purpose"]) {
            "catalog-root" => Purpose::CatalogRoot,
            "publisher-cert" => Purpose::PublisherCert,
            _ => continue,
        };
        let list = verify_vector(s(&case["list"])).unwrap();
        let evidence = &case["evidence"];
        let kind = catalog_kind(s(&evidence["kind"]));
        let sha256 = c::decode_hex(s(&evidence["sha256"])).unwrap();
        let result = list.for_history(
            &purpose,
            s(&case["key_id"]),
            &HistoryEvidence::CatalogRecord { kind, sha256 },
        );
        match s(&case["expected"]) {
            "allow" => assert!(result.is_ok(), "{case}"),
            expected => assert_eq!(result.unwrap_err().kind.to_string(), expected, "{case}"),
        }
    }

    let roles = verify_vector("roles").unwrap();
    let closed = verify_vector("roles-closed").unwrap();
    let root_purpose = Purpose::CatalogRoot;
    assert!(roles.for_new(&root_purpose, "root-2").is_ok());
    assert_eq!(
        roles.for_new(&root_purpose, "root-1").unwrap_err().kind,
        RefusalKind::Compromised
    );
    assert_eq!(
        roles.for_new(&root_purpose, "missing").unwrap_err().kind,
        RefusalKind::UnknownKey
    );
    // The signed roles list supplies the registry-key hash, not its preimage.
    let evidence = HistoryEvidence::CatalogRecord {
        kind: CatalogKind::RegistryKey,
        sha256: c::decode_hex("83957783317a1c6fe7833eafe06e6952e683d4ca479f90590d0a7f3b5e9e9429")
            .unwrap(),
    };
    assert!(roles
        .for_history(&root_purpose, "root-1", &evidence)
        .is_ok());
    assert_eq!(
        closed
            .for_history(&root_purpose, "root-1", &evidence)
            .unwrap_err()
            .kind,
        RefusalKind::NoHistoryException
    );
    assert_eq!(roles.publisher_for_new().unwrap().0.key_id, "issuer-2");
    assert_eq!(
        roles.publisher_for_history(&[0; 32]).unwrap_err().kind,
        RefusalKind::HistoryMismatch
    );

    let cert = &vectors["bundle"];
    let list = verify_vector(s(&cert["list"])).unwrap();
    let text = c::jcs::to_string(&cert["statement"]).unwrap();
    let signature = s(&cert["signature"]);
    let digest = catalog_record_digest(s(&cert["statement"]["schema"]), &text, signature).unwrap();
    assert_eq!(c::hex(&digest), cert["evidence"]["sha256"]);
    assert_eq!(
        list.publisher_for_history(&digest).unwrap().0.key_id,
        cert["issuer"]
    );
    assert_eq!(
        verify_key_cert_with_list(&text, signature, &list, KeyUse::Historical)
            .unwrap()
            .0,
        cert["issuer"]
    );
    assert!(verify_key_cert_with_list(&text, signature, &list, KeyUse::New).is_err());
    assert_refusal(
        catalog_record_digest("ck-key-cert/v1", &text, &signature.to_uppercase()),
        RefusalCode::SignatureInvalid,
    );
    assert_refusal(
        catalog_record_digest("ck-key-cert/v1", &text, &signature[..126]),
        RefusalCode::SignatureInvalid,
    );
}

fn assert_refusal<T>(result: Result<T, Refusal>, code: RefusalCode) {
    assert_eq!(result.err().map(|error| error.code), Some(code));
}

fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn public(key: &SigningKey) -> String {
    c::hex(key.verifying_key().as_bytes())
}

fn signed_list(keys: Vec<Value>) -> VerifiedKeyList {
    let signing_key = key(101);
    let root = TrustRoot {
        key_id: FLEET_TEST_ROOT.into(),
        public_key: signing_key.verifying_key(),
    };
    let text = json!({"format": "cortexkit-keys/v1", "seq": 1, "issued_at": NOW, "keys": keys})
        .to_string();
    let input = [
        b"cortexkit-keys/v1\0".as_slice(),
        &Sha256::digest(text.as_bytes()),
    ]
    .concat();
    let envelope = json!({"document": text, "key_id": FLEET_TEST_ROOT, "signature": c::hex(&signing_key.sign(&input).to_bytes())});
    cortexkit_trust::verify(envelope.to_string().as_bytes(), &root).unwrap()
}

fn entry(purpose: &str, id: &str, key: &SigningKey, state: &str, cutoff: Option<Value>) -> Value {
    let mut entry =
        json!({"purpose": purpose, "key_id": id, "public_key": public(key), "state": state});
    if let Some(cutoff) = cutoff {
        entry["cutoff"] = json!([cutoff]);
    }
    entry
}

#[derive(Clone)]
struct Signed {
    schema: String,
    text: String,
    signature: String,
}

impl Signed {
    fn new(statement: &Value, key: &SigningKey) -> Self {
        let schema = s(&statement["schema"]);
        let text = c::jcs::to_string(statement).unwrap();
        let input = [schema.as_bytes(), b"\0", text.as_bytes()].concat();
        let signature = c::hex(&key.sign(&input).to_bytes());
        Self {
            schema: schema.into(),
            text,
            signature,
        }
    }

    fn cutoff(&self, kind: &str) -> Value {
        // Build evidence independently so a production digest mistake fails the replay.
        let raw_signature = c::decode_hex::<64>(&self.signature).unwrap();
        let bytes = [
            self.schema.as_bytes(),
            b"\0",
            self.text.as_bytes(),
            &raw_signature,
        ]
        .concat();
        json!({"kind": kind, "sha256": c::hex(&Sha256::digest(bytes))})
    }
}

fn registry_key(registry: &str, public_key: String) -> Value {
    json!({
        "schema": "ck-registry-key/v2", "registry": registry, "root_id": ROOT_ID,
        "key_id": "online-1", "public_key": public_key, "valid_from": NOW,
    })
}

fn registry_pin(registry: &str) -> RegistryKeys {
    RegistryKeys {
        registry: registry.into(),
        pinned_roots: vec![],
        held_statements: vec![],
    }
}

fn status_pin(archive_sha256: String) -> Pin {
    Pin {
        name: NAME.into(),
        version: VERSION.into(),
        archive_sha256,
    }
}

fn status_value(pin: &Pin, publisher: &SigningKey, tombstone: bool) -> Value {
    let (id, state, reason) = if tombstone {
        (ROOT_ID, "tombstoned", Some("removed"))
    } else {
        ("online-1", "available", None)
    };
    json!({
        "schema": "ck-status/v1", "registry_key_id": id,
        "name": pin.name, "version": pin.version, "archive_sha256": pin.archive_sha256,
        "publisher_key": c::key_fingerprint(&public(publisher)).unwrap(),
        "sequence": 1, "state": state, "reason": reason, "compromise_from": null,
        "published_at": NOW, "changed_at": NOW,
    })
}

fn check_root_modes(
    statement: &Value,
    kind: &str,
    wrong_kind: &str,
    verify: impl Fn(&Signed, &VerifiedKeyList, KeyUse) -> Result<(), Refusal>,
) {
    let root = key(102);
    let signed = Signed::new(statement, &root);
    let make_list =
        |state, cutoff| signed_list(vec![entry("catalog-root", ROOT_ID, &root, state, cutoff)]);
    let active = make_list("active", None);
    for mode in [KeyUse::New, KeyUse::Historical] {
        verify(&signed, &active, mode).unwrap();
    }

    for state in ["retired", "compromised"] {
        let closed = make_list(state, Some(signed.cutoff(kind)));
        verify(&signed, &closed, KeyUse::Historical).unwrap();
        assert_refusal(
            verify(&signed, &closed, KeyUse::New),
            RefusalCode::KeyRevoked,
        );
        let bad_signature = Signed::new(statement, &key(103));
        let mut altered = signed.clone();
        altered.text = altered.text.replace(NOW, "2026-12-02T00:00:00Z");
        assert_ne!(altered.text, signed.text);
        for invalid in [&bad_signature, &altered] {
            assert_refusal(
                verify(invalid, &closed, KeyUse::Historical),
                RefusalCode::KeyRevoked,
            );
        }
        for cutoff in [
            None,
            Some(signed.cutoff(wrong_kind)),
            Some(altered.cutoff(kind)),
        ] {
            assert_refusal(
                verify(&signed, &make_list(state, cutoff), KeyUse::Historical),
                RefusalCode::KeyRevoked,
            );
        }
        // Even a list that explicitly names the bad signature does not vouch for it.
        let wrong_signer = make_list(state, Some(bad_signature.cutoff(kind)));
        assert_refusal(
            verify(&bad_signature, &wrong_signer, KeyUse::Historical),
            RefusalCode::SignatureInvalid,
        );
    }
}

#[test]
fn fleet_catalog_root_modes_require_kind_digest_and_signature() {
    check_root_modes(
        &registry_key(REGISTRY, public(&key(106))),
        "registry-key",
        "defaults",
        |signed, list, mode| {
            let mut pin = registry_pin(REGISTRY);
            let result =
                apply_registry_key_with_list(&mut pin, &signed.text, &signed.signature, list, mode);
            if result.is_ok() {
                assert_eq!(pin.held_statements.len(), 1);
                assert_eq!(
                    apply_registry_key_with_list(
                        &mut pin,
                        &signed.text,
                        &signed.signature,
                        list,
                        mode
                    ),
                    Ok(KeyApply::Duplicate)
                );
            } else {
                assert!(pin.held_statements.is_empty());
            }
            result.map(|_| ())
        },
    );
    let defaults = json!({
        "schema": "ck-catalog-defaults/v2", "registry": REGISTRY, "root_id": ROOT_ID,
        "seq": 1, "issued_at": NOW, "defaults": {"@cortexkit/domain-software": "@cortexkit/memory-swe"},
    });
    check_root_modes(&defaults, "defaults", "tombstone", |signed, list, mode| {
        verify_defaults_with_list(&signed.text, &signed.signature, list, mode).map(|verified| {
            assert_eq!(verified.seq(), 1);
            assert_eq!(verified.signature(), signed.signature);
            assert_eq!(verified.canonical(), signed.text);
        })
    });
    let pin = status_pin("a".repeat(64));
    let tombstone = status_value(&pin, &key(105), true);
    check_root_modes(
        &tombstone,
        "tombstone",
        "registry-key",
        |signed, list, mode| {
            verify_tombstone_with_list(&signed.text, &signed.signature, &pin, list, mode).map(
                |record| {
                    assert_eq!(record.state, State::Tombstoned);
                    assert_eq!(record.name, pin.name);
                },
            )
        },
    );
}

#[test]
fn fleet_registry_key_conflicts_and_non_builtin_registry() {
    let root = key(102);
    let other_root = key(103);
    let online = key(106);
    let list = signed_list(vec![
        entry("catalog-root", ROOT_ID, &root, "active", None),
        entry("catalog-root", "root-other", &other_root, "active", None),
    ]);
    let mut pin = registry_pin(REGISTRY);
    let apply = |pin: &mut RegistryKeys, statement: &Value| {
        let signed = Signed::new(statement, &root);
        apply_registry_key_with_list(pin, &signed.text, &signed.signature, &list, KeyUse::New)
    };
    assert_refusal(
        apply(&mut pin, &registry_key(REGISTRY, public(&other_root))),
        RefusalCode::KeyConflict,
    );
    let statement = registry_key(REGISTRY, public(&online));
    assert_eq!(apply(&mut pin, &statement), Ok(KeyApply::Accepted));
    let mut rebound = statement.clone();
    rebound["public_key"] = json!(public(&key(107)));
    assert_refusal(apply(&mut pin, &rebound), RefusalCode::KeyConflict);
    rebound = statement;
    rebound["key_id"] = json!("online-2");
    assert_refusal(apply(&mut pin, &rebound), RefusalCode::KeyConflict);
    assert_eq!(pin.held_statements.len(), 1);

    let other = "https://operator.example";
    let mut pin = registry_pin(other);
    pin.pinned_roots.push(RegistryRoot {
        root_id: ROOT_ID.into(),
        public_key: public(&root),
    });
    let statement = registry_key(other, public(&online));
    assert_refusal(apply(&mut pin, &statement), RefusalCode::RecordMismatch);
    let signed = Signed::new(&statement, &root);
    assert_eq!(
        registry::apply_registry_key(&mut pin, &signed.text, &signed.signature),
        Ok(KeyApply::Accepted)
    );
}

fn starter_archive(cert: &Value, cert_signature: &str, publisher: &SigningKey) -> Vec<u8> {
    let skill = b"---\nname: starter-skill\n---\n\n# Starter skill\n";
    let manifest = json!({
        "schema": "ck-package/v1", "name": NAME, "version": VERSION, "kind": "skill",
        "summary": "Starter skill", "license": "MIT", "source": "https://example.invalid/starter-skill",
        "requires": {"capabilities": [], "packages": {}},
        "files": [{"path": "SKILL.md", "sha256": c::sha256_hex(skill), "bytes": skill.len()}],
        "body": {"entry": "SKILL.md", "audience": "user", "scripts": []},
    })
    .to_string();
    let component = archive::write(&[
        Member::regular("ck.json", manifest.as_bytes()),
        Member::regular("SKILL.md", skill),
    ])
    .unwrap();
    let pin = status_pin(c::sha256_hex(&component));
    let record = json!({
        "schema": "ck-record/v1", "name": NAME, "version": VERSION,
        "manifest_sha256": c::sha256_hex(&manifest), "archive_sha256": pin.archive_sha256,
        "archive_bytes": component.len(), "public_key": public(publisher), "log_head": null,
    });
    let status = status_value(&pin, publisher, false);
    let member = json!({
        "record": {"record": record, "signature": Signed::new(&record, publisher).signature},
        "status": {"record": status, "signature": Signed::new(&status, &key(106)).signature},
    })
    .to_string();
    let member_path = "records/cortexkit/starter-skill/1.0.0.json";
    let archive_path = format!("archives/{}.tar", pin.archive_sha256);
    let bundle = Signed::new(
        &json!({
            "schema": "ck-starter-bundle/v1", "created": NOW, "records": [{
                "name": NAME, "version": VERSION, "archive_sha256": pin.archive_sha256,
                "record": member_path, "record_member_sha256": c::sha256_hex(&member),
                "archive": archive_path,
            }],
        }),
        publisher,
    );
    let cert = json!({"statement": cert, "signature": cert_signature}).to_string();
    let mut bytes = archive::write(&[
        Member::regular("ck.json", b""),
        Member::regular("bundle.json", bundle.text.as_bytes()),
        Member::regular("bundle.cert.json", cert.as_bytes()),
        Member::regular("bundle.sig", bundle.signature.as_bytes()),
        Member::regular(member_path, member.as_bytes()),
        Member::regular(&archive_path, &component),
    ])
    .unwrap();
    // The writer is for packages; drop the empty ck.json header to get the
    // bundle's member layout without changing any of the ustar headers.
    bytes.split_off(512)
}

#[test]
fn fleet_publisher_modes_cover_starter_archive_and_saved_proof() {
    let issuer = key(104);
    let publisher = key(105);
    let replacement = key(107);
    let cert = json!({
        "schema": "ck-key-cert/v1", "scope": "cortexkit", "public_key": public(&publisher),
        "valid_from": NOW, "valid_until": null,
    });
    let signed = Signed::new(&cert, &issuer);
    let bytes = starter_archive(&cert, &signed.signature, &publisher);
    let active = signed_list(vec![entry(
        "publisher-cert",
        ISSUER_ID,
        &issuer,
        "active",
        None,
    )]);
    let legacy_cert =
        c::statements::verify_key_cert(&signed.text, &signed.signature, &public(&issuer)).unwrap();
    let legacy_cert = serde_json::to_value(legacy_cert).unwrap();
    let legacy_bundle = bundle::verify(&bytes, &public(&issuer)).unwrap();
    assert_eq!(legacy_bundle.packages.len(), 1);
    let proof = &legacy_bundle.packages[0].proof;
    let verify = |list: &VerifiedKeyList, mode| {
        let (id, cert) =
            verify_key_cert_with_list(&signed.text, &signed.signature, list, mode).unwrap();
        assert_eq!(id, ISSUER_ID);
        assert_eq!(serde_json::to_value(cert).unwrap(), legacy_cert);
        let verified = bundle::verify_with_list(&bytes, list, mode).unwrap();
        assert_eq!(verified.packages.len(), 1);
        let package = &verified.packages[0];
        assert_eq!(package.package.record.name, NAME);
        assert_eq!(
            proof.verify_with_list(list, mode).unwrap().canonical(),
            package.status.canonical()
        );
    };
    verify(&active, KeyUse::New);
    verify(&active, KeyUse::Historical);

    let reject = |list: &VerifiedKeyList, mode| {
        assert!(verify_key_cert_with_list(&signed.text, &signed.signature, list, mode).is_err());
        assert!(bundle::verify_with_list(&bytes, list, mode).is_err());
        assert!(proof.verify_with_list(list, mode).is_err());
    };
    let bad_cert = Signed::new(&cert, &key(108));
    let forged_bundle = starter_archive(&cert, &bad_cert.signature, &publisher);
    for state in ["retired", "compromised"] {
        let closed = |cutoff| entry("publisher-cert", ISSUER_ID, &issuer, state, cutoff);
        let successor = || {
            entry(
                "publisher-cert",
                "issuer-replacement",
                &replacement,
                "active",
                None,
            )
        };
        for keys in [
            vec![closed(Some(signed.cutoff("publisher-cert")))],
            vec![closed(Some(signed.cutoff("publisher-cert"))), successor()],
        ] {
            let list = signed_list(keys);
            verify(&list, KeyUse::Historical);
            reject(&list, KeyUse::New);
        }
        let no_cutoff = signed_list(vec![closed(None), successor()]);
        reject(&no_cutoff, KeyUse::Historical);

        let wrong_cutoff = signed_list(vec![
            closed(Some(bad_cert.cutoff("publisher-cert"))),
            successor(),
        ]);
        reject(&wrong_cutoff, KeyUse::Historical);
        assert_refusal(
            verify_key_cert_with_list(
                &bad_cert.text,
                &bad_cert.signature,
                &wrong_cutoff,
                KeyUse::Historical,
            ),
            RefusalCode::SignatureInvalid,
        );
        assert_eq!(
            bundle::verify_with_list(&forged_bundle, &wrong_cutoff, KeyUse::Historical)
                .unwrap_err()
                .code(),
            RefusalCode::SignatureInvalid,
        );
    }
}
