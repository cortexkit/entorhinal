use c::{
    archive::{self, Member},
    jcs, record, resolver, semver, statements, status,
};
use ed25519_dalek::{Signer, SigningKey};
use entorhinal_catalog as c;
use serde::Serialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::PathBuf};
fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/ck-catalog-v1")
}
fn load(name: &str) -> Value {
    jcs::parse(&fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}
fn s(v: &Value) -> &str {
    v.as_str().unwrap()
}
fn a(v: &Value) -> &Vec<Value> {
    v.as_array().unwrap()
}
fn outcome<T: Serialize, E: Serialize>(result: Result<T, E>) -> Value {
    let (ok, body) = match result {
        Ok(v) => (true, serde_json::to_value(v).unwrap()),
        Err(e) => (false, serde_json::to_value(e).unwrap()),
    };
    let mut out = body.as_object().cloned().unwrap_or_default();
    out.insert("ok".into(), json!(ok));
    Value::Object(out)
}
fn success<T, E: Serialize>(result: Result<T, E>) -> Value {
    outcome(result.map(|_| json!({})))
}
fn signing_key(v: &Value) -> SigningKey {
    let seed = c::decode_hex::<32>(s(&v["seed_hex"])).unwrap();
    assert_eq!(c::sha256_hex(s(&v["seed_text"])), v["seed_hex"]);
    let key = SigningKey::from_bytes(&seed);
    let pk = c::hex(&key.verifying_key().to_bytes());
    assert_eq!(pk, v["public_key_hex"]);
    assert_eq!(c::key_fingerprint(&pk).unwrap(), v["fingerprint"]);
    key
}
fn signed(doc: &Value, field: &str, key: &SigningKey, signature_field: &str) {
    let canonical = jcs::to_string(&doc[field]).unwrap();
    assert_eq!(canonical, doc["canonical"]);
    assert_eq!(c::sha256_hex(&canonical), doc["canonical_sha256"]);
    let input = c::signing_input(s(&doc[field]["schema"]), &canonical);
    assert_eq!(c::hex(&input), doc["signing_input_hex"]);
    assert_eq!(c::hex(&key.sign(&input).to_bytes()), doc[signature_field]);
}
fn base64(s: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut acc = 0u32;
    let mut bits = 0;
    for b in s.bytes().take_while(|b| *b != b'=') {
        let n = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => panic!("bad vector base64"),
        };
        acc = (acc << 6) | n as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    out
}

fn starter_case(name: &str) {
    let vector = load("starter-bundle.json");
    let case = a(&vector["cases"])
        .iter()
        .find(|case| case["name"] == name)
        .unwrap();
    let bytes = base64(s(&case["bundle_archive_base64"]));
    assert_eq!(
        success(c::bundle::verify(
            &bytes,
            s(&vector["keys"]["root"]["public_key_hex"])
        )),
        case["expect"],
        "{name}"
    );
}
#[test]
fn starter_bundle_signature() {
    starter_case("bad_bundle_signature");
}
#[test]
fn starter_bundle_root_certificate() {
    let vector = load("starter-bundle.json");
    let bytes = base64(s(&vector["valid"]["bundle_archive_base64"]));
    assert_eq!(
        success(c::bundle::verify(
            &bytes,
            s(&vector["keys"]["registry_status"]["public_key_hex"])
        )),
        json!({"ok":false,"code":"signature_invalid"})
    );
    starter_case("bundle_key_not_root_certified");
}
#[test]
fn starter_bundle_unlisted_member() {
    starter_case("extra_unlisted_file");
}
#[test]
fn starter_bundle_record_member_binding() {
    starter_case("record_member_bytes_changed");
}
#[test]
fn starter_bundle_valid() {
    let vector = load("starter-bundle.json");
    let bytes = base64(s(&vector["valid"]["bundle_archive_base64"]));
    assert_eq!(
        c::sha256_hex(&bytes),
        vector["valid"]["bundle_archive_sha256"]
    );
    let root = s(&vector["keys"]["root"]["public_key_hex"]);
    let verified = c::bundle::verify(&bytes, root).unwrap();
    assert_eq!(verified.packages.len(), 2);
    for (package, expected) in verified
        .packages
        .iter()
        .zip(a(&vector["valid"]["packages"]))
    {
        assert_eq!(
            serde_json::to_value(&package.package.record).unwrap(),
            expected["record"]["value"]
        );
        assert_eq!(
            serde_json::to_value(package.status.record()).unwrap(),
            expected["status"]["value"]
        );
        assert_eq!(package.archive, base64(s(&expected["archive_base64"])));
        assert_eq!(
            package.proof.verify(root).unwrap().canonical(),
            package.status.canonical()
        );
    }
}
#[test]
fn starter_bundle_other_refusals() {
    for name in [
        "archive_sha256_mismatch",
        "record_missing_status",
        "non_ustar_entry",
        "path_escaping_entry",
    ] {
        starter_case(name);
    }
}
/// Persona bodies are closed: memory authorization is decided by the host, so a
/// persona that still declares `memory_scope` is refused. The valid starter
/// bundle above carries a persona without it, which covers the accepted side.
#[test]
fn starter_bundle_persona_manifest_cases() {
    let vector = load("starter-bundle.json");
    let cases = a(&vector["persona_manifest_cases"]);
    assert!(!cases.is_empty());
    for case in cases {
        let got = success(record::parse_manifest(s(&case["manifest_text"]).as_bytes()));
        assert_eq!(got["ok"], case["expect"]["ok"], "{}", case["name"]);
        assert_eq!(got["code"], case["expect"]["code"], "{}", case["name"]);
    }
}
fn package_members(v: &Value) -> Vec<Member<'_>> {
    a(&v["members"])
        .iter()
        .map(|m| Member::regular(s(&m["path"]), s(&m["content"]).as_bytes()))
        .collect()
}
#[test]
fn reproduce_readme() {
    let readme = fs::read(dir().join("README.md")).unwrap();
    assert_eq!(
        c::sha256_hex(&readme),
        "5729b02b5ee083ccaa5d72bc82c3a70574ccce6b3eadf59114d1bb53dc17087f"
    );
    let text = String::from_utf8(readme).unwrap();
    let mut checked = 0;
    for line in text
        .lines()
        .filter(|l| l.starts_with("| ") && l.contains(".json |"))
    {
        let cols: Vec<_> = line.split('|').map(str::trim).collect();
        if cols[2].starts_with('`') {
            let path = dir().join(cols[1]);
            // SOURCE.txt names the tags for files updated after this README.
            let expected = match cols[1] {
                "unknown-member.json" => continue,
                "card-picks.json" => {
                    "2d6fcc25e50b1c157dee25f2e1d8ea089a5b15a304fc0835add4bf319cbc13be"
                }
                // Plugin revision that adds connector.auth.key_provider.
                "plugin.json" => "6a4e35319b9adca81ea8d53fb406dccebfb18d257d16d5220c82766cc96a29a1",
                // Role revision that adds publish-time contract checks.
                "role.json" => "16b8012858a3fca59457977de4cd81e7efe22de1daedf4e907c32e7b7061c9ae",
                // Record revision that adds the package version length cases.
                "record.json" => "8941aeebcf3f6d02fdc2f7bd19fd7eec2198e36011ea1440b8075e318fb3fea9",
                _ => cols[2].trim_matches('`'),
            };
            assert_eq!(
                c::sha256_hex(fs::read(path).unwrap()),
                expected,
                "{}",
                cols[1]
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 19);
}
#[test]
fn reproduce_card_picks_pin() {
    assert_eq!(
        c::sha256_hex(fs::read(dir().join("card-picks.json")).unwrap()),
        "2d6fcc25e50b1c157dee25f2e1d8ea089a5b15a304fc0835add4bf319cbc13be"
    );
}
#[test]
fn reproduce_unknown_manifest_members() {
    let bytes = fs::read(dir().join("unknown-member.json")).unwrap();
    assert_eq!(
        c::sha256_hex(&bytes),
        "1d9b3d808b1f3e3980f9e348399c26471dd53384f82fb0be142fe68f4dc8961d"
    );
    let vector = jcs::parse(std::str::from_utf8(&bytes).unwrap()).unwrap();
    for case in a(&vector["cases"]) {
        let result = record::parse_manifest(s(&case["manifest_text"]).as_bytes());
        let name = s(&case["name"]);
        if case["expect"]["ok"] == true {
            assert!(result.is_ok(), "{name}: {result:?}");
            continue;
        }
        let refusal = result.expect_err(name);
        assert_eq!(refusal.code.as_str(), s(&case["expect"]["code"]), "{name}");
        assert_eq!(
            refusal.field.as_deref(),
            Some(s(&case["expect"]["detail"]["field"])),
            "{name}"
        );
    }
}

#[test]
fn reproduce_github_skills() {
    use c::github_skills::{hash_folder, GithubSkillRef};

    let bytes = fs::read(dir().join("github-skills.json")).unwrap();
    assert_eq!(
        c::sha256_hex(&bytes),
        "fd520034083d8b852b13fd548d7c9cb54199cf39ecfdbe3388b9ab70d0703a6e"
    );
    let vectors = jcs::parse(std::str::from_utf8(&bytes).unwrap()).unwrap();
    assert_eq!(vectors["schema"], "ck-catalog-v1/github-skills");

    fn check<T: std::fmt::Debug>(case: &Value, result: Result<T, c::Refusal>) -> Option<T> {
        let name = s(&case["name"]);
        let expected = &case["expect"];
        if expected["ok"] == true {
            return Some(result.unwrap_or_else(|e| panic!("{name}: {e:?}")));
        }
        let refusal = result.expect_err(name);
        assert_eq!(refusal.code.as_str(), s(&expected["code"]), "{name}");
        assert_eq!(
            refusal.field.as_deref(),
            expected["detail"]["field"].as_str(),
            "{name}"
        );
        None
    }

    let references = a(&vectors["references"]);
    assert_eq!(references.len(), 15);
    for case in references {
        let input = &case["reference"];
        if let Some(reference) = check(case, GithubSkillRef::parse(input)) {
            assert_eq!(reference.skill, s(&input["skill"]));
            assert_eq!(reference.commit, s(&input["commit"]));
            assert_eq!(reference.content_sha256, s(&input["content_sha256"]));
        }
    }

    let bodies = a(&vectors["bodies"]);
    assert_eq!(bodies.len(), 13);
    for case in bodies {
        let _ = check(
            case,
            record::parse_manifest(s(&case["manifest_text"]).as_bytes()),
        );
    }

    let folders = a(&vectors["content_hashes"]);
    assert_eq!(folders.len(), 6);
    for case in folders {
        let files = a(&case["files"])
            .iter()
            .map(|file| {
                (
                    s(&file["path"]),
                    s(&file["mode"]),
                    base64(s(&file["bytes_base64"])),
                )
            })
            .collect::<Vec<_>>();
        let entries = files
            .iter()
            .map(|(p, m, b)| (*p, *m, b.as_slice()))
            .collect::<Vec<_>>();
        if let Some(content) = check(case, hash_folder(&entries)) {
            let name = s(&case["name"]);
            assert_eq!(content.listing, s(&case["expect"]["listing"]), "{name}");
            assert_eq!(
                content.content_sha256,
                s(&case["expect"]["content_sha256"]),
                "{name}"
            );
        }
    }
}

#[test]
fn reproduce_skill_retired() {
    // Amendment 7 retires the skill kind for new publishes: the registry
    // decides, so the client still accepts both manifests below. The skill
    // manifest is otherwise valid; only the registry answers 422
    // kind_retired after the switch.
    let bytes = fs::read(dir().join("skill-retired.json")).unwrap();
    assert_eq!(
        c::sha256_hex(&bytes),
        "eeccd3e4ec5ef76ff7edea0ed73e6c92d41e435423d3560128c48465bb75736f"
    );
    let vectors = jcs::parse(std::str::from_utf8(&bytes).unwrap()).unwrap();
    assert_eq!(vectors["schema"], "ck-catalog-v1/skill-retired");
    let cases = a(&vectors["cases"]);
    assert_eq!(cases.len(), 2);
    assert_eq!(cases[0]["name"], "retired_skill_publish");
    assert_eq!(
        cases[0]["expect"],
        json!({"status":422,"code":"kind_retired","detail":{"field":"kind","kind":"skill"}})
    );
    assert_eq!(cases[1]["name"], "persona_names_catalog_skill");
    assert_eq!(cases[1]["expect"], json!({"ok":true}));
    // The retired skill manifest is otherwise valid: the client does not
    // refuse skill publishes, the registry does after its switch.
    let publish_text = s(&cases[0]["manifest_text"]);
    let publish_manifest = record::parse_manifest(publish_text.as_bytes()).unwrap();
    assert_eq!(publish_manifest.kind, c::Kind::Skill);
    assert_eq!(publish_manifest.name, "@example/skill-hello");
    let members = a(&cases[0]["members"]);
    assert_eq!(
        members.iter().map(|m| s(&m["path"])).collect::<Vec<_>>(),
        vec!["SKILL.md", "scripts/hello.sh"]
    );
    let files = publish_manifest.files.iter().collect::<Vec<_>>();
    assert_eq!(files.len(), members.len());
    for (file, member) in files.iter().zip(members) {
        let content = s(&member["content"]);
        assert_eq!(file.path, s(&member["path"]));
        assert_eq!(file.bytes, content.len() as u64);
        assert_eq!(file.sha256, c::sha256_hex(content.as_bytes()));
    }
    // A persona v2 manifest may still name a catalog skill with a matching
    // requires.packages entry; the case does not resolve or fetch the skill.
    let persona_text = s(&cases[1]["manifest_text"]);
    let persona_manifest = record::parse_manifest(persona_text.as_bytes()).unwrap();
    assert_eq!(persona_manifest.kind, c::Kind::Persona);
    assert_eq!(
        persona_manifest.body["skills"],
        json!([{"skill":"@example/skill-notes","need":"mandatory"}])
    );
    assert_eq!(
        persona_manifest.requires.packages,
        std::collections::BTreeMap::from([("@example/skill-notes".to_string(), "^1".to_string())])
    );
}

#[test]
fn manifest_shape_refusals_name_the_member() {
    let vector = load("record.json");
    let text = s(&vector["packages"][s(&vector["valid"][0]["package"])]["manifest_text"]);
    let mut valid = jcs::parse(text).unwrap();
    valid["body"]["scripts"] = json!([{"path": valid["files"][0]["path"], "runs_with": "sh"}]);
    assert!(record::parse_manifest(valid.to_string().as_bytes()).is_ok());

    for (parent, key, value, field) in [
        ("", "summary", None, "summary"),
        ("", "kind", Some(json!(null)), "kind"),
        ("", "files", Some(json!({})), "files"),
        ("/files/0", "sha256", None, "files[].sha256"),
        ("/files/0", "bytes", Some(json!("1")), "files[].bytes"),
        ("/requires", "capabilities", None, "requires.capabilities"),
        ("/requires", "extra", Some(json!(true)), "requires.extra"),
        (
            "/requires/packages",
            "@example/skill",
            Some(json!(true)),
            "requires.packages.@example/skill",
        ),
        ("/body", "extra", Some(json!(true)), "body.extra"),
        (
            "/body/scripts/0",
            "extra",
            Some(json!(true)),
            "body.scripts[].extra",
        ),
    ] {
        let mut invalid = valid.clone();
        let object = invalid
            .pointer_mut(parent)
            .unwrap()
            .as_object_mut()
            .unwrap();
        if let Some(value) = value {
            object.insert(key.into(), value);
        } else {
            assert!(object.remove(key).is_some());
        }
        assert_eq!(
            record::parse_manifest(invalid.to_string().as_bytes()).unwrap_err(),
            c::Refusal::field(c::RefusalCode::ManifestInvalid, field),
        );
    }
}
#[test]
fn reproduce_source() {
    let bytes = fs::read(dir().join("SOURCE.txt")).unwrap();
    assert_eq!(
        c::sha256_hex(&bytes),
        "8b6c72c2010dafaa2d309a5a266414aef02008388a6de268357707fb8431acf5"
    );
    let text = String::from_utf8(bytes).unwrap();
    assert!(text.contains("d67a0e4c6c4dcead9e3535b358f1af8145390d7c"));
    assert!(text.contains("ck-catalog-v1-publish-refusals"));
    assert!(text.contains("1f5974faaabb3a10c9bc03483a856c53f7d4a146"));
    assert!(text.contains("ck-catalog-v1-persona-options"));
    assert!(text.contains("06cdaff97893207e28a6ad196e74020b70524a8a"));
    assert!(text.contains("ck-catalog-v1-plugin"));
    assert!(text.contains("7f78c8bd2703b636ccfb6185d05f5905fc5befaf"));
    assert!(text.contains("ck-catalog-v1-plugin-r2"));
    assert!(text.contains("62e153a47a37f308fa7d568ef204b637993f1e31"));
    assert!(text.contains("ck-catalog-v1-key-provider-format"));
    assert!(text.contains("c145ab7fbc75a01fabfedc1d1d08a72fac3b7722"));
    assert!(text.contains("ck-catalog-v1-ability"));
    assert!(text.contains("98d34414cdd3ddda392c11d6454191880ea4bfc9"));
    assert!(text.contains("ck-catalog-defaults-v1-display-text-r3"));
    assert!(text.contains("3afba4a90d2ec2ecf039a7001f7997925b58bbb4"));
    assert!(text.contains("ck-catalog-v1-card-picks-r2"));
    assert!(text.contains("fb2ec9e522e65f26e60eb7c0a1f9fc73e9a7bd35"));
    assert!(text.contains("ck-catalog-v1-unknown-member"));
    assert!(text.contains("fe9a6b1f529b8d2a538bee9fce1fb967d9f1f986"));
    assert!(text.contains("ck-catalog-v1-version-length"));
    assert!(text.contains("677f5a6eb0474e6fe6011db1798817e30e6b05d7"));
    assert!(text.contains("ck-catalog-v1-github-skills"));
    assert!(text.contains("c527246fc64c3c967878c05fba2d539357b25fd"));
    assert!(text.contains("ck-catalog-v1-skill-retired"));
}
#[test]
fn reproduce_generator() {
    assert_eq!(
        c::sha256_hex(fs::read(dir().join("generate.ts")).unwrap()),
        "a478c2698982b3589ca729bd9c4e2a120c4defa0672c8263d592054357da4afb"
    );
}
#[test]
fn reproduce_generator_test() {
    assert_eq!(
        c::sha256_hex(fs::read(dir().join("generate.test.ts")).unwrap()),
        "578270af80f24ef26779c923c54ef1fbbfb88ca7f2e3ac1ac0ff1de8f161dc64"
    );
}
#[test]
fn reproduce_names() {
    let v = load("names.json");
    for case in a(&v["valid"]) {
        let n = c::names::map_name(s(&case["input"])).unwrap();
        for (actual, expected) in [
            (json!(n.canonical), &case["canonical"]),
            (json!(n.short), &case["short"]),
            (json!(n.short_bytes), &case["short_bytes"]),
            (json!(n.sha256), &case["sha256_of_canonical"]),
            (json!(n.form), &case["form"]),
            (json!(n.id), &case["basal_id"]),
            (json!(n.id.len()), &case["basal_id_bytes"]),
            (
                json!(s(&case["input"]) == n.canonical),
                &case["input_is_canonical"],
            ),
        ] {
            assert_eq!(&actual, expected, "{}", case["input"]);
        }
    }
    for case in a(&v["refused"]) {
        assert_eq!(
            serde_json::to_value(c::names::map_name(s(&case["input"])).unwrap_err()).unwrap(),
            json!({"code":case["code"],"part":case["part"]})
        );
    }
    for case in a(&v["binding"]) {
        assert_eq!(
            outcome(c::names::bind_name(
                &serde_json::from_value(case["table"].clone()).unwrap(),
                s(&case["publish"])
            )),
            case["expect"]
        );
    }
    for case in a(&v["scope_claims"]) {
        assert_eq!(
            success(c::names::claim_scope(s(&case["scope"]))),
            case["expect"]
        );
    }
}
#[test]
fn reproduce_first_publish_kind_prefixes() {
    let vectors = load("names.json");
    let cases = a(&vectors["kind_prefix"]);
    assert_eq!(cases.len(), 20);
    for case in cases {
        let name = c::names::map_name(s(&case["publish"])).unwrap();
        assert_eq!(json!(name.canonical), case["publish"]);
        assert_eq!(
            success(c::names::check_publish_kind_prefix(
                &name,
                serde_json::from_value(case["kind"].clone()).unwrap(),
                case["first_publish"].as_bool().unwrap(),
            )),
            case["expect"],
            "{}",
            case["name"]
        );
    }
}
#[test]
fn reproduce_record() {
    let v = load("record.json");
    let k = signing_key(&v["keys"]["trusted"]);
    signing_key(&v["keys"]["untrusted"]);
    for case in a(&v["jcs"]) {
        let canonical = jcs::canonicalize(s(&case["input_json"])).unwrap();
        assert_eq!(canonical, case["canonical"]);
        assert_eq!(c::hex(canonical.as_bytes()), case["canonical_utf8_hex"]);
        assert_eq!(c::sha256_hex(&canonical), case["sha256"]);
    }
    for pkg in v["packages"].as_object().unwrap().values() {
        let bytes = archive::write(&package_members(pkg)).unwrap();
        assert_eq!(bytes, base64(s(&pkg["archive_base64"])));
        assert_eq!(c::sha256_hex(&bytes), pkg["archive_sha256"]);
        assert_eq!(json!(bytes.len()), pkg["archive_bytes"]);
        assert_eq!(
            c::sha256_hex(s(&pkg["manifest_text"])),
            pkg["manifest_sha256"]
        );
        for m in a(&pkg["members"]) {
            assert_eq!(c::sha256_hex(s(&m["content"])), m["sha256"]);
            assert_eq!(json!(s(&m["content"]).len()), m["bytes"]);
        }
    }
    let keys = vec![statements::ScopeKey {
        public_key: c::hex(&k.verifying_key().to_bytes()),
        valid_from: "2026-01-01T00:00:00Z".into(),
        valid_until: None,
        revocation: None,
    }];
    let trust = record::Trust {
        keys: &keys,
        published_at: None,
    };
    for doc in a(&v["valid"]) {
        signed(doc, "record", &k, "signature");
        let pkg = &v["packages"][s(&doc["package"])];
        let bytes = base64(s(&pkg["archive_base64"]));
        let verified = record::verify_record(
            s(&doc["canonical"]),
            s(&doc["signature"]),
            s(&pkg["manifest_text"]).as_bytes(),
            &bytes,
            &trust,
        )
        .unwrap();
        assert_eq!(
            record::record_fingerprint(&verified.record).unwrap(),
            doc["key_fingerprint"]
        );
    }
    for case in a(&v["cases"]) {
        let pkg = &v["packages"][s(&case["package"])];
        let bytes = base64(s(&pkg["archive_base64"]));
        assert_eq!(
            success(record::verify_record(
                s(&case["served_text"]),
                s(&case["signature"]),
                s(&pkg["manifest_text"]).as_bytes(),
                &bytes,
                &trust
            )),
            case["expect"],
            "{}",
            case["name"]
        );
    }
}
#[test]
fn reproduce_resolver() {
    let v = load("resolver.json");
    for case in a(&v["ranges"]) {
        let range = s(&case["range"]);
        let r = range.parse::<semver::Range>().unwrap();
        assert_eq!(
            json!(r.satisfies(&s(&case["version"]).parse().unwrap())),
            case["satisfies"],
            "{range}"
        );
    }
    for case in a(&v["invalid_ranges"]) {
        assert!(s(&case["range"]).parse::<semver::Range>().is_err());
        assert_eq!(case["code"], "range_invalid");
    }
    let versions: Vec<semver::Version> = a(&v["precedence_ascending"])
        .iter()
        .map(|v| s(v).parse().unwrap())
        .collect();
    for pair in versions.windows(2) {
        assert!(pair[0] < pair[1]);
    }
    for case in a(&v["invalid_versions"]) {
        assert!(s(&case["version"]).parse::<semver::Version>().is_err());
        assert_eq!(case["code"], "version_invalid");
    }
    for case in a(&v["cases"]) {
        let registry = serde_json::from_value(case["registry"].clone()).unwrap();
        let caps: Vec<String> = serde_json::from_value(case["local_capabilities"].clone()).unwrap();
        let pins: Option<BTreeMap<String, String>> = case
            .get("current_pins")
            .map(|v| serde_json::from_value(v.clone()).unwrap());
        let result = if case.get("roots").is_some() {
            let roots = serde_json::from_value(case["roots"].clone()).unwrap();
            let subjects: Vec<String> =
                serde_json::from_value(case["subject_roots"].clone()).unwrap();
            let pins = pins.as_ref().unwrap();
            assert_eq!(
                json!(resolver::synthetic_root_ranges(&registry, &roots, &subjects, pins).unwrap()),
                case["synthetic_root"]["requires"]["packages"],
                "{} synthetic root",
                case["name"]
            );
            resolver::resolve_roots(&registry, &roots, &subjects, pins, &caps)
        } else {
            let root = serde_json::from_value(case["root"].clone()).unwrap();
            resolver::resolve(&registry, &root, &caps, pins.as_ref())
        };
        let got = match result {
            Ok(r) => outcome::<_, Value>(Ok(r)),
            Err(e) => json!({"ok":false,"refusal":e}),
        };
        assert_eq!(got, case["expect"], "{}", case["name"]);
    }
}

#[test]
fn memory_profile_project_root_is_refused() {
    let v = load("resolver.json");
    let mut case = a(&v["cases"])
        .iter()
        .find(|case| case["name"] == "memory_profile_base_root")
        .unwrap()
        .clone();
    case["registry"]["@x/memory"][0]["role"] = json!("project");
    let error = resolver::resolve(
        &serde_json::from_value(case["registry"].clone()).unwrap(),
        &serde_json::from_value(case["root"].clone()).unwrap(),
        &[],
        None,
    )
    .unwrap_err();
    assert_eq!(
        json!(error),
        json!({"code":"role_mismatch","detail":{
            "package":"@x/memory","role":"project","expected":"agent"
        }})
    );
}

#[test]
fn reproduce_capability_manifest_mapping() {
    let v = load("resolver.json");
    for token in a(&v["capability_tokens"]["valid"]) {
        assert!(resolver::capability_token(s(token)), "{}", s(token));
    }
    for token in a(&v["capability_tokens"]["invalid"]) {
        assert!(!resolver::capability_token(s(token)), "{}", s(token));
        assert_eq!(
            serde_json::to_value(resolver::capability_to_manifest(s(token)).unwrap_err()).unwrap(),
            json!({"code": "capability_not_a_token"})
        );
    }

    let mapping = &v["capability_manifest_mapping"];
    for pair in a(&mapping["pairs"]) {
        let token = s(&pair["token"]);
        let capability = s(&pair["capability"]);
        assert_eq!(resolver::capability_to_manifest(token).unwrap(), capability);
        assert_eq!(resolver::manifest_to_capability(capability).unwrap(), token);
        assert!(subc_protocol::manifest::is_valid_capability_identifier(
            capability
        ));
    }

    let too_long_token = s(&mapping["token_too_long"]);
    assert!(resolver::capability_token(too_long_token));
    assert_eq!(
        resolver::capability_to_manifest(too_long_token),
        Err(resolver::CapabilityError::TokenTooLong)
    );
    let too_long_name = format!("cap-{}/v1", "a".repeat(61));
    assert_eq!(
        resolver::manifest_to_capability(&too_long_name),
        Err(resolver::CapabilityError::TokenTooLong)
    );
    for capability in a(&mapping["capability_not_a_token"]) {
        assert_eq!(
            serde_json::to_value(resolver::manifest_to_capability(s(capability)).unwrap_err())
                .unwrap(),
            json!({"code": "capability_not_a_token"}),
            "{}",
            s(capability)
        );
    }
}

#[test]
fn reproduce_statements() {
    let v = load("statements.json");
    let root = signing_key(&v["keys"]["root"]);
    let publishers: Vec<_> = a(&v["keys"]["publishers"])
        .iter()
        .map(signing_key)
        .collect();
    let registries: Vec<_> = a(&v["keys"]["registry_status"])
        .iter()
        .map(signing_key)
        .collect();
    for k in a(&v["keys"]["cortexkit_publish"]) {
        signing_key(k);
    }
    let r = &v["ck-registry-key/v1"];
    for (i, doc) in a(&r["chain"]).iter().enumerate() {
        signed(doc, "statement", &registries[i], "signature");
    }
    for case in a(&r["cases"]) {
        let mut pin = serde_json::from_value(case["pinned"].clone()).unwrap();
        let got = statements::apply_registry_key(
            &mut pin,
            s(&case["statement_text"]),
            s(&case["signature"]),
        )
        .map(|result| json!({"result":result}));
        assert_eq!(outcome(got), case["expect"], "{}", case["name"]);
    }
    let r = &v["ck-key-rotation/v1"];
    signed(&r["valid"], "statement", &publishers[0], "old_signature");
    signed(&r["valid"], "statement", &publishers[2], "new_signature");
    for case in a(&r["cases"]) {
        let served = &case["served"];
        let got = statements::verify_key_rotation(
            &served["statement"].to_string(),
            s(&served["old_signature"]),
            s(&served["new_signature"]),
            s(&case["scope"]),
            &serde_json::from_value::<Vec<_>>(case["scope_keys"].clone()).unwrap(),
            &serde_json::from_value::<Vec<_>>(case["ever_in_any_scope"].clone()).unwrap(),
        )
        .map(|_| json!({"result":"accepted"}));
        assert_eq!(outcome(got), case["expect"], "{}", case["name"]);
    }
    let r = &v["ck-key-cert/v1"];
    for doc in a(&r["valid"]) {
        signed(doc, "statement", &root, "signature");
    }
    for case in a(&r["cases"]) {
        let served = &case["served"];
        let got = statements::verify_key_cert(
            &served["statement"].to_string(),
            s(&served["signature"]),
            s(&v["keys"]["root"]["public_key_hex"]),
        )
        .map(|_| json!({"result":"certified"}));
        assert_eq!(outcome(got), case["expect"], "{}", case["name"]);
    }
    for case in a(&r["window_cases"]) {
        let doc = a(&r["valid"])
            .iter()
            .find(|d| d["name"] == case["cert"])
            .unwrap();
        let cert = &doc["statement"];
        let covers = statements::window_covers(
            s(&cert["valid_from"]),
            cert["valid_until"].as_str(),
            s(&case["published_at"]),
        );
        assert_eq!(
            if covers {
                json!({"ok":true})
            } else {
                json!({"ok":false,"code":"key_not_valid"})
            },
            case["expect"]
        );
    }
    let r = &v["ck-status-request/v1"];
    for doc in a(&r["valid"]) {
        signed(doc, "statement", &publishers[0], "signature");
    }
    let default_time = s(&r["default_request_time"]);
    for case in a(&r["cases"]) {
        let req = &case["request"];
        let request_time = case["request_time"].as_str().unwrap_or(default_time);
        let got = statements::apply_status_request(
            &serde_json::from_value(case["path"].clone()).unwrap(),
            &req["statement"].to_string(),
            s(&req["public_key"]),
            s(&req["signature"]),
            &serde_json::from_value(case["current"].clone()).unwrap(),
            &serde_json::from_value::<Vec<_>>(case["scope_keys"].clone()).unwrap(),
            request_time,
        )
        .map(|next| json!({"result":"applied","next":next}));
        assert_eq!(outcome(got), case["expect"], "{}", case["name"]);
    }
}
fn held(text: &str, records: &[Value], chain: &[status::StatusKey]) -> status::HeldStatus {
    let doc = records.iter().find(|d| d["canonical"] == text).unwrap();
    let r = &doc["record"];
    let pin = status::Pin {
        name: s(&r["name"]).into(),
        version: s(&r["version"]).into(),
        archive_sha256: s(&r["archive_sha256"]).into(),
    };
    status::apply_status(None, text, s(&doc["signature"]), chain, &pin)
        .unwrap()
        .held
}
#[test]
fn reproduce_status() {
    let v = load("status.json");
    let key = signing_key(&v["registry_keys"]["test-registry-1"]);
    let chain = vec![status::StatusKey {
        key_id: "test-registry-1".into(),
        public_key: c::hex(&key.verifying_key().to_bytes()),
        valid_from: None,
    }];
    let records = a(&v["records"]);
    for doc in records {
        signed(doc, "record", &key, "signature");
    }
    for (from, next) in v["allowed_next_state"].as_object().unwrap() {
        let from: status::State = serde_json::from_value(json!(from)).unwrap();
        for to in [
            status::State::Available,
            status::State::Withdrawn,
            status::State::Revoked,
            status::State::Tombstoned,
        ] {
            assert_eq!(from.permits(to), a(next).contains(&json!(to)));
        }
    }
    for case in a(&v["apply_cases"]) {
        let held = case["held"].as_str().map(|t| held(t, records, &chain));
        let got = status::apply_status(
            held.as_ref(),
            s(&case["incoming_text"]),
            s(&case["signature"]),
            &chain,
            &serde_json::from_value(case["pinned"].clone()).unwrap(),
        )
        .map(|a| json!({"result":a.result}));
        assert_eq!(outcome(got), case["expect"], "{}", case["name"]);
    }
    for case in a(&v["revocation_time"]) {
        assert_eq!(
            json!(status::revoked_at(
                case["published_at"].as_str(),
                s(&case["compromise_from"])
            )),
            case["blocked"]
        );
    }
    assert!(status::revoked_at(None, "2026-10-20T00:00:00Z"));
    for row in a(&v["effects"]) {
        assert_eq!(
            serde_json::to_value(status::effect(
                serde_json::from_value(row["kind"].clone()).unwrap(),
                serde_json::from_value(row["state"].clone()).unwrap()
            ))
            .unwrap(),
            *row
        );
    }
    let mut pins = BTreeMap::new();
    for doc in records {
        let r = &doc["record"];
        pins.insert(
            format!("{}@{}", s(&r["name"]), s(&r["version"])),
            status::Pin {
                name: s(&r["name"]).into(),
                version: s(&r["version"]).into(),
                archive_sha256: s(&r["archive_sha256"]).into(),
            },
        );
    }
    for case in a(&v["feed"]["views"]) {
        let log: Vec<_> = a(&v["feed"]["log"])
            .iter()
            .filter(|w| w["feed_seq"].as_u64().unwrap() <= case["log_up_to"].as_u64().unwrap())
            .map(|w| {
                let doc = records.iter().find(|d| d["id"] == w["id"]).unwrap();
                status::FeedWrite {
                    feed_seq: w["feed_seq"].as_u64().unwrap(),
                    id: s(&w["id"]).into(),
                    record: serde_json::from_value(doc["record"].clone()).unwrap(),
                }
            })
            .collect();
        let got = match status::select_feed(
            &log,
            v["feed"]["oldest_servable_after"].as_u64().unwrap(),
            case["after"].as_u64(),
        ) {
            Ok(view) => json!({"status":200,"feed_seq":view.feed_seq,"records":view.records}),
            Err(e) => json!({"status":410,"code":e.code}),
        };
        assert_eq!(got, case["expect"], "{}", case["name"]);
    }
    let example = &v["feed"]["example_reply"];
    let doc = records.iter().find(|d| d["id"] == "f3").unwrap();
    assert_eq!(
        example["body"],
        json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":7,"records":[{"feed_seq":7,"record":doc["record"],"signature":doc["signature"]}]})
    );
    for case in a(&v["feed"]["client_cases"]) {
        let mut state = status::FeedState {
            feed_seq: case["state"]["feed_seq"].as_u64(),
            held: BTreeMap::new(),
        };
        for (p, text) in case["state"]["held"].as_object().unwrap() {
            state.held.insert(p.clone(), held(s(text), records, &chain));
        }
        let reply = if case["reply"]["status"] == 410 {
            status::FeedReply::Unavailable
        } else {
            status::FeedReply::Records {
                feed_seq: case["reply"]["feed_seq"].as_u64().unwrap(),
                records: serde_json::from_value(case["reply"]["records"].clone()).unwrap(),
            }
        };
        let got = status::apply_feed(
            &state,
            if case["mode"] == "full" {
                status::FeedMode::Full
            } else {
                status::FeedMode::After
            },
            &reply,
            &chain,
            &pins,
        );
        let results:Vec<_>=got.records.into_iter().map(|(id,r)|json!({"id":id,"result":outcome(r.map(|result|json!({"result":result})))})).collect();
        let holds: BTreeMap<_, _> = got
            .next_state
            .held
            .iter()
            .map(|(p, h)| (p, h.canonical()))
            .collect();
        assert_eq!(
            json!({"refusal":got.refusal,"records":results,"next_state":{"feed_seq":got.next_state.feed_seq,"held":holds},"next_step":got.next_step}),
            case["expect"],
            "{}",
            case["name"]
        );
    }
}
// This fixture writer deliberately exposes malformed headers only in tests.
fn fixture_header(name: &[u8], prefix: &[u8], size: usize) -> [u8; 512] {
    let mut h = [0; 512];
    h[..name.len()].copy_from_slice(name);
    h[345..345 + prefix.len()].copy_from_slice(prefix);
    h[100..108].copy_from_slice(b"0000644\0");
    h[108..116].copy_from_slice(b"0000000\0");
    h[116..124].copy_from_slice(b"0000000\0");
    h[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
    h[136..148].copy_from_slice(b"00000000000\0");
    h[156] = b'0';
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    checksum(&mut h);
    h
}
fn checksum(h: &mut [u8]) {
    h[148..156].fill(b' ');
    let sum: usize = h.iter().map(|b| *b as usize).sum();
    h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
}
fn fixture_entry(name: &[u8], prefix: &[u8], data: &[u8], kind: u8, link: &[u8]) -> Vec<u8> {
    let mut h = fixture_header(name, prefix, data.len());
    h[156] = kind;
    h[157..157 + link.len()].copy_from_slice(link);
    checksum(&mut h);
    let mut out = h.to_vec();
    out.extend_from_slice(data);
    out.resize(out.len().div_ceil(512) * 512, 0);
    out
}
fn archive_case(name: &str, base: &[u8]) -> Vec<u8> {
    let end = base.len() - 1024;
    let mut out = base.to_vec();
    let extra = match name {
        "symlink" => Some(fixture_entry(b"evil", b"", b"", b'2', b"/etc/passwd")),
        "hard_link" => Some(fixture_entry(b"again.json", b"", b"", b'1', b"ck.json")),
        "directory_entry" => Some(fixture_entry(b"scripts/", b"", b"", b'5', b"")),
        "dot_dot_path" => Some(fixture_entry(b"../evil", b"", b"x\n", b'0', b"")),
        "absolute_path" => Some(fixture_entry(b"/etc/passwd", b"", b"x\n", b'0', b"")),
        "non_ascii_path" => Some(fixture_entry(b"\xe9.md", b"", b"x\n", b'0', b"")),
        "path_over_255_bytes" => Some(fixture_entry(&[b'n'; 100], &[b'p'; 155], b"x\n", b'0', b"")),
        "duplicate_member" => Some(fixture_entry(b"SKILL.md", b"", b"again\n", b'0', b"")),
        "case_collision" => Some(fixture_entry(b"skill.md", b"", b"again\n", b'0', b"")),
        _ => None,
    };
    if let Some(extra) = extra {
        out.truncate(end);
        out.extend(extra);
        out.resize(out.len() + 1024, 0);
        return out;
    }
    match name {
        "valid_with_trailing_zero_padding" => out.resize(out.len() + 2048, 0),
        "header_checksum_off_by_one" => {
            let sum =
                usize::from_str_radix(std::str::from_utf8(&out[148..154]).unwrap(), 8).unwrap() + 1;
            out[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        }
        "header_altered_after_checksum" => out[0] = b'd',
        "gnu_magic" => {
            out[257..263].copy_from_slice(b"ustar ");
            out[263..265].copy_from_slice(b" \0");
            checksum(&mut out[..512]);
        }
        "wrong_version" => {
            out[263..265].copy_from_slice(b"01");
            checksum(&mut out[..512]);
        }
        "v7_no_magic" => {
            out[257..265].fill(0);
            checksum(&mut out[..512]);
        }
        "base256_size" => {
            let size =
                usize::from_str_radix(std::str::from_utf8(&out[124..135]).unwrap(), 8).unwrap();
            out[124..136].fill(0);
            out[124] = 0x80;
            let bytes = (size as u64).to_be_bytes();
            out[130..136].copy_from_slice(&bytes[2..]);
            checksum(&mut out[..512]);
        }
        "size_with_leading_space" => {
            let size =
                usize::from_str_radix(std::str::from_utf8(&out[124..135]).unwrap(), 8).unwrap();
            out[124..136].copy_from_slice(format!(" {size:010o}\0").as_bytes());
            checksum(&mut out[..512]);
        }
        "terminator_missing" => out.truncate(end),
        "terminator_one_block" => out.truncate(end + 512),
        "member_after_single_zero_block" => {
            out.truncate(end + 512);
            out.extend(fixture_entry(b"late.txt", b"", b"late\n", b'0', b""));
            out.resize(out.len() + 1024, 0);
        }
        "non_zero_after_terminator" => {
            out.resize(out.len() + 512, 0);
            out[base.len() + 100] = 1;
        }
        "pax_extended_header" => {
            out = fixture_entry(b"PaxHeaders/ck.json", b"", b"16 path=ck.json\n", b'x', b"");
            out.extend_from_slice(base);
        }
        "gnu_long_name" => {
            out = fixture_entry(b"././@LongLink", b"", b"ck.json\0", b'L', b"");
            out.extend_from_slice(base);
        }
        "truncated_member" => {
            out.truncate(end);
            out.extend_from_slice(&fixture_header(b"big.txt", b"", 4096));
            out.extend_from_slice(b"0123456789");
        }
        "ck_json_missing" => {
            let size =
                usize::from_str_radix(std::str::from_utf8(&out[124..135]).unwrap(), 8).unwrap();
            out = out[512 + size.div_ceil(512) * 512..].to_vec();
        }
        "members_at_limit" | "too_many_members" => {
            out.truncate(end);
            for i in 1..=if name == "members_at_limit" { 997 } else { 998 } {
                out.extend(fixture_entry(
                    format!("pad/{i:04}").as_bytes(),
                    b"",
                    b"",
                    b'0',
                    b"",
                ));
            }
            out.resize(out.len() + 1024, 0);
        }
        _ => panic!("unhandled archive vector {name}"),
    }
    out
}
#[test]
fn reproduce_flow_body_cases() {
    let v = load("record.json");
    let mut manifest: Value =
        serde_json::from_str(s(&v["packages"]["flow"]["manifest_text"])).unwrap();
    let module: Value =
        serde_json::from_str(s(&v["packages"]["flow_module"]["manifest_text"])).unwrap();
    let module_file = a(&module["files"])
        .iter()
        .find(|f| f["path"] == "flow.wasm")
        .unwrap()
        .clone();
    manifest["files"].as_array_mut().unwrap().push(module_file);
    for case in a(&v["flow_body_cases"]) {
        manifest["body"] = case["body"].clone();
        assert_eq!(
            success(record::parse_manifest(manifest.to_string().as_bytes())),
            case["expect"],
            "{}",
            case["name"]
        );
    }
    for body in [
        json!({"manifest":"flow.json","module":"unlisted.wasm"}),
        json!({"manifest":"unlisted.json","module":"flow.wasm"}),
    ] {
        manifest["body"] = body;
        assert_eq!(
            success(record::parse_manifest(manifest.to_string().as_bytes())),
            json!({"ok":false,"code":"manifest_invalid","field":"body"})
        );
    }
}

#[test]
fn reproduce_memory_profile_body_cases() {
    let v = load("record.json");
    let mut manifest: Value =
        serde_json::from_str(s(&v["packages"]["flow"]["manifest_text"])).unwrap();
    manifest["kind"] = json!("memory-profile");
    let cases = a(&v["memory_profile_body_cases"]);
    assert_eq!(cases.len(), 10);
    for case in cases {
        manifest["body"] = case["body"].clone();
        let result = record::parse_manifest(manifest.to_string().as_bytes());
        if let Ok(parsed) = &result {
            let profile = parsed.memory_profile().unwrap().unwrap();
            assert_eq!(json!(profile.role), case["body"]["role"]);
            assert_eq!(json!(profile.default_for), case["body"]["default_for"]);
            assert_eq!(parsed.body, case["body"]);
        }
        assert_eq!(success(result), case["expect"], "{}", case["name"]);
    }
}

/// Each case supplies a complete persona body and its dependencies. Use the
/// flow fixture's envelope with its manifest file relabeled as the prompt.
#[test]
fn reproduce_persona_body_cases() {
    let v = load("record.json");
    let mut manifest: Value =
        serde_json::from_str(s(&v["packages"]["flow"]["manifest_text"])).unwrap();
    manifest["kind"] = json!("persona");
    manifest["files"][0]["path"] = json!("PROMPT.md");
    let cases = a(&v["persona_body_cases"]);
    assert_eq!(cases.len(), 10);
    for case in cases {
        manifest["body"] = case["body"].clone();
        manifest["requires"] = case["requires"].clone();
        let result = record::parse_manifest(manifest.to_string().as_bytes());
        assert_eq!(success(result), case["expect"], "{}", case["name"]);
    }
}

fn reproduce_manifest_cases(file: &str, count: usize, kind: c::Kind, registry_only: Option<&str>) {
    let vectors = load(file);
    let cases = a(&vectors["cases"]);
    assert_eq!(cases.len(), count);
    let mut checked = 0;
    for case in cases {
        if registry_only == Some(s(&case["name"])) {
            continue;
        }
        let result = record::parse_manifest(s(&case["manifest_text"]).as_bytes());
        if let Ok(manifest) = &result {
            assert_eq!(manifest.kind, kind, "{}", case["name"]);
        }
        assert_eq!(success(result), case["expect"], "{}", case["name"]);
        checked += 1;
    }
    assert_eq!(checked, count - usize::from(registry_only.is_some()));
}

#[test]
fn reproduce_persona_v2() {
    reproduce_manifest_cases("persona-v2.json", 71, c::Kind::Persona, None);
}

fn role_archive(manifest: &[u8]) -> Vec<u8> {
    archive::write(&[
        Member::regular("ck.json", manifest),
        Member::regular("PROMPT.md", b"# Test-vector role prompt\n"),
    ])
    .unwrap()
}

#[test]
fn reproduce_role() {
    let vectors = load("role.json");
    let cases = a(&vectors["cases"]);
    assert_eq!(cases.len(), 32);
    for case in cases {
        let name = s(&case["name"]);
        let bytes = s(&case["manifest_text"]).as_bytes();
        let parsed = record::parse_manifest(bytes);
        if let Ok(manifest) = &parsed {
            assert_eq!(manifest.kind, c::Kind::Role, "{name}");
        }
        let result = if name.starts_with("role_publish_") {
            let manifest =
                parsed.unwrap_or_else(|e| panic!("{name} must pass shape checks: {e:?}"));
            let scope = manifest.name.split_once('/').unwrap().0;
            success(c::publish::check(&role_archive(bytes), scope))
        } else if name == "role_third_party_publisher" {
            // Only the registry authorizes a publisher. The manifest still has valid shape.
            assert!(parsed.is_ok(), "{name}: {parsed:?}");
            continue;
        } else {
            success(parsed)
        };
        assert_eq!(result, case["expect"], "{name}");
    }
}

#[test]
fn role_publish_checks_shape_before_contract_and_tags() {
    let vectors = load("role.json");
    let case = a(&vectors["cases"])
        .iter()
        .find(|case| case["name"] == "role_publish_unknown_contract")
        .unwrap();
    let mut manifest = jcs::parse(s(&case["manifest_text"])).unwrap();
    for (tags, code, field) in [
        (
            json!(["web-search/v1"]),
            c::RefusalCode::ManifestInvalid,
            "body.capabilities[]",
        ),
        (
            json!([]),
            c::RefusalCode::RoleContractUnknown,
            "body.implements",
        ),
    ] {
        manifest["body"]["capabilities"] = tags;
        let archive = role_archive(manifest.to_string().as_bytes());
        assert_eq!(
            c::publish::check(&archive, "@cortexkit").err(),
            Some(c::Refusal::field(code, field))
        );
    }
}

#[test]
fn reproduce_plugin() {
    assert_eq!(
        c::sha256_hex(fs::read(dir().join("plugin.json")).unwrap()),
        "6a4e35319b9adca81ea8d53fb406dccebfb18d257d16d5220c82766cc96a29a1"
    );
    // The registry restricts connector publishers; the client checks the shape.
    reproduce_manifest_cases(
        "plugin.json",
        37,
        c::Kind::Plugin,
        Some("plugin_third_party_connector"),
    );
    let vectors = load("plugin.json");
    let third_party = a(&vectors["cases"])
        .iter()
        .find(|case| case["name"] == "plugin_third_party_connector")
        .unwrap();
    let text = s(&third_party["manifest_text"]);
    assert_eq!(
        record::parse_manifest(text.as_bytes()).unwrap().kind,
        c::Kind::Plugin
    );
    let text = text
        .replace(
            "@example/plugin-linear-issues",
            "@example-tools/plugin-linear-issues",
        )
        .replace(
            "plugin:example.linear_issues/v1",
            "plugin:example_tools.linear_issues/v12",
        );
    assert!(record::parse_manifest(text.as_bytes()).is_ok());
}

#[test]
fn reproduce_ability() {
    let file = "ability-package.json";
    assert_eq!(
        c::sha256_hex(fs::read(dir().join(file)).unwrap()),
        "298eed44006a199d61c582a700229a661da30cc5a6dc4dc07073ba4dbbca1f95"
    );
    let vectors = load(file);
    let cases = a(&vectors["cases"]);
    assert_eq!(cases.len(), 21);
    for case in cases {
        let name = s(&case["name"]);
        let text = s(&case["manifest_text"]);
        let result = record::parse_manifest(text.as_bytes());
        if name == "ability_capability_version_lowered" {
            // A standalone manifest can only check the tag's shape. The registry
            // compares its version against the name's publication history.
            assert_eq!(case["previous_publish"], "ability_all_platforms");
            assert_eq!(result.unwrap().kind, c::Kind::Ability);
            continue;
        }
        if let Ok(manifest) = &result {
            assert_eq!(manifest.kind, c::Kind::Ability, "{name}");
            if let Some(browse) = case.get("browse_entry_ability") {
                let ability = &manifest.body["ability"];
                assert_eq!(
                    *browse,
                    json!({"reads":ability["actions"]["reads"],"acts":ability["actions"]["acts"],
                           "platforms":ability["platforms"]})
                );
            }
            let mut manifest: Value = serde_json::from_str(text).unwrap();
            // Content belongs to Cerebellum. A catalog publisher checks the bytes
            // and metadata without interpreting any ability-specific files.
            let contents: [&[u8]; 3] = [b"wasm bytes", b"opaque manifest", b"guide bytes"];
            let members: Vec<_> = a(&manifest["files"])
                .iter()
                .zip(contents)
                .map(|(file, bytes)| (s(&file["path"]).to_owned(), bytes))
                .collect();
            for (file, (_, bytes)) in manifest["files"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .zip(&members)
            {
                file["bytes"] = json!(bytes.len());
                file["sha256"] = json!(c::sha256_hex(bytes));
            }
            let published = manifest.to_string();
            let members = std::iter::once(Member::regular("ck.json", published.as_bytes()))
                .chain(
                    members
                        .iter()
                        .map(|(path, bytes)| Member::regular(path, bytes)),
                )
                .collect::<Vec<_>>();
            let archive = archive::write(&members).unwrap();
            let scope = s(&manifest["name"]).split_once('/').unwrap().0;
            let checked = c::publish::check(&archive, scope).unwrap();
            assert_eq!(checked.manifest.kind, c::Kind::Ability, "{name}");
        }
        assert_eq!(success(result), case["expect"], "{name}");
    }
}

#[test]
fn reproduce_archive() {
    let v = load("archive.json");
    let packages = load("record.json");
    let members = package_members(&packages["packages"]["skill"]);
    let base = archive::write(&members).unwrap();
    assert_eq!(base, base64(s(&v["valid"]["archive_base64"])));
    assert_eq!(c::sha256_hex(&base), v["valid"]["archive_sha256"]);
    assert_eq!(json!(base.len()), v["valid"]["archive_bytes"]);
    let read = archive::read(&base).unwrap();
    for m in a(&v["valid"]["members"]) {
        let bytes = read[s(&m["path"])];
        assert_eq!(c::sha256_hex(bytes), m["sha256"]);
        assert_eq!(json!(bytes.len()), m["bytes"]);
    }
    for case in a(&v["cases"]) {
        let name = s(&case["name"]);
        let case_members = match name {
            "flow_archive" => package_members(&packages["packages"]["flow"]),
            "flow_module_archive" => package_members(&packages["packages"]["flow_module"]),
            _ => members.clone(),
        };
        let bytes = if matches!(name, "flow_archive" | "flow_module_archive") {
            archive::write(&case_members).unwrap()
        } else {
            archive_case(name, &base)
        };
        if let Some(encoded) = case["archive_base64"].as_str() {
            assert_eq!(bytes, base64(encoded), "{name}");
        }
        assert_eq!(c::sha256_hex(&bytes), case["archive_sha256"], "{name}");
        assert_eq!(json!(bytes.len()), case["archive_bytes"]);
        assert_eq!(
            outcome(archive::read(&bytes).map(|m| json!({"member_count":m.len()}))),
            case["expect"],
            "{name}"
        );
        if case["expect"]["ok"] == true {
            let padding = if name == "valid_with_trailing_zero_padding" {
                2048
            } else {
                0
            };
            let paths: Vec<_> = (1..=if name == "members_at_limit" { 997 } else { 0 })
                .map(|i| format!("pad/{i:04}"))
                .collect();
            let mut ms = case_members;
            ms.extend(paths.iter().map(|p| Member::regular(p, b"")));
            let mut written = archive::write(&ms).unwrap();
            written.resize(written.len() + padding, 0);
            assert_eq!(written, bytes);
        }
        if !case["build"].is_null() {
            assert_eq!(case["build"]["base"], "valid");
            assert_eq!(case["build"]["append_empty_members"]["first"], "pad/0001");
            assert_eq!(
                case["build"]["append_empty_members"]["last"],
                if name == "members_at_limit" {
                    "pad/0997"
                } else {
                    "pad/0998"
                }
            );
        }
    }
    for case in a(&v["path_cases"]) {
        let path = s(&case["path"]);
        let result = archive::check_path(path);
        let got = match result {
            Ok(()) => json!({"ok":true}),
            Err(rule) => json!({"ok":false,"rule":rule}),
        };
        assert_eq!(got, case["expect"]);
        assert_eq!(json!(path.len()), case["path_bytes"]);
        let split = if result.is_ok() {
            archive::ustar_split(path).map(|(prefix, name)| json!({"prefix":prefix,"name":name}))
        } else {
            None
        };
        assert_eq!(json!(split), case["ustar_split"]);
    }
}
