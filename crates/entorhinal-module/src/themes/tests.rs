use super::*;
use crate::{
    catalog_network::{Limits, RegistryClient},
    catalog_trust::{
        tests::{signed, vectors},
        CatalogTrust,
    },
    fake_registry::{FakeRegistry, Reply},
    themes as operations,
};
use entorhinal_catalog::{archive, sha256_hex};

const NAME: &str = "@example/theme-lantern";
const LOOKS: &str = "/v1/themes/example/theme-lantern";
const PACKAGE: &str = "/v1/packages/example/theme-lantern";
const PNG: &[u8] =
    include_bytes!("../../../../test-vectors/catalog-theme-v1/good/minimum/preview-light.png");
const RECORDINGS: &str = include_str!("../../tests/fixtures/catalog-themes-v1-pretag/routes.json");

fn recording(name: &str) -> Value {
    let recordings: Value = serde_json::from_str(RECORDINGS).unwrap();
    recordings["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .unwrap()
        .clone()
}

struct ThemeFixture {
    fixture: Fixture,
    fake: FakeRegistry,
    records: Vec<String>,
}

impl ThemeFixture {
    async fn new() -> Self {
        let mut fixture = Fixture::new("themes").await;
        let fake = FakeRegistry::start().await;
        fake.serve_vectors();
        let store = fixture
            .handler
            .with_store(|store| Ok(store.clone()))
            .unwrap();
        if let Some(builtin) = store.catalog_registry_for_scope("@cortexkit").unwrap() {
            store.catalog_registry_remove(&builtin).unwrap();
        }
        {
            // Deliberately do not map the actual publisher scope on this machine.
            store
                .catalog_registry_add_test(
                    "https://theme-registry.example.invalid",
                    &["@cortexkit".into()],
                    false,
                    "test-registry-1",
                    vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
                        .as_str()
                        .unwrap(),
                    1,
                )
                .unwrap();
        }
        let url = fake.url.clone();
        fixture.handler.catalog_agent.sources = Arc::new(move |store, scope| {
            CatalogTrust::with_client(
                store,
                scope,
                RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE),
            )
        });
        Self {
            fixture,
            fake,
            records: Vec::new(),
        }
    }

    fn body(&self, route: &str, body: Value) {
        self.fake.serve(route, Reply::bytes(body.to_string()));
    }

    fn looks(&self, listed: &str) {
        let mut reply = recording("looks")["reply"]["body"].clone();
        if listed != "1.0.0" {
            reply["versions"]
                .as_array_mut()
                .unwrap()
                .push(json!({"version":listed,"look":"listed","reason":null}));
        }
        self.body(LOOKS, reply);
    }

    fn package(&self, version: &str, contents: &[u8]) -> (Value, String, Vec<u8>) {
        self.package_members(version, contents, None, &[])
    }

    fn package_members(
        &self,
        version: &str,
        contents: &[u8],
        forked_from: Option<&Value>,
        extra: &[(&str, &[u8])],
    ) -> (Value, String, Vec<u8>) {
        let mut files = vec![("preview-light.png", PNG), ("theme.json", contents)];
        files.extend_from_slice(extra);
        let mut manifest = json!({
            "schema":"ck-package/v1", "name":NAME, "version":version, "kind":"theme",
            "title":"Lantern", "summary":"A warm light", "license":"CC-BY-4.0",
            "source":"https://example.invalid/lantern",
            "files": files.iter().map(|(path, bytes)| json!({"path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len()})).collect::<Vec<_>>(),
        });
        if let Some(forked_from) = forked_from {
            manifest["forked_from"] = forked_from.clone();
        }
        let manifest = manifest.to_string();
        let mut members = vec![archive::Member::regular("ck.json", manifest.as_bytes())];
        members.extend(
            files
                .iter()
                .map(|(path, bytes)| archive::Member::regular(path, bytes)),
        );
        let bytes = archive::write(&members).unwrap();
        let digest = sha256_hex(&bytes);
        let records = vectors("record");
        let key = &records["keys"]["trusted"];
        let record = json!({"schema":"ck-record/v1", "name":NAME, "version":version,
            "public_key":key["public_key_hex"], "manifest_sha256":sha256_hex(manifest.as_bytes()),
            "archive_sha256":digest, "archive_bytes":bytes.len(), "log_head":null});
        let status = json!({"schema":"ck-status/v1", "registry_key_id":"test-registry-1",
            "name":NAME,"version":version,"archive_sha256":digest,"publisher_key":key["fingerprint"],
            "sequence":1,"state":"available","reason":null,"compromise_from":null,
            "published_at":"2026-10-15T00:00:00Z","changed_at":"2026-10-15T00:00:00Z"});
        let signed_record = signed(record.clone(), key);
        let status = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
        self.fake.serve(
            &format!("{PACKAGE}/{version}/ck.json"),
            Reply::bytes(manifest),
        );
        self.fake.serve(
            &format!("/v1/archives/{digest}"),
            Reply::bytes(bytes.clone()),
        );
        (
            json!({"version":version,"record":record,"signature":signed_record["signature"],"status":status}),
            digest,
            bytes,
        )
    }

    fn listing(&self, versions: Vec<Value>) {
        self.body(PACKAGE, json!({"name":NAME,"versions":versions}));
    }

    fn status(&self, mut entry: Value, state: &str, sequence: u32) -> Value {
        let mut status = entry["status"]["record"].clone();
        status["state"] = state.into();
        status["sequence"] = sequence.into();
        status["changed_at"] = format!("2026-10-15T00:00:{sequence:02}Z").into();
        status["reason"] = if state == "available" {
            Value::Null
        } else {
            "The version is no longer offered.".into()
        };
        if state == "revoked" {
            status["compromise_from"] = "2026-10-15T00:00:00Z".into();
        }
        entry["status"] = if state == "tombstoned" {
            status["registry_key_id"] = "root-1".into();
            signed(status, &vectors("status")["registry_keys"]["root-1"])
        } else {
            signed(status, &vectors("statements")["keys"]["registry_status"][0])
        };
        entry
    }

    async fn poll(&self) -> Result<(), std::borrow::Cow<'static, str>> {
        let handler = &self.fixture.handler;
        operations::poll(
            Arc::downgrade(&handler.store),
            handler.catalog_agent.sources.clone(),
            handler.catalog_sql.clone(),
            handler.commits.clone(),
            handler.clock,
        )
        .await
    }

    async fn record(&mut self, case: &str, op: &str, params: Value) -> Value {
        let reply = match self.fixture.outcome(DIRECT, op, params.clone()).await {
            HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
            outcome => refusal(outcome).to_string(),
        };
        self.records.push(format!("  {{\"case\":{},\"op\":{},\"request\":{},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}", json!(case), json!(op), params));
        serde_json::from_str(&reply).unwrap()
    }

    fn finish(&mut self, filename: &str) {
        published_file("themes-v1", filename, std::mem::take(&mut self.records));
    }

    fn marker(&self) -> String {
        let store = self
            .fixture
            .handler
            .with_store(|store| Ok(store.clone()))
            .unwrap();
        operations::marker(&store).unwrap()
    }
}

#[tokio::test]
async fn theme_rows_include_valid_optional_fork_and_pattern_without_dropping_other_rows() {
    let mut f = ThemeFixture::new().await;
    let fork = json!({"name":"@example/theme-original","version":"1.0.0"});
    let available = json!({
        "name":NAME,"version":"1.0.0","title":"Lantern","summary":"A warm light",
        "publisher":{"scope":"example","first_party":false},"modes":["light"],
        "previews":{"light":{"sha256":sha256_hex(PNG),"bytes":PNG.len()}},
        "forked_from":fork,"pattern":"wasm"
    });
    let mut unknown = available.clone();
    unknown["name"] = "@example/theme-unknown-pattern".into();
    unknown["pattern"] = "future".into();
    unknown["forked_from"]["version"] = "latest".into();
    let mut malformed = available.clone();
    malformed["name"] = "@example/theme-unknown-fork".into();
    malformed["pattern"] = false.into();
    malformed["forked_from"] = "@example/theme-original".into();
    f.body(
        "/v1/themes",
        json!({"schema":"ck-catalog-themes/v1","themes":[available,unknown,malformed]}),
    );
    let reply = f
        .record(
            "optional listing information from the registry",
            "theme.available",
            json!({}),
        )
        .await;
    assert!(reply["result"].get("skipped").is_none());
    let themes = reply["result"]["themes"].as_array().unwrap();
    assert_eq!(themes.len(), 3);
    assert_eq!(themes[0]["forked_from"], fork);
    assert_eq!(themes[0]["pattern"], "wasm");
    for theme in &themes[1..] {
        assert!(theme.get("forked_from").is_none());
        assert!(theme.get("pattern").is_none());
    }

    let (release, _, _) = f.package_members(
        "1.0.0",
        OLD,
        Some(&fork),
        &[("pattern.js", b"// A sample pattern.\n")],
    );
    f.listing(vec![release]);
    let recorded_look = recording("looks-pattern");
    assert_eq!(
        recorded_look["reply"]["body"]["versions"][0]["pattern"],
        "wasm"
    );
    f.body(LOOKS, recorded_look["reply"]["body"].clone());
    let installed = f
        .fixture
        .success(DIRECT, "theme.install", json!({"name":NAME}))
        .await;
    assert_eq!(installed["forked_from"], fork);
    assert_eq!(installed["pattern"], "js");
    let local = f
        .record(
            "installed fork and pattern from the signed package",
            "theme.installed",
            json!({}),
        )
        .await;
    assert_eq!(local["result"]["themes"], json!([installed]));
    f.finish("optional-metadata.json");
}

const OLD: &[u8] = br#"{"schema":"alfonso.theme/v1","label":"old"}"#;
const NEW: &[u8] = br#"{"schema":"alfonso.theme/v1","label":"new"}"#;

#[tokio::test]
async fn theme_browse_and_select_listed_instead_of_newest_release() {
    let mut f = ThemeFixture::new().await;
    let mut page = recording("first-page");
    page["reply"]["body"]["themes"][0]["publisher"]["future"] = true.into();
    page["reply"]["body"]["themes"][0]["extra"] = "ignored".into();
    page["reply"]["body"]["themes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": 42}));
    f.body(
        page["request"]["path"].as_str().unwrap(),
        page["reply"]["body"].clone(),
    );
    let result = f
        .record(
            "one page, with one unreadable row",
            "theme.available",
            json!({"query":"recorded","limit":1}),
        )
        .await;
    assert_eq!(
        result["result"]["themes"][0]["name"],
        "@themes-recorded/theme-twilight"
    );
    assert!(result["result"]["themes"][0].get("listed_at").is_none());
    assert_eq!(result["result"]["skipped"], 1);
    assert_eq!(result["result"]["themes"][0]["pattern"], "wasm");
    assert_eq!(result["result"]["cursor"], page["reply"]["body"]["cursor"]);
    let next = recording("next-page");
    f.body(
        next["request"]["path"].as_str().unwrap(),
        next["reply"]["body"].clone(),
    );
    let next_result = f
        .record(
            "opaque next page",
            "theme.available",
            json!({"query":"recorded","limit":1,"cursor":result["result"]["cursor"]}),
        )
        .await;
    assert_eq!(
        next_result["result"]["themes"][0]["name"],
        "@themes-recorded/theme-lantern"
    );
    assert_eq!(
        next_result["result"]["themes"][0]["forked_from"],
        json!({"name":"@imaginary-press/theme-lantern","version":"2.1.0"})
    );

    let (old, _, _) = f.package("1.0.0", OLD);
    let (waiting, _, _) = f.package("1.2.0", NEW);
    f.listing(vec![waiting, old]);
    f.looks("1.0.0");
    let initial = f
        .record(
            "install the listed version",
            "theme.install",
            json!({"name":NAME}),
        )
        .await;
    assert_eq!(initial["result"]["version"], "1.0.0");
    assert_eq!(initial["result"]["listed"], true);
    let exact = f
        .record(
            "install an unlisted exact version",
            "theme.install",
            json!({"name":NAME,"version":"1.2.0"}),
        )
        .await;
    assert_eq!(exact["result"]["version"], "1.2.0");
    assert_eq!(exact["result"]["listed"], false);

    let before = f.fake.calls.lock().unwrap().len();
    let same = f
        .record(
            "repeat an installed exact version",
            "theme.install",
            json!({"name":NAME,"version":"1.2.0"}),
        )
        .await;
    assert_eq!(same, exact);
    assert_eq!(f.fake.calls.lock().unwrap().len(), before);
    f.fake.serve(
        "/v1/themes/example/theme-missing",
        Reply {
            status: 404,
            ..Reply::bytes([])
        },
    );
    let missing = f
        .record(
            "no listed version",
            "theme.install",
            json!({"name":"@example/theme-missing"}),
        )
        .await;
    assert_eq!(missing["code"], "theme_not_listed");
    let list_page = json!({"schema":"ck-catalog-themes/v1","themes":[{
        "name":NAME,"version":"1.0.0","title":"Lantern","summary":"A warm light",
        "publisher":{"scope":"example","first_party":false},"modes":["light"],
        "previews":{"light":{"sha256":sha256_hex(PNG),"bytes":PNG.len()}}
    }]});
    f.body("/v1/themes", list_page);
    let available = f
        .record(
            "the available row names the local version",
            "theme.available",
            json!({}),
        )
        .await;
    assert_eq!(
        available["result"]["themes"][0]["installed"]["version"],
        "1.2.0"
    );
    let forbidden = refusal(
        f.fixture
            .outcome(READER, "theme.installed", json!({}))
            .await,
    );
    assert_eq!(forbidden["code"], "caller_forbidden");
    let (fresh, _, _) = f.package("1.3.0", NEW);
    f.listing(vec![fresh]);
    f.fake.serve(
        LOOKS,
        Reply {
            status: 503,
            ..Reply::bytes([])
        },
    );
    let unknown = f
        .record(
            "an exact install can proceed without a look",
            "theme.install",
            json!({"name":NAME,"version":"1.3.0"}),
        )
        .await;
    assert_eq!(unknown["result"]["version"], "1.3.0");
    assert!(unknown["result"].get("listed").unwrap().is_null());
    f.finish("finding.json");
}

#[tokio::test]
async fn theme_failed_download_keeps_previous_theme_and_checks_preview() {
    let mut f = ThemeFixture::new().await;
    let (old, _, _) = f.package("1.0.0", OLD);
    let (new, digest, bytes) = f.package("1.2.0", NEW);
    f.listing(vec![old, new]);
    f.looks("1.0.0");
    let initial = f
        .record("old version", "theme.install", json!({"name":NAME}))
        .await;
    assert_eq!(initial["result"]["version"], "1.0.0");

    let mut altered = bytes.clone();
    altered[100] ^= 1;
    f.fake
        .serve(&format!("/v1/archives/{digest}"), Reply::bytes(altered));
    let refusal = f
        .record(
            "archive has a changed byte",
            "theme.install",
            json!({"name":NAME,"version":"1.2.0"}),
        )
        .await;
    assert_eq!(refusal["code"], "theme_package_broken");
    let archive_path = format!("/v1/archives/{digest}");
    f.fake.serve(
        &archive_path,
        Reply {
            headers: vec![("Content-Length".into(), bytes.len().to_string())],
            ..Reply::bytes(&bytes[..100])
        },
    );
    let refusal = f
        .record(
            "archive stops in the middle",
            "theme.install",
            json!({"name":NAME,"version":"1.2.0"}),
        )
        .await;
    assert_eq!(refusal["code"], "theme_service_unreachable");
    let (malformed, _, _) = f.package("2.0.0", b"{}");
    f.listing(vec![malformed]);
    let refusal = f
        .record(
            "a valid signature cannot make an invalid theme usable",
            "theme.install",
            json!({"name":NAME,"version":"2.0.0"}),
        )
        .await;
    assert_eq!(refusal["code"], "theme_package_broken");
    assert_eq!(
        refusal["detail"]["problems"][0]["rule"],
        "theme_json_schema"
    );
    let retained = f
        .record("old version remains whole", "theme.installed", json!({}))
        .await;
    assert_eq!(retained["result"]["themes"], json!([initial["result"]]));

    let png_sha = sha256_hex(PNG);
    let png_path = format!("/v1/themes/previews/{png_sha}");
    f.fake.serve(&png_path, Reply::bytes(PNG));
    let preview = f
        .record(
            "preview by any valid hash",
            "theme.preview",
            json!({"sha256":png_sha.to_uppercase()}),
        )
        .await;
    assert_eq!(preview["result"]["sha256"], png_sha);
    assert_eq!(preview["result"]["bytes"], PNG.len());

    let mut wrong = PNG.to_vec();
    *wrong.last_mut().unwrap() ^= 1;
    f.fake.serve(&png_path, Reply::bytes(wrong));
    let bad_hash = f
        .record(
            "preview digest mismatch",
            "theme.preview",
            json!({"sha256":png_sha}),
        )
        .await;
    assert_eq!(bad_hash["code"], "theme_package_broken");
    let png_invalid = b"not a PNG";
    let bad_png = sha256_hex(png_invalid);
    f.fake.serve(
        &format!("/v1/themes/previews/{bad_png}"),
        Reply::bytes(png_invalid),
    );
    let bad_header = f
        .record(
            "preview digest matches but the header is wrong",
            "theme.preview",
            json!({"sha256":bad_png}),
        )
        .await;
    assert_eq!(bad_header["code"], "theme_package_broken");
    f.fake.serve(
        &png_path,
        Reply {
            status: 404,
            ..Reply::bytes([])
        },
    );
    let gone = f
        .record(
            "preview no longer listed",
            "theme.preview",
            json!({"sha256":png_sha}),
        )
        .await;
    assert_eq!(gone["code"], "not_found");
    let invalid = f
        .record(
            "invalid preview hash",
            "theme.preview",
            json!({"sha256":"f"}),
        )
        .await;
    assert_eq!(invalid["code"], "invalid_params");
    f.finish("download.json");
}

#[tokio::test]
async fn theme_poll_withdraws_keeps_working_then_removes_both_terminal_states() {
    let mut f = ThemeFixture::new().await;
    for (terminal, version) in [("revoked", "1.0.0"), ("tombstoned", "1.2.0")] {
        let (entry, _, _) = f.package(version, OLD);
        let withdrawn = f.status(entry.clone(), "withdrawn", 2);
        f.listing(vec![withdrawn.clone()]);
        let blocked = f
            .record(
                "withdrawn cannot be freshly installed",
                "theme.install",
                json!({"name":NAME,"version":version}),
            )
            .await;
        assert_eq!(blocked["code"], "version_withdrawn");
        let absent = f
            .record("nothing installed yet", "theme.installed", json!({}))
            .await;
        assert_eq!(absent["result"]["themes"], json!([]));
        f.listing(vec![f.status(entry.clone(), "available", 3)]);
        f.looks("1.0.0");
        assert_eq!(
            f.fixture
                .success(
                    DIRECT,
                    "theme.install",
                    json!({"name":NAME,"version":version})
                )
                .await["state"],
            "ok"
        );
        f.listing(vec![f.status(entry.clone(), "withdrawn", 4)]);
        let marker = f.marker();
        f.poll().await.unwrap();
        assert_ne!(f.marker(), marker);
        let inventory = f
            .record("withdrawn while installed", "theme.installed", json!({}))
            .await;
        assert_eq!(inventory["result"]["themes"][0]["state"], "withdrawn");
        let read = f
            .record(
                "withdrawn theme still reads",
                "theme.read",
                json!({"name":NAME,"path":"theme.json"}),
            )
            .await;
        assert_eq!(read["result"]["sha256"], sha256_hex(OLD));

        for path in [LOOKS, PACKAGE] {
            f.fake.serve(
                path,
                Reply {
                    status: 503,
                    ..Reply::bytes([])
                },
            );
        }
        let before = f.marker();
        assert!(f.poll().await.is_err());
        assert_eq!(f.marker(), before);
        let offline = f
            .record(
                "the catalog is unreachable",
                "theme.install",
                json!({"name":NAME}),
            )
            .await;
        assert_eq!(offline["code"], "theme_service_unreachable");
        f.looks("1.0.0");
        f.listing(vec![f.status(entry.clone(), terminal, 5)]);
        f.poll().await.unwrap();
        assert_ne!(f.marker(), before);
        let inventory = f
            .record(
                &format!("{terminal} theme is removed"),
                "theme.installed",
                json!({}),
            )
            .await;
        assert_eq!(inventory["result"]["themes"][0]["state"], "removed");
        let read = f
            .record(
                "removed theme refuses to read",
                "theme.read",
                json!({"name":NAME,"path":"theme.json"}),
            )
            .await;
        assert_eq!(read["code"], "package_removed");
        assert!(!f
            .fixture
            .dir
            .join("catalog/theme-blobs")
            .join(sha256_hex(OLD))
            .exists());
        let blocked = f
            .record(
                "removed theme refuses to install again",
                "theme.install",
                json!({"name":NAME,"version":version}),
            )
            .await;
        assert_eq!(blocked["code"], "package_removed");
        let removed = f
            .record(
                "forget the removed theme",
                "theme.remove",
                json!({"name":NAME}),
            )
            .await;
        assert_eq!(removed["result"]["removed"], true);
        f.listing(vec![entry.clone()]);
        let replayed = f
            .record(
                "an older signed available status cannot undo a removal",
                "theme.install",
                json!({"name":NAME,"version":version}),
            )
            .await;
        assert_eq!(replayed["code"], "package_removed");
        f.listing(vec![f.status(entry.clone(), "available", 5)]);
        let conflict = f
            .record(
                "different signed bytes at the same sequence are broken",
                "theme.install",
                json!({"name":NAME,"version":version}),
            )
            .await;
        assert_eq!(conflict["code"], "theme_package_broken");
        f.listing(vec![f.status(entry, terminal, 5)]);
        let blocked = f
            .record(
                "signed removal also blocks a fresh install",
                "theme.install",
                json!({"name":NAME,"version":version}),
            )
            .await;
        assert_eq!(blocked["code"], "package_removed");
    }
    f.finish("status.json");
}

#[tokio::test]
async fn theme_update_keeps_old_reads_and_coalesces_two_installs() {
    let mut f = ThemeFixture::new().await;
    let (old, _, _) = f.package("1.0.0", OLD);
    let (new, digest, bytes) = f.package("2.0.0", NEW);
    f.listing(vec![old, new]);
    f.looks("1.0.0");
    let installed = f
        .record(
            "before an update is offered",
            "theme.install",
            json!({"name":NAME}),
        )
        .await;
    assert_eq!(installed["result"]["version"], "1.0.0");
    let before = f
        .record(
            "read before replacing the theme",
            "theme.read",
            json!({"name":NAME,"path":"theme.json"}),
        )
        .await;
    assert_eq!(before["result"]["sha256"], sha256_hex(OLD));
    let marker = f.marker();
    f.looks("2.0.0");
    f.poll().await.unwrap();
    assert_ne!(f.marker(), marker);
    let offered = f
        .record(
            "after the hourly look offers an update",
            "theme.installed",
            json!({}),
        )
        .await;
    assert_eq!(
        offered["result"]["themes"][0]["update"],
        json!({"version":"2.0.0"})
    );

    // Keep the new archive response open while readers use the old row and a
    // second caller asks for the same install.
    let archive_path = format!("/v1/archives/{digest}");
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    f.fake.serve(
        &archive_path,
        Reply {
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            ..Reply::bytes(bytes)
        },
    );
    let params = json!({"name":NAME,"version":"2.0.0"});
    let install = f.fixture.success(DIRECT, "theme.install", params.clone());
    let second = async {
        entered.notified().await;
        let reader = async {
            let reply = f
                .fixture
                .success(
                    DIRECT,
                    "theme.read",
                    json!({"name":NAME,"path":"theme.json","offset":10,"sha256":sha256_hex(OLD)}),
                )
                .await;
            assert_eq!(reply["sha256"], sha256_hex(OLD));
            assert_eq!(
                reply["data"],
                base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &OLD[10..])
            );
            release.notify_one();
        };
        let retry = f.fixture.success(DIRECT, "theme.install", params);
        tokio::join!(retry, reader).0
    };
    let (updated, same) = tokio::join!(install, second);
    assert_eq!(updated, same);
    assert_eq!(updated["version"], "2.0.0");
    assert_eq!(
        f.fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|path| **path == archive_path)
            .count(),
        1
    );

    // A caller asking for the next chunk must not stitch two different files together.
    let changed = f
        .record(
            "a read of the previous hash after replacement",
            "theme.read",
            json!({"name":NAME,"path":"theme.json","offset":10,"sha256":sha256_hex(OLD)}),
        )
        .await;
    assert_eq!(changed["code"], "theme_changed");
    let after = f
        .record(
            "read the new file with its own hash",
            "theme.read",
            json!({"name":NAME,"path":"theme.json","offset":10,"sha256":sha256_hex(NEW)}),
        )
        .await;
    assert_eq!(after["result"]["sha256"], sha256_hex(NEW));
    assert_eq!(after["result"]["bytes"], NEW.len() - 10);
    assert_eq!(after["result"]["total"], NEW.len());
    let before_fallback = f
        .record("after installing the update", "theme.installed", json!({}))
        .await;
    assert!(before_fallback["result"]["themes"][0]
        .get("update")
        .is_none());
    f.looks("1.0.0");
    f.poll().await.unwrap();
    let fallback = f
        .record(
            "a lower listing never offers a downgrade",
            "theme.installed",
            json!({}),
        )
        .await;
    assert_eq!(fallback["result"]["themes"][0]["version"], "2.0.0");
    assert_eq!(fallback["result"]["themes"][0]["listed"], false);
    assert!(fallback["result"]["themes"][0].get("update").is_none());
    f.finish("update.json");
}

#[tokio::test]
async fn theme_sweep_keeps_installed_members_and_frees_them_after_remove() {
    let mut f = ThemeFixture::new().await;
    let (old, _, _) = f.package("1.0.0", OLD);
    f.listing(vec![old]);
    f.looks("1.0.0");
    let installed = f
        .fixture
        .success(DIRECT, "theme.install", json!({"name":NAME}))
        .await;
    let mut paths = Vec::new();
    for file in installed["files"].as_array().unwrap() {
        paths.push(
            f.fixture
                .dir
                .join("catalog/theme-blobs")
                .join(file["sha256"].as_str().unwrap()),
        );
    }
    assert_eq!(paths.len(), 3);
    let store = f
        .fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    let shared = crate::catalog_blob::BlobStore::new(store.store_folder()).unwrap();
    let orphan = crate::catalog_blob::BlobStore::for_themes(store.store_folder())
        .unwrap()
        .publish(b"old failed install")
        .unwrap();
    let ordinary_digest = shared.publish(OLD).unwrap();
    operations::sweep_at_start(store, &f.fixture.handler.catalog_sql).await;
    assert!(!f
        .fixture
        .dir
        .join("catalog/theme-blobs")
        .join(orphan)
        .exists());
    assert!(paths.iter().all(|p| p.exists()));
    let before = f.marker();
    let removed = f
        .record(
            "remove a theme and free its files",
            "theme.remove",
            json!({"name":NAME}),
        )
        .await;
    assert_eq!(removed["result"]["removed"], true);
    assert_ne!(f.marker(), before);
    assert!(paths.iter().all(|p| !p.exists()));
    assert_eq!(shared.read_verified(&ordinary_digest).unwrap(), OLD);
    let again = f
        .record(
            "removing an absent theme is harmless",
            "theme.remove",
            json!({"name":NAME}),
        )
        .await;
    assert_eq!(again["result"]["removed"], false);
    let read = f
        .record(
            "read after removal",
            "theme.read",
            json!({"name":NAME,"path":"theme.json"}),
        )
        .await;
    assert_eq!(read["code"], "not_found");
    f.finish("cleanup.json");
}

#[test]
fn theme_disk_full_refusal_is_a_person_facing_cause() {
    let mut error = crate::HandlerError::from(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
        None,
    ));
    operations::attach_cause(&mut error);
    let reply = refusal(error.into_outcome());
    assert_eq!(reply["code"], "theme_disk_full");
    assert_eq!(reply["detail"]["causes"][0]["code"], "theme_disk_full");
    published_file(
        "themes-v1",
        "disk-full.json",
        vec![json!({
            "case":"simulated full disk while saving the inventory", "op":"theme.install",
            "request":{"name":NAME}, "principal":{"kind":"direct"}, "reply":reply
        })
        .to_string()],
    );
}
