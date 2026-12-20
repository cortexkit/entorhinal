use super::*;
use crate::catalog_agent::tests::install_target::replace_pins;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::CatalogPin;
use entorhinal_core::catalog_pin_source::{CatalogDigests, PinSource};
use std::{
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/plugin-check-google-slack-v1"
);
const CONNECT_REF: &str = "0123456789abcdef0123456789abcdef";
const PLUGINS: [&str; 9] = [
    "google-calendar",
    "google-chat",
    "google-docs",
    "google-drive",
    "google-gmail",
    "google-sheets",
    "google-slides",
    "google-tasks",
    "slack",
];

fn serve_release(registry: &FakeRegistry, package_dir: &Path) -> Value {
    let manifest = fs::read_to_string(package_dir.join("ck.json")).unwrap();
    let parsed = entorhinal_catalog::record::parse_manifest(manifest.as_bytes()).unwrap();
    let files: BTreeMap<_, _> = parsed
        .files
        .iter()
        .map(|file| {
            (
                file.path.as_str(),
                fs::read(package_dir.join(&file.path)).unwrap(),
            )
        })
        .collect();
    let mut members = vec![archive::Member::regular("ck.json", manifest.as_bytes())];
    members.extend(
        files
            .iter()
            .map(|(path, bytes)| archive::Member::regular(path, bytes)),
    );
    let bytes = archive::write(&members).unwrap();
    serve_signed_archive(
        registry,
        &parsed.name,
        &parsed.version,
        manifest,
        bytes,
        Value::Null,
        &vectors("statements")["keys"]["cortexkit_publish"][0],
    )
}

async fn capture(f: &Fixture, modules: &Modules, mut params: Value) -> Value {
    // Seed a scratch review so the captured refresh uses the fixture's connection reference.
    let before = modules.checks("plexus").len();
    let seed = result(app(f, PREPARE, params.clone()).await);
    let store = f.store();
    let mut previous = store
        .catalog_review_v2(seed["review_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    previous.id = format!("review-plexus-request-{before}");
    previous.internal["connect_ref"] = json!(CONNECT_REF);
    store
        .catalog_review_v2_save(&previous, None, None, clock)
        .unwrap();
    params["replaces"] = json!(previous.id);
    let review = result(app(f, PREPARE, params).await);
    let mut checks = modules.checks("plexus");
    assert_eq!(checks.len(), before + 2, "{review}");
    let checked = checks.pop().unwrap();
    assert_eq!(checked["review"], "compact/v2");
    assert_eq!(checked["connect_ref"], CONNECT_REF);
    json!({"method":"catalog_consumer.check","params":checked})
}

fn pin(pkg: &Value) -> CatalogPin {
    let field = |key| pkg[key].as_str().unwrap().to_owned();
    CatalogPin {
        name: field("name"),
        version: field("version"),
        kind: Kind::Plugin,
        role: None,
        source: PinSource::Catalog(CatalogDigests {
            manifest_sha256: field("manifest_sha256"),
            archive_sha256: field("archive_sha256"),
            publisher_fingerprint: field("publisher_fingerprint"),
        }),
        root: true,
        range: Some(field("range")),
    }
}

#[tokio::test]
#[ignore = "writes requests for Service Connections to re-record"]
async fn capture_google_slack_plexus_requests() {
    let fixture = std::env::var_os("ENTO_GOOGLE_SLACK_FIXTURE")
        .map_or_else(|| PathBuf::from(FIXTURE), PathBuf::from);
    let packages = fixture.join("packages");
    let output = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/plexus-requests");
    fs::create_dir_all(&output).unwrap();
    let mut samples = BTreeMap::new();
    for slug in PLUGINS {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        configure_first_party(&mut f);
        modules
            .plugin_check_replaces
            .store(true, std::sync::atomic::Ordering::Relaxed);
        modules.answer("plexus", |_| {
            unreachable!("capture does not replay a response")
        });
        *modules.refusal.lock().unwrap() = Some(TransportError::Unavailable);

        let name = format!("@cortexkit/plugin-{slug}");
        let before = serve_release(&f.registry, &packages.join(format!("{slug}-1.0.0")));
        list_section_versions(&f.registry, &name, std::slice::from_ref(&before));
        let first = capture(&f, &modules, section_change("add", &name, "1.0.0")).await;
        let first_pin = &first["params"]["packages"][0];
        assert_eq!(first_pin["name"], name);
        assert!(first_pin.get("replaces").is_none());

        if matches!(slug, "google-gmail" | "slack") {
            replace_pins(
                &f.store(),
                vec![pin(first_pin)],
                "seed-google-slack-previous-pin",
            );
            let after = serve_release(&f.registry, &packages.join(format!("{slug}-1.0.1")));
            list_section_versions(&f.registry, &name, &[before, after]);
            let update = capture(&f, &modules, section_change("update", &name, "1.0.1")).await;
            let update_pin = &update["params"]["packages"][0];
            assert_eq!(update_pin["version"], "1.0.1");
            assert_eq!(&update_pin["replaces"], first_pin);
            samples.insert(format!("{slug}-scope-update"), update);
        }
        samples.insert(format!("{slug}-first-install"), first);
    }
    write_requests(&output, &samples);
}

fn write_requests(output: &Path, samples: &BTreeMap<String, Value>) {
    let mut readme = String::from(
        "# Google Workspace and Slack check requests\n\n\
         Agents and Projects base: `7ffc8f3229774c55730bd0514fc2c68bdd6e50a1`.\n\n\
         These are the request bodies captured at the `plexus` transport from the real\n\
         `catalog.review_prepare` handler. No Service Connections reply was replayed.\n\n\
         To regenerate from the worktree root, make the `plugin-check-google-slack-v1`\n\
         fixture folder available under `crates/entorhinal-module/tests/fixtures/`,\n\
         or set `ENTO_GOOGLE_SLACK_FIXTURE` to its path. Run:\n\n\
         ```sh\n\
         cargo test --workspace --all-targets --locked -- capture_google_slack_plexus_requests --ignored\n\
         ```\n\n\
         The test uses a scratch store, the fixture clock and the CortexKit test\n\
         publisher. It rebuilds each ustar archive from the raw package members\n\
         (`ck.json` first, then the remaining paths in order); the registry serves\n\
         the original manifest and the signed record for that archive. The captured\n\
         prepare refresh reuses `0123456789abcdef0123456789abcdef` as its connection\n\
         reference. Each update starts with the first-install pin in the scratch lock.\n\n\
         | Request file | Plan ID |\n\
         | --- | --- |\n",
    );
    for (case, request) in samples {
        let file = format!("{case}.request.json");
        fs::write(
            output.join(&file),
            serde_json::to_string_pretty(request).unwrap() + "\n",
        )
        .unwrap();
        let id = request["params"]["plan_id"].as_str().unwrap();
        writeln!(readme, "| `{file}` | `{id}` |").unwrap();
    }
    readme.push_str(
        "\n| Package | Version | Manifest SHA-256 | Archive SHA-256 | Publisher fingerprint |\n\
         | --- | --- | --- | --- | --- |\n",
    );
    for request in samples.values() {
        let pkg = &request["params"]["packages"][0];
        let field = |key| pkg[key].as_str().unwrap();
        writeln!(
            readme,
            "| `{}` | `{}` | `{}` | `{}` | `{}` |",
            field("name"),
            field("version"),
            field("manifest_sha256"),
            field("archive_sha256"),
            field("publisher_fingerprint"),
        )
        .unwrap();
    }
    fs::write(output.join("README.md"), readme).unwrap();
}
