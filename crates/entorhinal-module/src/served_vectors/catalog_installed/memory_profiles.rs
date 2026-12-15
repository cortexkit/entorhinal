use super::*;
use crate::catalog_agent::tests::install_target::replace_pins;
use crate::catalog_blob::BlobStore;
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};

const AGENT: &str = "@example/agent-memory";
const MISSING: &str = "@example/not-held";
const SOFTWARE: &str = "@example/software";
const DESIGN: &str = "@example/design";
const RESEARCH: &str = "@example/research";
const SUMMARY: &str = "Fixture memory profile";

fn manifest(name: &str, version: &str, body: Value) -> String {
    json!({
        "schema":"ck-package/v1", "name":name, "version":version, "kind":"memory-profile",
        "summary":SUMMARY, "license":"MIT", "source":"https://example.test/",
        "requires":{"capabilities":[],"packages":{}}, "files":[], "body":body,
    })
    .to_string()
}

fn profile_pin(name: &str, version: &str, role: &str, digest: &str) -> CatalogPin {
    let mut fields = json!(pin(
        name,
        Kind::MemoryProfile,
        Some(role),
        role == "project"
    ));
    fields["version"] = json!(version);
    fields["manifest_sha256"] = json!(digest);
    serde_json::from_value(fields).unwrap()
}

pub(super) async fn record_memory_profiles() {
    let fixture = Fixture::new("catalog-installed-memory-profiles").await;
    let store = fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    let blobs = BlobStore::new(store.store_folder()).unwrap();
    let pack = blobs
        .publish(
            manifest(
                PACK,
                "1.0.0",
                json!({"role":"project","serves":[SOFTWARE],"default_for":[SOFTWARE]}),
            )
            .as_bytes(),
        )
        .unwrap();
    let base = blobs
        .publish(manifest(LIBRARY, "1.0.0", json!({"role":"base"})).as_bytes())
        .unwrap();
    let agent = blobs
        .publish(manifest(AGENT, "1.0.0", json!({"role":"agent","serves":[]})).as_bytes())
        .unwrap();
    let missing = entorhinal_catalog::sha256_hex(
        manifest(
            MISSING,
            "1.0.0",
            json!({"role":"project","serves":[DESIGN]}),
        )
        .as_bytes(),
    );
    // Holding another version does not make the installed version known.
    let later = blobs
        .publish(
            manifest(
                MISSING,
                "2.0.0",
                json!({"role":"project","serves":[SOFTWARE, DESIGN, RESEARCH],"default_for":[SOFTWARE, DESIGN]}),
            )
            .as_bytes(),
        )
        .unwrap();
    let mut pins = vec![
        profile_pin(PACK, "1.0.0", "project", &pack),
        profile_pin(LIBRARY, "1.0.0", "base", &base),
        profile_pin(AGENT, "1.0.0", "agent", &agent),
        profile_pin(MISSING, "1.0.0", "project", &missing),
    ];
    replace_pins(&store, pins.clone(), "memory-profile-selection");

    let handle = RouteHandle::detached(905, 1);
    fixture
        .handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:012345", "peer"),
            )
            .with_principal(reserved("callosum"))
            .with_scope(crate::tests::phone_stamp(None)),
        )
        .await;
    let phone = crate::route_key(&handle);
    let mut records = Vec::new();
    for (audience, route, principal) in [
        ("app", DIRECT, json!({"kind":"direct"})),
        (
            "phone",
            phone,
            json!({"kind":"reserved","moduleId":"callosum"}),
        ),
    ] {
        let outcome = fixture.outcome(route, METHOD, json!({})).await;
        let HandlerOutcome::Response(bytes) = outcome else {
            panic!("{audience} inventory failed: {}", refusal(outcome));
        };
        let reply = std::str::from_utf8(&bytes).unwrap();
        let decoded: Value = serde_json::from_str(reply).unwrap();
        let rows = decoded["result"]["packages"].as_array().unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0]["name"], AGENT);
        assert_eq!(
            rows[0]["memory_profile"],
            json!({"role":"agent","serves":[],"default_for":[],"summary":SUMMARY})
        );
        assert_eq!(rows[1]["name"], LIBRARY);
        assert_eq!(
            rows[1]["memory_profile"],
            json!({"role":"base","serves":[],"default_for":[],"summary":SUMMARY})
        );
        assert_eq!(rows[2]["name"], PACK);
        assert_eq!(
            rows[2]["memory_profile"],
            json!({"role":"project","serves":[SOFTWARE],"default_for":[SOFTWARE],"summary":SUMMARY})
        );
        assert_eq!(rows[3]["name"], MISSING);
        assert!(rows[3].get("memory_profile").is_none());
        records.push(format!(
            "  {{\"op\":{METHOD:?},\"request\":{{}},\"audience\":{audience:?},\"principal\":{principal},\"reply\":{reply}}}"
        ));
    }
    records = records
        .iter()
        .map(|record| before_approval(record))
        .collect();
    published_file(DIRECTORY, "memory-profiles.json", records);

    pins[3] = profile_pin(MISSING, "2.0.0", "project", &later);
    replace_pins(&store, pins, "memory-profile-update");
    let corrupt = entorhinal_core::catalog_blob::blob_root(store.store_folder()).join(pack);
    std::fs::write(
        corrupt,
        manifest(PACK, "1.0.0", json!({"role":"project","serves":[DESIGN]})),
    )
    .unwrap();
    let result = fixture.success(phone, METHOD, json!({})).await;
    assert!(result["packages"][2].get("memory_profile").is_none());
    assert_eq!(result["packages"][3]["version"], "2.0.0");
    assert_eq!(
        result["packages"][3]["memory_profile"],
        json!({"role":"project","serves":[SOFTWARE, DESIGN, RESEARCH],"default_for":[SOFTWARE, DESIGN],"summary":SUMMARY})
    );
}
