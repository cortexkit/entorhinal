use super::*;
use crate::catalog_agent::tests::install_target::replace_pins;
use crate::catalog_blob::BlobStore;
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};

const MISSING: &str = "@example/flow-not-held";
const UNTITLED: &str = "@example/flow-untitled";
const TITLE: &str = "Tidy the board";

fn manifest(name: &str, version: &str, title: Option<&str>) -> String {
    let mut fields = json!({
        "schema":"ck-package/v1", "name":name, "version":version, "kind":"flow",
        "summary":"Fixture flow", "license":"MIT", "source":"https://example.test/",
        "requires":{"capabilities":[],"packages":{}},
        "files":[
            {"path":"flow.json","sha256":"a".repeat(64),"bytes":42},
            {"path":"flow.js","sha256":"b".repeat(64),"bytes":42},
        ],
        "body":{"manifest":"flow.json","script":"flow.js"},
    });
    if let Some(title) = title {
        fields["title"] = json!(title);
    }
    fields.to_string()
}

fn flow_pin(name: &str, version: &str, digest: &str) -> CatalogPin {
    let mut fields = json!(pin(name, Kind::Flow, None, true));
    fields["version"] = json!(version);
    fields["manifest_sha256"] = json!(digest);
    serde_json::from_value(fields).unwrap()
}

pub(super) async fn record_titles() {
    let fixture = Fixture::new("catalog-installed-titles").await;
    let store = fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    let blobs = BlobStore::new(store.store_folder()).unwrap();
    let titled = blobs
        .publish(manifest(FLOW, "1.0.0", Some(TITLE)).as_bytes())
        .unwrap();
    let untitled = blobs
        .publish(manifest(UNTITLED, "1.0.0", None).as_bytes())
        .unwrap();
    let missing = entorhinal_catalog::sha256_hex(manifest(MISSING, "1.0.0", Some("Old title")));
    let later = blobs
        .publish(manifest(MISSING, "2.0.0", Some("New title")).as_bytes())
        .unwrap();
    let mut pins = vec![
        flow_pin(FLOW, "1.0.0", &titled),
        flow_pin(UNTITLED, "1.0.0", &untitled),
        flow_pin(MISSING, "1.0.0", &missing),
    ];
    replace_pins(&store, pins.clone(), "select-flows");

    let app = RouteHandle::detached(904, 1);
    let phone = RouteHandle::detached(905, 1);
    let principal = json!({"kind":"reserved","moduleId":"callosum"});
    let mut records = Vec::new();
    for (audience, handle, stamp) in [
        ("app", app, crate::tests::app_stamp()),
        ("phone", phone, crate::tests::phone_stamp(None)),
    ] {
        fixture
            .handler
            .on_bind(
                &RouteBindRequest::new(
                    handle,
                    RouteTarget::ToolProvider {
                        module_id: crate::MODULE_ID.into(),
                    },
                    BindIdentity::new("fed-device:012345", "peer"),
                )
                .with_principal(reserved("callosum"))
                .with_scope(stamp),
            )
            .await;
        let route = crate::route_key(&handle);
        let outcome = fixture.outcome(route, METHOD, json!({})).await;
        let HandlerOutcome::Response(bytes) = outcome else {
            panic!("{audience} inventory failed: {}", refusal(outcome));
        };
        let reply = std::str::from_utf8(&bytes).unwrap();
        let decoded: Value = serde_json::from_str(reply).unwrap();
        let rows = decoded["result"]["packages"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["name"], FLOW);
        assert_eq!(rows[0]["title"], TITLE);
        assert_eq!(rows[1]["name"], MISSING);
        assert!(rows[1].get("title").is_none());
        assert_eq!(rows[2]["name"], UNTITLED);
        assert!(rows[2].get("title").is_none());
        records.push(format!(
            "  {{\"op\":{METHOD:?},\"request\":{{}},\"audience\":{audience:?},\"principal\":{principal},\"reply\":{reply}}}"
        ));
    }
    records = records
        .iter()
        .map(|record| before_approval(record))
        .collect();
    published_file(DIRECTORY, "titles.json", records);

    pins[2] = flow_pin(MISSING, "2.0.0", &later);
    replace_pins(&store, pins, "update-flow");
    let corrupt = entorhinal_core::catalog_blob::blob_root(store.store_folder()).join(titled);
    std::fs::write(corrupt, manifest(FLOW, "1.0.0", Some("Corrupted title"))).unwrap();
    let result = fixture
        .success(crate::route_key(&phone), METHOD, json!({}))
        .await;
    assert!(result["packages"][0].get("title").is_none());
    assert_eq!(result["packages"][1]["version"], "2.0.0");
    assert_eq!(result["packages"][1]["title"], "New title");
}
