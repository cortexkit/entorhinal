use super::*;
use crate::catalog_agent::tests::install_target::replace_pins;
use entorhinal_core::{
    catalog_agent::{PreparedPackage, PreparedPlan},
    catalog_install_target::InstallGenerationGraph,
    catalog_pin_source::PinSource,
};

const ROOT: &str = "@cortexkit/a-root";
const SHARED: &str = "@cortexkit/b-shared";
const LEAF: &str = "@cortexkit/c-leaf";
const OTHER: &str = "@cortexkit/d-other-root";

fn selection() -> Vec<CatalogPin> {
    vec![
        pin(ROOT, Kind::Skill, None, true),
        pin(SHARED, Kind::Skill, None, true),
        pin(LEAF, Kind::Skill, None, false),
        pin(OTHER, Kind::Skill, None, true),
    ]
}

fn graph() -> InstallGenerationGraph {
    let parents = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    InstallGenerationGraph {
        requires: BTreeMap::from([
            (ROOT.into(), parents(&[SHARED])),
            (SHARED.into(), parents(&[LEAF])),
            (LEAF.into(), vec![]),
            (OTHER.into(), parents(&[LEAF])),
        ]),
        // ROOT reaches LEAF through SHARED, but is not one of its direct parents.
        dependency_of: BTreeMap::from([
            (SHARED.into(), parents(&[ROOT])),
            (LEAF.into(), parents(&[ROOT, SHARED, OTHER])),
        ]),
        ..Default::default()
    }
}

fn stage(
    store: &RegistryStore,
    id: &str,
    graph: InstallGenerationGraph,
    consumer: Option<&str>,
) -> String {
    let selection = store.catalog_install_selection().unwrap();
    let packages = selection
        .closure
        .iter()
        .map(|pin| PreparedPackage {
            pin: pin.clone(),
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: true,
        })
        .collect();
    store
        .catalog_ready_install_generation(
            id,
            (
                &selection.digest().unwrap(),
                &selection.incarnation_digest(),
                None,
            ),
            graph,
            &PreparedPlan {
                packages,
                checks: vec![],
                moves: Value::Null,
                connect_ref: None,
                persona_review: None,
            },
            consumer.into_iter().map(str::to_owned).collect(),
            700,
        )
        .unwrap()
        .state
}

async fn inventory(f: &Fixture, records: &mut Vec<String>) -> Value {
    let (record, reply) = f.record(METHOD, json!({})).await;
    records.push(record);
    reply["result"]["packages"].clone()
}

fn row<'a>(rows: &'a Value, name: &str, version: &str) -> &'a Value {
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name && row["version"] == version)
        .unwrap()
}

pub(super) async fn record_structure() {
    let f = Fixture::new("catalog-installed-structure").await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let mut pins = selection();
    replace_pins(&store, pins.clone(), "select-without-generation");
    let mut records = Vec::new();
    let initial = inventory(&f, &mut records).await;
    let leaf = row(&initial, LEAF, "1.0.0");
    assert_eq!(leaf["pinned"], true);
    assert!(leaf.get("selected").is_none());
    assert!(leaf.get("required_by").is_none());
    assert_eq!(row(&initial, SHARED, "1.0.0")["selected"], true);

    assert_eq!(stage(&store, "structure-v1", graph(), None), "active");
    let active = inventory(&f, &mut records).await;
    let root = row(&active, ROOT, "1.0.0");
    assert_eq!(root["selected"], true);
    assert!(root.get("required_by").is_none());
    let leaf = row(&active, LEAF, "1.0.0");
    assert!(leaf.get("selected").is_none());
    assert_eq!(leaf["required_by"], json!([SHARED, OTHER]));
    let shared = row(&active, SHARED, "1.0.0");
    assert_eq!(shared["selected"], true);
    assert_eq!(shared["required_by"], json!([ROOT]));

    let next = pins.iter_mut().find(|pin| pin.name == SHARED).unwrap();
    next.version = "2.0.0".into();
    let PinSource::Catalog(digests) = &mut next.source else {
        unreachable!()
    };
    digests.archive_sha256 = "d".repeat(64);
    replace_pins(&store, pins, "select-v2");
    let unmatched = inventory(&f, &mut records).await;
    assert!(row(&unmatched, LEAF, "1.0.0").get("required_by").is_none());
    assert!(row(&unmatched, SHARED, "2.0.0")
        .get("required_by")
        .is_none());

    assert_eq!(
        stage(&store, "structure-v2", graph(), Some("automations")),
        "ready"
    );
    let update = inventory(&f, &mut records).await;
    let old = row(&update, SHARED, "1.0.0");
    assert_eq!(old["here"], "active");
    assert_eq!(old["pinned"], false);
    assert!(old.get("selected").is_none());
    assert!(old.get("required_by").is_none());
    let next = row(&update, SHARED, "2.0.0");
    assert_eq!(next["selected"], true);
    assert_eq!(next["required_by"], json!([ROOT]));
    published_file(DIRECTORY, "structure.json", records);
}

#[tokio::test]
async fn catalog_installed_watch_notices_selection_structure() {
    let f = Fixture::new("catalog-installed-watch-structure").await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    replace_pins(&store, selection(), "watch-selection");
    assert_eq!(
        stage(&store, "no-graph", InstallGenerationGraph::default(), None),
        "active"
    );
    let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sink = readiness::WatchSink {
        notices,
        cancel: Default::default(),
    };
    let request = json!({"method":crate::watches::CATALOG_INSTALLED,"params":{}}).to_string();
    let stream = f.handler.serve_watch(&sink, request.as_bytes(), READER);
    let client = async {
        let initial: Value = serde_json::from_slice(&received.recv().await.unwrap()).unwrap();
        assert_eq!(initial["cursor"]["seq"], 0);
        assert_eq!(
            stage(&store, "with-graph", graph(), Some("automations")),
            "ready"
        );
        f.handler.commits.notify_waiters();
        let notice: Value = serde_json::from_slice(&received.recv().await.unwrap()).unwrap();
        assert_eq!(notice["cursor"]["seq"], 1);
        let rows = f.success(READER, METHOD, json!({})).await;
        let leaf = row(&rows["packages"], LEAF, "1.0.0");
        assert_eq!(leaf["here"], "active");
        assert_eq!(leaf["required_by"], json!([SHARED, OTHER]));
        sink.cancel.notify_one();
    };
    let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(stream, client)
    })
    .await
    .expect("the inventory watch must notice selection structure");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
}
