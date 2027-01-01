use super::*;
use crate::catalog_agent::tests::install_target::replace;
use crate::catalog_installed::METHOD;
use crate::HandlerError;
use entorhinal_catalog::Kind;
use entorhinal_core::{
    catalog_agent::CatalogPin,
    catalog_install_target::{InstallPin, InstallSelection},
    catalog_use::{Membership, Request, User, UserKind, WriteContext},
};

#[path = "catalog_installed/github_row.rs"]
mod github_row;
#[path = "catalog_installed/many.rs"]
mod many;
#[path = "catalog_installed/memory_profiles.rs"]
mod memory_profiles;
#[path = "catalog_installed/pending_error.rs"]
mod pending_error;
#[path = "catalog_installed/readiness.rs"]
mod readiness;
#[path = "catalog_installed/structure.rs"]
mod structure;
#[path = "catalog_installed/titles.rs"]
mod titles;
#[path = "catalog_installed/updates.rs"]
mod updates;

const DIRECTORY: &str = "catalog-installed-v1";
const PROJECT: &str = "pj-vector-served-project";
const OTHER_PROJECT: &str = "pj-vector-another-project";
const PACK: &str = "@example/memory";
const FLOW: &str = "@cortexkit/flow";
const LIBRARY: &str = "@example/base";
const COMPUTER: &str = "a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0";
const REMOVED_BOX: &str = "b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0";

struct LocalBox;

#[async_trait::async_trait]
impl crate::hub_switch::Probe for LocalBox {
    fn activate(&self) {}
    async fn head(&self, _: tokio::time::Instant) -> Result<u64, HandlerError> {
        panic!("a machine-local inventory should not read a hub head")
    }
    async fn local_box(&self, _: tokio::time::Instant) -> Result<String, HandlerError> {
        Ok(COMPUTER.into())
    }
}

fn pin(name: &str, kind: Kind, role: Option<&str>, root: bool) -> CatalogPin {
    serde_json::from_value(json!({
        "name":name,"version":"1.0.0","kind":kind,"role":role,
        "manifest_sha256":"a".repeat(64),"archive_sha256":"b".repeat(64),
        "publisher_fingerprint":"c".repeat(64),"root":root,"range":root.then_some("=1.0.0")
    }))
    .unwrap()
}

fn root(pin: &CatalogPin) -> InstallPin {
    let mut fields = json!(pin).as_object().unwrap().clone();
    fields.remove("range");
    fields.remove("root");
    fields.insert("set_at_ms".into(), json!(600));
    fields.insert("installed_by".into(), json!("person"));
    serde_json::from_value(Value::Object(fields)).unwrap()
}

fn without_readiness(mut reply: Value) -> Value {
    for row in reply["result"]["packages"].as_array_mut().unwrap() {
        let fields = row.as_object_mut().unwrap();
        for field in [
            "approval_here",
            "here",
            "pinned",
            "waiting_for",
            "selected",
            "required_by",
        ] {
            fields.remove(field);
        }
    }
    reply
}

fn before_readiness(record: String, reply: Value) -> String {
    let prefix = record.strip_suffix('}').unwrap();
    let prefix = prefix.strip_suffix(&reply.to_string()).unwrap();
    format!("{prefix}{}}}", without_readiness(reply))
}

// Old fixtures describe inventory before local approval was reported.
fn before_approval(record: &str) -> String {
    record.replace(r#""approval_here":"needed","#, "")
}

// Preserve the bytes of inventory samples published before selection structure
// was exposed. Replace only the reply value, leaving the record wrapper intact.
pub(super) fn preserve_before_structure(record: &mut String) {
    project_inventory(record, |reply| {
        if let Some(rows) = reply
            .get_mut("result")
            .and_then(|result| result.get_mut("packages"))
            .and_then(Value::as_array_mut)
        {
            for row in rows {
                let fields = row.as_object_mut().unwrap();
                fields.remove("selected");
                fields.remove("required_by");
            }
        }
    });
}

pub(super) fn preserve_before_automatic_updates(record: &mut String) {
    project_inventory(record, |reply| {
        if let Some(result) = reply.get_mut("result").and_then(Value::as_object_mut) {
            result.remove("auto_updates");
            if let Some(rows) = result.get_mut("packages").and_then(Value::as_array_mut) {
                for row in rows {
                    row.as_object_mut().unwrap().remove("updated_automatically");
                    if let Some(offer) = row.get_mut("update").and_then(Value::as_object_mut) {
                        for member in ["automatic", "manual_reason", "automatic_after_ms"] {
                            offer.remove(member);
                        }
                    }
                }
            }
        }
    });
}

// Samples published before `pending_error` was added to the inventory keep
// their bytes; `pending-error.json` records the member.
pub(super) fn preserve_before_pending_error(record: &mut String) {
    project_inventory(record, |reply| {
        if let Some(result) = reply.get_mut("result").and_then(Value::as_object_mut) {
            result.remove("pending_error");
        }
    });
}

fn project_inventory(record: &mut String, remove_fields: impl Fn(&mut Value)) {
    if !record.contains(METHOD) {
        return;
    }
    let mut exchange: Value = serde_json::from_str(record).unwrap();
    let (key, before, after) = if exchange["op"] == METHOD {
        let reply = &mut exchange["reply"];
        let before = reply.to_string();
        remove_fields(reply);
        ("reply", before, reply.to_string())
    } else {
        let request = exchange["request_bytes"]
            .as_str()
            .and_then(|bytes| serde_json::from_str::<Value>(bytes).ok());
        if request.is_none_or(|request| request["method"] != METHOD) {
            return;
        }
        let Some(bytes) = exchange["reply_bytes"].as_str() else {
            return;
        };
        let mut reply: Value = serde_json::from_str(bytes).unwrap();
        remove_fields(&mut reply);
        (
            "reply_bytes",
            json!(bytes).to_string(),
            json!(reply.to_string()).to_string(),
        )
    };
    if before != after {
        let needle = format!("\"{key}\":{before}");
        assert!(record.contains(&needle));
        *record = record.replacen(&needle, &format!("\"{key}\":{after}"), 1);
    }
}

fn write_sums() {
    if std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() != Ok("1") {
        return;
    }
    let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(DIRECTORY);
    let sums = [
        "README.md",
        "approval-here.json",
        "dependency-updates.json",
        "empty.json",
        "github-row.json",
        "many-packages.json",
        "memory-profiles.json",
        "mixed.json",
        "pending-error.json",
        "r4.json",
        "prefrontal.json",
        "readiness.json",
        "structure.json",
        "titles.json",
        "update-available.json",
        "update-check.json",
        "watch.json",
    ]
    .map(|name| {
        let bytes = std::fs::read(folder.join(name)).unwrap();
        format!("{}  {name}\n", entorhinal_catalog::sha256_hex(bytes))
    })
    .concat();
    std::fs::write(folder.join("SHA256SUMS"), sums).unwrap();
}

#[tokio::test]
async fn catalog_installed_records_match_published_files() {
    memory_profiles::record_memory_profiles().await;
    titles::record_titles().await;
    let mut mixed = Fixture::new("catalog-installed-mixed").await;
    mixed.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(LocalBox)));
    let (record, reply) = mixed.record(METHOD, json!({})).await;
    assert_eq!(
        reply,
        json!({"result":{"packages":[],"auto_updates":{"on":false,"log_position":0}}})
    );
    published_file(DIRECTORY, "empty.json", vec![record]);

    let source = mixed.snapshot();
    for (id, name) in [
        (ASSISTANT, "Canopy"),
        (NO_AVATAR, "Juniper"),
        (RETIRED, "Willow"),
    ] {
        seed_agent(&source, id, name, None, false, false);
    }
    drop(source);
    assert!(matches!(mixed.import().await, HandlerOutcome::Response(_)));
    mixed.handler.seed_project(json!({"projectId":OTHER_PROJECT,"name":"Another project","roots":[],"workspaceId":"served-workspace"}), "direct").unwrap();
    let flow = pin(FLOW, Kind::Flow, None, true);
    let base = pin(LIBRARY, Kind::MemoryProfile, Some("base"), false);
    let pack = pin(PACK, Kind::MemoryProfile, Some("project"), true);
    let store = mixed.handler.with_store(|store| Ok(store.clone())).unwrap();
    replace(
        &store,
        InstallSelection {
            pins: vec![root(&flow), root(&pack)],
            closure: vec![flow, base, pack],
            ..Default::default()
        },
        "inventory-selection",
    );
    let selection = store.catalog_install_selection().unwrap();
    let db = Connection::open(mixed.dir.join("store.db")).unwrap();
    db.execute(
        "INSERT INTO catalog_use VALUES(?1,'kind','@example/software','entorhinal','refuse',?2)",
        params![PACK, selection.incarnation(PACK)],
    )
    .unwrap();
    drop(db);
    for (index, (package, kind, id, owner)) in [
        (PACK, UserKind::Project, PROJECT, "prefrontal"),
        (PACK, UserKind::Project, OTHER_PROJECT, "prefrontal"),
        (FLOW, UserKind::Agent, NO_AVATAR, "basal"),
        (FLOW, UserKind::Agent, ASSISTANT, "basal"),
        (FLOW, UserKind::Agent, ASSISTANT, "prefrontal"),
        (FLOW, UserKind::Agent, RETIRED, "basal"),
        (LIBRARY, UserKind::Computer, COMPUTER, "plexus"),
        (LIBRARY, UserKind::Computer, REMOVED_BOX, "plexus"),
    ]
    .into_iter()
    .enumerate()
    {
        let local = (kind == UserKind::Computer).then_some(id);
        store
            .with_principal(owner)
            .catalog_report_uses(
                Request::Set {
                    owner: owner.into(),
                    package: package.into(),
                    incarnation: selection.incarnation(package).into(),
                    user: User {
                        kind,
                        id: id.into(),
                    },
                },
                &format!("inventory-use-{index}"),
                "inventory",
                WriteContext {
                    membership: Membership::Local(local),
                    claim: None,
                    incarnation: "local",
                },
                600,
            )
            .unwrap();
    }
    mixed
        .success(
            CORE,
            "agent.dispose",
            json!({"agent_id":RETIRED,"request_key":"catalog-installed-retire"}),
        )
        .await;
    let rows = json!([
        {"name":FLOW,"version":"1.0.0","kind":"flow","publisher":{"scope":"@cortexkit"},"used_by":{"agents":[ASSISTANT,NO_AVATAR],"projects":[],"computer":[]}},
        {"name":LIBRARY,"version":"1.0.0","kind":"memory-profile","publisher":{"scope":"@example"},"used_by":{"agents":[],"projects":[],"computer":[COMPUTER]}},
        {"name":PACK,"version":"1.0.0","kind":"memory-profile","publisher":{"scope":"@example"},"used_by":{"agents":[],"projects":[OTHER_PROJECT,PROJECT],"computer":[]}},
    ]);
    let (record, reply) = mixed.record(METHOD, json!({})).await;
    assert_eq!(
        without_readiness(reply.clone()),
        json!({"result":{"packages":rows,"auto_updates":{"on":false,"log_position":0}}})
    );
    // Historical samples still pin the fields shipped before local readiness.
    published_file(
        DIRECTORY,
        "mixed.json",
        vec![before_readiness(record, reply.clone())],
    );
    assert_eq!(
        json!(store
            .catalog_installed(Membership::Local(Some(COMPUTER)))
            .unwrap()),
        reply["result"]
    );

    for (id, expected) in [
        ("11".repeat(32), Value::Null),
        ("b".repeat(64), json!(true)),
    ] {
        let database = Connection::open(mixed.dir.join("store.db")).unwrap();
        let mut closure = json!(selection.closure);
        closure[0]["archive_sha256"] = json!(id);
        database.execute("INSERT OR REPLACE INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,publisher_facts,install_pins) VALUES ('inventory-proof','install','ready',?1,'',700,?2,'{}')", params![
            closure.to_string(), json!([{"name":FLOW,"fingerprint":"c".repeat(64),"first_party":true}]).to_string(),
        ]).unwrap();
        let actual = mixed.success(READER, METHOD, json!({})).await;
        assert_eq!(actual["packages"][0]["publisher"]["first_party"], expected);
    }
    let (record, reply) = mixed.record(METHOD, json!({})).await;
    assert_eq!(
        reply["result"]["packages"][0]["publisher"],
        json!({"scope":"@cortexkit","first_party":true})
    );
    published_file(DIRECTORY, "r4.json", vec![before_readiness(record, reply)]);
    readiness::record_readiness().await;
    readiness::record_prefrontal().await;
    readiness::record_watch().await;
    structure::record_structure().await;
    updates::record_update_available().await;
    github_row::record_github_row().await;
    pending_error::record_pending_error().await;
    write_sums();
}

#[tokio::test]
async fn catalog_installed_admits_any_principal_without_waiting_for_writer() {
    let fixture = Fixture::new("catalog-installed-admission").await;
    let before = fixture
        .handler
        .with_store(RegistryStore::generation)
        .unwrap();
    let route = (904, 1);
    let _writer = fixture.handler.writer.lock().await;
    for principal in [
        None,
        Some(Principal::Unverified),
        Some(Principal::Direct),
        Some(reserved("phone")),
    ] {
        fixture
            .handler
            .route_admissions()
            .insert(route, RouteAdmission::from_bind(principal, None));
        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            fixture.success(route, METHOD, json!({})),
        )
        .await
        .unwrap();
        assert_eq!(
            reply,
            json!({"packages":[],"auto_updates":{"on":false,"log_position":0}})
        );
    }
    assert_eq!(
        fixture
            .handler
            .with_store(RegistryStore::generation)
            .unwrap(),
        before
    );
    for bad in [json!({"scope":"@cortexkit"}), json!([]), Value::Null] {
        assert_eq!(
            refusal(fixture.outcome(route, METHOD, bad).await)["code"],
            "invalid_request"
        );
    }
}
