use super::*;

// The same GitHub skill identity that `catalog-github-skills-v1/install.json`
// installs through the review, approval and hash-report flow.
const SKILL: &str = "github:cortexkit/skills#board-usage";
const REPOSITORY: &str = "cortexkit/skills";
const SKILL_NAME: &str = "board-usage";
const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const CONTENT: &str = "abcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefff";
const PERSONA: &str = "@cortexkit/persona";

// Fields that describe this computer's copy and selection structure. The
// GitHub sample predates them, so the cross-check below ignores them.
const LOCAL_FIELDS: [&str; 6] = [
    "approval_here",
    "here",
    "pinned",
    "waiting_for",
    "selected",
    "required_by",
];

fn github_pin() -> CatalogPin {
    serde_json::from_value(json!({
        "name":SKILL,"version":COMMIT,"kind":"skill","source":"github",
        "repository":REPOSITORY,"skill":SKILL_NAME,"content_sha256":CONTENT,
        "root":true,"range":null
    }))
    .unwrap()
}

// The row `catalog.installed` returned in the GitHub skills install sample.
fn published_github_row() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/catalog-github-skills-v1/install.json");
    let records: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let installed = records
        .iter()
        .find(|record| record["case"] == "installed")
        .unwrap();
    let reply: Value = serde_json::from_str(installed["reply_bytes"].as_str().unwrap()).unwrap();
    reply["result"]["packages"][0].clone()
}

fn without_local_fields(row: &Value) -> Value {
    let mut row = row.clone();
    let fields = row.as_object_mut().unwrap();
    for field in LOCAL_FIELDS.into_iter().chain(["used_by"]) {
        fields.remove(field);
    }
    row
}

pub(super) async fn record_github_row() {
    let f = Fixture::new("catalog-installed-github-row").await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    readiness::select(
        &store,
        "github-beside-signed",
        vec![
            pin(FLOW, Kind::Flow, None, true),
            pin(PERSONA, Kind::Persona, None, true),
            github_pin(),
        ],
    );
    assert_eq!(
        readiness::stage(&store, "github-beside-signed-ready", &["basal"], false),
        "ready"
    );
    store
        .catalog_ack_install_generation("github-beside-signed-ready", "basal", 701)
        .unwrap();
    let selection = store.catalog_install_selection().unwrap();
    store
        .with_principal("prefrontal")
        .catalog_report_uses(
            Request::Set {
                owner: "prefrontal".into(),
                package: SKILL.into(),
                incarnation: selection.incarnation(SKILL).into(),
                user: User {
                    kind: UserKind::Project,
                    id: PROJECT.into(),
                },
            },
            "github-skill-use",
            "fixture",
            WriteContext {
                membership: Membership::Local(None),
                claim: None,
                incarnation: "local",
            },
            702,
        )
        .unwrap();

    let (record, reply) = f.record(METHOD, json!({})).await;
    let rows = reply["result"]["packages"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| json!([row["name"], row["here"], row["pinned"]]))
            .collect::<Vec<_>>(),
        [
            json!([FLOW, "active", true]),
            json!([PERSONA, "active", true]),
            json!([SKILL, "active", true]),
        ]
    );
    for row in &rows[..2] {
        assert!(row["publisher"].is_object());
        assert!(row.get("source").is_none());
    }
    let github = &rows[2];
    assert!(github.get("publisher").is_none());
    assert!(github.get("manifest_sha256").is_none());
    assert!(github.get("github").is_none());
    assert_eq!(
        without_local_fields(github),
        json!({
            "name":SKILL,"kind":"skill","version":COMMIT,"source":"github",
            "repository":REPOSITORY,"skill":SKILL_NAME,"content_sha256":CONTENT,
        })
    );
    // The row must stay identical to the one the real GitHub install flow
    // produced, so a change to either sample shows up here.
    assert_eq!(
        without_local_fields(github),
        without_local_fields(&published_github_row())
    );
    assert_eq!(
        github["used_by"],
        json!({"agents":[],"computer":[],"projects":[PROJECT]})
    );
    published_file(DIRECTORY, "github-row.json", vec![record]);
}
