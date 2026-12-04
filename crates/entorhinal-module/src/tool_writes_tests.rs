use super::*;
use crate::{
    fake_cingulate::{Effect, FakeCingulate},
    tool_provider::tests::{error_code, module_result as result, tool_result, Fixture},
};
use entorhinal_core::agent::consent::ConsentWrite;
use std::sync::Arc;
use subc_protocol::Principal;

fn clock() -> i64 {
    100
}
fn fixture(role: usize) -> (Fixture, FakeCingulate) {
    let mut f = Fixture::new();
    let fake = FakeCingulate::new();
    fake.set_now(100);
    f.handler.clock = clock;
    f.handler.consent_connector = Arc::new(fake.clone());
    f.admit(Some(&f.stamp(role)));
    (f, fake)
}
fn store(f: &Fixture) -> RegistryStore {
    f.handler.with_store(|s| Ok(s.clone())).unwrap()
}
fn workspace(key: &str, name: &str) -> Value {
    json!({"request_key":key,"workspace_id":key,"name":name})
}

fn register(f: &Fixture, key: &str, name: &str) -> Value {
    let dir = f.root.join(key);
    std::fs::create_dir_all(&dir).unwrap();
    json!({"request_key":key,"workspace_id":"W","name":name,"dir":dir})
}

fn create_hire(f: &Fixture, key: &str, name: &str, tag: &str, labels: &[String]) -> String {
    let store = store(f);
    let reply: Value = serde_json::from_slice(&store.agent_mutation("agent.create", json!({
        "role":"hiree","project_id":"P","supervisor_agent_id":f.agents[2],"name":name,"tag":tag,"request_key":key
    }), 100).unwrap()).unwrap();
    let id = reply["result"]["agent"]["agent_id"].as_str().unwrap();
    if !labels.is_empty() {
        store
            .agent_mutation(
                "agent.set_labels",
                json!({"agent_id":id,"labels":labels,"request_key":format!("labels-{key}")}),
                100,
            )
            .unwrap();
    }
    id.into()
}
fn sql(f: &Fixture, query: &str) {
    rusqlite::Connection::open(f.root.join("store.db"))
        .unwrap()
        .execute_batch(query)
        .unwrap();
}
fn request(f: &Fixture, tool: &str, key: &str, role: usize) -> ConsentRequest {
    store(f)
        .consent_request(&RequestIdentity {
            agent_id: f.agents[role].clone(),
            tool: tool.into(),
            request_key: key.into(),
        })
        .unwrap()
        .unwrap()
}
fn approved_commit(
    f: &Fixture,
    plan: &ConsentWrite,
    key: &str,
    role: usize,
    auth: Authorization,
) -> ConsentCommit {
    ConsentCommit {
        request: ConsentRequest {
            identity: RequestIdentity {
                agent_id: f.agents[role].clone(),
                tool: plan.tool.clone(),
                request_key: key.into(),
            },
            args_digest: key.into(),
            scope_ref: f.stamp(role).scope_ref,
            scope_epoch: 7,
            created_at_ms: 100,
            elicitation_id: None,
            settlement: None,
            state: RequestState::Awaiting,
            outcome: None,
        },
        authorization: auth,
        action: plan.tool.clone(),
        target: json!(plan),
        granted: None,
        now_ms: 100,
    }
}

async fn management(
    f: &Fixture,
    principal: Principal,
    method: &str,
    params: Value,
) -> subc_client_rs::HandlerOutcome {
    let route = (171, 1);
    f.handler.route_admissions().insert(
        route,
        crate::RouteAdmission::from_bind(Some(principal), None),
    );
    f.handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            route,
        )
        .await
}

#[tokio::test]
async fn permissions_revocation_and_audit_verify_rebuild_acceptance() {
    let (f, fake) = fixture(0);
    fake.script("consent.await", Effect::Answer("approve_always_workspace"));
    tool_result(
        f.call("projects_register", register(&f, "first", "First"))
            .await,
    );
    let cingulate = crate::tests::reserved("cingulate");
    let listed =
        result(management(&f, cingulate.clone(), crate::permissions::LIST, json!({})).await);
    let grant = listed["grants"][0]["id"].as_str().unwrap();
    assert_eq!(listed["grants"][0]["scope"], "workspace_projects");
    assert_eq!(listed["grants"][0]["subject_label"], "W");
    let before = f.counts();
    assert_eq!(
        error_code(
            management(
                &f,
                crate::tests::reserved("prefrontal"),
                crate::permissions::REVOKE,
                json!({"id":grant})
            )
            .await
        ),
        "permissions_operator_required"
    );
    assert_eq!(f.counts(), before);
    tool_result(
        f.call("projects_register", register(&f, "second", "Second"))
            .await,
    );
    assert_eq!(fake.card_count(), 1);
    assert_eq!(
        result(
            management(
                &f,
                cingulate.clone(),
                crate::permissions::REVOKE,
                json!({"id":grant})
            )
            .await
        ),
        json!({"outcome":"revoked"})
    );
    assert_eq!(
        result(
            management(
                &f,
                Principal::Direct,
                crate::permissions::REVOKE,
                json!({"id":grant})
            )
            .await
        ),
        json!({"outcome":"not_found"})
    );
    assert_eq!(
        result(management(&f, cingulate, crate::permissions::LIST, json!({})).await),
        json!({"grants":[]})
    );
    fake.script("consent.await", Effect::Answer("approve_once"));
    tool_result(
        f.call("projects_register", register(&f, "third", "Third"))
            .await,
    );
    assert_eq!(
        fake.card_count(),
        2,
        "revoked grant cannot cover the next project"
    );
    let audit = result(
        management(
            &f,
            crate::tests::reserved("callosum"),
            crate::permissions::AUDIT,
            json!({}),
        )
        .await,
    );
    assert_eq!(audit["rows"].as_array().unwrap().len(), 3);
    assert_eq!(audit["rows"][0]["authorization"]["answer"], "approve_once");
    assert_eq!(
        audit["rows"][1]["authorization"],
        json!({"kind":"grant","id":grant})
    );
    assert_eq!(
        audit["rows"][2]["authorization"]["answer"],
        "approve_always_workspace"
    );
    let changes = serde_json::to_value(store(&f).agent_changes(0, None).unwrap()).unwrap();
    let rows = f.counts();
    assert!(store(&f).verify().unwrap().ok);
    store(&f).rebuild().unwrap();
    assert!(store(&f).verify().unwrap().ok);
    assert_eq!(
        serde_json::to_value(store(&f).agent_changes(0, None).unwrap()).unwrap(),
        changes
    );
    assert_eq!(f.counts(), rows);
    assert_eq!(
        result(management(&f, Principal::Direct, crate::permissions::AUDIT, json!({})).await),
        audit
    );
    assert!(store(&f).consent_grants().unwrap()[0]
        .revoked_at_ms
        .is_some());
}

fn assert_write_reply_margin(name: &str, mut reply: Value) {
    use cortexkit_role_tool_provider::result::{
        legacy_model_visible_bytes, MAX_MODEL_VISIBLE_BYTES,
    };
    fn widen_numbers(value: &mut Value) {
        match value {
            Value::Number(_) => *value = json!(u64::MAX),
            Value::Array(values) => values.iter_mut().for_each(widen_numbers),
            Value::Object(values) => values.values_mut().for_each(widen_numbers),
            _ => {}
        }
    }
    // Twenty decimal characters cover every timestamp and sequence representation.
    widen_numbers(&mut reply);
    let bytes = legacy_model_visible_bytes(&reply);
    println!("{name} maximum reply: {bytes} model-visible bytes");
    assert!(bytes <= MAX_MODEL_VISIBLE_BYTES - 16_384, "{name}: {bytes}");
    crate::tool_provider::encode_tool_reply(reply).unwrap();
}

#[tokio::test]
async fn tool_result_limits_workspace_maximum_reply() {
    use entorhinal_core::agent::limits::*;
    let (f, fake) = fixture(0);
    fake.script("consent.await", Effect::Answer("approve_once"));
    let reply = tool_result(f.call("projects_create_workspace", json!({"workspace_id":"\0".repeat(MAX_SCOPE_BYTES),"name":"\0".repeat(MAX_WORKSPACE_NAME_BYTES),"request_key":"maximum-workspace"})).await);
    assert_write_reply_margin("projects_create_workspace", reply);
}

fn alias_fixture(f: &Fixture, dir: &std::path::Path, owner_bytes: usize) {
    let owner = "\0".repeat(owner_bytes);
    store(f)
        .register(entorhinal_core::RegisterRequest {
            project_id: Some(owner.clone()),
            name: "Alias owner".into(),
            ..Default::default()
        })
        .unwrap();
    let old = entorhinal_core::implicit_project_id(dir.to_str().unwrap());
    rusqlite::Connection::open(f.root.join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO project_alias(old_id,project_id) VALUES(?1,?2)",
            rusqlite::params![old, owner],
        )
        .unwrap();
}

#[tokio::test]
async fn tool_result_limits_register_maximum_reply() {
    use entorhinal_core::agent::limits::*;
    let (f, fake) = fixture(0);
    let dir = f.root.join("maximum-project");
    std::fs::create_dir_all(&dir).unwrap();
    alias_fixture(&f, &dir, MAX_ALIAS_OWNER_BYTES);
    fake.script("consent.await", Effect::Answer("approve_once"));
    let mut reply = tool_result(f.call("projects_register", json!({"workspace_id":"W","name":"\0".repeat(MAX_PROJECT_NAME_BYTES),"dir":dir,"request_key":"maximum-project"})).await);
    assert_eq!(reply["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(reply["implicitAliasCollisions"], reply["warnings"]);
    assert_eq!(reply["roots"].as_array().unwrap().len(), 1);
    assert_eq!(reply["derivedRootParents"], json!([]));
    assert_eq!(reply["projectId"].as_str().unwrap().len(), 19);
    // Build the maximum escaped path independently of filesystem path limits.
    reply["roots"] = json!([format!(
        "/{}",
        "\u{0001}".repeat(MAX_PROJECT_ROOT_BYTES - 1)
    )]);
    assert_write_reply_margin("projects_register", reply);
}

#[tokio::test]
async fn tool_result_limits_retire_maximum_reply() {
    let (f, fake) = fixture(2);
    let id = create_hire(&f, "maximum-retire-hire", "Retire me", "worker", &[]);
    assert_eq!(id.len(), 22);
    let reply = tool_result(
        f.call(
            "agents_retire_hire",
            json!({"agent_id":id,"request_key":"maximum-retire"}),
        )
        .await,
    );
    assert_write_reply_margin("agents_retire_hire", reply);
    assert_eq!(fake.card_count(), 0);
}

#[tokio::test]
async fn tool_result_limits_inputs_refuse_before_consent_and_writes() {
    use entorhinal_core::agent::limits::*;
    for (role, tool, arguments, code) in [
        (
            0,
            "projects_create_workspace",
            json!({"workspace_id":"oversized","name":"x".repeat(MAX_WORKSPACE_NAME_BYTES + 1),"request_key":"large"}),
            "invalid_request",
        ),
        (
            0,
            "projects_create_workspace",
            json!({"workspace_id":"x".repeat(MAX_SCOPE_BYTES + 1),"name":"Workspace","request_key":"large"}),
            "invalid_workspace_id",
        ),
        (
            0,
            "projects_register",
            json!({"workspace_id":"W","name":"x".repeat(MAX_PROJECT_NAME_BYTES + 1),"dir":"unused","request_key":"large"}),
            "invalid_request",
        ),
        (
            0,
            "projects_register",
            json!({"workspace_id":"W","name":"Project","dir":"x".repeat(MAX_PROJECT_ROOT_BYTES + 1),"request_key":"large"}),
            "invalid_request",
        ),
        (
            2,
            "catalog_install",
            json!({"plan_id":"x".repeat(MAX_CATALOG_PLAN_ID_BYTES + 1)}),
            "invalid_request_key",
        ),
    ] {
        let (f, fake) = fixture(role);
        let before = f.counts();
        assert_eq!(error_code(f.call(tool, arguments).await), code, "{tool}");
        assert_eq!(fake.card_count(), 0, "{tool}");
        assert_eq!(f.counts(), before, "{tool}");
    }
    let (f, fake) = fixture(0);
    let dir = f.root.join("long-alias-owner");
    std::fs::create_dir_all(&dir).unwrap();
    alias_fixture(&f, &dir, MAX_ALIAS_OWNER_BYTES + 1);
    let before = f.counts();
    assert_eq!(
        error_code(
            f.call(
                "projects_register",
                json!({"workspace_id":"W","name":"Project","dir":dir,"request_key":"long-owner"})
            )
            .await
        ),
        "invalid_request"
    );
    assert_eq!(fake.card_count(), 0);
    assert_eq!(f.counts(), before);
}

#[tokio::test]
async fn tool_result_limits_hire_pages_reach_end() {
    use cortexkit_role_tool_provider::result::{
        legacy_model_visible_bytes, MAX_MODEL_VISIBLE_BYTES,
    };
    let (f, _) = fixture(2);
    let labels = (0..16)
        .map(|i| {
            format!(
                "{}{}",
                "🦊".repeat(31),
                char::from_u32(0x1f400 + i).unwrap()
            )
        })
        .collect::<Vec<_>>();
    let mut expected = Vec::new();
    for i in 0..120 {
        expected.push(create_hire(
            &f,
            &format!("large-{i}"),
            &format!("{i:03}{}", "🦊".repeat(21)),
            &"t".repeat(256),
            &labels,
        ));
    }
    let mut arguments = json!({});
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let page = tool_result(f.call("agents_list_hires", arguments).await);
        let bytes = legacy_model_visible_bytes(&page);
        println!("agents_list_hires page: {bytes} model-visible bytes");
        assert!(bytes <= MAX_MODEL_VISIBLE_BYTES);
        let agents = page["agents"].as_array().unwrap();
        assert!(!agents.is_empty());
        assert!(agents.len() <= 50);
        seen.extend(
            agents
                .iter()
                .map(|a| a["agent_id"].as_str().unwrap().to_owned()),
        );
        pages += 1;
        assert!(pages < 120, "pagination must advance");
        let Some(next) = page.get("next") else {
            break;
        };
        assert!(next.is_string());
        arguments = json!({"next":next});
    }
    assert!(pages > 1);
    expected.sort();
    seen.sort();
    assert_eq!(seen, expected, "every hire appears exactly once");
    let retired = tool_result(
        f.call(
            "agents_retire_hire",
            json!({"agent_id":expected[0],"request_key":"retire-large"}),
        )
        .await,
    );
    let bytes = legacy_model_visible_bytes(&retired);
    println!("agents_retire_hire: {bytes} model-visible bytes");
    assert!(bytes <= MAX_MODEL_VISIBLE_BYTES);
}

/// Listing a head's hires selects that head's hirees in SQL and loads only
/// their rows. Another head's hiree is never loaded, so even a row that cannot
/// be decoded does not stop the listing, as it did when every candidate page
/// loaded every agent row.
#[tokio::test]
async fn hire_listing_loads_only_the_callers_hire_rows() {
    let (f, _) = fixture(2);
    let mut expected = [("first", "First"), ("second", "Second")]
        .map(|(key, name)| create_hire(&f, key, name, "worker", &[]))
        .to_vec();
    expected.sort();
    sql(
        &f,
        &format!(
            "INSERT INTO agent(agent_id,name,tag,labels_json,role,project_id,supervisor_agent_id,created_at_ms,updated_at_ms)
             VALUES('agent_0000000000000000','Unreadable','t','not json','hiree','P','{}',1,1)",
            f.agents[0]
        ),
    );
    let page = tool_result(f.call("agents_list_hires", json!({})).await);
    let listed = page["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|agent| agent["agent_id"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(listed, expected);
    assert!(page.get("next").is_none(), "{page}");
}

#[tokio::test]
async fn heads_can_list_and_retire_their_own_hires_without_consent() {
    let (f, fake) = fixture(2);
    let id = create_hire(&f, "first", "Worker", "worker", &[]);
    create_hire(&f, "second", "Other", "worker", &[]);
    let listed = tool_result(f.call("agents_list_hires", json!({})).await);
    assert_eq!(listed["agents"].as_array().unwrap().len(), 2);
    let _retired = tool_result(
        f.call(
            "agents_retire_hire",
            json!({"agent_id":id,"request_key":"retire"}),
        )
        .await,
    );
    assert_eq!(store(&f).agent_row(&id).unwrap().unwrap().status, "retired");
    assert_eq!(fake.card_count(), 0);
    let audit = store(&f).agent_audit_page(None, None, None).unwrap().rows;
    assert_eq!(audit[0].authorization, Authorization::OwnHire);
    let changes = store(&f).agent_changes(0, None).unwrap().entries;
    assert_eq!(
        changes.last().unwrap().authorization,
        Some(Authorization::OwnHire)
    );
    assert!(store(&f).verify().unwrap().ok);
    store(&f).rebuild().unwrap();
    assert!(store(&f).verify().unwrap().ok);
}

#[tokio::test]
async fn janitor_workspace_and_register_each_apply_only_the_named_write() {
    let (f, fake) = fixture(0);
    for _ in 0..2 {
        fake.script("consent.await", Effect::Answer("approve_once"));
    }
    let workspace = tool_result(
        f.call(
            "projects_create_workspace",
            json!({"workspace_id":"New","name":"New workspace","request_key":"workspace"}),
        )
        .await,
    );
    assert_eq!(workspace["workspaceId"], "New");
    std::fs::create_dir_all(f.root.join("new-project")).unwrap();
    let project = tool_result(f.call("projects_register", json!({"workspace_id":"New","name":"New project","dir":f.root.join("new-project"),"request_key":"register"})).await);
    assert_eq!(project["workspaceId"], "New");
    assert_eq!(fake.card_count(), 2);
    assert_eq!(
        store(&f)
            .agent_audit_page(None, None, None)
            .unwrap()
            .rows
            .len(),
        2
    );
    assert!(store(&f).verify().unwrap().ok);
    store(&f).rebuild().unwrap();
    assert!(store(&f).verify().unwrap().ok);
    assert_eq!(
        error_code(
            f.call(
                "projects_create_workspace",
                json!({"workspace_id":"New","name":"Changed","request_key":"duplicate"})
            )
            .await
        ),
        "workspace_exists"
    );
    assert_eq!(fake.card_count(), 2);
}

#[tokio::test]
async fn validation_refusals_raise_no_cards_or_request_rows() {
    let (f, fake) = fixture(0);
    std::fs::create_dir_all(f.root.join("new")).unwrap();
    let before = f.counts();
    for (args, code) in [
        (
            json!({"workspace_id":"Absent","name":"New","dir":f.root.join("new"),"request_key":"absent"}),
            "unknown_workspace",
        ),
        (
            json!({"workspace_id":"W","name":"Project","dir":f.root.join("new"),"request_key":"taken-name"}),
            "project_exists",
        ),
    ] {
        assert_eq!(error_code(f.call("projects_register", args).await), code);
    }
    std::fs::create_dir_all(f.root.join("owned")).unwrap();
    store(&f)
        .with_principal("test")
        .register_at(
            entorhinal_core::RegisterRequest {
                name: "Existing".into(),
                roots: vec![f.root.join("owned").to_string_lossy().into()],
                workspace_id: Some("W".into()),
                ..Default::default()
            },
            100,
        )
        .unwrap();
    let after_register = f.counts();
    assert_eq!(error_code(f.call("projects_register", json!({"workspace_id":"W","name":"Renamed","dir":f.root.join("owned"),"request_key":"taken-dir"})).await), "project_exists");
    assert_eq!(f.counts(), after_register);
    assert_eq!(fake.card_count(), 0);
    assert_eq!(&f.counts()[2..], &before[2..]);
    f.admit(Some(&f.stamp(2)));
    assert_eq!(
        error_code(
            f.call(
                "agents_retire_hire",
                json!({"agent_id":f.agents[3],"request_key":"foreign"})
            )
            .await
        ),
        "not_your_hire"
    );
    assert_eq!(fake.card_count(), 0);
}

#[tokio::test]
async fn deny_expiry_and_pending_retry_are_terminal_and_apply_once() {
    let (f, fake) = fixture(0);
    fake.script("consent.await", Effect::Answer("deny"));
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("deny", "Denied"))
                .await
        ),
        "consent_declined"
    );
    assert_eq!(
        request(&f, "projects_create_workspace", "deny", 0).state,
        RequestState::Refused
    );
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("pending", "Worker"))
                .await
        ),
        "consent_pending"
    );
    let row = request(&f, "projects_create_workspace", "pending", 0);
    fake.answer(row.elicitation_id.as_deref().unwrap(), "approve_once");
    let first = tool_result(
        f.call("projects_create_workspace", workspace("pending", "Worker"))
            .await,
    );
    assert_eq!(
        tool_result(
            f.call("projects_create_workspace", workspace("pending", "Worker"))
                .await
        ),
        first
    );
    assert_eq!(first["workspaceId"], "pending");
    assert_eq!(f.counts()[3], 2, "retry must not append another audit row");
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("expiry", "Expired"))
                .await
        ),
        "consent_pending"
    );
    fake.set_now(700_100);
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("expiry", "Expired"))
                .await
        ),
        "consent_expired"
    );
    let audit = store(&f).agent_audit_page(None, None, None).unwrap().rows;
    assert_eq!(audit.len(), 3);
    assert_eq!(audit[0].outcome["error"]["code"], "consent_expired");
}

#[tokio::test]
async fn request_conflict_and_crash_after_commit_replay_do_not_remint_revoked_grant() {
    let (mut f, fake) = fixture(0);
    fake.script("consent.await", Effect::Answer("approve_always_workspace"));
    let original = tool_result(
        f.call("projects_register", register(&f, "key", "Worker"))
            .await,
    );
    let grant = store(&f).consent_grants().unwrap()[0].id.clone();
    store(&f)
        .consent_transaction(|tx| tx.revoke_grant(&grant, 200))
        .unwrap();
    let before = f.counts();
    let calls = fake.calls().len();
    let descriptor = f.descriptor.clone();
    f.handler.store.lock().unwrap().take();
    *f.handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    f.handler.consent_coordinator = crate::consent::ConsentCoordinator::default();
    let mut stamp = f.stamp(0);
    stamp.scope_epoch = 99;
    f.admit(Some(&stamp));
    assert_eq!(
        tool_result(
            f.call("projects_register", register(&f, "key", "Worker"))
                .await
        ),
        original
    );
    assert_eq!(
        error_code(
            f.call("projects_register", register(&f, "key", "Changed"))
                .await
        ),
        "request_key_conflict"
    );
    assert_eq!(f.counts(), before);
    assert_eq!(fake.calls().len(), calls);
    assert_eq!(
        store(&f).consent_grants().unwrap()[0].revoked_at_ms,
        Some(200)
    );
    // A changed body conflicts before any target validation, even while awaiting.
    assert_eq!(
        error_code(
            f.call("projects_register", register(&f, "awaiting", "Later"))
                .await
        ),
        "consent_pending"
    );
    assert_eq!(
        error_code(
            f.call("projects_register", register(&f, "awaiting", "Other"))
                .await
        ),
        "request_key_conflict"
    );
}

#[tokio::test]
async fn detached_approval_refuses_changed_workspace_label_after_restart() {
    let (mut f, fake) = fixture(0);
    assert_eq!(
        error_code(
            f.call("projects_register", register(&f, "move", "Worker"))
                .await
        ),
        "consent_pending"
    );
    let row = request(&f, "projects_register", "move", 0);
    fake.answer(row.elicitation_id.as_deref().unwrap(), "approve_once");
    sql(
        &f,
        "UPDATE workspace SET name='Renamed' WHERE workspace_id='W'",
    );
    f.handler.store.lock().unwrap().take();
    *f.handler.store.lock().unwrap() = Some(RegistryStore::open(&f.descriptor).unwrap());
    f.handler.consent_coordinator = crate::consent::ConsentCoordinator::default();
    assert_eq!(
        error_code(
            f.call("projects_register", register(&f, "move", "Worker"))
                .await
        ),
        "consent_stale"
    );
    assert_eq!(
        request(&f, "projects_register", "move", 0).state,
        RequestState::Refused
    );
    assert_eq!(store(&f).enumerate(None).unwrap().projects.len(), 1);
    assert_eq!(fake.card_count(), 1);
    assert_eq!(
        store(&f).agent_audit_page(None, None, None).unwrap().rows[0].outcome["error"]["code"],
        "consent_stale"
    );
}

#[tokio::test]
async fn commit_rechecks_head_role_liveness_and_own_hire() {
    for (mutation, expected) in [
        (
            "UPDATE agent SET role='hiree' WHERE role='head'",
            "consent_stale",
        ),
        (
            "UPDATE agent SET terminal_reason='retired',terminal_at_ms=100 WHERE role='head'",
            "gone",
        ),
    ] {
        let (f, _) = fixture(2);
        let id = create_hire(&f, "first", "Worker", "worker", &[]);
        let plan = store(&f)
            .precheck_consent_write(
                &f.agents[2],
                "agents_retire_hire",
                json!({"agent_id":id}),
                100,
            )
            .unwrap();
        let commit = approved_commit(&f, &plan, "commit", 2, Authorization::OwnHire);
        sql(&f, mutation);
        let before = f.counts();
        let error = f
            .handler
            .consent_write_wait(
                plan,
                commit,
                Instant::now() + crate::consent_client::CALL_BUDGET,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, expected);
        assert_eq!(f.counts(), before);
    }
    let (f, _) = fixture(2);
    sql(
        &f,
        &format!(
            "UPDATE agent SET supervisor_agent_id='{}' WHERE agent_id='{}'",
            f.agents[2], f.agents[3]
        ),
    );
    let plan = store(&f)
        .precheck_consent_write(
            &f.agents[2],
            "agents_retire_hire",
            json!({"agent_id":f.agents[3]}),
            100,
        )
        .unwrap();
    let commit = approved_commit(&f, &plan, "own", 2, Authorization::OwnHire);
    sql(
        &f,
        &format!(
            "UPDATE agent SET supervisor_agent_id=NULL WHERE agent_id='{}'",
            f.agents[3]
        ),
    );
    assert_eq!(
        f.handler
            .consent_write_wait(
                plan,
                commit,
                Instant::now() + crate::consent_client::CALL_BUDGET
            )
            .await
            .unwrap_err()
            .code,
        "not_your_hire"
    );
    assert_eq!(
        store(&f).agent_row(&f.agents[3]).unwrap().unwrap().status,
        "live"
    );
}

#[tokio::test]
async fn audit_failure_rolls_back_mutation_journal_grant_and_terminal_then_retry_applies() {
    let (f, fake) = fixture(0);
    let before = f.counts();
    sql(&f,"CREATE TRIGGER fail_audit BEFORE INSERT ON agent_audit BEGIN SELECT RAISE(ABORT,'audit failure'); END;");
    fake.script("consent.await", Effect::Answer("approve_always_workspace"));
    assert_eq!(
        error_code(
            f.call("projects_register", register(&f, "atomic", "Worker"))
                .await
        ),
        "storage_error"
    );
    let after = f.counts();
    assert_eq!(after[0], before[0]);
    assert_eq!(after[1], before[1]);
    assert_eq!(after[3..], before[3..]);
    assert_eq!(
        request(&f, "projects_register", "atomic", 0).state,
        RequestState::Awaiting
    );
    sql(&f, "DROP TRIGGER fail_audit;");
    let first = tool_result(
        f.call("projects_register", register(&f, "atomic", "Worker"))
            .await,
    );
    assert_eq!(
        tool_result(
            f.call("projects_register", register(&f, "atomic", "Worker"))
                .await
        ),
        first
    );
    assert_eq!(f.counts()[3..], [1, 1]);
    assert_eq!(store(&f).enumerate(None).unwrap().projects.len(), 2);
    assert_eq!(fake.card_count(), 1);
}

#[tokio::test]
async fn same_key_concurrency_uses_one_card_and_a_single_terminal_commit() {
    let (f, fake) = fixture(0);
    fake.script("consent.await", Effect::Hang);
    let mut first = Box::pin(f.call(
        "projects_create_workspace",
        workspace("concurrent", "Worker"),
    ));
    loop {
        tokio::select! {
            _ = &mut first => panic!("first call must remain held"),
            _ = tokio::task::yield_now() => {
                let identity = entorhinal_core::agent::consent::RequestIdentity { agent_id: f.agents[0].clone(), tool: "projects_create_workspace".into(), request_key: "concurrent".into() };
                if store(&f).consent_request(&identity).unwrap().is_some_and(|r| r.elicitation_id.is_some()) { break; }
            }
        }
    }
    assert_eq!(
        error_code(
            f.call(
                "projects_create_workspace",
                workspace("concurrent", "Worker")
            )
            .await
        ),
        "consent_pending"
    );
    assert_eq!(fake.card_count(), 1);
    let row = request(&f, "projects_create_workspace", "concurrent", 0);
    fake.answer(row.elicitation_id.as_deref().unwrap(), "approve_once");
    drop(first);
    // Cancelling a held call releases its volatile lease, not its durable request.
    // Use a new handler to model process loss without awaiting the hung route.
    let mut restarted = ProjectsHandler::with_runtime("restart".into(), clock);
    *restarted.store.lock().unwrap() = Some(store(&f));
    restarted.consent_connector = Arc::new(fake.clone());
    restarted
        .route_admissions()
        .insert((80, 0), f.handler.admission_for((80, 0)));
    let body =
        json!({"name":"projects_create_workspace","arguments":workspace("concurrent","Worker")});
    let reply = restarted
        .handle_served_request(&serde_json::to_vec(&body).unwrap(), (80, 0))
        .await;
    tool_result(reply);
    assert_eq!(f.counts()[3], 1);
    assert_eq!(fake.card_count(), 1);
}

/// A consent card can stay pending for minutes. The call must hold no store
/// handle while it waits: once the module closes its store, the file is free
/// for another writer to open, and the abandoned call writes nothing.
#[tokio::test(start_paused = true)]
async fn consent_card_wait_holds_no_store_handle() {
    let (f, fake) = fixture(0);
    let awaiting = Arc::new(tokio::sync::Notify::new());
    fake.script("consent.await", Effect::SignalAndHang(awaiting.clone()));
    let (committed, writing) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let after_commit = Box::new(move || {
        committed.send(()).unwrap();
        // Dropping the sender also releases the blocking worker if the test panics.
        let _ = held.recv();
    });
    let mut call = Box::pin(crate::consent::AFTER_ELICITATION_COMMIT.scope(
        std::cell::RefCell::new(Some(after_commit)),
        f.call(
            "projects_create_workspace",
            workspace("held-card", "Worker"),
        ),
    ));
    tokio::select! {
        result = writing => result.expect("the SQL worker must record the card"),
        _ = awaiting.notified() => panic!("consent await started before the SQL worker returned"),
        _ = &mut call => panic!("the call must wait for its card"),
    }
    assert!(request(&f, "projects_create_workspace", "held-card", 0)
        .elicitation_id
        .is_some());

    // Seeing the committed ID is not enough: only entering consent.await proves
    // the recording job has returned and dropped its store clone.
    drop(release);
    tokio::select! {
        biased;
        _ = awaiting.notified() => {},
        _ = &mut call => panic!("the call must wait for its card"),
    }
    let pending = f.counts();
    drop(f.handler.store.lock().unwrap().take());
    let reopened = RegistryStore::open(&f.descriptor)
        .expect("a pending consent card must not hold the store open");
    drop(reopened);
    drop(call);
    assert_eq!(f.counts(), pending);
    assert_eq!(fake.card_count(), 1);
}

#[tokio::test]
async fn workspace_writer_refuses_duplicates_and_round_trips_journal() {
    let (f, _) = fixture(0);
    let create = || entorhinal_core::CreateWorkspaceRequest {
        workspace_id: "  New  ".into(),
        name: "  Workspace  ".into(),
    };
    let first: Value = serde_json::from_slice(
        &store(&f)
            .with_principal("agent")
            .create_workspace_at(create(), 100)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(first["result"]["workspaceId"], "New");
    assert_eq!(first["result"]["name"], "Workspace");
    let before = f.counts();
    let error = store(&f)
        .with_principal("agent")
        .create_workspace_at(create(), 100)
        .unwrap_err();
    assert!(
        matches!(error, entorhinal_core::RegistryError::Domain { ref code, .. } if code == "workspace_exists")
    );
    assert_eq!(f.counts(), before);
    assert!(store(&f).verify().unwrap().ok);
    store(&f).rebuild().unwrap();
    assert!(store(&f).verify().unwrap().ok);
    for (id, name, code) in [
        (" ", "Name", "invalid_workspace_id"),
        (&"a".repeat(513), "Name", "invalid_workspace_id"),
        ("Other", " ", "invalid_name"),
    ] {
        let error = store(&f)
            .with_principal("agent")
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: id.into(),
                    name: name.into(),
                },
                100,
            )
            .unwrap_err();
        assert!(
            matches!(error, entorhinal_core::RegistryError::Domain { code:ref got, .. } if got == code)
        );
    }
}

#[tokio::test]
async fn request_namespaces_and_registration_grants_do_not_authorize_workspace_creation() {
    let (f, fake) = fixture(0);
    fake.script("consent.await", Effect::Answer("approve_always_workspace"));
    tool_result(
        f.call("projects_register", register(&f, "same", "Registered"))
            .await,
    );
    assert_eq!(
        error_code(
            f.call(
                "projects_create_workspace",
                workspace("same", "New workspace")
            )
            .await
        ),
        "consent_pending"
    );
    assert_eq!(
        fake.card_count(),
        2,
        "a registration grant cannot authorize a workspace creation"
    );
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("same", "Changed"))
                .await
        ),
        "request_key_conflict"
    );
    let grant = store(&f).consent_grants().unwrap()[0].id.clone();
    store(&f)
        .consent_transaction(|tx| tx.revoke_grant(&grant, 200))
        .unwrap();
    assert_eq!(
        error_code(
            f.call("projects_register", register(&f, "next", "Next"))
                .await
        ),
        "consent_pending"
    );
    assert_eq!(fake.card_count(), 3, "revocation requires a new card");
}

#[tokio::test]
async fn ambiguous_raise_and_epoch_loss_use_the_saved_request_and_plan() {
    let (f, fake) = fixture(0);
    fake.script("consent.request", Effect::LoseReply);
    assert_eq!(
        error_code(
            f.call(
                "projects_create_workspace",
                workspace("ambiguous", "Worker")
            )
            .await
        ),
        "consent_pending"
    );
    assert!(request(&f, "projects_create_workspace", "ambiguous", 0)
        .elicitation_id
        .is_none());
    fake.answer("el_1", "approve_once");
    tool_result(
        f.call(
            "projects_create_workspace",
            workspace("ambiguous", "Worker"),
        )
        .await,
    );
    assert_eq!(fake.card_count(), 1);
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("epoch", "Later"))
                .await
        ),
        "consent_pending"
    );
    let mut stamp = f.stamp(0);
    stamp.scope_epoch += 1;
    f.admit(Some(&stamp));
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("epoch", "Later"))
                .await
        ),
        "consent_lost"
    );
    assert_eq!(
        request(&f, "projects_create_workspace", "epoch", 0).state,
        RequestState::Refused
    );
    assert_eq!(fake.card_count(), 0);
    let calls = fake.calls().len();
    assert_eq!(
        error_code(
            f.call("projects_create_workspace", workspace("epoch", "Later"))
                .await
        ),
        "consent_lost"
    );
    assert_eq!(fake.calls().len(), calls);
}

#[tokio::test]
async fn assistant_role_and_grant_scope_are_rechecked_inside_commit() {
    let (f, _) = fixture(0);
    let plan = store(&f)
        .precheck_consent_write(
            &f.agents[0],
            "projects_create_workspace",
            json!({"workspace_id":"New","name":"New workspace"}),
            100,
        )
        .unwrap();
    let commit = approved_commit(
        &f,
        &plan,
        "role",
        0,
        Authorization::Card {
            id: "card".into(),
            answer: "approve_once".into(),
        },
    );
    sql(
        &f,
        &format!(
            "UPDATE agent SET role='hiree',project_id='P' WHERE agent_id='{}'",
            f.agents[0]
        ),
    );
    assert_eq!(
        f.handler
            .consent_write_wait(
                plan,
                commit,
                Instant::now() + crate::consent_client::CALL_BUDGET
            )
            .await
            .unwrap_err()
            .code,
        "consent_stale"
    );
    let (f, _) = fixture(0);
    let plan = store(&f)
        .precheck_consent_write(
            &f.agents[0],
            "projects_register",
            register(&f, "register", "New project"),
            100,
        )
        .unwrap();
    store(&f)
        .with_principal("test")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: "Other".into(),
                name: "Other".into(),
            },
            100,
        )
        .unwrap();
    let grant = StandingGrant {
        id: "wrong-workspace".into(),
        holder_agent_id: f.agents[0].clone(),
        class: entorhinal_core::agent::consent::GrantClass::RegisterProject,
        scope_id: "Other".into(),
        granted_at_ms: 100,
        card_ref: "card".into(),
        revoked_at_ms: None,
    };
    store(&f)
        .consent_transaction(|tx| tx.put_grant(&grant))
        .unwrap();
    let commit = approved_commit(&f, &plan, "scope", 0, Authorization::Grant { id: grant.id });
    assert_eq!(
        f.handler
            .consent_write_wait(
                plan,
                commit,
                Instant::now() + crate::consent_client::CALL_BUDGET
            )
            .await
            .unwrap_err()
            .code,
        "consent_stale"
    );
}

#[tokio::test]
async fn retry_refuses_saved_plan_without_target_label_as_consent_lost() {
    let (f, fake) = fixture(0);
    let args = workspace("missing-label", "Worker");
    assert_eq!(
        error_code(f.call("projects_create_workspace", args.clone()).await),
        "consent_pending"
    );
    let conn = rusqlite::Connection::open(f.root.join("store.db")).unwrap();
    assert_eq!(conn.execute(
        "UPDATE consent_write_plan SET plan_json=json_remove(plan_json,'$.target.label') WHERE agent_id=?1 AND tool='projects_create_workspace' AND request_key='missing-label'",
        [&f.agents[0]],
    ).unwrap(), 1);
    drop(conn);
    let before = f.counts();
    let calls = fake.calls().len();
    assert_eq!(
        error_code(f.call("projects_create_workspace", args.clone()).await),
        "consent_lost"
    );
    let mut after = before.clone();
    after[3] += 1;
    assert_eq!(f.counts(), after);
    assert_eq!(
        fake.calls().len(),
        calls,
        "an unreadable target must not reach Cingulate"
    );
    assert_eq!(
        request(&f, "projects_create_workspace", "missing-label", 0).state,
        RequestState::Refused
    );
    assert_eq!(
        error_code(f.call("projects_create_workspace", args).await),
        "consent_lost"
    );
    assert_eq!(f.counts(), after);
    assert_eq!(fake.calls().len(), calls);
}

#[test]
fn malformed_core_reply_envelopes_are_invalid_reply() {
    for body in [
        b"not JSON".as_slice(),
        b"{}",
        b"{\"result\":null}",
        b"{\"result\":[]}",
    ] {
        assert_eq!(core_result(body).unwrap_err().code, "invalid_reply");
    }
    assert_eq!(
        core_result(b"{\"result\":{\"agents\":[]}}").unwrap()["agents"],
        json!([])
    );
}

#[tokio::test(start_paused = true)]
async fn unoffered_always_approvals_are_terminal_refusals_and_replay_without_grants() {
    for (tool, choice) in [
        ("projects_create_workspace", "approve_always_workspace"),
        ("projects_register", "approve_always_publisher"),
    ] {
        let (f, fake) = fixture(0);
        let args = if tool == "projects_create_workspace" {
            json!({"request_key":"bad-always","workspace_id":"NEW","name":"New"})
        } else {
            let dir = f.root.join("unoffered-project");
            std::fs::create_dir(&dir).unwrap();
            let dir = crate::tests::canonical_test_path(dir);
            json!({"request_key":"bad-always","workspace_id":"W","name":"NewProject","dir":dir})
        };
        fake.script("consent.await", Effect::Answer(choice));
        assert_eq!(
            error_code(f.call(tool, args.clone()).await),
            "invalid_reply"
        );
        let saved = request(&f, tool, "bad-always", 0);
        assert_eq!(saved.state, RequestState::Refused);
        assert_eq!(saved.outcome.unwrap()["error"]["code"], "invalid_reply");
        assert!(store(&f).consent_grants().unwrap().is_empty());
        let before = f.counts();
        let calls = fake.calls().len();
        assert_eq!(error_code(f.call(tool, args).await), "invalid_reply");
        assert_eq!(f.counts(), before);
        assert_eq!(
            fake.calls().len(),
            calls,
            "terminal refusal must replay without another card"
        );
    }
}

#[test]
fn always_approvals_validate_grant_class_and_saved_scope() {
    let (f, _) = fixture(0);
    let mut plan = store(&f)
        .precheck_consent_write(
            &f.agents[0],
            "projects_register",
            register(&f, "register", "New project"),
            100,
        )
        .unwrap();
    assert_eq!(
        approval_grant(&plan, "approve_always_workspace").unwrap(),
        Some((GrantClass::RegisterProject, "W".into()))
    );
    assert!(approval_grant(&plan, "approve_once").unwrap().is_none());
    assert!(approval_grant(&plan, "approve_always_publisher").is_err());
    plan.scope_id = Some("Other".into());
    assert!(approval_grant(&plan, "approve_always_workspace").is_err());
    plan.scope_id = Some("W".into());
    plan.grant_class = None;
    assert!(approval_grant(&plan, "approve_always_workspace").is_err());
}

#[tokio::test(start_paused = true)]
async fn malformed_settled_approval_is_refused_and_replayed_without_waiting_forever() {
    let (f, fake) = fixture(0);
    let args = json!({"request_key":"malformed-answer","workspace_id":"NEW","name":"New"});
    assert_eq!(
        error_code(f.call("projects_create_workspace", args.clone()).await),
        "consent_pending"
    );
    let saved = request(&f, "projects_create_workspace", "malformed-answer", 0);
    let mut record = fake.record(saved.elicitation_id.as_deref().unwrap());
    record["state"] = json!("answered");
    record["answered_at_ms"] = json!(100);
    record["answered_choice_id"] = Value::Null;
    fake.script("consent.get", Effect::Record(record));
    assert_eq!(
        error_code(f.call("projects_create_workspace", args.clone()).await),
        "invalid_reply"
    );
    assert_eq!(
        request(&f, "projects_create_workspace", "malformed-answer", 0).state,
        RequestState::Refused
    );
    let calls = fake.calls().len();
    assert_eq!(
        error_code(f.call("projects_create_workspace", args).await),
        "invalid_reply"
    );
    assert_eq!(fake.calls().len(), calls);
    assert!(store(&f).consent_grants().unwrap().is_empty());
}

#[test]
fn saved_write_string_fields_refuse_without_panicking() {
    let (f, _) = fixture(0);
    for (tool, args, field) in [
        (
            "projects_create_workspace",
            json!({"workspace_id":"NEW","name":"New"}),
            "workspace_id",
        ),
        (
            "projects_register",
            json!({"workspace_id":"W","name":"NewProject","dir":crate::tests::canonical_test_path(f.root.clone())}),
            "dir",
        ),
    ] {
        let mut plan = store(&f)
            .precheck_consent_write(&f.agents[0], tool, args, 100)
            .unwrap();
        plan.target[field] = Value::Null;
        let commit = approved_commit(
            &f,
            &plan,
            "bad-string",
            0,
            Authorization::Card {
                id: "card".into(),
                answer: "approve_once".into(),
            },
        );
        let before = f.counts();
        let saved_store = store(&f);
        let writer = saved_store
            .with_principal("agent")
            .with_consent_commit(commit);
        assert_eq!(
            writer.apply_consent_write(&plan, 100).unwrap_err().code,
            "consent_lost"
        );
        assert_eq!(f.counts(), before);
    }
}

#[test]
fn malformed_terminal_outcomes_are_consent_lost() {
    let (f, _) = fixture(0);
    let plan = store(&f)
        .precheck_consent_write(
            &f.agents[0],
            "projects_create_workspace",
            workspace("terminal", "New workspace"),
            100,
        )
        .unwrap();
    let mut row = approved_commit(&f, &plan, "terminal", 2, Authorization::OwnHire).request;
    row.state = RequestState::Applied;
    assert_eq!(terminal_outcome(&row).unwrap_err().code, "consent_lost");
    for outcome in [
        Value::Null,
        json!([]),
        json!({"error":{}}),
        json!({"error":{"code":42,"message":"bad"}}),
        json!({"error":{"code":"consent_declined"}}),
    ] {
        assert_eq!(replay(outcome).unwrap_err().code, "consent_lost");
    }
}

#[tokio::test]
async fn memory_register_domain_is_visible_and_bound_to_tool_consent() {
    let (f, fake) = fixture(0);
    fake.script("consent.await", Effect::Answer("approve_once"));
    std::fs::create_dir_all(f.root.join("domain-project")).unwrap();
    let args = json!({"workspace_id":"W","name":"Domain project","dir":f.root.join("domain-project"),"domain":"@example/software","request_key":"domain-register"});
    let reply = tool_result(f.call("projects_register", args.clone()).await);
    let card = fake
        .calls()
        .into_iter()
        .find(|c| c.method == "consent.request")
        .unwrap()
        .params;
    assert_eq!(
        card["facts"][0],
        json!({"label":"Memory domain","value":"@example/software"})
    );
    assert_eq!(card["scope"]["target"]["domain"], "@example/software");
    assert!(!card["prompt"]
        .as_str()
        .unwrap()
        .contains("approved for agents"));
    let context = store(&f)
        .context_project(f.root.join("domain-project").to_str().unwrap(), "fixed")
        .unwrap();
    assert_eq!(context["project_id"], reply["projectId"]);
    assert_eq!(context["domain"], "@example/software");
    let mut changed = args;
    changed["domain"] = json!("@example/other");
    assert_eq!(
        error_code(f.call("projects_register", changed).await),
        "request_key_conflict"
    );
    assert_eq!(fake.card_count(), 1);
    assert!(store(&f).verify().unwrap().ok);
    store(&f).rebuild().unwrap();
    assert!(store(&f).verify().unwrap().ok);
}

#[tokio::test]
async fn folder_presence_tool_register_approves_fresh_cards_but_not_standing_grants() {
    let (f, fake) = fixture(0);
    let store = store(&f);
    for (name, answer, expected) in [
        ("one", Some("approve_once"), "approved"),
        ("always", Some("approve_always_workspace"), "approved"),
        ("standing", None, "unapproved"),
    ] {
        let path = f.root.join(name);
        std::fs::create_dir_all(path.join(".git")).unwrap();
        std::fs::write(path.join(".git/config"), "[core]\n").unwrap();
        if let Some(answer) = answer {
            fake.script("consent.await", Effect::Answer(answer));
        }
        let before = store.generation().unwrap();
        let reply = tool_result(
            f.call(
                "projects_register",
                json!({"workspace_id":"W","name":name,"dir":path,"request_key":name}),
            )
            .await,
        );
        let resolved = store.trust(path.to_str().unwrap()).unwrap();
        assert_eq!(resolved.project_id, reply["projectId"]);
        assert_eq!(
            resolved.root_fields.unwrap().root_records[0].approval.state,
            expected
        );
        let ops = store
            .journal_tail(before, 10)
            .unwrap()
            .entries
            .into_iter()
            .map(|row| row.op)
            .collect::<Vec<_>>();
        if answer.is_some() {
            assert_eq!(ops, ["register", "bind_root", "approve_root"]);
        } else {
            assert_eq!(ops, ["register"]);
        }
    }
    let cards = fake
        .calls()
        .into_iter()
        .filter(|call| call.method == "consent.request")
        .collect::<Vec<_>>();
    assert_eq!(cards.len(), 2);
    for card in cards {
        assert!(card.params["prompt"]
            .as_str()
            .unwrap()
            .ends_with(" The folder will be approved for agents on this computer."));
    }
    assert!(store.verify().unwrap().ok);
}
