use super::*;
use crate::{
    route_key,
    tests::{reserved, scratch_descriptor},
    unix_millis, MODULE_ID,
};
use entorhinal_core::RegistryStore;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::Arc;
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{scope::ScopeStamp, BindIdentity, RouteTarget};

pub(super) const ROUTE: RouteKey = (80, 2);
const TOOL_NAMES: &[&str] = &["projects_create_workspace", "projects_register"];

pub(crate) struct Fixture {
    pub(crate) root: PathBuf,
    pub(crate) descriptor: crate::StorageDescriptor,
    pub(crate) handler: ProjectsHandler,
    pub(crate) agents: Vec<String>,
}

struct RejectConsent;
#[async_trait::async_trait]
impl crate::consent_client::ConsentConnector for RejectConsent {
    async fn open(
        &self,
        _: &ScopeStamp,
        _: tokio::time::Instant,
    ) -> Result<Box<dyn crate::consent_client::ConsentRoute>, crate::consent_client::ConsentError>
    {
        Err(crate::consent_client::ConsentError::Refused(
            "unavailable".into(),
        ))
    }
}

impl Fixture {
    async fn admitted(&self, tool: &str, args: Value) {
        let expected = match tool {
            "projects_register" => "root_not_found",
            _ => "consent_unavailable",
        };
        self.refusal(tool, args, expected).await;
    }
    pub(crate) fn new() -> Self {
        let (root, descriptor) = scratch_descriptor("agent-tool-provider");
        // Tests register directories under this root, and registration refuses
        // a non-canonical path; macOS temp folders resolve through /private.
        let root = crate::tests::canonical_test_path(root);
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        // Keep project ID "P": the published samples in
        // test-vectors/catalog-hire-v1/ use it, and they predate the rule that
        // project IDs start with "pj-". Seed it through the journal, which
        // replays recorded IDs without that check.
        store
            .apply_entry(
                "register",
                &json!({"projectId":"P","name":"Project","workspaceId":"W"}).to_string(),
                "test",
                None,
                |_| Ok(()),
            )
            .unwrap();
        store.rebuild().unwrap();
        let agents = ["assistant", "workspace_head", "head", "hiree"]
            .into_iter()
            .map(|role| {
                let (project, workspace) = match role {
                    "workspace_head" => (None, Some("W")),
                    "head" | "hiree" => (Some("P"), None),
                    _ => (None, None),
                };
                let bytes = store
                    .agent_mutation(
                        "agent.create",
                        json!({
                            "name":role, "role":role, "tag":"test", "project_id":project,
                            "workspace_id":workspace, "request_key":format!("create-{role}"),
                        }),
                        100,
                    )
                    .unwrap();
                serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agent"]["agent_id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        let mut handler = ProjectsHandler::with_runtime("tool-incarnation".into(), unix_millis);
        handler.consent_connector = Arc::new(RejectConsent);
        handler.catalog_agent.consumers = crate::catalog_agent::tests::fixture_consumers(&store);
        *handler.store.lock().unwrap() = Some(store);
        Self {
            root,
            descriptor,
            handler,
            agents,
        }
    }

    pub(crate) fn stamp(&self, role: usize) -> ScopeStamp {
        serde_json::from_value(json!({
            "owner":{"kind":"reserved", "module_id":"prefrontal"},
            "ref":format!("head:{}", self.agents[role]), "scope_epoch":7,
            "kind":"head", "attributes":{"agent_id":self.agents[role]}, "owner_authorized":true,
        }))
        .unwrap()
    }

    pub(crate) fn admit(&self, stamp: Option<&ScopeStamp>) {
        self.handler.route_admissions().insert(
            ROUTE,
            RouteAdmission::from_bind(Some(reserved("prefrontal")), stamp),
        );
    }

    pub(crate) fn counts(&self) -> Vec<i64> {
        let connection = rusqlite::Connection::open_with_flags(
            self.root.join("store.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        [
            "registry_journal",
            "agent",
            "consent_request",
            "agent_audit",
            "consent_grant",
        ]
        .iter()
        .map(|table| {
            connection
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap()
        })
        .collect()
    }

    pub(crate) async fn call(&self, name: &str, arguments: Value) -> HandlerOutcome {
        self.handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"name":name, "arguments":arguments})).unwrap(),
                ROUTE,
            )
            .await
    }

    async fn refusal(&self, name: &str, arguments: Value, expected: &str) {
        let before = self.counts();
        let outcome = self.call(name, arguments).await;
        assert_eq!(error_code(outcome), expected, "{name}");
        assert_eq!(self.counts(), before, "a refused tool must write nothing");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn arguments(name: &str) -> Value {
    match name {
        "projects_create_workspace" => {
            json!({"workspace_id":"New", "name":"New workspace", "request_key":"key"})
        }
        "projects_register" => {
            json!({"name":"New project", "dir":"/project", "workspace_id":"W", "request_key":"key"})
        }
        _ => panic!("unexpected tool {name}"),
    }
}

pub(crate) fn error_code(outcome: HandlerOutcome) -> String {
    match outcome {
        HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => code,
        HandlerOutcome::Response(body) => {
            panic!("expected refusal, got {}", String::from_utf8_lossy(&body))
        }
        HandlerOutcome::Streamed => panic!("tools must not stream"),
    }
}

pub(crate) fn response_body(outcome: HandlerOutcome) -> Vec<u8> {
    match outcome {
        HandlerOutcome::Response(body) => body,
        HandlerOutcome::Error { code, message, .. }
        | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            panic!("expected provider response, got {code}: {message}")
        }
        HandlerOutcome::Streamed => panic!("expected provider response, got stream"),
    }
}

pub(crate) fn tool_result(outcome: HandlerOutcome) -> Value {
    serde_json::from_slice(&response_body(outcome)).unwrap()
}

pub(crate) fn module_result(outcome: HandlerOutcome) -> Value {
    serde_json::from_slice::<Value>(&response_body(outcome)).unwrap()["result"].clone()
}

#[test]
fn tool_result_limits_exact_legacy_boundary() {
    let at_limit = json!("é".repeat(MAX_MODEL_VISIBLE_BYTES / 2));
    assert_eq!(
        legacy_model_visible_bytes(&at_limit),
        MAX_MODEL_VISIBLE_BYTES
    );
    let encoded = encode_tool_reply(at_limit.clone()).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&encoded).unwrap(), at_limit);
    assert_eq!(
        encode_tool_reply(json!("é".repeat(MAX_MODEL_VISIBLE_BYTES / 2 + 1)))
            .unwrap_err()
            .code,
        "tool_result_too_large"
    );
    // Legacy objects count JSON escaping, not just the lengths of their strings.
    assert_eq!(
        encode_tool_reply(json!({"text":"\u{0000}".repeat(MAX_MODEL_VISIBLE_BYTES / 6)}))
            .unwrap_err()
            .code,
        "tool_result_too_large"
    );
}

#[tokio::test]
async fn tool_result_limits_refusal_messages() {
    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    let mut args = arguments("projects_create_workspace");
    args["x".repeat(MAX_MODEL_VISIBLE_BYTES)] = json!("");
    let outcome = f.call("projects_create_workspace", args).await;
    match outcome {
        HandlerOutcome::Error { code, message, .. } => {
            assert_eq!(code, "tool_result_too_large");
            assert!(message.len() <= MAX_MODEL_VISIBLE_BYTES);
        }
        _ => panic!("expected bounded refusal"),
    }
}

#[tokio::test]
async fn every_tool_admits_only_its_table_role_before_key_or_arguments() {
    let f = Fixture::new();
    for (role_index, role) in ["assistant", "workspace_head", "head", "hiree"]
        .iter()
        .enumerate()
    {
        f.admit(Some(&f.stamp(role_index)));
        for tool in TOOL_NAMES {
            if *role == "assistant" {
                f.admitted(tool, arguments(tool)).await;
            } else {
                f.refusal(tool, json!(null), "role_forbidden").await;
                f.refusal(tool, arguments(tool), "role_forbidden").await;
            }
        }
    }
}

#[tokio::test]
async fn stamped_caller_is_required_and_body_identity_cannot_supply_it() {
    use subc_protocol::scope::RemoteClaim;

    let f = Fixture::new();
    let mut cases = vec![
        None,
        Some(crate::tests::phone_stamp(None)),
        Some(crate::tests::phone_stamp(Some(RemoteClaim::agent(
            &f.agents[0],
        )))),
        Some(crate::tests::phone_stamp(Some(RemoteClaim::flow(
            "remote-flow",
            1,
            "install",
            "a".repeat(64),
        )))),
    ];
    let mut missing = f.stamp(0);
    missing.attributes.agent_id = None;
    cases.push(Some(missing));
    let mut empty = f.stamp(0);
    empty.attributes.agent_id = Some(String::new());
    cases.push(Some(empty));
    let mut flow = f.stamp(0);
    flow.attributes.flow_id = Some("flow_test".into());
    cases.push(Some(flow));
    let mut worker = f.stamp(0);
    worker.kind = ScopeKind::Worker;
    worker.attributes.agent_id = None;
    cases.push(Some(worker));
    let mut worker_with_agent = f.stamp(0);
    worker_with_agent.kind = ScopeKind::Worker;
    cases.push(Some(worker_with_agent));
    let mut unauthorized = f.stamp(0);
    unauthorized.owner_authorized = false;
    cases.push(Some(unauthorized));
    let mut nondelegating_run = f.stamp(0);
    nondelegating_run.attributes.run_id = Some("run_test".into());
    cases.push(Some(nondelegating_run));
    for stamp in cases {
        f.admit(stamp.as_ref());
        for tool in TOOL_NAMES {
            let mut args = arguments(tool);
            args["caller_agent_id"] = json!(f.agents[0]);
            args["scope"] = serde_json::to_value(f.stamp(0)).unwrap();
            f.refusal(tool, args, "caller_forbidden").await;
        }
        let body = json!({"name":"projects_create_workspace", "arguments":arguments("projects_create_workspace"),
            "agent_id":f.agents[0], "scope":f.stamp(0), "principal":{"kind":"reserved", "module_id":"prefrontal"}});
        assert_eq!(
            error_code(
                f.handler
                    .handle_served_request(&serde_json::to_vec(&body).unwrap(), ROUTE)
                    .await
            ),
            "caller_forbidden"
        );
    }
    f.admit(Some(&f.stamp(3)));
    let body = json!({"name":"projects_register", "arguments":arguments("projects_register"), "agent_id":f.agents[0], "scope":f.stamp(0)});
    assert_eq!(
        error_code(
            f.handler
                .handle_served_request(&serde_json::to_vec(&body).unwrap(), ROUTE)
                .await
        ),
        "role_forbidden"
    );
}

fn codemode_program_stamp(f: &Fixture) -> ScopeStamp {
    let mut stamp = f.stamp(3);
    stamp.kind = ScopeKind::Ephemeral;
    stamp.scope_ref = "run:run-1".into();
    stamp.attributes.run_id = Some("run-1".into());
    stamp.attributes.delegates = false;
    stamp
}

async fn bind_codemode_program(f: &Fixture, stamp: ScopeStamp) {
    let request = RouteBindRequest::new(
        RouteHandle::detached(ROUTE.0, ROUTE.1),
        RouteTarget::ToolProvider {
            module_id: MODULE_ID.into(),
        },
        BindIdentity::new("project", "session"),
    )
    .with_principal(reserved("prefrontal"))
    .with_scope(stamp)
    .with_call_mode(CallMode::Codemode);
    f.handler.on_bind(&request).await;
}

#[tokio::test]
async fn fonso_codemode_program_reaches_catalog_install() {
    let f = Fixture::new();
    bind_codemode_program(&f, codemode_program_stamp(&f)).await;
    let before = f.counts();
    // An invalid package name reaches the install handler without needing a catalog or consent.
    let outcome = f
        .call("catalog_install", json!({"package":"bad name"}))
        .await;
    let HandlerOutcome::Error { code, message, .. } = outcome else {
        panic!("expected a package validation error");
    };
    assert_eq!(code, "invalid_request");
    assert_eq!(
        message,
        "give a canonical catalog package name and, optionally, one exact version"
    );
    assert_eq!(f.counts(), before);
}

#[tokio::test]
async fn codemode_program_requires_a_local_authorized_fonso_scope() {
    let f = Fixture::new();
    let stamp = codemode_program_stamp(&f);
    let mut worker_program = stamp.clone();
    worker_program.attributes.run_id = Some("run-2".into());
    worker_program.attributes.on_behalf_of_agent = worker_program.attributes.agent_id.take();
    let mut automation = stamp.clone();
    automation.attributes.run_id = Some("run-3".into());
    automation.attributes.flow_id = Some("flow-1".into());
    let mut worker_kind = stamp.clone();
    worker_kind.kind = ScopeKind::Worker;
    let mut unauthorized = stamp.clone();
    unauthorized.owner_authorized = false;
    let mut federated = stamp.clone();
    federated.kind = ScopeKind::Federated;
    federated.attributes.federated =
        crate::tests::phone_stamp(Some(subc_protocol::scope::RemoteClaim::agent(&f.agents[3])))
            .attributes
            .federated;
    let mut empty_id = stamp;
    empty_id.attributes.agent_id = Some(String::new());

    let before = f.counts();
    for (case, stamp) in [
        ("worker program with attribution only", worker_program),
        ("automation", automation),
        ("worker kind with an agent id", worker_kind),
        ("unauthorized owner", unauthorized),
        ("federated scope", federated),
        ("empty agent id", empty_id),
    ] {
        bind_codemode_program(&f, stamp).await;
        let outcome = f
            .call("catalog_install", json!({"package":"bad name"}))
            .await;
        assert_eq!(error_code(outcome), "caller_forbidden", "{case}");
        assert_eq!(f.counts(), before, "{case} must write nothing");
    }
}

#[tokio::test]
async fn codemode_program_is_refused_by_a_classic_only_tool() {
    let f = Fixture::new();
    bind_codemode_program(&f, codemode_program_stamp(&f)).await;
    let installer = TOOLS
        .iter()
        .find(|tool| tool.name == "catalog_install")
        .unwrap();
    let classic_only = AgentTool {
        modes: &[CallMode::Classic],
        ..*installer
    };
    let error = f
        .handler
        .admit_agent_tool(classic_only, ROUTE)
        .await
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");
}

#[tokio::test]
async fn retired_and_unknown_callers_are_refused_on_previously_bound_routes() {
    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    f.refusal(
        "projects_create_workspace",
        arguments("projects_create_workspace"),
        "consent_unavailable",
    )
    .await;
    f.handler
        .with_agent_store(|store| {
            store.agent_mutation(
                "agent.dispose",
                json!({"agent_id":f.agents[0], "request_key":"retire-caller"}),
                200,
            )
        })
        .unwrap();
    for tool in TOOL_NAMES {
        f.refusal(tool, json!(null), "gone").await;
    }
    let mut unknown = f.stamp(0);
    unknown.attributes.agent_id = Some("agent_ffffffffffffffff".into());
    f.admit(Some(&unknown));
    for tool in TOOL_NAMES {
        f.refusal(tool, json!(null), "unknown_agent").await;
    }
}

#[tokio::test]
async fn agent_tools_enforce_confirmed_hub_residence_even_with_standing_grants() {
    use entorhinal_core::agent::consent::{GrantClass, StandingGrant};

    let f = Fixture::new();
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let id = &f.agents[0];
    f.admit(Some(&f.stamp(0)));
    let sharing_off = store.agent_where(id).unwrap();
    assert_eq!(sharing_off.status, "unclaimed");
    assert!(sharing_off.known && !sharing_off.stale);
    f.admitted(
        "projects_create_workspace",
        arguments("projects_create_workspace"),
    )
    .await;

    store
        .consent_transaction(|tx| {
            tx.put_grant(&StandingGrant {
                id: "standing".into(),
                holder_agent_id: id.clone(),
                class: GrantClass::RegisterProject,
                scope_id: "W".into(),
                granted_at_ms: 100,
                card_ref: "card".into(),
                revoked_at_ms: None,
            })
        })
        .unwrap();
    let other = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    crate::hub_residence::install_observed_claim(&f.handler, id, other);
    let residence = f.handler.residence().unwrap();
    let locate = || residence.with_context(|context| store.hub_agent_where(id, context));
    let elsewhere = locate().unwrap();
    assert_eq!(elsewhere.status, "held_elsewhere");
    assert_eq!(elsewhere.holder.as_deref(), Some(other));
    assert_eq!(elsewhere.epoch, 1);
    assert!(elsewhere.known && !elsewhere.stale);
    f.refusal(
        "projects_register",
        arguments("projects_register"),
        "held_elsewhere",
    )
    .await;
    f.refusal("catalog_install", Value::Null, "held_elsewhere")
        .await;

    let key = format!("residence.{id}");
    assert!(store.record_hub_kv(&key, 2, None, 200).unwrap());
    assert_eq!(locate().unwrap_err().code, "claim_integrity_failed");
    f.refusal("projects_register", Value::Null, "claim_integrity_failed")
        .await;

    // Leave the residence watch at revision 1 so it has not yet confirmed
    // the newer cache entries, as can happen while starting up.
    let own = residence.with_context(|context| context.local_box.to_owned());
    for (revision, holder, status) in [(3, own.as_str(), "held_here"), (4, other, "held_elsewhere")]
    {
        let body = json!({"holder":holder,"holder_ep":0,"gen":revision,"cut_id":"cut"});
        assert!(store
            .record_hub_kv(&key, revision, Some((b"observed claim", Some(&body))), 300)
            .unwrap());
        let stale = locate().unwrap();
        assert_eq!(stale.status, status);
        assert!(stale.known && stale.stale);
        f.admitted(
            "projects_create_workspace",
            arguments("projects_create_workspace"),
        )
        .await;
    }
}

#[tokio::test]
async fn hub_residence_archived_agent_tools_refuse() {
    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    f.admitted(
        "projects_create_workspace",
        arguments("projects_create_workspace"),
    )
    .await;
    crate::hub_residence::install_observed_archive(&f.handler, &f.agents[0]);
    f.refusal("projects_create_workspace", Value::Null, "agent_archived")
        .await;
}

#[tokio::test]
async fn every_write_validates_printable_ascii_request_keys_before_other_arguments() {
    let f = Fixture::new();
    let mut invalid = vec![
        Value::Null,
        json!(42),
        json!(true),
        json!([]),
        json!(""),
        json!("a".repeat(129)),
        json!("é"),
        json!("a\nb"),
    ];
    for byte in 0u8..=127 {
        if !(0x20..=0x7e).contains(&byte) {
            invalid.push(json!(String::from_utf8(vec![byte]).unwrap()));
        }
    }
    let printable: String = (0x20u8..=0x7e).map(char::from).collect();
    f.admit(Some(&f.stamp(0)));
    for tool in TOOL_NAMES {
        f.refusal(tool, json!({}), "invalid_request_key").await;
        for key in &invalid {
            f.refusal(
                tool,
                json!({"request_key":key, "unexpected":true}),
                "invalid_request_key",
            )
            .await;
        }
        for key in [
            " ".to_owned(),
            "~".to_owned(),
            printable.clone(),
            "a".repeat(128),
        ] {
            let mut args = arguments(tool);
            args["request_key"] = json!(key);
            f.admitted(tool, args).await;
        }
    }
}

#[tokio::test]
async fn bind_captures_scope_epoch_and_mode_and_route_gone_drops_authority() {
    let f = Fixture::new();
    let handle = RouteHandle::detached(ROUTE.0, ROUTE.1);
    let stamp = f.stamp(0);
    let request = RouteBindRequest::new(
        handle,
        RouteTarget::ToolProvider {
            module_id: MODULE_ID.into(),
        },
        BindIdentity::new("project", "session"),
    )
    .with_principal(reserved("prefrontal"))
    .with_scope(stamp.clone())
    .with_call_mode(CallMode::Codemode);
    f.handler.on_bind(&request).await;
    let admission = f.handler.admission_for(route_key(&handle));
    assert_eq!(admission.scope, Some(stamp));
    assert_eq!(admission.call_mode, Some(CallMode::Codemode));
    assert_eq!(admission.handle, Some(handle));
    f.refusal(
        "projects_create_workspace",
        arguments("projects_create_workspace"),
        "consent_unavailable",
    )
    .await;
    f.handler.on_route_gone(&handle).await;
    f.refusal(
        "projects_create_workspace",
        arguments("projects_create_workspace"),
        "caller_forbidden",
    )
    .await;
}

#[tokio::test]
async fn tool_arguments_match_the_flat_schemas_without_caller_or_role_overrides() {
    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    for tool in TOOL_NAMES {
        let valid = arguments(tool);
        let fields: Vec<_> = valid.as_object().unwrap().keys().cloned().collect();
        for field in fields {
            if field == "request_key" {
                continue;
            }
            let mut missing = valid.clone();
            missing.as_object_mut().unwrap().remove(&field);
            f.refusal(tool, missing, "invalid_request").await;
            let mut wrong_type = valid.clone();
            wrong_type[&field] = json!(42);
            f.refusal(tool, wrong_type, "invalid_request").await;
        }
        for field in [
            "caller_agent_id",
            "role",
            "supervisor_agent_id",
            "scope_ref",
            "epoch",
            "unexpected",
        ] {
            let mut extra = valid.clone();
            extra[field] = json!("forged");
            f.refusal(tool, extra, "invalid_request").await;
        }
    }
}

#[tokio::test]
async fn tool_call_accepts_tp1_and_tp2_schema_pins() {
    use cortexkit_role_tool_provider::call::{SchemaPin, ToolMajorPin};

    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    let catalog = tool_result(f.call(ops::TOOL_CATALOG, json!({})).await);
    let name = "projects_create_workspace";
    let tool = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == name)
        .unwrap();
    assert_eq!(tool["version"], "1.0.0");
    let digest = tool["schema_digest"].as_str().unwrap();
    let semantics = tool["semantics"].as_u64().unwrap();
    let tp1 = SchemaPin::new(name, digest, semantics).encode().unwrap();
    let tp2 = ToolMajorPin::new(name, digest, 1).encode().unwrap();
    let tp2_wrong_digest = ToolMajorPin::new(name, "0".repeat(64), 1).encode().unwrap();
    let tp2_wrong_major = ToolMajorPin::new(name, digest, 2).encode().unwrap();
    let before = f.counts();
    for (case, pin, expected) in [
        ("tp1", tp1, "consent_unavailable"),
        ("tp2", tp2, "consent_unavailable"),
        ("tp2 wrong digest", tp2_wrong_digest, "tool_schema_changed"),
        ("tp2 wrong major", tp2_wrong_major, "tool_major_changed"),
    ] {
        let body = json!({"name":name, "arguments":arguments(name), "schema_pin":pin});
        let outcome = f
            .handler
            .handle_served_request(&serde_json::to_vec(&body).unwrap(), ROUTE)
            .await;
        assert_eq!(error_code(outcome), expected, "{case}");
    }
    assert_eq!(f.counts(), before);
}

#[test]
fn tool_provider_version_guards_description_and_schema() {
    // Changing a tool's description or schema requires bumping its ToolVersion
    // so running chats refresh the tool definition.
    let expected = [
        (
            "projects_create_workspace",
            "1.0.0",
            "fdb5bd11af2cd0c44692966fb22be2fc4ae705ff1537a30fd25380b0af10618d",
            "61c0a2094c3f0fb4c3a327460046cd62b1b2bf7ade604c0627d28075c8314531",
        ),
        (
            "projects_register",
            "1.0.0",
            "78a649a4f3f27b41c8fcee276ee9d22d8839fd4448ac0074416a30ab6b17e648",
            "9c72487c92fd52e36515b36e3fd3da89aad7fbda7eda9e2eb6c536a69296dc24",
        ),
        (
            "catalog_install",
            "1.0.0",
            "5c244cd0c22f46f22d01c9d5f6d2c6d6d230dfa2e67f0bd509ba9b01dc5f9776",
            "2bcbba41c8d957cc101715328f06001c667592e4054974903f0964c56b35c074",
        ),
    ];
    let actual: Vec<_> = TOOLS
        .iter()
        .map(|tool| {
            let catalog = tool.catalog();
            (
                tool.name.to_owned(),
                serde_json::to_value(tool.version)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned(),
                format!("{:x}", Sha256::digest(tool.description.as_bytes())),
                catalog.schema_digest,
            )
        })
        .collect();
    let expected: Vec<_> = expected
        .into_iter()
        .map(|(name, version, description, schema)| {
            (
                name.to_owned(),
                version.to_owned(),
                description.to_owned(),
                schema.to_owned(),
            )
        })
        .collect();
    assert_eq!(actual, expected, "Changing a tool's description or schema requires bumping its ToolVersion so running chats refresh it; update the pinned tuple after the bump");
}

#[tokio::test]
async fn schema_pins_and_call_modes_are_checked_after_agent_admission() {
    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    let tool = TOOLS
        .iter()
        .find(|tool| tool.name == "projects_create_workspace")
        .unwrap()
        .catalog();
    let pin = cortexkit_role_tool_provider::call::SchemaPin::new(
        &tool.name,
        &tool.schema_digest,
        tool.semantics,
    );
    let call = |schema_pin: Value, call_key: Value| json!({"name":"projects_create_workspace", "arguments":arguments("projects_create_workspace"), "schema_pin":schema_pin, "call_key":call_key});
    let mut changed = pin.clone();
    changed.schema_digest = "0".repeat(64);
    let mut changed_semantics = pin.clone();
    changed_semantics.semantics += 1;
    let mut wrong_tool = pin.clone();
    wrong_tool.tool = "projects_register".into();
    for (body, expected) in [
        (
            call(json!(pin.encode().unwrap()), json!("opaque-call")),
            "consent_unavailable",
        ),
        (
            call(json!(changed.encode().unwrap()), json!("opaque-call")),
            "tool_schema_changed",
        ),
        (
            call(
                json!(changed_semantics.encode().unwrap()),
                json!("opaque-call"),
            ),
            "tool_semantics_changed",
        ),
        (
            call(json!(wrong_tool.encode().unwrap()), json!("opaque-call")),
            "invalid_request",
        ),
        (
            call(json!("not-a-pin"), json!("opaque-call")),
            "invalid_request",
        ),
        (
            call(json!(pin.encode().unwrap()), json!("bad call key")),
            "invalid_request",
        ),
    ] {
        let before = f.counts();
        assert_eq!(
            error_code(
                f.handler
                    .handle_served_request(&serde_json::to_vec(&body).unwrap(), ROUTE)
                    .await
            ),
            expected
        );
        assert_eq!(f.counts(), before);
    }
    for mode in [
        CallMode::Classic,
        CallMode::Codemode,
        CallMode::Flow,
        CallMode::Unknown("future".into()),
    ] {
        let expected = if matches!(mode, CallMode::Classic | CallMode::Codemode) {
            "consent_unavailable"
        } else {
            "call_mode_unsupported"
        };
        f.handler
            .route_admissions()
            .get_mut(&ROUTE)
            .unwrap()
            .call_mode = Some(mode);
        f.refusal(
            "projects_create_workspace",
            arguments("projects_create_workspace"),
            expected,
        )
        .await;
    }
    let mut flow = f.stamp(0);
    flow.attributes.flow_id = Some("flow_test".into());
    f.admit(Some(&flow));
    f.handler
        .route_admissions()
        .get_mut(&ROUTE)
        .unwrap()
        .call_mode = Some(CallMode::Flow);
    f.refusal(
        "projects_create_workspace",
        arguments("projects_create_workspace"),
        "caller_forbidden",
    )
    .await;
}

#[tokio::test]
async fn shared_call_validation_rejects_malformed_unadvertised_inputs() {
    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    for body in [
        json!({"name":"user_command.invoke", "arguments":{}}),
        json!({"name":"projects_register", "arguments":arguments("projects_register"), "output_refs":false}),
        json!({"name":"projects_register", "arguments":arguments("projects_register"), "output_refs":{"ref":"x".repeat(4097)}}),
    ] {
        let before = f.counts();
        assert_eq!(
            error_code(
                f.handler
                    .handle_served_request(&serde_json::to_vec(&body).unwrap(), ROUTE)
                    .await
            ),
            "invalid_request"
        );
        assert_eq!(f.counts(), before);
    }
}

#[tokio::test]
async fn provider_discovery_catalog_and_hello_agree_on_exact_tool_table() {
    let f = Fixture::new();
    let role_body = response_body(f.call("role.describe", json!({})).await);
    let role: RoleDescribe = serde_json::from_slice(&role_body).unwrap();
    assert_eq!(role.majors.len(), 1);
    assert_eq!(role.majors[0].version, "tool-provider/v1");
    assert_eq!(role.majors[0].ops, vec!["role.describe", "tool.catalog"]);
    assert_eq!(
        role.capabilities,
        ["tool-catalog-tools/v1", "tool-catalog-direct/v1"]
    );
    let catalog_body = response_body(f.call("tool.catalog", json!({})).await);
    let catalog_json: Value = serde_json::from_slice(&catalog_body).unwrap();
    for tool in catalog_json["tools"].as_array().unwrap() {
        assert_eq!(tool["version"], "1.0.0", "{}", tool["name"]);
    }
    let catalog: CatalogAnswer = serde_json::from_slice(&catalog_body).unwrap();
    for (name, tag) in [
        ("projects_create_workspace", "entorhinal:agents.create/v1"),
        ("projects_register", "entorhinal:agents.create/v1"),
        ("catalog_install", "entorhinal:catalog.install/v1"),
    ] {
        let tool = catalog.tools.iter().find(|tool| tool.name == name).unwrap();
        assert_eq!(tool.capabilities, vec![tag.to_owned()], "{name}");
    }
    for tag in catalog
        .tools
        .iter()
        .flat_map(|tool| tool.capabilities.iter())
    {
        cortexkit_role_tool_provider::check_capability_tag(tag).unwrap();
    }
    for tool in &catalog.tools {
        cortexkit_role_tool_provider::catalog::check_flat_schema(&tool.input_schema).unwrap();
        cortexkit_role_tool_provider::catalog::check_modes(tool).unwrap();
        cortexkit_role_tool_provider::catalog::check_reply(tool).unwrap();
    }
    assert_eq!(
        catalog
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        TOOL_NAMES
            .iter()
            .copied()
            .chain(["catalog_install"])
            .collect::<Vec<_>>()
    );
    assert!(catalog.capabilities.is_empty());
    assert!(catalog.capability_guides.is_empty());
    let expected_fields = [
        vec!["workspace_id", "name"],
        vec!["name", "dir", "workspace_id"],
        vec!["package"],
    ];
    let hello = crate::manifest();
    let hello_tools = hello
        .provides
        .iter()
        .find_map(|role| {
            if let ProviderRole::ToolProvider { tools, .. } = role {
                Some(tools)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(hello_tools.len(), 3);
    for (index, (tool, fields)) in catalog.tools.iter().zip(expected_fields).enumerate() {
        let mut properties: Map<String, Value> = fields
            .iter()
            .map(|field| ((*field).into(), json!({"type":"string"})))
            .collect();
        let mut required = fields;
        if index == 1 {
            properties.insert("domain".into(),json!({"type":"string","description":"Optional canonical memory domain (@scope/name), included in consent."}));
        }
        if index == 2 {
            properties.insert("version".into(), json!({"type":"string"}));
            properties.insert("commit".into(), json!({"type":"string"}));
            properties.insert("content_sha256".into(), json!({"type":"string"}));
        }
        if index < 2 {
            required.push("request_key");
            properties.insert("request_key".into(), json!({"type":"string", "minLength":1, "maxLength":128, "pattern":"^[ -~]+$", "not":{"pattern":"[^ -~]"},
                "description":"A caller-chosen key for this write. Reuse it only with the same arguments."}));
        }
        assert_eq!(
            tool.input_schema,
            json!({"type":"object", "properties":properties, "required":required, "additionalProperties":false})
        );
        assert_eq!(tool.reply.as_ref().unwrap().max_ms, 120_000);
        assert_eq!(
            tool.modes,
            Some(vec![CallMode::Classic, CallMode::Codemode])
        );
        assert_eq!(
            tool.result_format, None,
            "opaque results do not promise content/v1"
        );
        assert_eq!(tool.semantics, 1);
        assert_eq!(tool.schema_digest.len(), 64);
        assert_eq!(hello_tools[index].name, tool.name);
        assert_eq!(hello_tools[index].description, tool.description);
        assert_eq!(hello_tools[index].schema, tool.input_schema);
        assert_eq!(hello_tools[index].execution_mode, ExecutionMode::Mutating);
    }
}

#[tokio::test]
async fn removed_hiring_tools_are_not_callable() {
    let f = Fixture::new();
    f.admit(Some(&f.stamp(0)));
    f.refusal("agents_create_head", json!({}), "unknown_tool")
        .await;
    f.admit(Some(&f.stamp(2)));
    for tool in ["agents_hire", "agents_retire_hire", "agents_list_hires"] {
        f.refusal(tool, json!({}), "unknown_tool").await;
    }
}

#[tokio::test]
async fn catalog_digest_only_and_composition_are_stable_and_unsupported_inputs_refuse() {
    let f = Fixture::new();
    for input in [
        json!({}),
        json!({"composition":{"provider":"entorhinal", "params":{}}}),
    ] {
        let full = tool_result(f.call("tool.catalog", input.clone()).await);
        let mut digest_only = input.clone();
        digest_only["digest_only"] = json!(true);
        let digest = tool_result(f.call("tool.catalog", digest_only).await);
        assert_eq!(
            digest,
            json!({"generation":full["generation"], "catalog_digest":full["catalog_digest"]})
        );
        assert_eq!(full, tool_result(f.call("tool.catalog", input).await));
    }
    let full = tool_result(f.call("tool.catalog", json!({})).await);
    let composed = tool_result(f.call("tool.catalog", json!({"composition":{"x":1}})).await);
    assert_ne!(full["catalog_digest"], composed["catalog_digest"]);
    assert_eq!(full["generation"], full["catalog_digest"]);
    assert!(full.get("composition_digest").is_none());
    assert!(composed["composition_digest"].is_string());
    for input in [
        json!({"params":{"tools":["projects_register"], "unknown":true}}),
        json!({"params":null}),
        json!({"digest_only":1}),
        json!({"preset":"default"}),
        json!({"system_text":{}}),
        json!({"composition":null}),
        json!({"unknown":true}),
    ] {
        f.refusal("tool.catalog", input, "invalid_request").await;
    }
    f.refusal("role.describe", json!({"unknown":true}), "invalid_request")
        .await;
    f.refusal("projects_unknown", json!({}), "unknown_tool")
        .await;
    f.refusal("tool.withdraw", json!({}), "unknown_tool").await;
    f.refusal("late_results", json!({}), "unknown_tool").await;
}

#[tokio::test]
async fn github_skills_tool_provider_served_vectors_match_published_file() {
    let f = Fixture::new();
    let mut records = Vec::new();
    for (case, arguments) in [
        ("all_tools", json!({})),
        (
            "catalog_install_only",
            json!({"params":{"tools":["catalog_install"]}}),
        ),
        ("digest_only", json!({"digest_only":true})),
    ] {
        let body = response_body(f.call("tool.catalog", arguments.clone()).await);
        records.push(format!(
            "  {}",
            json!({
                "case":case,
                "request_bytes":json!({"name":"tool.catalog","arguments":arguments}).to_string(),
                "outcome":"response",
                "reply_bytes":String::from_utf8(body).unwrap(),
            })
        ));
    }
    crate::served_vectors::published_file("catalog-github-skills-v1", "tool-catalog.json", records);
}

#[tokio::test]
async fn catalog_params_tools_carries_both_titled_guides() {
    let f = Fixture::new();
    let request = json!({"params":{"tools":["projects_create_workspace", "projects_register", "catalog_install"]}});
    let full = tool_result(f.call("tool.catalog", request.clone()).await);
    assert_eq!(
        full["capability_guides"],
        json!({
            "entorhinal:agents.create/v1": {
                "title": "Projects and workspaces",
                "summary": "Ask the person to create a workspace or register a project folder.",
            },
            "entorhinal:catalog.install/v1": {
                "title": "Package installs",
                "summary": "Prepare, check and install catalog packages for this Fonso, with the person's approval.",
            },
        })
    );
    let answer: CatalogAnswer = serde_json::from_value(full.clone()).unwrap();
    cortexkit_role_tool_provider::catalog::check_capability_guides(&answer).unwrap();
    let mut digest_only = request;
    digest_only["digest_only"] = json!(true);
    assert_eq!(
        tool_result(f.call("tool.catalog", digest_only).await),
        json!({"generation":answer.generation, "catalog_digest":answer.catalog_digest})
    );
}

#[tokio::test]
async fn catalog_install_only_carries_only_its_guide() {
    let f = Fixture::new();
    let full = tool_result(
        f.call(
            "tool.catalog",
            json!({"params":{"tools":["catalog_install"]}}),
        )
        .await,
    );
    assert_eq!(
        full["capability_guides"],
        json!({
            "entorhinal:catalog.install/v1": {
                "title": "Package installs",
                "summary": "Prepare, check and install catalog packages for this Fonso, with the person's approval.",
            },
        })
    );
    let answer: CatalogAnswer = serde_json::from_value(full).unwrap();
    cortexkit_role_tool_provider::catalog::check_capability_guides(&answer).unwrap();
}

#[tokio::test]
async fn catalog_without_params_stays_byte_identical_to_recorded_sample() {
    let f = Fixture::new();
    let body = response_body(f.call("tool.catalog", json!({})).await);
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/catalog-github-skills-v1/tool-catalog.json");
    let records: Vec<Value> = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let recorded = records
        .iter()
        .find(|record| record["case"] == "all_tools")
        .expect("recorded all_tools case");
    assert_eq!(
        String::from_utf8(body).unwrap(),
        recorded["reply_bytes"].as_str().unwrap()
    );
}

#[tokio::test]
async fn github_skills_titled_guides_served_vector_matches_published_file() {
    let f = Fixture::new();
    let arguments = json!({"params":{"tools":["projects_create_workspace", "projects_register", "catalog_install"]}});
    let body = response_body(f.call("tool.catalog", arguments.clone()).await);
    crate::served_vectors::published_file(
        "catalog-github-skills-v1",
        "tool-catalog-titled.json",
        vec![format!(
            "  {}",
            json!({
                "case":"titled_guides",
                "request_bytes":json!({"name":"tool.catalog","arguments":arguments}).to_string(),
                "outcome":"response",
                "reply_bytes":String::from_utf8(body).unwrap(),
            })
        )],
    );
}

#[tokio::test]
async fn catalog_selectors_match_contract_vectors() {
    let f = Fixture::new();
    let full = tool_result(f.call("tool.catalog", json!({})).await);
    let ordinary = tool_result(f.call("tool.catalog", json!({"params":{}})).await);
    assert_eq!(ordinary, full);

    // Use real tool names for the crate's catalog-tools.json and catalog-direct.json cases.
    let register = "projects_register";
    let workspace = "projects_create_workspace";
    let install = "catalog_install";
    let accepts: &[(Value, &[&str])] = &[
        (json!({"tools":[install]}), &[install]),
        (json!({"tools":[install, register]}), &[register, install]),
        (
            json!({"tools":[install, workspace, register], "direct":[install, register]}),
            &[register, install],
        ),
        (json!({"tools":[workspace], "direct":[]}), &[]),
        (
            json!({"tools":[install, workspace], "direct":[install, workspace]}),
            &[workspace, install],
        ),
    ];
    for (params, names) in accepts {
        let request = json!({"params":params});
        let selected = tool_result(f.call("tool.catalog", request.clone()).await);
        let expected_tools: Vec<_> = names
            .iter()
            .map(|&name| {
                full["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|tool| tool["name"] == name)
                    .unwrap()
            })
            .collect();
        assert_eq!(selected["tools"], json!(expected_tools), "{params}");
        // A configured reply carries a guide only for a tag one of its
        // tools claims, so the digest covers exactly those guides and
        // digest_only stays consistent with the full answer below.
        let mut guides = serde_json::Map::new();
        if names.iter().any(|name| *name != "catalog_install") {
            guides.insert(
                "entorhinal:agents.create/v1".into(),
                json!({
                    "title": "Projects and workspaces",
                    "summary": "Ask the person to create a workspace or register a project folder.",
                }),
            );
        }
        if names.contains(&"catalog_install") {
            guides.insert(
                "entorhinal:catalog.install/v1".into(),
                json!({
                    "title": "Package installs",
                    "summary": "Prepare, check and install catalog packages for this Fonso, with the person's approval.",
                }),
            );
        }
        if guides.is_empty() {
            assert!(selected.get("capability_guides").is_none(), "{params}");
        } else {
            assert_eq!(selected["capability_guides"], json!(guides), "{params}");
        }
        let answer: CatalogAnswer = serde_json::from_value(selected.clone()).unwrap();
        assert_ne!(selected["catalog_digest"], full["catalog_digest"]);
        let same_tools_request = if names.is_empty() {
            json!({"params":{"tools":[register], "direct":[]}})
        } else {
            json!({"params":{"tools":names}})
        };
        let same_tools = tool_result(f.call("tool.catalog", same_tools_request).await);
        assert_eq!(selected, same_tools, "same served content for {params}");
        let mut digest_only = request;
        digest_only["digest_only"] = json!(true);
        assert_eq!(
            tool_result(f.call("tool.catalog", digest_only).await),
            json!({"generation":answer.generation, "catalog_digest":answer.catalog_digest}),
            "{params}"
        );
    }

    let unserved = "unserved_tool";
    for (params, field) in [
        (json!({"tools":register}), "params.tools"),
        (json!({"tools":[]}), "params.tools"),
        (json!({"tools":[register, false, ""]}), "params.tools[1]"),
        (json!({"tools":[register, ""]}), "params.tools[1]"),
        (json!({"tools":[register, register]}), "params.tools[1]"),
        (json!({"tools":[unserved]}), "params.tools[0]"),
        (json!({"tools":[unserved, false]}), "params.tools[0]"),
        (
            json!({"tools":[register], "direct":register}),
            "params.direct",
        ),
        (json!({"direct":[]}), "params.direct"),
        (
            json!({"tools":[register], "direct":[register, false, ""]}),
            "params.direct[1]",
        ),
        (
            json!({"tools":[register], "direct":[register, ""]}),
            "params.direct[1]",
        ),
        (
            json!({"tools":[register], "direct":[register, register]}),
            "params.direct[1]",
        ),
        (
            json!({"tools":[register], "direct":[workspace, false]}),
            "params.direct[0]",
        ),
    ] {
        let outcome = f.call("tool.catalog", json!({"params":params})).await;
        let HandlerOutcome::ErrorWithDetail { code, detail, .. } = outcome else {
            panic!("expected a refusal with field detail for {params}");
        };
        assert_eq!(code, "invalid_request", "{params}");
        assert_eq!(detail["field"], field, "{params}");
    }
}
