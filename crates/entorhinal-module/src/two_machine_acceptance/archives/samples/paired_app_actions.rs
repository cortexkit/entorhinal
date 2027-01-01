use super::{failures::Prompt, *};
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    door_client::ARCHIVE_PROTECTION,
    fake_door::Effect,
    move_ops::{ABORT, MOVES, STATUS},
    tests::reserved,
    ModuleHandler, RouteBindRequest, RouteHandle,
};
use subc_protocol::scope::{
    FederatedAttributes, FederatedPeerClass, ScopeAttributes, ScopeKind, ScopeStamp,
};

pub(super) const APP: RouteKey = (69, 1);
const PEER: RouteKey = (70, 1);
const FINGERPRINT: &str = "fed-app:test-fingerprint";
const MOVE: &str = "agent.move";
const ASKED_ON_A: &str = "; on ‹computer aaaaaaaa›, asked from ‹Asking desktop›";

fn device_scope(class: FederatedPeerClass) -> ScopeStamp {
    let owner = reserved("callosum");
    let facts = FederatedAttributes::new(
        class,
        "test-fingerprint".into(),
        "test-pair".into(),
        if class == FederatedPeerClass::Phone {
            "Asking phone"
        } else {
            "Asking desktop"
        }
        .into(),
    );
    ScopeStamp::new(owner, "device", 1, ScopeKind::Federated)
        .with_attributes(ScopeAttributes::default().with_federated(Some(facts)))
}

async fn bind_peer(
    machine: &ArchiveMachine,
    key: RouteKey,
    harness: &str,
    scope: Option<ScopeStamp>,
) {
    bind_as(&machine.machine.handler, key, harness, "callosum", scope).await;
}

async fn bind_as(
    handler: &crate::ProjectsHandler,
    key: RouteKey,
    harness: &str,
    module: &str,
    scope: Option<ScopeStamp>,
) {
    let mut request = RouteBindRequest::new(
        RouteHandle::detached(key.0, key.1),
        subc_protocol::RouteTarget::ToolProvider {
            module_id: crate::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(harness, "test"),
    )
    .with_principal(reserved(module));
    if let Some(scope) = scope {
        request = request.with_scope(scope);
    }
    handler.on_bind(&request).await;
}

pub(super) async fn bind_app(machine: &ArchiveMachine) {
    machine
        .machine
        .handler
        .health
        .origin
        .set_daemon(Some(machine.box_id.into()));
    bind_app_handler(&machine.machine.handler).await;
}

async fn bind_app_handler(handler: &crate::ProjectsHandler) {
    bind_as(
        handler,
        APP,
        FINGERPRINT,
        "callosum",
        Some(device_scope(FederatedPeerClass::App)),
    )
    .await;
}

struct Capture(Mutex<Vec<String>>, RouteKey);

impl Default for Capture {
    fn default() -> Self {
        Self(Mutex::default(), APP)
    }
}

#[async_trait]
impl OperatorConfirmer for Capture {
    async fn confirm_operator(
        &self,
        summary: &str,
        key: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert_eq!(key, self.1);
        self.0.lock().unwrap().push(summary.into());
        Ok(())
    }

    async fn confirm_operation(
        &self,
        _: &str,
        _: RouteKey,
        _: &str,
    ) -> Result<(), OperatorConfirmError> {
        panic!("a paired device must not use the trusted local desktop confirmation path");
    }
}

struct ChangeDuringConfirmation<F>(F);

#[async_trait]
impl<F: Fn() + Send + Sync> OperatorConfirmer for ChangeDuringConfirmation<F> {
    async fn confirm_operator(&self, _: &str, key: RouteKey) -> Result<(), OperatorConfirmError> {
        assert_eq!(key, APP);
        (self.0)();
        Ok(())
    }
}

#[tokio::test]
async fn paired_app_actions_declined_archive_never_creates_a_cut() {
    let world = World::new().await;
    let mut a = world.machine(A, SOURCE);
    claim_ready(&a, "held_here").await;
    bind_app(&a).await;
    a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(OperatorConfirmError::Declined));
    let mut records = Records::default();
    refuse(
        &mut records,
        &a,
        APP,
        ARCHIVE,
        json!({"agent_id":AGENT,"request_key":"declined"}),
        "operator_declined",
    )
    .await;
    assert!(world.door.calls().is_empty());
    assert!(a.machine.store().list_agent_moves().unwrap().is_empty());
    ArchiveMachine::close_all([a]).await;
}

async fn archive_cases() -> Vec<u8> {
    let world = World::new().await;
    let mut a = world.machine(A, SOURCE);
    let b = world.machine(B, TARGET);
    claim_ready(&a, "held_here").await;
    claim_ready(&b, "held_elsewhere").await;
    a.publish_node().await;
    b.publish_node().await;
    bind_app(&a).await;
    bind_app(&b).await;
    let mut records = Records::default();
    let ticketless = |key| json!({"agent_id":AGENT,"request_key":key});
    let confirm = Arc::new(Capture::default());
    a.machine.handler.operator_confirmer = confirm.clone();

    refuse(
        &mut records,
        &a,
        APP,
        ARCHIVE,
        archive_request("remote-ticket"),
        "protection_not_remote",
    )
    .await;
    assert_eq!(a.door.protection_reads(), 0);
    refuse(
        &mut records,
        &b,
        APP,
        ARCHIVE,
        ticketless("not-held"),
        "held_elsewhere",
    )
    .await;
    for (effect, code) in [
        (
            Effect::Reply(json!({"protection":"password_required"})),
            "archive_protection_unavailable",
        ),
        (Effect::Refuse("unavailable".into()), "unavailable"),
    ] {
        a.door.script(ARCHIVE_PROTECTION, effect);
        refuse(&mut records, &a, APP, ARCHIVE, ticketless(code), code).await;
    }
    assert!(
        confirm.0.lock().unwrap().is_empty(),
        "preflight must refuse before prompting"
    );
    assert!(a
        .machine
        .store()
        .list_open_agent_moves()
        .unwrap()
        .is_empty());
    assert!(a.door.calls().is_empty());
    assert!(!a.participants["runner"]
        .calls()
        .iter()
        .any(|call| matches!(call, crate::participant_client::Request::Prepare(_))));

    for protection in ["account_keys", "password_required"] {
        a.door.script(
            ARCHIVE_PROTECTION,
            Effect::Reply(json!({"protection":protection})),
        );
        let reply = call(&mut records, &a, APP, TARGETS, json!({"agent_id":AGENT})).await;
        assert_eq!(reply["result"]["protection"], protection, "{reply}");
    }
    for code in ["unavailable", "unknown_method"] {
        a.door
            .script(ARCHIVE_PROTECTION, Effect::Refuse(code.into()));
        let reply = call(&mut records, &a, APP, TARGETS, json!({"agent_id":AGENT})).await;
        assert!(reply["result"]["targets"].is_array(), "{reply}");
        assert!(reply["result"].get("protection").is_none());
    }

    a.door.script(
        ARCHIVE_PROTECTION,
        Effect::Refuse("unknown_operation".into()),
    );
    let cut = admit(
        &mut records,
        &a,
        APP,
        ARCHIVE,
        ticketless("older-engram"),
        "11111111111111111111111111111111",
    )
    .await;
    assert_eq!(
        *confirm.0.lock().unwrap(),
        [format!(
            "archive Fonso \"Archive me\" (\"{AGENT}\"){ASKED_ON_A}"
        )]
    );

    let cancel = json!({"cut_id":cut,"request_key":"cancel"});
    a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(OperatorConfirmError::Declined));
    refuse(
        &mut records,
        &a,
        APP,
        ARCHIVE_CANCEL,
        cancel.clone(),
        "operator_declined",
    )
    .await;
    assert!(a.row(&cut).abort_requested.is_none());
    a.drive_to(&cut, MoveStep::Done).await;
    let status = call(&mut records, &a, APP, ARCHIVE_STATUS, json!({"cut_id":cut})).await;
    assert_eq!(status["result"]["state"]["kind"], "done");
    refuse(
        &mut records,
        &a,
        APP,
        ARCHIVE_CANCEL,
        cancel,
        "cancel_too_late",
    )
    .await;

    let (send, mut received) = mpsc::unbounded_channel();
    let request = json!({"cut_id":cut});
    let outcome = a
        .machine
        .handler
        .serve_watch(
            &Wire(send, Mutex::new(None)),
            &body(ARCHIVE_WATCH, request.clone()),
            APP,
        )
        .await;
    assert!(matches!(outcome, HandlerOutcome::Streamed), "{outcome:?}");
    let frame = received.try_recv().unwrap();
    assert_eq!(frame, status["result"]);
    records.push(&a, APP, ARCHIVE_WATCH, request, "frames", json!([frame]));
    ArchiveMachine::close_all([a, b]).await;
    records.bytes()
}

async fn move_cases() -> Vec<u8> {
    let world = World::new().await;
    let mut a = world.machine(A, &["runner"]);
    let b = world.machine(B, &["runner"]);
    claim_ready(&a, "held_here").await;
    claim_ready(&b, "held_elsewhere").await;
    a.publish_node().await;
    b.publish_node().await;
    bind_app(&a).await;
    bind_app(&b).await;
    let mut records = Records::default();
    let request = |computer, key| json!({"agent_id":AGENT,"to":computer,"request_key":key});
    refuse(
        &mut records,
        &b,
        APP,
        MOVE,
        request(A, "not-held"),
        "not_holder",
    )
    .await;
    refuse(
        &mut records,
        &a,
        APP,
        "agent.restore",
        json!({}),
        "caller_forbidden",
    )
    .await;
    for (error, code) in [
        (OperatorConfirmError::Declined, "operator_declined"),
        (
            OperatorConfirmError::PresenceUnavailableWithReason("timeout"),
            "operator_presence_unavailable",
        ),
    ] {
        a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(error));
        let reply = refuse(&mut records, &a, APP, MOVE, request(B, code), code).await;
        if code == "operator_presence_unavailable" {
            assert_eq!(reply["detail"]["reason"], "timeout");
        }
        assert!(a
            .machine
            .store()
            .list_open_agent_moves()
            .unwrap()
            .is_empty());
    }
    let confirm = Arc::new(Capture::default());
    a.machine.handler.operator_confirmer = confirm.clone();
    let cut = admit(
        &mut records,
        &a,
        APP,
        MOVE,
        request(B, "move"),
        "22222222222222222222222222222222",
    )
    .await;
    assert!(confirm.0.lock().unwrap()[0].ends_with(ASKED_ON_A));

    let status = call(&mut records, &a, APP, STATUS, json!({"cut_id":cut})).await;
    assert_eq!(status["result"]["cut_id"], cut);
    let moves = call(&mut records, &a, APP, MOVES, json!({})).await;
    assert_eq!(moves["result"]["moves"][0]["cut_id"], cut);
    let abort = json!({"cut_id":cut,"request_key":"abort"});
    a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(OperatorConfirmError::Declined));
    refuse(
        &mut records,
        &a,
        APP,
        ABORT,
        abort.clone(),
        "operator_declined",
    )
    .await;
    assert!(a.row(&cut).abort_requested.is_none());
    a.machine.handler.operator_confirmer = confirm.clone();
    let reply = call(&mut records, &a, APP, ABORT, abort).await;
    assert_eq!(reply["result"]["cut_id"], cut, "{reply}");
    assert!(a.row(&cut).abort_requested.is_some());
    assert_eq!(
        confirm.0.lock().unwrap()[1],
        format!("abort move \"{cut}\" for Fonso \"{AGENT}\"{ASKED_ON_A}")
    );
    ArchiveMachine::close_all([a, b]).await;
    records.bytes()
}

async fn folder_cases() -> Vec<u8> {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    a.enable_catalog_log();
    a.publish_node().await;
    bind_app(&a).await;
    let base = a.machine.repo("original", &[]);
    let setup = a.call(DIRECT, "register", json!({"projectId":"pj-paired","name":"Paired project","roots":[base],"label":"paired","requestKey":"paired-project"})).await;
    assert!(matches!(setup, HandlerOutcome::Response(_)), "{setup:?}");
    let root = a.machine.repo("second", &[]);
    let change = json!({"projectId":"pj-paired","root":root});
    let mut records = Records::default();
    records.alias_value(&root, "/holder/second");
    let refused = [
        (
            OperatorConfirmError::Unsupported,
            "operator_presence_unavailable",
        ),
        (OperatorConfirmError::Declined, "operator_declined"),
    ];
    let confirm = Arc::new(Capture::default());
    for (op, roots_before, roots_after) in [("add_root", 1, 2), ("remove_root", 2, 1)] {
        for (error, code) in refused {
            a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(error));
            refuse(&mut records, &a, APP, op, change.clone(), code).await;
            assert_eq!(
                a.machine.store().root_count("pj-paired").unwrap(),
                roots_before
            );
        }
        a.machine.handler.operator_confirmer = confirm.clone();
        let result = call(&mut records, &a, APP, op, change.clone()).await;
        assert_eq!(result["result"]["root"], root, "{result}");
        assert_eq!(
            a.machine.store().root_count("pj-paired").unwrap(),
            roots_after
        );
    }
    let enumeration = a.call(APP, "enumerate", json!({})).await;
    assert!(
        matches!(enumeration, HandlerOutcome::Response(_)),
        "{enumeration:?}"
    );
    let checkout = a.machine.repo("attachment", &[]);
    records.alias_value(&checkout, "/holder/attachment");
    let attached = call(
        &mut records,
        &a,
        APP,
        "attach_root",
        json!({
            "projectId":"pj-paired", "path":checkout, "label":"paired", "requestKey":"paired-attach"
        }),
    )
    .await;
    assert_eq!(
        attached["result"]["folderApprovals"][0]["state"], "approved",
        "{attached}"
    );
    let summaries = confirm.0.lock().unwrap().clone();
    assert_eq!(summaries.len(), 3);
    assert!(summaries[0].starts_with("Add"));
    assert!(summaries[1].starts_with("Remove from"));
    assert!(summaries
        .iter()
        .all(|summary| summary.ends_with(ASKED_ON_A)));
    bind_peer(
        &a,
        PEER,
        "fed-phone:test-fingerprint",
        Some(device_scope(FederatedPeerClass::Phone)),
    )
    .await;
    let phone_confirm = Arc::new(Capture(Mutex::default(), PEER));
    a.machine.handler.operator_confirmer = phone_confirm.clone();
    let checkout = a.machine.repo("phone-attachment", &[]);
    records.alias_value(&checkout, "/holder/phone-attachment");
    let attached = call(
        &mut records,
        &a,
        PEER,
        "attach_root",
        json!({
            "projectId":"pj-paired", "path":checkout, "label":"paired", "requestKey":"phone-attach"
        }),
    )
    .await;
    assert_eq!(
        attached["result"]["folderApprovals"][0]["state"], "approved",
        "{attached}"
    );
    assert_eq!(phone_confirm.0.lock().unwrap().len(), 1);
    ArchiveMachine::close_all([a]).await;
    records.bytes()
}

async fn presence_cases() -> Vec<u8> {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    a.enable_catalog_log();
    a.publish_node().await;
    bind_app(&a).await;
    let base = a.machine.repo("original", &[]);
    let setup = a.call(DIRECT, "register", json!({"projectId":"pj-paired","name":"Paired project","roots":[base],"requestKey":"paired-project"})).await;
    assert!(matches!(setup, HandlerOutcome::Response(_)), "{setup:?}");
    let root = a.machine.repo("second", &[]);
    let change = json!({"projectId":"pj-paired","root":root});
    let mut records = Records::default();
    records.alias_value(&root, "/holder/second");
    for (error, reason) in [
        (
            OperatorConfirmError::PresenceUnavailableWithReason("no_key"),
            "no_key",
        ),
        (
            OperatorConfirmError::PresenceUnavailableWithReason("not_connected"),
            "not_connected",
        ),
        (
            OperatorConfirmError::PresenceUnavailableWithReason("withdrawn"),
            "withdrawn",
        ),
    ] {
        a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(error));
        let reply = refuse(
            &mut records,
            &a,
            APP,
            "add_root",
            change.clone(),
            "operator_presence_unavailable",
        )
        .await;
        assert_eq!(reply["detail"]["reason"], reason);
        assert_eq!(
            a.machine.store().root_count("pj-paired").unwrap(),
            1,
            "a presence refusal must add no root"
        );
    }
    ArchiveMachine::close_all([a]).await;
    records.bytes()
}

async fn project_placement_cases() -> Vec<u8> {
    let world = World::new().await;
    world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
    let mut a = world.machine(A, &[]);
    a.enable_catalog_log();
    a.publish_node().await;
    bind_app(&a).await;
    let confirm = Arc::new(Capture::default());
    a.machine.handler.operator_confirmer = confirm.clone();
    let mut records = Records::default();
    let root = a.machine.repo("field-notes", &[]);
    let workspace_root = a.machine.repo("garden", &[]);
    records.alias_value(&root, "/holder/field-notes");
    records.alias_value(&workspace_root, "/holder/garden");

    let folder = call(&mut records, &a, APP, "register", json!({
        "projectId":"pj-field-notes","name":"Field Notes","roots":[root],"requestKey":"field-notes",
    })).await;
    assert_eq!(folder["result"]["roots"], json!([root]));
    assert_eq!(folder["result"]["folderApprovals"][0]["state"], "approved");
    let first = call(
        &mut records,
        &a,
        APP,
        "register",
        json!({
            "projectId":"pj-planting","name":"Planting Plan","roots":[],"requestKey":"planting",
        }),
    )
    .await;
    assert_eq!(first["result"]["roots"], json!([]));
    assert!(first["result"].get("workspaceId").is_none());
    let placed = call(&mut records, &a, APP, "assign_workspace", json!({
        "projectId":"pj-planting","workspaceId":"wk-garden","workspaceName":"Garden","requestKey":"planting-place",
    })).await;
    assert_eq!(placed["result"]["workspaceId"], "wk-garden");
    assert_eq!(
        a.machine.store().enumerate(None).unwrap().workspaces[0].name,
        "Garden"
    );

    let set = call(
        &mut records,
        &a,
        APP,
        "set_workspace_root",
        json!({
            "workspaceId":"wk-garden","root":workspace_root,"requestKey":"garden-root-set",
        }),
    )
    .await;
    assert_eq!(set["result"]["root"], workspace_root);
    assert_eq!(set["result"]["approval"]["state"], "approved");
    let cleared = call(
        &mut records,
        &a,
        APP,
        "set_workspace_root",
        json!({
            "workspaceId":"wk-garden","root":null,"requestKey":"garden-root-clear",
        }),
    )
    .await;
    assert!(cleared["result"]["root"].is_null());
    assert!(cleared["result"].get("approval").is_none());
    let unplaced = call(
        &mut records,
        &a,
        APP,
        "assign_workspace",
        json!({
            "projectId":"pj-planting","workspaceId":null,"requestKey":"planting-unplace",
        }),
    )
    .await;
    assert!(unplaced["result"]["workspaceId"].is_null());
    let summaries = confirm.0.lock().unwrap().clone();
    assert_eq!(summaries.len(), 6);
    assert!(summaries[2].contains("new workspace \"Garden\" (\"wk-garden\")"));
    assert!(summaries[4].starts_with("Clear the root of workspace \"Garden\""));
    assert!(summaries[5].starts_with("Take project \"Planting Plan\""));
    assert!(summaries
        .iter()
        .all(|summary| summary.ends_with(ASKED_ON_A)));
    ArchiveMachine::close_all([a]).await;
    records.bytes()
}

async fn project_placement_refusals() -> Vec<u8> {
    let world = World::new().await;
    world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
    let mut a = world.machine(A, &[]);
    a.enable_catalog_log();
    a.publish_node().await;
    bind_app(&a).await;
    let mut records = Records::default();
    let request = json!({"projectId":"pj-declined","name":"A Project","roots":[]});
    for (error, code) in [
        (OperatorConfirmError::Declined, "operator_declined"),
        (
            OperatorConfirmError::PresenceUnavailableWithReason("no_key"),
            "operator_presence_unavailable",
        ),
    ] {
        a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(error));
        let reply = refuse(&mut records, &a, APP, "register", request.clone(), code).await;
        if code == "operator_presence_unavailable" {
            assert_eq!(reply["detail"]["reason"], "no_key");
        }
    }
    let scope = ScopeStamp::new(reserved("callosum"), "device", 1, ScopeKind::Federated);
    bind_peer(&a, PEER, FINGERPRINT, Some(scope)).await;
    refuse(
        &mut records,
        &a,
        PEER,
        "register",
        request,
        "write_not_permitted",
    )
    .await;
    assert!(a
        .machine
        .store()
        .enumerate(None)
        .unwrap()
        .projects
        .is_empty());
    ArchiveMachine::close_all([a]).await;
    records.bytes()
}

async fn paired_presence_refusal(error: OperatorConfirmError, reason: &str) {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    a.enable_catalog_log();
    a.publish_node().await;
    bind_app(&a).await;
    let base = a.machine.repo("original", &[]);
    let setup = a.call(DIRECT, "register", json!({"projectId":"pj-paired","name":"Paired project","roots":[base],"requestKey":"paired-project"})).await;
    assert!(matches!(setup, HandlerOutcome::Response(_)), "{setup:?}");
    let root = a.machine.repo("second", &[]);
    a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(error));
    let mut records = Records::default();
    let reply = refuse(
        &mut records,
        &a,
        APP,
        "add_root",
        json!({"projectId":"pj-paired","root":root}),
        "operator_presence_unavailable",
    )
    .await;
    assert_eq!(reply["detail"]["reason"], reason, "{reply}");
    assert_eq!(
        a.machine.store().root_count("pj-paired").unwrap(),
        1,
        "a presence refusal must add no root"
    );
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn paired_app_actions_presence_no_key_refuses_with_reason() {
    paired_presence_refusal(
        OperatorConfirmError::PresenceUnavailableWithReason("no_key"),
        "no_key",
    )
    .await;
}

#[tokio::test]
async fn paired_app_actions_presence_not_connected_refuses_with_reason() {
    paired_presence_refusal(
        OperatorConfirmError::PresenceUnavailableWithReason("not_connected"),
        "not_connected",
    )
    .await;
}

#[tokio::test]
async fn paired_app_actions_presence_withdrawn_refuses_with_reason() {
    paired_presence_refusal(
        OperatorConfirmError::PresenceUnavailableWithReason("withdrawn"),
        "withdrawn",
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn paired_app_actions_served_vectors() {
    verify_in(
        "../../test-vectors/paired-app-actions-v1",
        BTreeMap::from([
            ("archive.json", archive_cases().await),
            ("folders.json", folder_cases().await),
            ("move.json", move_cases().await),
            ("presence.json", presence_cases().await),
            (
                "project-placement-refusals-v1.1.json",
                project_placement_refusals().await,
            ),
            (
                "project-placement-v1.1.json",
                project_placement_cases().await,
            ),
        ]),
    );
}

#[tokio::test]
async fn paired_app_actions_rootless_registration_confirms_on_asking_route() {
    let world = World::new().await;
    world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
    let mut a = world.machine(A, &[]);
    a.enable_catalog_log();
    a.publish_node().await;
    bind_app(&a).await;
    let confirm = Arc::new(Capture::default());
    a.machine.handler.operator_confirmer = confirm.clone();
    let reply = a
        .call(
            APP,
            "register",
            json!({"projectId":"pj-rootless","name":"Rootless","roots":[],"requestKey":"paired-rootless"}),
        )
        .await;
    assert!(matches!(reply, HandlerOutcome::Response(_)), "{reply:?}");
    let summaries = confirm.0.lock().unwrap().clone();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].ends_with(ASKED_ON_A));
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn phone_creation_publishes_workspace_and_project_in_one_shared_entry() {
    let world = World::new().await;
    world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
    let mut a = world.machine(A, &[]);
    a.enable_catalog_log();
    a.publish_node().await;
    a.machine.handler.health.origin.set_daemon(Some(A.into()));
    bind_peer(
        &a,
        APP,
        "fed-phone:test-fingerprint",
        Some(device_scope(FederatedPeerClass::Phone)),
    )
    .await;
    let confirm = Arc::new(Capture::default());
    a.machine.handler.operator_confirmer = confirm.clone();
    let store = a.machine.store();
    let before = store.identity_log_status().unwrap().last_applied_position;
    let mut params = json!({"projectId":"pj-phone-shared","name":"Shared project","roots":[],"workspace":{"name":"Shared workspace"},"requestKey":"phone-shared"});
    let reply =
        crate::tool_provider::tests::response_body(a.call(APP, "register", params.clone()).await);
    let result: Value = serde_json::from_slice(&reply).unwrap();
    let id = result["result"]["workspaceId"].as_str().unwrap();
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        before + 1
    );
    let rows =
        crate::tool_provider::tests::response_body(a.call(DIRECT, "enumerate", json!({})).await);
    let rows: Value = serde_json::from_slice(&rows).unwrap();
    assert!(
        rows["result"]["workspaces"]
            .as_array()
            .unwrap()
            .iter()
            .any(|workspace| workspace["workspaceId"] == id
                && workspace["name"] == "Shared workspace")
    );
    assert!(rows["result"]["projects"]
        .as_array()
        .unwrap()
        .iter()
        .any(|project| project["workspaceId"] == id && project["projectId"] == "pj-phone-shared"));
    params["name"] = json!(" Shared project ");
    params["workspace"]["name"] = json!(" Shared workspace ");
    assert_eq!(
        crate::tool_provider::tests::response_body(a.call(APP, "register", params.clone()).await),
        reply
    );
    params["workspace"]["name"] = json!("  ");
    let conflict = a.call(APP, "register", params).await;
    assert_eq!(
        crate::served_vectors::refusal(conflict)["code"],
        "request_key_conflict"
    );

    let workspace_op = crate::record_creation::WORKSPACE;
    let params = json!({"name":"An empty workspace","requestKey":"phone-shared-workspace"});
    let reply =
        crate::tool_provider::tests::response_body(a.call(APP, workspace_op, params.clone()).await);
    let mut retry = params;
    retry["name"] = json!("  An empty workspace  ");
    assert_eq!(
        crate::tool_provider::tests::response_body(a.call(APP, workspace_op, retry.clone()).await),
        reply
    );
    retry["name"] = json!("A different workspace");
    let conflict = a.call(APP, workspace_op, retry).await;
    assert_eq!(
        crate::served_vectors::refusal(conflict)["code"],
        "request_key_conflict"
    );
    assert_eq!(confirm.0.lock().unwrap().len(), 2);
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        before + 2
    );
    drop(store);
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn paired_app_actions_project_writes_refuse_unattested_routes_and_invalid_changes() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let confirm = Arc::new(Capture::default());
    a.machine.handler.operator_confirmer = confirm.clone();
    let methods = [
        (
            "register",
            json!({"projectId":"invalid-id","name":"Invalid","roots":[]}),
        ),
        (
            "assign_workspace",
            json!({"projectId":"pj-missing","workspaceId":"wk-garden"}),
        ),
        (
            "set_workspace_root",
            json!({"workspaceId":"wk-missing","root":null}),
        ),
    ];
    // The harness and a federated scope alone do not attest a paired app.
    let claimless = ScopeStamp::new(reserved("callosum"), "device", 1, ScopeKind::Federated);
    bind_peer(&a, PEER, FINGERPRINT, Some(claimless)).await;
    let module_route = (PEER.0 + 1, PEER.1);
    let module_stamp = ScopeStamp::new(reserved("prefrontal"), "device", 1, ScopeKind::Federated)
        .with_attributes(device_scope(FederatedPeerClass::App).attributes);
    bind_as(
        &a.machine.handler,
        module_route,
        FINGERPRINT,
        "prefrontal",
        Some(module_stamp),
    )
    .await;
    for route in [PEER, module_route] {
        for (method, params) in &methods {
            let reply = a.call(route, method, params.clone()).await;
            assert!(
                matches!(&reply, HandlerOutcome::Error { code, .. } if code == "write_not_permitted"),
                "{method}: {reply:?}"
            );
        }
    }
    bind_app(&a).await;
    let generation = a.machine.store().generation().unwrap();
    for ((method, params), code) in
        methods
            .into_iter()
            .zip(["reserved_project_id_namespace", "not_found", "not_found"])
    {
        let reply = a.call(APP, method, params).await;
        assert_eq!(
            crate::served_vectors::refusal(reply)["code"],
            code,
            "{method}"
        );
    }
    assert!(confirm.0.lock().unwrap().is_empty());
    assert_eq!(a.machine.store().generation().unwrap(), generation);
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test(start_paused = true)]
async fn paired_app_actions_assignment_refuses_a_workspace_created_during_confirmation() {
    let mut a = Machine::new("paired-stale-assignment");
    a.call(
        "register",
        json!({"projectId":"pj-planting","name":"Planting Plan"}),
    )
    .await
    .unwrap();
    bind_app_handler(&a.handler).await;
    let store = a.store();
    let writer = a.handler.writer.clone();
    a.handler.operator_confirmer = Arc::new(ChangeDuringConfirmation(move || {
        let _lock = writer
            .try_lock()
            .expect("prompt must leave the writer unlocked");
        store
            .with_principal("test")
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: "wk-garden".into(),
                    name: "Another Garden".into(),
                },
                701,
            )
            .unwrap();
    }));
    let reply = a.bytes_on(APP, "assign_workspace", json!({
        "projectId":"pj-planting","workspaceId":"wk-garden","workspaceName":"Garden","requestKey":"stale-placement",
    })).await;
    assert_eq!(reply.unwrap_err(), "operator_approval_stale");
    let state = a.store().enumerate(None).unwrap();
    assert!(state.projects[0].workspace_id.is_none());
    assert_eq!(state.workspaces[0].name, "Another Garden");
    a.handler.operator_confirmer = Arc::new(crate::agent_ops::tests::Yes);
    a.close().await;
}

#[tokio::test(start_paused = true)]
async fn paired_app_actions_clear_root_refuses_a_root_changed_during_confirmation() {
    let mut a = Machine::new("paired-stale-clear");
    a.call(
        "register",
        json!({"projectId":"pj-planting","name":"Planting Plan","workspaceId":"wk-garden"}),
    )
    .await
    .unwrap();
    let root = a.repo("original-root", &[]);
    let replacement = a.repo("replacement-root", &[]);
    a.call(
        "set_workspace_root",
        json!({"workspaceId":"wk-garden","root":root}),
    )
    .await
    .unwrap();
    bind_app_handler(&a.handler).await;
    let store = a.store();
    let new_root = replacement.clone();
    let writer = a.handler.writer.clone();
    a.handler.operator_confirmer = Arc::new(ChangeDuringConfirmation(move || {
        let _lock = writer
            .try_lock()
            .expect("prompt must leave the writer unlocked");
        store
            .set_workspace_root(entorhinal_core::SetWorkspaceRootRequest {
                workspace_id: "wk-garden".into(),
                root: Some(new_root.clone()),
                ..Default::default()
            })
            .unwrap();
    }));
    let reply = a
        .bytes_on(
            APP,
            "set_workspace_root",
            json!({
                "workspaceId":"wk-garden","root":null,"requestKey":"stale-clear",
            }),
        )
        .await;
    assert_eq!(reply.unwrap_err(), "operator_approval_stale");
    let state = a.store().enumerate(None).unwrap();
    assert_eq!(
        state.workspaces[0].root.as_deref(),
        Some(replacement.as_str())
    );
    a.handler.operator_confirmer = Arc::new(crate::agent_ops::tests::Yes);
    a.close().await;
}

#[tokio::test]
async fn paired_app_actions_flow_scope_and_computer_status() {
    use subc_protocol::scope::RemoteClaim;
    let world = World::new().await;
    let a = world.machine(A, &[]);
    for scope in [None, Some(device_scope(FederatedPeerClass::Phone))] {
        bind_peer(&a, APP, FINGERPRINT, scope).await;
        let reply = a.call(APP, ARCHIVE, archive_request("wrong-scope")).await;
        assert!(matches!(reply, HandlerOutcome::Error { code, .. } if code == "caller_forbidden"));
    }
    bind_peer(
        &a,
        APP,
        "unrelated-harness",
        Some(device_scope(FederatedPeerClass::App)),
    )
    .await;
    let reply = a.call(APP, ARCHIVE, archive_request("trusted-scope")).await;
    assert!(matches!(reply, HandlerOutcome::Error { code, .. } if code == "protection_not_remote"));
    let mut scope = device_scope(FederatedPeerClass::Computer);
    scope.attributes.federated.as_mut().unwrap().remote_claim =
        Some(RemoteClaim::flow("fl-remote", 1, "install", "a".repeat(64)));
    bind_peer(&a, PEER, "unrelated-harness", Some(scope)).await;
    let status = a.call(PEER, "hub.move_status", json!({})).await;
    assert!(matches!(status, HandlerOutcome::Response(_)), "{status:?}");
    let blocked = a.call(PEER, "agent.where", json!({"agent_id":AGENT})).await;
    assert!(matches!(blocked, HandlerOutcome::Error { code, .. } if code == "caller_forbidden"));

    bind_peer(
        &a,
        APP,
        FINGERPRINT,
        Some(crate::tests::flow_stamp(Some("fl-local"))),
    )
    .await;
    for op in [
        MOVE,
        ABORT,
        ARCHIVE,
        ARCHIVE_CANCEL,
        "add_root",
        "remove_root",
        "register",
        "assign_workspace",
        "set_workspace_root",
    ] {
        let blocked = a.call(APP, op, json!({})).await;
        assert!(
            matches!(&blocked, HandlerOutcome::Error { code, .. } if code == "flow_scope_not_admitted"),
            "{op}: {blocked:?}"
        );
    }
    ArchiveMachine::close_all([a]).await;
}
