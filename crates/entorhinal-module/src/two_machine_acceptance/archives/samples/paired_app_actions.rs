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

const APP: RouteKey = (69, 1);
const PEER: RouteKey = (70, 1);
const FINGERPRINT: &str = "fed-app:test-fingerprint";
const MOVE: &str = "agent.move";

fn device_scope(class: FederatedPeerClass) -> ScopeStamp {
    let owner = reserved("callosum");
    let facts = FederatedAttributes::new(
        class,
        "test-fingerprint".into(),
        "test-pair".into(),
        "Asking desktop".into(),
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
    let mut request = RouteBindRequest::new(
        RouteHandle::detached(key.0, key.1),
        subc_protocol::RouteTarget::ToolProvider {
            module_id: crate::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(harness, "test"),
    )
    .with_principal(reserved("callosum"));
    if let Some(scope) = scope {
        request = request.with_scope(scope);
    }
    machine.machine.handler.on_bind(&request).await;
}

async fn bind_app(machine: &ArchiveMachine) {
    bind_peer(
        machine,
        APP,
        FINGERPRINT,
        Some(device_scope(FederatedPeerClass::App)),
    )
    .await;
}

#[derive(Default)]
struct Capture(Mutex<Vec<String>>);

#[async_trait]
impl OperatorConfirmer for Capture {
    async fn confirm_operator(
        &self,
        summary: &str,
        key: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert_eq!(key, APP);
        self.0.lock().unwrap().push(summary.into());
        Ok(())
    }

    async fn confirm_operation(
        &self,
        _: &str,
        _: RouteKey,
        _: &str,
    ) -> Result<(), OperatorConfirmError> {
        panic!("a paired desktop must not use the trusted local desktop confirmation path");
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
            "archive agent \"Archive me\" (\"{AGENT}\"); asked from ‹Asking desktop›"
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
    assert!(confirm.0.lock().unwrap()[0].ends_with("; asked from ‹Asking desktop›"));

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
        format!("abort move \"{cut}\" for agent \"{AGENT}\"; asked from ‹Asking desktop›")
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
    let setup = a.call(DIRECT, "register", json!({"projectId":"pj-paired","name":"Paired project","roots":[base],"requestKey":"paired-project"})).await;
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
    let summaries = confirm.0.lock().unwrap().clone();
    assert_eq!(summaries.len(), 2);
    assert!(summaries[0].starts_with("Add"));
    assert!(summaries[1].starts_with("Remove from"));
    assert!(summaries
        .iter()
        .all(|summary| summary.ends_with("; asked from ‹Asking desktop›")));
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
        ]),
    );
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
    ] {
        let blocked = a.call(APP, op, json!({})).await;
        assert!(
            matches!(&blocked, HandlerOutcome::Error { code, .. } if code == "flow_scope_not_admitted"),
            "{op}: {blocked:?}"
        );
    }
    ArchiveMachine::close_all([a]).await;
}
