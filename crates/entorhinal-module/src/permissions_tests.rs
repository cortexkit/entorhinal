use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    tests::{reserved, scratch_descriptor},
    RouteAdmission,
};
use async_trait::async_trait;
use entorhinal_core::{
    agent::consent::{AuditRow, Authorization, GrantClass, StandingGrant},
    RegisterRequest, RegistryStore,
};
use std::{
    future::Future,
    path::PathBuf,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use subc_client_rs::HandlerOutcome;

const ROUTE: RouteKey = (170, 1);

struct Prompt {
    answer: Result<(), OperatorConfirmError>,
    calls: Mutex<Vec<String>>,
}
#[async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.calls.lock().unwrap().push(summary.into());
        self.answer
    }
}

struct Fixture {
    root: PathBuf,
    handler: ProjectsHandler,
    prompt: Arc<Prompt>,
    agents: Vec<String>,
}
impl Fixture {
    fn new(answer: Result<(), OperatorConfirmError>) -> Self {
        let (root, descriptor) = scratch_descriptor("permissions");
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        store
            .register(RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "Project".into(),
                workspace_id: Some("W".into()),
                ..Default::default()
            })
            .unwrap();
        let agents = ["assistant", "head"].into_iter().map(|role| {
            let body = store.agent_mutation("agent.create", json!({
                "name":role,"role":role,"tag":"test","project_id":if role == "head" { Some("pj-P") } else { None },
                "request_key":role,
            }), 100).unwrap();
            serde_json::from_slice::<Value>(&body).unwrap()["result"]["agent"]["agent_id"].as_str().unwrap().into()
        }).collect();
        let prompt = Arc::new(Prompt {
            answer,
            calls: Mutex::new(vec![]),
        });
        let mut handler = ProjectsHandler::with_runtime("permissions-test".into(), || 100);
        handler.operator_confirmer = prompt.clone();
        *handler.store.lock().unwrap() = Some(store);
        let f = Self {
            root,
            handler,
            prompt,
            agents,
        };
        f.bind(Some(Principal::Direct));
        f
    }
    fn bind(&self, principal: Option<Principal>) {
        self.handler
            .route_admissions()
            .insert(ROUTE, RouteAdmission::from_bind(principal, None));
    }
    fn store(&self) -> RegistryStore {
        self.handler.with_store(|s| Ok(s.clone())).unwrap()
    }
    fn grant(&self, id: &str, holder: usize) -> String {
        self.store()
            .consent_transaction(|tx| {
                tx.put_grant(&StandingGrant {
                    id: id.into(),
                    holder_agent_id: self.agents[holder].clone(),
                    scope_id: "W".into(),
                    class: GrantClass::RegisterProject,
                    granted_at_ms: 1000000,
                    card_ref: "el_3".into(),
                    revoked_at_ms: None,
                })
            })
            .unwrap()
    }
    async fn call(&self, method: &str, params: Value) -> HandlerOutcome {
        self.handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                ROUTE,
            )
            .await
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}
fn result(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Response(body) => {
            serde_json::from_slice::<Value>(&body).unwrap()["result"].clone()
        }
        other => panic!("expected result, got {other:?}"),
    }
}
fn error(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Error { code, message }
        | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            json!({"code":code,"message":message})
        }
        other => panic!("expected error, got {other:?}"),
    }
}
fn vector(name: &str) -> Value {
    let text = match name {
        "list" => include_str!("../tests/fixtures/permissions-v1/provider-list.json"),
        "upgrade" => {
            include_str!("../tests/fixtures/permissions-v1/provider-list-after-upgrade.json")
        }
        "revoked" => include_str!("../tests/fixtures/permissions-v1/provider-revoke-revoked.json"),
        "not_found" => {
            include_str!("../tests/fixtures/permissions-v1/provider-revoke-not-found.json")
        }
        "refused" => {
            include_str!("../tests/fixtures/permissions-v1/provider-revoke-refused-agent.json")
        }
        _ => panic!("unknown vector"),
    };
    serde_json::from_str(text).unwrap()
}

#[tokio::test]
async fn provider_vectors_list_scopes_filter_and_show_replacement_grant() {
    let f = Fixture::new(Ok(()));
    f.bind(Some(reserved("cingulate")));
    f.grant("grt_01", 0);
    // Use the shared permission shape, with Entorhinal's registration scope.
    let mut row = vector("list")["reply"]["grants"][2].clone();
    row["id"] = json!("grt_01");
    row["agent_id"] = json!(f.agents[0]);
    row["holder"]["agent_id"] = json!(f.agents[0]);
    row["module"] = json!("entorhinal");
    row["scope"] = json!("workspace_projects");
    row["subject_label"] = json!("W");
    row["scope_label"] = json!("register projects in workspace \"W\"");
    let mut expected = vec![row];
    assert_eq!(
        result(f.call(LIST, json!({})).await),
        json!({"grants":expected})
    );
    assert_eq!(
        result(f.call(LIST, json!({"agent_id":f.agents[1]})).await),
        json!({"grants":[]})
    );
    assert_eq!(
        result(f.call(LIST, json!({"agent_id":"unknown"})).await),
        json!({"grants":[]})
    );
    let upgraded = vector("upgrade")["reply"]["grants"][0].clone();
    let replacement_id = f
        .store()
        .consent_transaction(|tx| {
            tx.put_grant(&StandingGrant {
                id: "replacement-id".into(),
                holder_agent_id: f.agents[0].clone(),
                class: GrantClass::RegisterProject,
                scope_id: "W".into(),
                granted_at_ms: upgraded["granted_at_ms"].as_i64().unwrap(),
                card_ref: upgraded["card_ref"].as_str().unwrap().into(),
                revoked_at_ms: None,
            })
        })
        .unwrap();
    assert_eq!(replacement_id, "replacement-id");
    expected[0]["id"] = json!("replacement-id");
    expected[0]["granted_at_ms"] = upgraded["granted_at_ms"].clone();
    expected[0]["card_ref"] = upgraded["card_ref"].clone();
    assert_eq!(
        result(f.call(LIST, json!({"agent_id":f.agents[0]})).await),
        json!({"grants":expected})
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn provider_admission_precedes_decode_and_never_prompts() {
    let f = Fixture::new(Ok(()));
    f.grant("grt_01", 0);
    let before = f.store().generation().unwrap();
    for principal in [
        None,
        Some(reserved("plexus")),
        Some(reserved("callosum")),
        Some(reserved("prefrontal")),
        Some(Principal::Unverified),
    ] {
        f.bind(principal);
        for method in [LIST, REVOKE] {
            assert_eq!(
                error(f.call(method, json!({"invalid":true})).await),
                vector("refused")["error"]
            );
        }
    }
    // An agent-stamped route cannot revoke even its own grant.
    let stamp = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":"plexus"}, "ref":"head:alf", "scope_epoch":1,
        "kind":"head", "attributes":{"agent_id":f.agents[0]}, "owner_authorized":true,
    }))
    .unwrap();
    f.handler.route_admissions().insert(
        ROUTE,
        RouteAdmission::from_bind(Some(reserved("plexus")), Some(&stamp)),
    );
    assert_eq!(
        error(f.call(REVOKE, vector("refused")["request"].clone()).await),
        vector("refused")["error"]
    );
    assert_eq!(f.store().generation().unwrap(), before);
    assert!(f
        .store()
        .covering_consent_grant(&f.agents[0], GrantClass::RegisterProject, "W")
        .unwrap()
        .is_some());
    for principal in [Principal::Direct, reserved("cingulate")] {
        f.bind(Some(principal.clone()));
        assert_eq!(
            result(f.call(LIST, json!({})).await)["grants"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn provider_revoke_vectors_are_idempotent_local_and_prompt_free() {
    let f = Fixture::new(Err(OperatorConfirmError::Declined));
    f.grant("grt_03", 0);
    let before = f.store().agent_changes(0, None).unwrap();
    let journal = f.store().generation().unwrap();
    for principal in [Principal::Direct, reserved("cingulate")] {
        f.bind(Some(principal.clone()));
        {
            // Permission reads remain independent of the shared writer.
            let _writer = f.handler.writer.lock().await;
            let read = f.call(LIST, json!({}));
            let mut read = std::pin::pin!(read);
            assert!(matches!(
                read.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(_)
            ));
        }
        let v = vector("revoked");
        let outcome = f.call(REVOKE, v["request"].clone()).await;
        let wanted = if principal == Principal::Direct {
            v["reply"].clone()
        } else {
            vector("not_found")["reply"].clone()
        };
        assert_eq!(result(outcome), wanted);
    }
    assert_eq!(
        result(f.call(REVOKE, vector("not_found")["request"].clone()).await),
        vector("not_found")["reply"]
    );
    assert_eq!(result(f.call(LIST, json!({})).await), json!({"grants":[]}));
    assert_eq!(
        f.store().agent_changes(0, None).unwrap().entries.len(),
        before.entries.len()
    );
    assert_eq!(f.store().generation().unwrap(), journal);
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn revoke_during_shared_sql_answers_within_four_seconds_without_stalling_reads() {
    use subc_client_rs::ModuleHandler;
    async fn finish<F: Future>(future: F) -> F::Output {
        tokio::pin!(future);
        loop {
            tokio::select! {
                result = &mut future => return result,
                () = tokio::task::yield_now() => {},
            }
        }
    }
    assert_eq!(tokio::runtime::Handle::current().metrics().num_workers(), 1);
    let f = Fixture::new(Err(OperatorConfirmError::Declined));
    f.grant("grt_03", 0);
    let store = f.store();
    let writer = f.handler.writer.clone().lock_owned().await;
    let (ready_tx, mut ready_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let sql = tokio::task::spawn_blocking(move || {
        let _writer = writer;
        store
            .apply_entry("test.held", "{}", "test", None, |_| {
                let _ = ready_tx.send(());
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    while ready_rx.try_recv().is_err() {
        tokio::task::yield_now().await;
    }
    let request = vector("revoked")["request"].clone();
    let mut revoke = Box::pin(f.call(REVOKE, request.clone()));
    assert!(revoke
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    let mut health = std::pin::pin!(f.handler.health());
    assert!(health
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready());
    for method in [LIST, "agent.fleet_identity", "enumerate"] {
        let mut read = std::pin::pin!(f.call(method, json!({})));
        assert!(
            matches!(
                read.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(HandlerOutcome::Response(_))
            ),
            "{method} waited for SQL"
        );
    }
    tokio::time::advance(std::time::Duration::from_millis(4_001)).await;
    let answer = revoke
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    // Release before asserting so an intentionally broken deadline cannot leave
    // a blocking worker alive when the test runtime shuts down.
    release_tx.send(()).unwrap();
    while !sql.is_finished() {
        tokio::task::yield_now().await;
    }
    sql.await.unwrap();
    assert!(
        matches!(answer, Poll::Ready(HandlerOutcome::Error { ref code, ref message }) if code == "unavailable" && message.contains("shared write is in progress")),
        "{answer:?}"
    );
    drop(revoke);
    assert_eq!(
        result(finish(f.call(REVOKE, request.clone())).await)["outcome"],
        "revoked"
    );
    assert_eq!(
        result(finish(f.call(REVOKE, request)).await)["outcome"],
        "not_found"
    );
}

#[tokio::test]
async fn publisher_revoke_is_off_runtime_persisted_and_audits_the_request_principal() {
    use entorhinal_core::catalog_grants::{Operation, PublisherGrant};
    assert_eq!(tokio::runtime::Handle::current().metrics().num_workers(), 1);
    let f = Fixture::new(Err(OperatorConfirmError::Declined));
    let store = f.store();
    let grant = PublisherGrant {
        id: "pg_revoke".into(),
        publisher_fingerprint: "ab".repeat(32),
        operation: Operation::Install,
        placement_agent_id: f.agents[0].clone(),
        ceiling: vec![],
        card_ref: None,
        granted_at_ms: 99,
        revoked_at_ms: None,
    };
    store
        .insert_publisher_grant(&grant, &json!({"kind":"direct"}))
        .unwrap();
    let principal = reserved("cingulate");
    f.bind(Some(principal.clone()));
    for (id, expected) in [
        ("pg_revoke", "revoked"),
        ("pg_revoke", "not_found"),
        ("pg_unknown", "not_found"),
    ] {
        assert_eq!(
            result(f.call(REVOKE, json!({"id":id})).await)["outcome"],
            expected
        );
    }
    assert_eq!(
        store.publisher_grants().unwrap()[0].revoked_at_ms,
        Some(100)
    );
    let audit = store.catalog_audit().unwrap();
    assert_eq!(audit.len(), 2);
    assert_eq!(audit[1]["detail"]["principal"], json!(principal));
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn provider_drops_grants_when_holder_or_subject_ends() {
    for end in ["holder", "workspace"] {
        let f = Fixture::new(Ok(()));
        let id = "workspace-grant";
        f.grant(id, 0);
        assert_eq!(
            result(f.call(LIST, json!({})).await)["grants"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        match end {
            "holder" => {
                f.store()
                    .agent_mutation(
                        "agent.dispose",
                        json!({"agent_id":f.agents[0],"request_key":"end"}),
                        200,
                    )
                    .unwrap();
            }
            // Inject an absent subject while deliberately retaining its grant
            // and former dependents. Retained local rows must not grant authority.
            _ => {
                rusqlite::Connection::open(f.root.join("store.db"))
                    .unwrap()
                    .execute_batch(
                        "PRAGMA foreign_keys=OFF; DELETE FROM workspace WHERE workspace_id='W';",
                    )
                    .unwrap();
            }
        }
        assert_eq!(result(f.call(LIST, json!({})).await), json!({"grants":[]}));
        assert_eq!(
            result(f.call(REVOKE, json!({"id":id})).await),
            vector("not_found")["reply"]
        );
    }
}

#[tokio::test]
async fn audit_admission_is_operator_or_callosum_only_before_decode() {
    let f = Fixture::new(Ok(()));
    for principal in [
        None,
        Some(Principal::Unverified),
        Some(reserved("cingulate")),
        Some(reserved("prefrontal")),
        Some(reserved("plexus")),
    ] {
        f.bind(principal);
        assert_eq!(
            error(f.call(AUDIT, json!({"invalid":true})).await)["code"],
            "audit_operator_required"
        );
    }
    for principal in [Principal::Direct, reserved("callosum")] {
        f.bind(Some(principal));
        assert_eq!(result(f.call(AUDIT, json!({})).await), json!({"rows":[]}));
        for params in [
            json!({"limit":0}),
            json!({"limit":201}),
            json!({"cursor":"bad"}),
            json!({"since_ms":"10"}),
            json!({"unknown":true}),
        ] {
            assert_eq!(
                error(f.call(AUDIT, params).await)["code"],
                "invalid_request"
            );
        }
    }
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn audit_wire_pages_tied_timestamps_once_with_inclusive_since() {
    let f = Fixture::new(Ok(()));
    f.store()
        .consent_transaction(|tx| {
            for time_ms in [9, 10, 10, 10, 11] {
                tx.append_audit(&AuditRow {
                    row_id: 0,
                    time_ms,
                    agent_id: f.agents[0].clone(),
                    action: "projects_register".into(),
                    target: json!({"workspace_id":"W"}),
                    authorization: Authorization::Grant {
                        id: "grant1".into(),
                    },
                    outcome: json!({"result":{"ok":true}}),
                })?;
            }
            Ok(())
        })
        .unwrap();
    for principal in [Principal::Direct, reserved("callosum")] {
        f.bind(Some(principal));
        let mut cursor = None;
        let mut ids = Vec::new();
        let mut times = Vec::new();
        loop {
            let page = result(
                f.call(AUDIT, json!({"since_ms":10,"limit":2,"cursor":cursor}))
                    .await,
            );
            let rows = page["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 2);
            for row in rows {
                ids.push(row["row_id"].as_i64().unwrap());
                times.push(row["time_ms"].as_i64().unwrap());
                assert_eq!(row["authorization"], json!({"kind":"grant","id":"grant1"}));
            }
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
            assert!(ids.len() <= 4, "cursor repeated rows");
        }
        assert_eq!(ids, [5, 4, 3, 2]);
        assert_eq!(times, [11, 10, 10, 10]);
    }
    f.store()
        .consent_transaction(|tx| {
            for _ in 0..200 {
                tx.append_audit(&AuditRow {
                    row_id: 0,
                    time_ms: 12,
                    agent_id: f.agents[0].clone(),
                    action: "test".into(),
                    target: json!({}),
                    authorization: Authorization::Card {
                        id: "el".into(),
                        answer: "deny".into(),
                    },
                    outcome: json!({"error":{"code":"consent_declined"}}),
                })?;
            }
            Ok(())
        })
        .unwrap();
    let page = result(f.call(AUDIT, json!({})).await);
    assert_eq!(page["rows"].as_array().unwrap().len(), 200);
    assert_eq!(page["rows"][0]["row_id"], 205);
    let next = result(f.call(AUDIT, json!({"cursor":page["next_cursor"]})).await);
    assert_eq!(next["rows"].as_array().unwrap().len(), 5);
    assert!(next.get("next_cursor").is_none());
}

#[test]
fn manifest_declares_permissions_and_all_local_management_operations() {
    let manifest = crate::manifest();
    assert!(manifest
        .capabilities
        .unwrap()
        .provides
        .contains(&CAPABILITY.to_owned()));
    let operations = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            subc_protocol::manifest::ProviderRole::ManagementSurface { operations, .. } => {
                Some(operations)
            }
            _ => None,
        })
        .unwrap();
    for (name, kind) in [
        (
            LIST,
            subc_protocol::manifest::ManagementOperationKind::Query,
        ),
        (
            REVOKE,
            subc_protocol::manifest::ManagementOperationKind::Mutate,
        ),
        (
            AUDIT,
            subc_protocol::manifest::ManagementOperationKind::Query,
        ),
    ] {
        assert_eq!(
            operations.iter().find(|op| op.name == name).unwrap().kind,
            kind
        );
    }
}

#[tokio::test]
async fn removed_hiring_cap_is_not_a_management_operation() {
    let f = Fixture::new(Ok(()));
    assert_eq!(
        error(
            f.call("agent.set_hire_cap", json!({"project_id":"pj-P","cap":0}))
                .await
        )["code"],
        "unknown_method"
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}
