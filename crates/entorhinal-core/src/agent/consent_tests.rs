use super::consent::*;
use super::reads::tests::{create, fixture, placed, Fixture};
use crate::{RegistryStore, MIGRATIONS};
use cortexkit_store::StorageDescriptor;
use cortexkit_store_types::StorageBackend;
use serde_json::{json, Value};

fn request(agent: &str, tool: &str, key: &str) -> ConsentRequest {
    ConsentRequest {
        identity: RequestIdentity {
            agent_id: agent.into(),
            tool: tool.into(),
            request_key: key.into(),
        },
        args_digest: "digest".into(),
        scope_ref: "scope".into(),
        scope_epoch: 1,
        created_at_ms: 100,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    }
}
fn commit(
    agent: &str,
    plan: &ConsentWrite,
    key: &str,
    authorization: Authorization,
) -> ConsentCommit {
    ConsentCommit {
        request: request(agent, &plan.tool, key),
        authorization,
        action: plan.tool.clone(),
        target: json!(plan),
        granted: None,
        now_ms: 100,
    }
}

fn project_registration() -> (Fixture, String, ConsentWrite) {
    let f = fixture(true);
    placed(&f, "pj-P", "W");
    let assistant = create(&f, "Assistant", "assistant", None, None);
    let dir = RegistryStore::canonical_mutation_root(f.root.to_str().unwrap()).unwrap();
    let plan = f
        .store
        .precheck_consent_write(
            &assistant,
            "projects_register",
            json!({"dir":dir,"name":"New project","workspace_id":"W"}),
            100,
        )
        .unwrap();
    (f, assistant, plan)
}
fn count(f: &Fixture, table: &str) -> i64 {
    f.store
        .read(|conn| conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)))
        .unwrap()
}
fn grant(agent: &str) -> StandingGrant {
    StandingGrant {
        id: "grant1".into(),
        holder_agent_id: agent.into(),
        class: GrantClass::RegisterProject,
        scope_id: "W".into(),
        granted_at_ms: 100,
        card_ref: "card1".into(),
        revoked_at_ms: None,
    }
}
fn enable(f: &Fixture) {
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                [],
            )?;
            crate::mutations::append(
                tx,
                "identity_log.enable",
                &json!({}),
                "test",
                None,
                100,
                "test",
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn request_keys_are_ascii_namespaced_and_conflicts_survive_terminal_state() {
    let f = fixture(true);
    for key in ["", "\n", "é", "\u{7f}", &"a".repeat(129)] {
        assert_eq!(
            f.store
                .consent_transaction(|tx| tx.begin_request(&request("a", "tool", key)))
                .unwrap_err()
                .code,
            "invalid_request_key"
        );
    }
    for key in [" ", "~", &"a".repeat(128)] {
        f.store
            .consent_transaction(|tx| tx.begin_request(&request("a", "tool", key)))
            .unwrap();
    }
    for (agent, tool) in [("a", "one"), ("a", "two"), ("b", "one")] {
        let r = request(agent, tool, "same");
        f.store
            .consent_transaction(|tx| {
                tx.begin_request(&r)?;
                tx.finish_request(
                    &r.identity,
                    &r.args_digest,
                    RequestState::Refused,
                    &json!({"code":"consent_declined"}),
                )
            })
            .unwrap();
        let mut changed = r.clone();
        changed.args_digest = "different".into();
        assert_eq!(
            f.store
                .consent_transaction(|tx| tx.begin_request(&changed))
                .unwrap_err()
                .code,
            "request_key_conflict"
        );
        assert_eq!(
            f.store
                .consent_transaction(|tx| tx.begin_request(&r))
                .unwrap()
                .state,
            RequestState::Refused
        );
    }
    assert_eq!(count(&f, "consent_request"), 6);
}

#[test]
fn settlement_capture_matches_binding_and_page_failure_rolls_back_cursor() {
    let f = fixture(true);
    let r = request("a", "tool", "key");
    f.store
        .consent_transaction(|tx| tx.begin_request(&r))
        .unwrap();
    let answer = RecordedSettlement {
        state: "answered".into(),
        choice: Some("approve_once".into()),
        elicitation_id: "card".into(),
        settled_at_ms: 200,
        picks: None,
        grant_containers: vec![],
    };
    for (digest, scope, epoch) in [
        ("wrong", "scope", 1),
        ("digest", "wrong", 1),
        ("digest", "scope", 2),
    ] {
        assert!(!f
            .store
            .consent_transaction(|tx| tx.record_settlement(
                &r.identity,
                digest,
                scope,
                epoch,
                &answer
            ))
            .unwrap());
    }
    let failed: Result<(), _> = f.store.consent_transaction(|tx| {
        assert!(tx.record_settlement(&r.identity, "digest", "scope", 1, &answer)?);
        tx.save_feed_cursor("scope", 1, 12)?;
        tx.finish_request(&r.identity, "wrong", RequestState::Refused, &json!({}))
    });
    assert!(failed.is_err());
    assert_eq!(f.store.consent_feed_cursor("scope", 1).unwrap(), 0);
    assert_eq!(
        f.store
            .consent_request(&r.identity)
            .unwrap()
            .unwrap()
            .settlement,
        None
    );
    f.store
        .consent_transaction(|tx| {
            assert!(tx.record_settlement(&r.identity, "digest", "scope", 1, &answer)?);
            tx.save_feed_cursor("scope", 1, 12)
        })
        .unwrap();
    let saved = f.store.consent_request(&r.identity).unwrap().unwrap();
    assert_eq!(saved.state, RequestState::Awaiting);
    assert_eq!(saved.elicitation_id.as_deref(), Some("card"));
    assert_eq!(saved.settlement, Some(answer));
    assert_eq!(f.store.consent_feed_cursor("scope", 1).unwrap(), 12);
}

#[test]
fn consent_state_is_local_persistent_and_not_rebuilt_or_exported() {
    let (f, assistant, _) = project_registration();
    enable(&f);
    let before = f.store.generation().unwrap();
    let r = request(&assistant, "projects_register", "key");
    f.store
        .consent_transaction(|tx| {
            tx.begin_request(&r)?;
            tx.put_grant(&grant(&assistant))?;
            tx.save_feed_cursor("scope", 1, 9)?;
            tx.append_audit(&AuditRow {
                row_id: 0,
                time_ms: 100,
                agent_id: assistant.clone(),
                action: "projects_register".into(),
                target: json!("W"),
                authorization: Authorization::Card {
                    id: "card1".into(),
                    answer: "deny".into(),
                },
                outcome: json!({"code":"consent_lost"}),
            })?;
            Ok(())
        })
        .unwrap();
    assert_eq!(f.store.generation().unwrap(), before);
    assert!(f
        .store
        .agent_changes(before, None)
        .unwrap()
        .entries
        .is_empty());
    let shared = f
        .store
        .read(crate::shared_entry::SharedState::capture)
        .unwrap();
    let image = serde_json::to_value(shared.snapshot(vec![])).unwrap();
    assert!(!image.to_string().contains("consent_"));
    assert!(!image.to_string().contains("agent_audit"));
    assert!(f.store.verify().unwrap().ok);
    f.store.rebuild().unwrap();
    assert_eq!(
        f.store.consent_request(&r.identity).unwrap(),
        Some(r.clone())
    );
    for table in [
        "consent_request",
        "consent_grant",
        "consent_feed_cursor",
        "agent_audit",
    ] {
        assert_eq!(
            count(&f, table),
            1,
            "local table {table} must survive rebuild"
        );
    }
    let descriptor = StorageDescriptor {
        module_id: "agent-read-test".into(),
        storage_namespace: "test".into(),
        isolation: cortexkit_store_types::Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: f.root.join("store.db").to_string_lossy().into_owned(),
        },
    };
    drop(f.store);
    let restarted = RegistryStore::open(&descriptor).unwrap();
    assert_eq!(restarted.consent_request(&r.identity).unwrap(), Some(r));
    assert_eq!(restarted.consent_feed_cursor("scope", 1).unwrap(), 9);
    assert_eq!(restarted.consent_grants().unwrap(), vec![grant(&assistant)]);
    assert_eq!(
        restarted
            .agent_audit_page(None, None, None)
            .unwrap()
            .rows
            .len(),
        1
    );
    assert!(restarted.verify().unwrap().ok);
}

#[test]
fn terminal_retry_is_atomic_does_not_remint_and_rejects_changed_digest() {
    let (f, assistant, plan) = project_registration();
    let mut done = commit(
        &assistant,
        &plan,
        "key",
        Authorization::Card {
            id: "card1".into(),
            answer: "approve_always_workspace".into(),
        },
    );
    done.granted = Some(grant(&assistant));
    let writer = f
        .store
        .with_principal("assistant")
        .with_consent_commit(done.clone());
    let first = writer.apply_consent_write(&plan, 100).unwrap();
    f.store
        .consent_transaction(|tx| tx.revoke_grant("grant1", 200))
        .unwrap();
    done.request.scope_epoch = 9;
    assert_eq!(
        f.store
            .with_principal("assistant")
            .with_consent_commit(done.clone())
            .apply_consent_write(&plan, 100)
            .unwrap(),
        first
    );
    assert_eq!(count(&f, "agent_audit"), 1);
    assert_eq!(count(&f, "consent_request"), 1);
    assert_eq!(
        f.store.consent_grants().unwrap()[0].revoked_at_ms,
        Some(200)
    );
    done.request.args_digest = "changed".into();
    assert_eq!(
        f.store
            .with_principal("assistant")
            .with_consent_commit(done)
            .apply_consent_write(&plan, 100)
            .unwrap_err()
            .code,
        "request_key_conflict"
    );
    assert_eq!(count(&f, "project"), 2);
}

#[test]
fn consent_grant_refresh_replaces_id_and_revocation_blocks_a_new_write() {
    let (f, assistant, plan) = project_registration();
    f.store
        .consent_transaction(|tx| tx.put_grant(&grant(&assistant)))
        .unwrap();
    let mut replacement = grant(&assistant);
    replacement.id = "grant2".into();
    replacement.card_ref = "card2".into();
    replacement.granted_at_ms = 200;
    assert_eq!(
        f.store
            .consent_transaction(|tx| tx.put_grant(&replacement))
            .unwrap(),
        "grant2"
    );
    assert_eq!(f.store.consent_grants().unwrap()[0].card_ref, "card2");
    assert!(f
        .store
        .consent_transaction(|tx| tx.revoke_grant("grant2", 300))
        .unwrap());
    let writer = f
        .store
        .with_principal("assistant")
        .with_consent_commit(commit(
            &assistant,
            &plan,
            "key",
            Authorization::Grant {
                id: "grant2".into(),
            },
        ));
    assert_eq!(
        writer.apply_consent_write(&plan, 100).unwrap_err().code,
        "consent_stale"
    );
    assert_eq!(count(&f, "agent_audit"), 0);
    assert_eq!(count(&f, "consent_request"), 0);
    assert_eq!(count(&f, "project"), 1);
}

#[test]
fn audit_pages_visit_tied_timestamps_once_and_since_is_inclusive() {
    let f = fixture(true);
    f.store
        .consent_transaction(|tx| {
            for time in [9, 10, 10, 10, 11] {
                tx.append_audit(&AuditRow {
                    row_id: 0,
                    time_ms: time,
                    agent_id: "assistant".into(),
                    action: "projects_register".into(),
                    target: json!("pj-P"),
                    authorization: Authorization::Grant {
                        id: "grant1".into(),
                    },
                    outcome: json!({}),
                })?;
            }
            Ok(())
        })
        .unwrap();
    let mut cursor = None;
    let mut ids = vec![];
    loop {
        let page = f
            .store
            .agent_audit_page(Some(10), Some(2), cursor.as_deref())
            .unwrap();
        ids.extend(page.rows.into_iter().map(|r| r.row_id));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(ids, vec![5, 4, 3, 2]);
    assert_eq!(
        f.store
            .agent_audit_page(None, Some(201), None)
            .unwrap_err()
            .code,
        "invalid_request"
    );
    assert_eq!(
        f.store
            .agent_audit_page(None, None, Some("bad"))
            .unwrap_err()
            .code,
        "invalid_request"
    );
}

#[test]
fn consent_schema_upgrades_existing_store_without_changing_the_journal() {
    let f = fixture(true);
    let descriptor = StorageDescriptor {
        module_id: "agent-read-test".into(),
        storage_namespace: "test".into(),
        isolation: cortexkit_store_types::Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: f.root.join("old.db").to_string_lossy().into_owned(),
        },
    };
    drop(f.store);
    let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..9]).unwrap();
    old.apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    let before = old.generation().unwrap();
    drop(old);
    let upgraded = RegistryStore::open(&descriptor).unwrap();
    assert_eq!(upgraded.generation().unwrap(), before);
    assert_eq!(upgraded.consent_feed_cursor("scope", 1).unwrap(), 0);
    assert!(upgraded.verify().unwrap().ok);
    upgraded.rebuild().unwrap();
    assert_eq!(upgraded.consent_grants().unwrap(), vec![]);
}

#[test]
fn project_writes_export_authorization_and_rebuild_without_grants() {
    let (f, assistant, plan) = project_registration();
    enable(&f);
    let grant = grant(&assistant);
    f.store
        .consent_transaction(|tx| tx.put_grant(&grant))
        .unwrap();
    for (index, authorization) in [
        Authorization::Card {
            id: "project-card".into(),
            answer: "approve_once".into(),
        },
        Authorization::Grant { id: grant.id },
    ]
    .into_iter()
    .enumerate()
    {
        let dir = f.root.join(format!("project-{index}"));
        std::fs::create_dir(&dir).unwrap();
        let mut args = plan.arguments.clone();
        args["name"] = json!(format!("New project {index}"));
        args["dir"] = json!(RegistryStore::canonical_mutation_root(dir.to_str().unwrap()).unwrap());
        let plan = f
            .store
            .precheck_consent_write(&assistant, "projects_register", args, 100)
            .unwrap();
        let before = f.store.generation().unwrap();
        f.store
            .with_principal("assistant")
            .with_consent_commit(commit(
                &assistant,
                &plan,
                &format!("key-{index}"),
                authorization.clone(),
            ))
            .apply_consent_write(&plan, 100)
            .unwrap();
        let exported: Value = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT entry FROM registry_journal WHERE op='register' AND seq>?1",
                    [before],
                    |r| {
                        serde_json::from_slice(&r.get::<_, Vec<u8>>(0)?)
                            .map_err(crate::shared_entry::decode_error)
                    },
                )
            })
            .unwrap();
        assert_eq!(exported["requesting_agent_id"], json!(assistant));
        assert_eq!(exported["authorization"], json!(authorization));
        assert!(exported["tables"].get("consent_request").is_none());
    }
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "DELETE FROM consent_grant; DELETE FROM consent_request; DELETE FROM agent_audit;",
            )
        })
        .unwrap();
    f.store.rebuild().unwrap();
    assert!(f.store.verify().unwrap().ok);
    assert_eq!(count(&f, "project"), 3);
    assert_eq!(count(&f, "consent_request"), 0);
    assert_eq!(count(&f, "consent_grant"), 0);
    assert_eq!(count(&f, "agent_audit"), 0);
}

#[test]
fn agent_requests_shared_registration_keeps_setting_evidence_local() {
    let (f, assistant, plan) = project_registration();
    enable(&f);
    let before = f.store.generation().unwrap();
    let authorization = Authorization::AgentRequestsNoQuestion;
    f.store
        .with_principal("assistant")
        .with_consent_commit(commit(&assistant, &plan, "open", authorization.clone()))
        .apply_consent_write(&plan, 100)
        .unwrap();
    let (entry, local): (Vec<u8>, String) = f
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT entry,payload_json FROM registry_journal WHERE op='register' AND seq>?1",
                [before],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    let exported: Value = serde_json::from_slice(&entry).unwrap();
    assert!(exported["tables"]["project"]["upsert"].is_array());
    let legacy_shape = json!({
        "op": "project.shared",
        "requesting_agent_id": assistant,
        "tables": exported["tables"],
    });
    assert_eq!(entry, crate::shared_entry::canonical_bytes(&legacy_shape));
    let local: Value = serde_json::from_str(&local).unwrap();
    assert_eq!(local["authorization"], json!(authorization));
    assert_eq!(
        f.store.agent_audit_page(None, None, None).unwrap().rows[0].authorization,
        authorization
    );
    assert!(f.store.verify().unwrap().ok);
}
