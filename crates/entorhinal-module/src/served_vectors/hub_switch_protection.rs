use super::*;
use std::sync::Mutex;

use crate::{
    hub_join, hub_leave,
    hub_move::{self, ConnectionState, HubRef},
    HandlerError,
};

mod offline_leave_tests;

const CALLOSUM: RouteKey = (910, 1);
const OWN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PEER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SELECTED_FLEET: &str = "cccccccccccccccccccccccccccccccc";
const OLD_FLEET: &str = "dddddddddddddddddddddddddddddddd";

struct HubFixture {
    fixture: Fixture,
    old: HubRef,
    selected: HubRef,
    records: Vec<String>,
    aliases: Vec<(String, String)>,
}

mod own_start;

impl HubFixture {
    async fn new(name: &str) -> Self {
        Self::with_hubs(
            name,
            HubRef {
                id: "01".repeat(32),
                generation: 1,
            },
            HubRef {
                id: "02".repeat(32),
                generation: 2,
            },
        )
        .await
    }

    async fn with_hubs(name: &str, old: HubRef, selected: HubRef) -> Self {
        let fixture = Fixture::new(name).await;
        fixture.handler.route_admissions().insert(
            CALLOSUM,
            RouteAdmission::from_bind(Some(reserved("callosum")), None),
        );
        fixture.handler.health.origin.set_daemon(Some(OWN.into()));
        fixture.handler.with_store(|store| {
            store.record_first_hub_id(&old.id)?;
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute_batch("UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=1;
                    INSERT INTO hub_log_entry VALUES(1,X'00');
                    INSERT INTO hub_committed_epoch VALUES(1,X'00','{}');")?;
                tx.execute("INSERT INTO hub_membership VALUES(1,'member.key',?1)", [json!({"box_id":OWN}).to_string()])?;
                tx.execute("INSERT INTO hub_log_writer VALUES(1,?1,?2,0)", params![OLD_FLEET,OWN])?;
                Ok(())
            })
        }).unwrap();
        let movement = &fixture.handler.health.hub.movement;
        movement.set_installed(Some(old.id.clone()));
        movement.use_paused_clock(700);
        movement.observe(ConnectionState {
            hub: Some(old.clone()),
            moving: false,
        });
        configure_hub(movement, &old);
        Self {
            fixture,
            old,
            selected,
            records: vec![],
            aliases: vec![],
        }
    }

    fn movement(&self) -> &hub_move::MoveState {
        &self.fixture.handler.health.hub.movement
    }

    fn peer(&self, kind: &str, position: i64) {
        self.fixture
            .handler
            .with_store(|store| {
                store.apply_entry("fixture", "{}", "test", None, |tx| {
                    tx.execute(
                        "INSERT INTO hub_membership VALUES(?1,?2,?3)",
                        params![position, kind, json!({"box_id":PEER}).to_string()],
                    )?;
                    tx.execute("INSERT INTO hub_log_entry VALUES(?1,X'00')", [position])?;
                    tx.execute(
                        "UPDATE identity_log_state SET last_applied_position=?1",
                        [position],
                    )?;
                    Ok(())
                })
            })
            .unwrap();
    }

    fn observe(&self, hub: &HubRef) {
        configure_hub(self.movement(), hub);
        self.movement().observe(ConnectionState {
            hub: Some(hub.clone()),
            moving: false,
        });
    }

    fn detect_join(&self) {
        self.movement()
            .set_join_target(Some(hub_join::Target {
                hub: self.selected.clone(),
                fleet: SELECTED_FLEET.into(),
                old_fleet: OLD_FLEET.into(),
            }))
            .unwrap();
    }

    async fn call(
        &mut self,
        route: RouteKey,
        op: &str,
        params: Value,
        code: Option<&str>,
    ) -> Value {
        let outcome = self.fixture.outcome(route, op, params.clone()).await;
        let reply = match outcome {
            HandlerOutcome::Response(bytes) => {
                assert!(code.is_none(), "{op} succeeded unexpectedly");
                String::from_utf8(bytes).unwrap()
            }
            error => {
                let reply = refusal(error);
                assert_eq!(reply["code"].as_str(), code, "{op}: {reply}");
                reply.to_string()
            }
        };
        let principal = if route == CALLOSUM {
            json!({"kind":"reserved","moduleId":"callosum"})
        } else {
            json!({"kind":"direct"})
        };
        self.records.push(format!(
            "  {{\"op\":{},\"request\":{params},\"principal\":{principal},\"reply\":{reply}}}",
            json!(op)
        ));
        let value: Value = serde_json::from_str(&reply).unwrap();
        if code.is_some() {
            value
        } else {
            value["result"].clone()
        }
    }

    fn alias(&mut self, id: &Value) {
        let id = id.as_str().unwrap();
        assert!(entorhinal_catalog::is_hex(id, 32));
        assert!(!self.aliases.iter().any(|(actual, _)| actual == id));
        let index = self.aliases.len() + 1;
        self.aliases.push((id.into(), format!("{index:032x}")));
    }

    fn publish(self, directory: &str, file: &str) {
        // Generated ids are checked before normalization. Substitute the same
        // ids in later requests so the recording still shows the replay chain.
        let records = self
            .records
            .into_iter()
            .map(|record| {
                self.aliases
                    .iter()
                    .fold(record, |line, (id, alias)| line.replace(id, alias))
            })
            .collect();
        published_file(directory, file, records);
    }
}

fn configure_hub(movement: &hub_move::MoveState, hub: &HubRef) {
    *movement.leave_hub_status.lock().unwrap() = Some(json!({
        "hub":{"id":hub.id,"generation":hub.generation.to_string()},
        "linked":true,"state":"ready",
    }));
}

#[tokio::test(start_paused = true)]
async fn hub_move_member_admission_served_vectors() {
    use hub_move::{ADMIT, CANCEL, STATUS};

    struct PairedLabels;

    #[async_trait::async_trait]
    impl hub_move::ComputerLabels for PairedLabels {
        async fn computer_name(&self, machine_id: &str) -> Option<String> {
            (machine_id == SELECTED_FLEET).then(|| "Paired only".into())
        }
    }

    let mut hub = HubFixture::new("hub-move-member-vectors").await;
    hub.fixture.handler.hub_move_peer_labels = std::sync::Arc::new(PairedLabels);
    hub.fixture
        .handler
        .with_store(|store| {
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO member_name(author, display_name) VALUES(?1, 'Sandbank')",
                    [PEER],
                )?;
                Ok(())
            })
        })
        .unwrap();
    let key = "b1".repeat(16);
    let request = json!({"request_key":key,"target_machine_id":PEER,"target_must_be_member":true});
    let refused = hub
        .call(CALLOSUM, ADMIT, request.clone(), Some("target_not_joined"))
        .await;
    assert_eq!(
        refused["detail"],
        json!({"machine_id":PEER,"name":"Sandbank"})
    );
    assert_eq!(
        refused["message"],
        "‹Sandbank› isn't in sync with your main computer yet. Sync it from that computer first."
    );
    let unknown = "ff".repeat(16);
    let refused = hub
        .call(
            CALLOSUM,
            ADMIT,
            json!({"request_key":key,"target_machine_id":unknown,"target_must_be_member":true}),
            Some("target_not_joined"),
        )
        .await;
    assert_eq!(refused["detail"], json!({"machine_id":unknown,"name":null}));
    assert_eq!(
        refused["message"],
        "That computer isn't in sync with your main computer yet. Sync it from that computer first."
    );
    let refused = hub
        .call(
            CALLOSUM,
            ADMIT,
            json!({"request_key":key,"target_machine_id":null,"target_must_be_member":true}),
            Some("target_not_joined"),
        )
        .await;
    assert_eq!(refused["detail"], Value::Null);
    assert_eq!(
        refused["message"],
        "That computer isn't in sync with your main computer yet. Sync it from that computer first."
    );
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":key,"target_must_be_member":true}),
        Some("invalid_params"),
    )
    .await;
    hub.fixture
        .handler
        .with_store(|store| {
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute("DELETE FROM hub_membership WHERE position=1", [])?;
                Ok(())
            })
        })
        .unwrap();
    let refused = hub
        .call(
            CALLOSUM,
            ADMIT,
            json!({"request_key":key,"target_machine_id":OWN,"target_must_be_member":true}),
            Some("target_not_joined"),
        )
        .await;
    assert_eq!(refused["detail"], json!({"machine_id":OWN,"name":null}));
    assert_eq!(
        refused["message"],
        "This computer isn't in sync with your main computer yet. Sync it first."
    );
    assert_eq!(
        hub.call(CALLOSUM, STATUS, json!({}), None).await["moves_held"],
        false
    );
    hub.peer("member.key", 2);
    assert_eq!(
        hub.call(CALLOSUM, ADMIT, request.clone(), None).await,
        json!({"admitted":true,"hold_until_ms":1800700})
    );
    hub.call(CALLOSUM, CANCEL, json!({"request_key":key}), None)
        .await;
    let other_key = "b2".repeat(16);
    assert_eq!(hub.call(CALLOSUM, ADMIT, json!({"request_key":other_key,"target_machine_id":unknown,"target_must_be_member":false}), None).await, json!({"admitted":true,"persistent":true}));
    hub.publish("hub-move-v1", "member-admission.json");

    let mut hub = HubFixture::new("hub-move-member-keys").await;
    hub.fixture.handler.hub_move_peer_labels = std::sync::Arc::new(PairedLabels);
    let refused = hub.call(CALLOSUM, ADMIT, json!({"request_key":key,"target_machine_id":SELECTED_FLEET,"target_must_be_member":true}), Some("target_not_joined")).await;
    assert_eq!(refused["detail"]["name"], "Paired only");
    hub.peer("member.key", 2);
    hub.call(CALLOSUM, ADMIT, request, None).await;
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":key,"target_machine_id":PEER}),
        Some("request_key_reused"),
    )
    .await;
    hub.call(CALLOSUM, CANCEL, json!({"request_key":key}), None)
        .await;

    let key = "b2".repeat(16);
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":key,"target_machine_id":PEER}),
        None,
    )
    .await;
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":key,"target_machine_id":PEER,"target_must_be_member":false}),
        None,
    )
    .await;
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":key,"target_machine_id":PEER,"target_must_be_member":true}),
        Some("request_key_reused"),
    )
    .await;
    hub.call(CALLOSUM, CANCEL, json!({"request_key":key}), None)
        .await;
    hub.fixture
        .handler
        .with_store(|store| {
            store.apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='disabled' WHERE id=1",
                    [],
                )?;
                Ok(())
            })
        })
        .unwrap();
    let disabled_key = "b3".repeat(16);
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":disabled_key,"target_machine_id":OWN,"target_must_be_member":true}),
        None,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn hub_move_target_and_commit_served_vectors() {
    use hub_move::{ADMIT, CANCEL, COMMITTED, STATUS};

    let mut hub = HubFixture::new("hub-move-target-vectors").await;
    hub.peer("member.key", 2);
    let archived = json!({"v":1,"gen":2,"holder":{"kind":"archive","archive_id":"ab".repeat(16)},"holder_ep":0,"writer":OWN,"forced":false});
    let store = hub
        .fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    store
        .apply_entry("fixture", "{}", "test", None, |tx| {
            seed_agent(tx, ASSISTANT, "Robin", None, false, false);
            Ok(())
        })
        .unwrap();
    store
        .record_hub_kv(
            &format!("residence.{ASSISTANT}"),
            1,
            Some((b"verified-archive", Some(&archived))),
            700,
        )
        .unwrap();
    for (index, target) in [json!(OWN), json!(PEER), Value::Null]
        .into_iter()
        .enumerate()
    {
        let key = format!("{:032x}", 100 + index);
        let mut request = json!({"request_key":key});
        if index != 2 {
            request["target_machine_id"] = target;
        }
        let admitted = hub.call(CALLOSUM, ADMIT, request, None).await;
        assert_eq!(admitted, json!({"admitted":true,"hold_until_ms":1800700}));
        hub.call(CALLOSUM, CANCEL, json!({"request_key":key}), None)
            .await;
    }
    hub.peer("member.removed", 3);
    for target in [Value::Null, json!(PEER), json!("ff".repeat(16))] {
        let refused = hub
            .call(
                CALLOSUM,
                ADMIT,
                json!({"request_key":"a1".repeat(16),"target_machine_id":target}),
                Some("join_archived_agents_present"),
            )
            .await;
        assert_eq!(refused["detail"]["agents"][0]["agent_id"], ASSISTANT);
    }
    assert!(!store.hub_move_held(700).unwrap());
    let held = json!({"v":1,"gen":3,"holder":OWN,"holder_ep":1,"writer":OWN,"forced":false});
    store
        .record_hub_kv(
            &format!("residence.{ASSISTANT}"),
            2,
            Some((b"verified-restore", Some(&held))),
            700,
        )
        .unwrap();

    let first = "a2".repeat(16);
    let persistent = json!({"admitted":true,"persistent":true});
    assert_eq!(
        hub.call(
            CALLOSUM,
            ADMIT,
            json!({"request_key":first,"target_machine_id":null}),
            None
        )
        .await,
        persistent
    );
    assert_eq!(
        hub.call(
            CALLOSUM,
            ADMIT,
            json!({"request_key":first,"target_machine_id":null}),
            None
        )
        .await,
        persistent
    );
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":first}),
        Some("request_key_reused"),
    )
    .await;
    hub.call(DIRECT, CANCEL, json!({}), Some("hub_move_held"))
        .await;
    hub.call(
        DIRECT,
        "agent.archive",
        json!({"request_key":"archive","agent_id":ASSISTANT}),
        Some("hub_moving"),
    )
    .await;
    hub.call(
        CALLOSUM,
        COMMITTED,
        json!({"request_key":first,"target_hub_id":null}),
        None,
    )
    .await;
    let offline = hub.selected.id.clone();
    hub.call(
        CALLOSUM,
        COMMITTED,
        json!({"request_key":first,"target_hub_id":offline}),
        None,
    )
    .await;
    hub.call(
        CALLOSUM,
        COMMITTED,
        json!({"request_key":first,"target_hub_id":offline}),
        None,
    )
    .await;
    hub.call(
        CALLOSUM,
        COMMITTED,
        json!({"request_key":first,"target_hub_id":null}),
        Some("request_key_reused"),
    )
    .await;
    hub.call(
        CALLOSUM,
        CANCEL,
        json!({"request_key":first}),
        Some("join_not_cancellable"),
    )
    .await;

    let delayed = "a3".repeat(16);
    assert_eq!(
        hub.call(CALLOSUM, CANCEL, json!({"request_key":delayed}), None)
            .await,
        json!({"cleared":false})
    );
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":delayed,"target_machine_id":null}),
        Some("request_key_reused"),
    )
    .await;
    for tag in ["a4", "a5"] {
        let key = tag.repeat(16);
        assert_eq!(
            hub.call(
                CALLOSUM,
                ADMIT,
                json!({"request_key":key,"target_machine_id":OWN}),
                None
            )
            .await,
            persistent
        );
        if tag == "a4" {
            hub.call(CALLOSUM, CANCEL, json!({"request_key":key}), None)
                .await;
            assert_eq!(
                hub.call(CALLOSUM, STATUS, json!({}), None).await["moves_held"],
                true
            );
        } else {
            let installed = hub.old.id.clone();
            hub.call(
                CALLOSUM,
                COMMITTED,
                json!({"request_key":key,"target_hub_id":installed}),
                None,
            )
            .await;
            assert_eq!(
                hub.call(CALLOSUM, STATUS, json!({}), None).await["moves_held"],
                false
            );
        }
    }

    let key = "a6".repeat(16);
    hub.call(
        CALLOSUM,
        ADMIT,
        json!({"request_key":key,"target_machine_id":null}),
        None,
    )
    .await;
    hub.call(
        CALLOSUM,
        COMMITTED,
        json!({"request_key":key,"target_hub_id":offline}),
        None,
    )
    .await;
    assert!(store.install_hub_id(&hub.old.id, &hub.selected.id).unwrap());
    hub.movement().installed_new_hub(hub.selected.id.clone());
    hub.observe(&hub.selected);
    assert_eq!(
        hub.call(CALLOSUM, STATUS, json!({}), None).await["moves_held"],
        false
    );
    hub.publish("hub-move-v1", "target-admission.json");
}

#[derive(Default)]
struct Vault {
    adopted: std::sync::atomic::AtomicBool,
    dropped: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl crate::fleet_record::vault::VaultCall for Vault {
    async fn send(&self, method: &'static str, request: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
        let body: Value = serde_json::from_slice(&request).unwrap();
        let fleet = body["params"]["fleet"].as_str().unwrap();
        let value = match method {
            "fleet.name_current" => {
                assert_eq!(fleet, OLD_FLEET);
                if self.adopted.load(Ordering::Acquire) {
                    json!({"result":{"error":{"code":"fleet_name_conflict","class":"permanent"}}})
                } else {
                    json!({"result":{"fleet":fleet,"named":false}})
                }
            }
            "fleet.drop" => {
                assert_eq!(fleet, SELECTED_FLEET);
                self.dropped.lock().unwrap().push(fleet.into());
                json!({"result":{"fleet":fleet,"dropped":true}})
            }
            _ => panic!("unexpected vault call {method}"),
        };
        Ok(serde_json::to_vec(&value).unwrap())
    }
}

fn prepare_request(mut preview: Value, key: &str) -> Value {
    preview["request_key"] = json!(key);
    preview
}

#[tokio::test(start_paused = true)]
async fn hub_leave_crash_recovery_served_vectors() {
    use hub_leave::{ABORT, FINALIZE, PREPARE, PREVIEW};

    let mut hub = HubFixture::new("hub-leave-vectors").await;
    let vault = Arc::new(Vault::default());
    hub.movement().join_keys.set(Arc::new(
        crate::fleet_record::join_keys::VaultJoinKeys::new(vault.clone()),
    ));
    hub.call(CALLOSUM, PREVIEW, json!({}), Some("no_join_pending"))
        .await;
    hub.movement().set_installed(None);
    hub.observe(&hub.selected);
    hub.call(CALLOSUM, PREVIEW, json!({}), Some("hub_not_ready"))
        .await;
    hub.movement().set_installed(Some(hub.old.id.clone()));
    hub.detect_join();
    hub.peer("member.key", 2);
    hub.call(CALLOSUM, PREVIEW, json!({}), Some("hub_has_other_members"))
        .await;
    hub.peer("member.removed", 3);

    let stale = hub.call(CALLOSUM, PREVIEW, json!({}), None).await;
    hub.alias(&stale["join_id"]);
    assert!(hub.movement().set_join_target(None).unwrap());
    hub.detect_join();
    let snapshot = hub.call(CALLOSUM, PREVIEW, json!({}), None).await;
    hub.alias(&snapshot["join_id"]);
    assert_eq!(stale["hub_id"], snapshot["hub_id"]);
    assert_ne!(stale["join_id"], snapshot["join_id"]);
    hub.call(
        CALLOSUM,
        PREPARE,
        prepare_request(stale, &"b1".repeat(16)),
        Some("join_report_changed"),
    )
    .await;

    let late = "b2".repeat(16);
    hub.call(CALLOSUM, ABORT, json!({"request_key":late}), None)
        .await;
    hub.call(
        CALLOSUM,
        PREPARE,
        prepare_request(snapshot.clone(), &late),
        Some("request_key_reused"),
    )
    .await;
    vault.adopted.store(true, Ordering::Release);
    hub.call(
        CALLOSUM,
        PREPARE,
        prepare_request(snapshot.clone(), &"b3".repeat(16)),
        Some("join_not_cancellable"),
    )
    .await;
    vault.adopted.store(false, Ordering::Release);

    // A previously committed persistent move hold can be superseded, but
    // aborting leave must not release it.
    let movement_key = "b4".repeat(16);
    hub.call(
        CALLOSUM,
        hub_move::ADMIT,
        json!({"request_key":movement_key,"target_machine_id":null}),
        None,
    )
    .await;
    hub.call(CALLOSUM, PREVIEW, json!({}), Some("hub_move_held"))
        .await;
    hub.call(
        CALLOSUM,
        hub_move::COMMITTED,
        json!({"request_key":movement_key,"target_hub_id":"09".repeat(32)}),
        None,
    )
    .await;
    let abandoned = "b5".repeat(16);
    let reservation = hub
        .call(
            CALLOSUM,
            PREPARE,
            prepare_request(snapshot.clone(), &abandoned),
            None,
        )
        .await;
    hub.alias(&reservation["reservation_id"]);
    hub.call(CALLOSUM, ABORT, json!({"request_key":abandoned}), None)
        .await;
    assert!(hub
        .fixture
        .handler
        .with_store(|store| store.hub_move_held(i64::MAX))
        .unwrap());

    let request_key = "b6".repeat(16);
    let prepare = prepare_request(snapshot, &request_key);
    let reservation = hub.call(CALLOSUM, PREPARE, prepare.clone(), None).await;
    hub.alias(&reservation["reservation_id"]);
    assert_eq!(
        hub.call(CALLOSUM, PREPARE, prepare.clone(), None).await,
        reservation
    );
    let mut mismatch = prepare.clone();
    mismatch["fleet_id"] = json!(PEER);
    hub.call(CALLOSUM, PREPARE, mismatch, Some("request_key_reused"))
        .await;
    assert_eq!(reservation["installed_hub_id"], hub.old.id);
    let finalize =
        json!({"request_key":request_key,"reservation_id":reservation["reservation_id"]});

    drop(hub.fixture.handler.store.lock().unwrap().take());
    *hub.fixture.handler.store.lock().unwrap() =
        Some(RegistryStore::open(&hub.fixture.descriptor).unwrap());
    tokio::time::advance(std::time::Duration::from_secs(60 * 60)).await;
    hub.call(CALLOSUM, PREVIEW, json!({}), Some("hub_move_held"))
        .await;
    hub.call(
        DIRECT,
        hub_join::APPLY,
        json!({"report_digest":"unused"}),
        Some("hub_move_held"),
    )
    .await;
    hub.call(DIRECT, hub_join::CANCEL, json!({}), Some("hub_move_held"))
        .await;
    hub.call(
        CALLOSUM,
        hub_move::ADMIT,
        json!({"request_key":"b7".repeat(16)}),
        Some("hub_move_held"),
    )
    .await;
    hub.call(CALLOSUM, FINALIZE, finalize.clone(), Some("hub_not_ready"))
        .await;
    assert!(vault.dropped.lock().unwrap().is_empty());

    hub.observe(&hub.old);
    assert_eq!(
        hub.call(CALLOSUM, FINALIZE, finalize.clone(), None).await,
        json!({})
    );
    assert_eq!(
        hub.call(CALLOSUM, FINALIZE, finalize, None).await,
        json!({})
    );
    assert_eq!(
        hub.call(CALLOSUM, PREPARE, prepare, None).await,
        reservation
    );
    hub.call(
        CALLOSUM,
        ABORT,
        json!({"request_key":request_key}),
        Some("join_not_cancellable"),
    )
    .await;
    assert_eq!(*vault.dropped.lock().unwrap(), [SELECTED_FLEET]);
    assert!(hub.movement().join_target().is_none());
    assert!(!hub
        .fixture
        .handler
        .with_store(|store| store.hub_move_held(i64::MAX))
        .unwrap());
    hub.publish("hub-leave-v1", "standalone-leave.json");
}

#[tokio::test]
async fn hub_leave_and_move_committed_require_local_callosum() {
    let hub = HubFixture::new("hub-leave-admission").await;
    let appointments = [
        (
            Some(reserved("callosum")),
            Some(crate::tests::phone_stamp(None)),
        ),
        (
            Some(reserved("callosum")),
            Some(crate::tests::flow_stamp(Some("hub-leave-flow"))),
        ),
        (Some(reserved("other")), None),
        (Some(Principal::Direct), None),
    ];
    for (index, (principal, scope)) in appointments.into_iter().enumerate() {
        let route = (920 + index as u16, 1);
        hub.fixture
            .handler
            .route_admissions()
            .insert(route, RouteAdmission::from_bind(principal, scope.as_ref()));
        for &op in hub_leave::METHODS
            .iter()
            .chain(std::iter::once(&hub_move::COMMITTED))
        {
            let outcome = hub.fixture.outcome(route, op, json!({})).await;
            assert_eq!(
                refusal(outcome)["code"],
                "caller_forbidden",
                "{op}, route {route:?}"
            );
        }
    }
    for &op in hub_leave::METHODS
        .iter()
        .chain(std::iter::once(&hub_move::COMMITTED))
    {
        assert_eq!(
            refusal(
                hub.fixture
                    .outcome(CALLOSUM, op, json!({"unknown":true}))
                    .await
            )["code"],
            "invalid_request",
            "{op}"
        );
    }
}
