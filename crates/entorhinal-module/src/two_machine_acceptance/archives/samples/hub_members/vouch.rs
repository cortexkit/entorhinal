//! A third computer pairs with one member and follows the log past entries by
//! another member it never met.

use super::*;
use crate::{
    hub_membership::PeerAnchor, hub_write::Transport, tool_provider::tests::response_body,
};
use entorhinal_core::hub_store::MEMBER_VOUCH;

mod join_placement;

const FONSO: &str = "agent_00000000000000b1";

fn paired(world: &World, boxes: &[&str]) -> Vec<PeerAnchor> {
    boxes
        .iter()
        .map(|id| PeerAnchor {
            fingerprint: (*id).into(),
            ..anchor(id, &world.keys)
        })
        .collect()
}

struct Computer {
    machine: ArchiveMachine,
    roster: Arc<ChangingRoster>,
}

impl Computer {
    fn new(world: &World, id: &'static str, peers: &[&str]) -> Self {
        let roster = Arc::new(ChangingRoster(tokio::sync::watch::Sender::new(paired(
            world, peers,
        ))));
        let machine = ArchiveMachine::new(
            id,
            &world.broker,
            &world.keys,
            &world.door,
            roster.clone(),
            &[],
        );
        machine
            .machine
            .store()
            .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                tx.execute("DELETE FROM member_name", [])?;
                tx.execute("DELETE FROM agent", [])?;
                Ok(())
            })
            .unwrap();
        install(&machine);
        crate::hub_transport::Hub::new(
            crate::log_client::SubcConnector::default(),
            machine.machine.handler.health.clone(),
        )
        .activate();
        Self { machine, roster }
    }

    fn metric(&self, name: &str) -> Value {
        let mut metrics = json!({});
        self.machine.machine.handler.health.hub.report(&mut metrics);
        metrics[name].clone()
    }

    fn applied(&self) -> i64 {
        self.machine
            .machine
            .store()
            .identity_log_status()
            .unwrap()
            .last_applied_position
    }

    async fn publish_own_key(&self, world: &World, expected: u64) {
        let key = fixture_key(&world.keys);
        append(
            world,
            &self.machine,
            &world.keys,
            self.machine.box_id,
            expected,
            "member.key",
            json!({"box_id":self.machine.box_id, "pub":key["pub"], "version":key["version"],
                   "fingerprint":"self-fingerprint", "history":[key]}),
        )
        .await;
        self.machine.catch_up_catalog_log().await;
    }

    async fn register(&self, project: &str) {
        let root = self.machine.machine.repo(project, &[]);
        response_body(
            self.machine
                .call(
                    DIRECT,
                    "register",
                    json!({"projectId":project,"name":project,"roots":[root],"requestKey":project}),
                )
                .await,
        );
    }

    /// Create a Fonso through the real mutation, and share the entry it makes.
    async fn create_fonso(&self) {
        let store = self.machine.machine.store();
        let captured = Arc::new(Mutex::new(None));
        let slot = captured.clone();
        let error = store
            .preview_hub_write(
                "preview-fonso".into(),
                move |bytes, _| *slot.lock().unwrap() = Some(bytes),
                || {
                    store
                        .with_principal("test")
                        .agent_mutation_with_id(
                            "agent.create",
                            json!({"name":"Bea","role":"assistant","tag":"test","request_key":"bea"}),
                            700,
                            Some(FONSO),
                        )
                        .map_err(HandlerError::from)
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "hub_write_preview");
        let bytes = captured.lock().unwrap().take().unwrap();
        self.machine
            .append_catalog_fixture("bea", serde_json::from_slice(&bytes).unwrap())
            .await;
    }

    fn projects(&self) -> Vec<String> {
        let mut ids: Vec<_> = self
            .machine
            .machine
            .store()
            .enumerate(None)
            .unwrap()
            .projects
            .into_iter()
            .map(|project| project.project_id)
            .collect();
        ids.sort();
        ids
    }

    fn knows_fonso(&self) -> bool {
        self.machine
            .machine
            .rows("agent")
            .iter()
            .any(|row| format!("{row:?}").contains(FONSO))
    }
}

/// `(voucher, subject)` for every vouch in the log.
async fn vouches(world: &World, reader: &Computer) -> Vec<(String, String)> {
    let transport = LinkTransport(
        world.broker.clone(),
        reader.machine.machine.handler.health.clone(),
        reader.machine.box_id,
    );
    let mut found = Vec::new();
    for sequence in 1..=transport.log_head(Instant::now()).await.unwrap() {
        let bytes = transport
            .log_entry(sequence, Instant::now())
            .await
            .unwrap()
            .unwrap();
        let entry: Value = serde_json::from_slice(&bytes).unwrap();
        if entry["kind"] == MEMBER_VOUCH {
            found.push((
                entry["writer"].as_str().unwrap().to_owned(),
                entry["body"]["box_id"].as_str().unwrap().to_owned(),
            ));
        }
    }
    found
}

/// Wait on a paused clock. Real SQL and log work gets real time to finish, and
/// the clock moves a second at a time so scheduled retries come due.
async fn eventually(subject: &str, mut ready: impl AsyncFnMut() -> bool) {
    hang_guard(subject, async {
        let mut step = std::time::Instant::now();
        while !ready().await {
            tokio::task::yield_now().await;
            if step.elapsed() > std::time::Duration::from_millis(50) {
                tokio::time::advance(std::time::Duration::from_secs(1)).await;
                step = std::time::Instant::now();
            }
        }
    })
    .await;
}

/// A and B share a log that B's build can't yet read a vouch in.
async fn fleet_before_vouches(world: &World) -> (Computer, Computer) {
    let a = Computer::new(world, A, &[B]);
    let b = Computer::new(world, B, &[A]);
    a.publish_own_key(world, 0).await;
    b.publish_own_key(world, 1).await;
    b.machine
        .append_catalog_fixture(
            "b-name",
            json!({"op":"member.set_name","author":B,"display_name":"Studio B"}),
        )
        .await;
    b.register("pj-from-b").await;
    b.create_fonso().await;
    a.machine.catch_up_catalog_log().await;
    // A can't vouch before its own capabilities are listed, so replace B's
    // record with an older build's first.
    b.machine.publish_node().await;
    super::super::project_unplace::advertise(world, &b.machine, &[]).await;
    a.machine.publish_node().await;
    let blocked = a
        .machine
        .machine
        .store()
        .catalog_computer_names(vec![B.into()])
        .unwrap();
    eventually("the older build to be named", async || {
        a.metric("hubVouchBlockedBy") == json!(blocked)
    })
    .await;
    assert!(vouches(world, &a).await.is_empty());
    (a, b)
}

async fn upgrade(world: &World, computer: &Computer) {
    super::super::project_unplace::advertise(world, &computer.machine, &[MEMBER_VOUCH]).await;
}

fn vouch(voucher: &str, subject: &str) -> (String, String) {
    (voucher.into(), subject.into())
}

fn assert_follows_whole_log(c: &Computer) {
    assert_eq!(c.projects(), ["pj-from-a", "pj-from-b"]);
    assert!(c.knows_fonso());
    assert_eq!(c.metric("hubLogHold"), Value::Null);
    let anchors = c.machine.machine.store().hub_anchors().unwrap();
    assert!(anchors.iter().any(|anchor| anchor.box_id == A));
    assert!(
        anchors.iter().all(|anchor| anchor.box_id != B),
        "a vouched key must not become a direct one"
    );
}

#[tokio::test(start_paused = true)]
async fn hub_membership_vouch_lets_a_third_computer_follow_an_offline_member() {
    let world = World::unseeded();
    let (a, b) = fleet_before_vouches(&world).await;
    upgrade(&world, &b).await;
    eventually("A's vouch for B", async || {
        vouches(&world, &a).await.contains(&vouch(A, B))
    })
    .await;
    eventually("the block to clear", async || {
        a.metric("hubVouchBlockedBy").is_null()
    })
    .await;
    // B goes offline and never meets C.
    ArchiveMachine::close_all([b.machine]).await;
    a.register("pj-from-a").await;

    let c = Computer::new(&world, C, &[A]);
    c.machine.catch_up_catalog_log().await;
    assert_follows_whole_log(&c);
    let members = value(&read(&c.machine.machine.handler, CALLOSUM).await);
    let listed = members["members"].as_array().unwrap();
    assert!(
        listed.iter().all(|member| member["machine_id"] != B),
        "callers use these keys outside the log"
    );
    assert_eq!(members["verified_through"], c.applied());

    // Each vouch is written once, however often the log moves on.
    let count = vouches(&world, &a)
        .await
        .into_iter()
        .filter(|found| *found == vouch(A, B))
        .count();
    assert_eq!(count, 1);
    ArchiveMachine::close_all([a.machine, c.machine]).await;
}

#[tokio::test(start_paused = true)]
async fn hub_membership_vouch_rescues_a_computer_already_held_at_an_unknown_writer() {
    let world = World::unseeded();
    let (a, b) = fleet_before_vouches(&world).await;
    a.register("pj-from-a").await;

    // C joined first, so it stopped at B's first entry. It has published neither
    // a key nor a capability list, and must not hold back its own rescue.
    let c = Computer::new(&world, C, &[A]);
    a.roster.0.send_replace(paired(&world, &[B, C]));
    eventually("C to stop at B's first entry", async || {
        c.metric("hubLogHold") == json!({"code":"writer_unknown","writer":B})
    })
    .await;
    assert_eq!(c.applied(), 1);

    upgrade(&world, &b).await;
    eventually("C to follow the whole log", async || {
        let head = LinkTransport(
            world.broker.clone(),
            c.machine.machine.handler.health.clone(),
            C,
        )
        .log_head(Instant::now())
        .await
        .unwrap();
        vouches(&world, &a).await.contains(&vouch(A, B)) && c.applied() == head as i64
    })
    .await;
    assert_follows_whole_log(&c);
    ArchiveMachine::close_all([a.machine, b.machine, c.machine]).await;
}
