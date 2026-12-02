//! Samples for `agent.retired_chats`, recorded from the real handler. Magic
//! Context deletes a retired agent's chat data on the strength of this reply,
//! so every case builds its agents through the store's own write paths.

use super::*;
use crate::retired_chats::METHOD;
use entorhinal_core::{move_record::MoveRef, SessionRegistration};

const MC_ROUTE: RouteKey = (931, 1);
const PREFRONTAL_ROUTE: RouteKey = (932, 1);
const DIRECT_ROUTE: RouteKey = (933, 1);
const MC: &str = "magic-context";

const RETIRED: &str = "agent_00000000000007a1";
const MERGED: &str = "agent_00000000000007b1";
const MERGED_FIRST: &str = "agent_00000000000007b2";
const CARRIED: &str = "agent_00000000000007c1";
const LIVE: &str = "agent_00000000000007d1";
const PROJECT_ROOT: &str = "/workspace/retired-chats";

struct ChatFixture {
    sessions: SessionFixture,
}

impl ChatFixture {
    async fn new(label: &str) -> Self {
        let sessions = SessionFixture::new(label).await;
        // Importing an empty core snapshot cuts agent identity over to this
        // store, which agent writes and session registration require.
        drop(sessions.snapshot());
        let imported = sessions.import().await;
        let HandlerOutcome::Response(_) = imported else {
            panic!("retired-chats import refused: {}", refusal(imported));
        };
        for (route, principal) in [
            (MC_ROUTE, reserved(MC)),
            (PREFRONTAL_ROUTE, reserved(WRITER_MODULE)),
            (DIRECT_ROUTE, Principal::Direct),
        ] {
            sessions
                .handler
                .route_admissions()
                .insert(route, RouteAdmission::from_bind(Some(principal), None));
        }
        Self { sessions }
    }

    fn store(&self) -> RegistryStore {
        self.sessions.store()
    }

    fn create(&self, id: &str, name: &str) {
        self.store()
            .with_principal("reserved:prefrontal")
            .agent_mutation_with_id(
                "agent.create",
                json!({"role":"assistant","name":name,"tag":"Alfonso","request_key":format!("retired-chats-create-{id}")}),
                700,
                Some(id),
            )
            .unwrap();
    }

    fn merge(&self, id: &str, into: &str) {
        self.store()
            .with_principal("reserved:prefrontal")
            .agent_mutation(
                "agent.merge",
                json!({"agent_id":id,"into_agent_id":into,"request_key":format!("retired-chats-merge-{id}")}),
                700,
            )
            .unwrap();
    }

    fn retire(&self, id: &str) {
        self.store()
            .with_principal("reserved:prefrontal")
            .agent_mutation(
                "agent.dispose",
                json!({"agent_id":id,"request_key":format!("retired-chats-dispose-{id}")}),
                700,
            )
            .unwrap();
    }

    /// Register a host session the way the orchestrator does. The harness
    /// names its runner too, so one session id can sit under two harnesses.
    fn register(
        &self,
        agent_id: &str,
        harness: &str,
        session_ref: &str,
        session: &str,
        role: &str,
    ) {
        self.store()
            .register_session(&SessionRegistration {
                agent_id,
                ref_kind: &format!("{harness}-session"),
                session_ref,
                harness,
                session_id: session,
                project_root: Some(PROJECT_ROOT),
                registered_by: "orchestrator",
                runner: Some(harness),
                role: Some(role),
                network: None,
                now_ms: 700,
            })
            .unwrap();
    }

    /// Receive `agent_id` from another computer carrying one session
    /// reference that was never opened here, through the move receiver's own
    /// activation checkpoint, which writes a binding with no host session.
    fn carry_in(&self, agent_id: &str, session_ref: &str) {
        self.carry_in_bindings(agent_id, session_ref, &[]);
    }

    fn carry_in_bindings(
        &self,
        agent_id: &str,
        session_ref: &str,
        carried: &[entorhinal_core::session_carry::CarriedBinding],
    ) {
        let refs = [MoveRef {
            ref_kind: "broca-session".into(),
            reference: session_ref.into(),
        }];
        let row = AgentMove {
            cut_id: "cut-retired-chats".into(),
            agent_id: agent_id.into(),
            side: MoveSide::Receiver,
            peer: "peer".into(),
            step: MoveStep::Activating,
            plan: json!({"participants":[{"module_id":"broca","refs":refs,"external":[]}]}),
            request_body: None,
            record_version: 1,
            claim_version: None,
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: None,
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 700,
            updated_at_ms: 700,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        };
        let store = self.store();
        store.insert_agent_move(&row).unwrap();
        let mut activated = row;
        activated.step = MoveStep::Activated;
        activated.activated_at_ms = Some(700);
        store
            .activate_agent_move_carrying(&activated, &refs, carried)
            .unwrap();
    }

    /// One served request and its reply, in the `agent-sessions-v1` record
    /// layout.
    async fn record(
        &self,
        records: &mut Vec<String>,
        route: RouteKey,
        principal: Value,
        params: Value,
    ) -> Value {
        let request = serde_json::to_vec(&json!({"method":METHOD,"params":params})).unwrap();
        let outcome = self
            .sessions
            .handler
            .handle_served_request(&request, route)
            .await;
        let reply = match outcome {
            HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
            refused => serde_json::to_string(&refusal(refused)).unwrap(),
        };
        records.push(format!(
            "  {{\"request\":{},\"principal\":{principal},\"reply\":{reply}}}",
            String::from_utf8(request).unwrap(),
        ));
        serde_json::from_str(&reply).unwrap()
    }

    async fn mc(&self, records: &mut Vec<String>, params: Value) -> Value {
        let reply = self
            .record(
                records,
                MC_ROUTE,
                json!({"kind":"reserved","moduleId":MC}),
                params,
            )
            .await;
        assert_eq!(reply["result"]["incarnation"], INCARNATION, "{reply}");
        reply["result"].clone()
    }
}

fn sessions(result: &Value) -> Vec<(&str, &str, Option<&str>)> {
    result["chats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|chat| {
            (
                chat["retired_agent_id"].as_str().unwrap(),
                chat["agent_id"].as_str().unwrap(),
                chat["session"].as_str(),
            )
        })
        .collect()
}

#[tokio::test]
#[ignore = "review: SES-05"]
async fn registry_review_retired_chat_carried_with_host_metadata_was_not_opened_here() {
    let f = ChatFixture::new("retired-chats-carried-host").await;
    f.create(CARRIED, "Carried");
    f.create(RETIRED, "Retired survivor");
    let carried = entorhinal_core::session_carry::CarriedBinding {
        ref_kind: "broca-session".into(),
        session_ref: "carried-ref".into(),
        runner: Some("broca".into()),
        harness: Some("broca".into()),
        session_id: Some("source-host-id".into()),
        project_root: PROJECT_ROOT.into(),
        registered_by: "host".into(),
        registered_at_ms: 500,
        ended_at_ms: None,
        network_history: vec![],
        held_on: None,
    };
    f.carry_in_bindings(CARRIED, "carried-ref", &[carried]);
    f.merge(CARRIED, RETIRED);
    f.retire(RETIRED);

    let page = f.mc(&mut vec![], json!({})).await;
    let chat = &page["chats"][0];
    assert_eq!(chat["retired_agent_id"], RETIRED);
    assert_eq!(chat["ref"], "carried-ref");
    assert_eq!(chat["opened_here"], false);
    assert!(chat["harness"].is_null() && chat["session"].is_null());
}

#[tokio::test]
async fn agent_retired_chats_records_match_published_file() {
    let mut records = Vec::new();

    // 1. Nothing retired yet.
    let empty = ChatFixture::new("retired-chats-empty").await;
    let result = empty.mc(&mut records, json!({})).await;
    assert_eq!(result["chats"], json!([]));
    assert_eq!(result["next_cursor"], Value::Null);
    assert_eq!(result["caught_up"], true);
    drop(empty);

    // 2. An Alfonso retired directly, with a head chat and a delegated one.
    let direct = ChatFixture::new("retired-chats-direct").await;
    direct.create(RETIRED, "Alfonso");
    direct.register(
        RETIRED,
        "broca",
        "0123456789abcdef0123456789abcdef",
        &format!("alfonso:head:{RETIRED}"),
        "head",
    );
    direct.register(
        RETIRED,
        "broca",
        "1123456789abcdef0123456789abcdef",
        "alfonso:bg_0123456789abcdef",
        "delegated",
    );
    direct.retire(RETIRED);
    let result = direct.mc(&mut records, json!({})).await;
    assert_eq!(
        sessions(&result),
        [
            (
                RETIRED,
                RETIRED,
                Some(format!("alfonso:head:{RETIRED}").as_str())
            ),
            (RETIRED, RETIRED, Some("alfonso:bg_0123456789abcdef")),
        ]
    );
    assert!(result["chats"][0].get("role").is_none());
    assert_eq!(result["chats"][1]["role"], "delegated");
    drop(direct);

    // 3. A chat carried in by a move and never opened here.
    let carried = ChatFixture::new("retired-chats-carried").await;
    carried.create(CARRIED, "Alfonso");
    carried.carry_in(CARRIED, "2123456789abcdef0123456789abcdef");
    carried.retire(CARRIED);
    let result = carried.mc(&mut records, json!({})).await;
    assert_eq!(sessions(&result), [(CARRIED, CARRIED, None)]);
    assert_eq!(result["chats"][0]["opened_here"], false);
    assert_eq!(result["chats"][0]["harness"], Value::Null);
    assert_eq!(result["chats"][0]["also_held_by"], json!([]));
    drop(carried);

    // 4. A chat reached through one merge.
    let merged = ChatFixture::new("retired-chats-merge").await;
    merged.create(RETIRED, "Alfonso");
    merged.create(MERGED, "Luma");
    merged.register(
        MERGED,
        "broca",
        "3123456789abcdef0123456789abcdef",
        &format!("alfonso:head:{MERGED}"),
        "head",
    );
    merged.merge(MERGED, RETIRED);
    merged.retire(RETIRED);
    let result = merged.mc(&mut records, json!({})).await;
    assert_eq!(
        sessions(&result),
        [(
            RETIRED,
            MERGED,
            Some(format!("alfonso:head:{MERGED}").as_str())
        )]
    );
    drop(merged);

    // 5. A chat reached through a chain of two merges.
    let chain = ChatFixture::new("retired-chats-chain").await;
    chain.create(RETIRED, "Alfonso");
    chain.create(MERGED, "Luma");
    chain.create(MERGED_FIRST, "Sora");
    chain.register(
        MERGED_FIRST,
        "broca",
        "4123456789abcdef0123456789abcdef",
        &format!("alfonso:head:{MERGED_FIRST}"),
        "head",
    );
    chain.merge(MERGED_FIRST, MERGED);
    chain.merge(MERGED, RETIRED);
    chain.retire(RETIRED);
    let result = chain.mc(&mut records, json!({})).await;
    assert_eq!(
        sessions(&result),
        [(
            RETIRED,
            MERGED_FIRST,
            Some(format!("alfonso:head:{MERGED_FIRST}").as_str())
        )]
    );
    drop(chain);

    // 6. The same session id held under another harness by a live agent.
    let shared = ChatFixture::new("retired-chats-shared").await;
    shared.create(RETIRED, "Alfonso");
    shared.create(LIVE, "Nova");
    let session = "5123456789abcdef0123456789abcdef";
    shared.register(
        RETIRED,
        "broca",
        "6123456789abcdef0123456789abcdef",
        session,
        "head",
    );
    shared.register(
        LIVE,
        "pi",
        "7123456789abcdef0123456789abcdef",
        session,
        "head",
    );
    shared.retire(RETIRED);
    let result = shared.mc(&mut records, json!({})).await;
    assert_eq!(sessions(&result), [(RETIRED, RETIRED, Some(session))]);
    assert_eq!(
        result["chats"][0]["also_held_by"],
        json!([{"agent_id":LIVE,"harness":"pi"}])
    );
    drop(shared);

    // 7. On a hub whose log tail has not yet applied up to the head it read
    // when it last connected.
    let behind = ChatFixture::new("retired-chats-behind").await;
    behind.create(RETIRED, "Alfonso");
    behind.register(
        RETIRED,
        "broca",
        "8123456789abcdef0123456789abcdef",
        &format!("alfonso:head:{RETIRED}"),
        "head",
    );
    behind.retire(RETIRED);
    // Installed hub log state as the hub tests seed it; the tail itself is
    // not started, so its membership barrier is set the way it reports
    // "loading" while it catches up.
    behind
        .store()
        .apply_entry("fixture.hub_log", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=0,last_seen_head=0 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let membership = &behind.sessions.handler.health.hub_membership;
    membership.store(1, std::sync::atomic::Ordering::Release);
    let result = behind.mc(&mut records, json!({})).await;
    assert_eq!(result["caught_up"], false);
    assert_eq!(result["chats"].as_array().unwrap().len(), 1);
    // Once the tail reports it has caught up, the same read says so.
    membership.store(2, std::sync::atomic::Ordering::Release);
    let request = serde_json::to_vec(&json!({"method":METHOD,"params":{}})).unwrap();
    let HandlerOutcome::Response(bytes) = behind
        .sessions
        .handler
        .handle_served_request(&request, MC_ROUTE)
        .await
    else {
        panic!("caught-up read refused");
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["caught_up"],
        true
    );
    drop(behind);

    // 8. Longer than one page: page 1 with a cursor, then page 2 with it.
    let paged = ChatFixture::new("retired-chats-paged").await;
    paged.create(RETIRED, "Alfonso");
    for (index, session_ref) in [
        "9123456789abcdef0123456789abcdef",
        "a123456789abcdef0123456789abcdef",
        "b123456789abcdef0123456789abcdef",
    ]
    .into_iter()
    .enumerate()
    {
        paged.register(
            RETIRED,
            "broca",
            session_ref,
            &format!("alfonso:bg_page{index}"),
            "delegated",
        );
    }
    paged.retire(RETIRED);
    let first = paged.mc(&mut records, json!({"limit":2})).await;
    assert_eq!(first["chats"].as_array().unwrap().len(), 2);
    let cursor = first["next_cursor"].as_str().unwrap().to_owned();
    let second = paged
        .mc(&mut records, json!({"cursor":cursor,"limit":2}))
        .await;
    assert_eq!(
        sessions(&second),
        [(RETIRED, RETIRED, Some("alfonso:bg_page2"))]
    );
    assert_eq!(second["next_cursor"], Value::Null);

    // 9. Every caller other than Magic Context is refused, the operator too.
    for (route, principal) in [
        (
            PREFRONTAL_ROUTE,
            json!({"kind":"reserved","moduleId":WRITER_MODULE}),
        ),
        (DIRECT_ROUTE, json!({"kind":"direct"})),
    ] {
        let refused = paged
            .record(&mut records, route, principal, json!({}))
            .await;
        assert_eq!(refused["code"], "caller_forbidden", "{refused}");
    }
    drop(paged);

    published_file(
        "agent-retired-chats-v1",
        "agent-retired-chats.json",
        records,
    );
}

#[test]
fn agent_retired_chats_checksums_match_the_samples() {
    use sha2::{Digest, Sha256};
    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-retired-chats-v1");
    let sums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
    let mut listed = Vec::new();
    for line in sums.lines() {
        let (sum, name) = line.split_once("  ").expect("a SHA256SUMS line");
        let actual = format!(
            "{:x}",
            Sha256::digest(std::fs::read(directory.join(name)).unwrap())
        );
        assert_eq!(actual, sum, "SHA256SUMS is stale for {name}");
        listed.push(name.to_owned());
    }
    assert_eq!(listed, ["agent-retired-chats.json"]);
}

#[tokio::test]
async fn agent_retired_chats_refuses_bad_requests_like_agent_sessions() {
    let fixture = ChatFixture::new("retired-chats-bad-requests").await;
    let mut records = Vec::new();
    for (params, message) in [
        (json!({"unexpected":true}), "unknown field `unexpected`"),
        (json!({"limit":0}), "limit must be 1 to 500"),
        (json!({"limit":501}), "limit must be 1 to 500"),
        (
            json!({"cursor":"not a cursor"}),
            "cursor was not issued by agent.retired_chats",
        ),
    ] {
        let refused = fixture
            .record(
                &mut records,
                MC_ROUTE,
                json!({"kind":"reserved","moduleId":MC}),
                params,
            )
            .await;
        assert_eq!(refused["code"], "invalid_request", "{refused}");
        assert!(
            refused["message"].as_str().unwrap().contains(message),
            "{refused}"
        );
    }
    // Unbound or unverified routes are refused like any other caller.
    for principal in [Some(reserved("aft")), Some(Principal::Unverified), None] {
        assert_eq!(
            crate::retired_chats::admit(principal.as_ref())
                .unwrap_err()
                .code,
            "caller_forbidden"
        );
    }
    assert!(crate::retired_chats::admit(Some(&reserved(MC))).is_ok());
}
