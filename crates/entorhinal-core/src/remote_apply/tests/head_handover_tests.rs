use super::*;

const HEAD: &str = "agent_ffffffffffffffff";
const RETIRED: &str = "agent_1000000000000000";
const MERGED: &str = "agent_2000000000000000";
const FIRST: &str = "agent_0000000000000001";
const SECOND: &str = "agent_0000000000000002";
const UNASSIGNED: &str = "agent_0000000000000003";
const OTHER_HEAD: &str = "agent_3000000000000000";
const OTHER_REPORT: &str = "agent_0000000000000004";
const LIVE_HEAD: &str = "agent_4000000000000000";
const LIVE_REPORT: &str = "agent_0000000000000005";
const PROJECT: &str = "pj-team";

fn create(f: &Fixture, role: &str, project: &str, id: &str, supervisor: Option<&str>) -> Value {
    serde_json::from_slice(
        &f.store
            .with_principal("test")
            .agent_mutation_with_id(
                "agent.create",
                json!({"role":role,"project_id":project,"name":id,"tag":"team",
                "request_key":id,"actor":"test-hire","supervisor_agent_id":supervisor}),
                100,
                Some(id),
            )
            .unwrap(),
    )
    .unwrap()
}

fn retire(f: &Fixture, id: &str) {
    f.store
        .agent_mutation(
            "agent.dispose",
            json!({"request_key":format!("retire-{id}"),"agent_id":id}),
            200,
        )
        .unwrap();
}

fn legacy_supervisor(f: &Fixture, report: &str, head: &str) {
    let mut row = f.store.agent_row(report).unwrap().unwrap();
    row.supervisor_agent_id = Some(head.into());
    row.agent_generation += 1;
    let op = crate::agent::SET_SUPERVISOR_OP;
    let mut entry = AgentChangeEntry::new(op, row, vec![]);
    entry.seq = f.store.generation().unwrap() + 1;
    let payload = json!({"entry":entry});
    f.store
        .apply_entry(op, &payload.to_string(), "test", None, |tx| {
            crate::agent::replay_agent_entry(tx, op, &payload)
        })
        .unwrap();
}

fn family(f: &Fixture) {
    for project in [PROJECT, "pj-other", "pj-live"] {
        register(f, project, vec![f.dir(project)], Some("W"));
    }
    f.store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    create(f, "head", PROJECT, RETIRED, None);
    create(f, "hiree", PROJECT, FIRST, Some(RETIRED));
    retire(f, RETIRED);
    create(f, "head", PROJECT, MERGED, None);
    create(f, "hiree", PROJECT, SECOND, Some(MERGED));
    create(f, "hiree", PROJECT, UNASSIGNED, None);
    f.store
        .agent_mutation(
            "agent.merge",
            json!({"request_key":"merge-head","agent_id":MERGED,"into_agent_id":UNASSIGNED}),
            200,
        )
        .unwrap();
    legacy_supervisor(f, FIRST, RETIRED);
    create(f, "head", "pj-other", OTHER_HEAD, None);
    create(f, "hiree", "pj-other", OTHER_REPORT, Some(OTHER_HEAD));
    retire(f, OTHER_HEAD);
    create(f, "head", "pj-live", LIVE_HEAD, None);
    create(f, "hiree", "pj-live", LIVE_REPORT, Some(LIVE_HEAD));
}

fn seed(source: &Fixture, receiver: &Fixture) {
    enable(receiver);
    let snapshot = source.store.agent_snapshot().unwrap();
    let agents = snapshot
        .agents
        .into_iter()
        .map(|row| {
            let claims = snapshot
                .claims
                .iter()
                .filter(|claim| claim.agent_id == row.agent_id)
                .cloned()
                .collect();
            AgentChangeEntry::new("agent.import", row, claims)
        })
        .collect();
    receiver
        .store
        .apply_remote_entry(&envelope(1, &state(source).snapshot(agents), true), None)
        .unwrap();
}

fn shared_entry(f: &Fixture, after: i64) -> Value {
    f.store
        .read(|conn| {
            let bytes = conn.query_row(
                "SELECT entry FROM registry_journal WHERE seq > ?1 AND stream='shared'",
                [after],
                |r| r.get::<_, Vec<u8>>(0),
            )?;
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM registry_journal WHERE seq > ?1 AND stream='shared'",
                    [after],
                    |r| r.get::<_, i64>(0),
                )?,
                1
            );
            serde_json::from_slice(&bytes).map_err(decode_error)
        })
        .unwrap()
}

fn assert_team(f: &Fixture, since: i64, created: bool) {
    let feed = f.store.agent_changes(since, Some(100)).unwrap().entries;
    if created {
        assert_eq!(
            (feed[0].op.as_str(), feed[0].agent_id.as_str()),
            ("agent.create", HEAD)
        );
    }
    let reports = &feed[usize::from(created)..];
    assert_eq!(
        reports
            .iter()
            .map(|entry| entry.agent_id.as_str())
            .collect::<Vec<_>>(),
        [FIRST, SECOND]
    );
    for entry in reports {
        assert_eq!(entry.op, crate::agent::SET_SUPERVISOR_OP);
        assert_eq!(entry.row.supervisor_agent_id.as_deref(), Some(HEAD));
        assert!(entry.claims.is_empty());
    }
    for (id, supervisor) in [
        (UNASSIGNED, None),
        (OTHER_REPORT, Some(OTHER_HEAD)),
        (LIVE_REPORT, Some(LIVE_HEAD)),
    ] {
        let row = f.store.agent_row(id).unwrap().unwrap();
        assert_eq!(row.supervisor_agent_id.as_deref(), supervisor);
        assert_eq!(row.agent_generation, 1);
    }
    check_rebuild(f);
}

#[test]
fn head_handover_create_is_ordered_and_replays_on_writer_and_receiver() {
    for shared in [false, true] {
        let writer = Fixture::new("handover-writer");
        family(&writer);
        let receiver = Fixture::new("handover-receiver");
        if shared {
            enable(&writer);
            seed(&writer, &receiver);
        }
        let since = writer.store.generation().unwrap();
        let first = writer.store.agent_row(FIRST).unwrap().unwrap();
        let second = writer.store.agent_row(SECOND).unwrap().unwrap();
        assert_eq!(first.supervisor_agent_id.as_deref(), Some(RETIRED));
        assert_eq!(second.supervisor_agent_id.as_deref(), Some(MERGED));
        let reply = create(&writer, "head", PROJECT, HEAD, None);
        assert_eq!(reply["result"]["generation"], since + 3);
        assert_team(&writer, since, true);
        for before in [first, second] {
            let after = writer.store.agent_row(&before.agent_id).unwrap().unwrap();
            assert_eq!(after.agent_generation, before.agent_generation + 1);
            assert_eq!(after.updated_at_ms, 100);
        }
        if shared {
            let body = shared_entry(&writer, since);
            assert_eq!(body["op"], "project.shared");
            assert_eq!(body["tables"], json!({}));
            assert_eq!(body["agents"][0]["agent_id"], HEAD);
            assert_eq!(body["agents"][1]["agent_id"], FIRST);
            assert_eq!(body["agents"][2]["agent_id"], SECOND);

            // Both malformed entries must roll back before the valid one lands.
            let cursor = receiver.store.generation().unwrap();
            let mut reports_first = body.clone();
            reports_first["agents"].as_array_mut().unwrap().swap(0, 1);
            let mut with_tables = body.clone();
            with_tables["tables"] = json!({"project":{"upsert":[],"delete":[]}});
            for invalid in [reports_first, with_tables] {
                let error = receiver
                    .store
                    .apply_remote_entry(&envelope(2, &invalid, false), None)
                    .unwrap_err();
                assert!(
                    error.to_string().contains("invalid head handover bundle"),
                    "{error}"
                );
                assert_eq!(receiver.store.generation().unwrap(), cursor);
            }
            receiver
                .store
                .apply_remote_entry(&envelope(2, &body, false), None)
                .unwrap();
            assert_team(&receiver, cursor, true);
        }
    }
}

#[test]
fn head_handover_backfill_journals_one_batch_and_replays_on_both_stores() {
    let writer = Fixture::new("backfill-writer");
    family(&writer);
    create(&writer, "head", PROJECT, HEAD, None);
    legacy_supervisor(&writer, FIRST, RETIRED);
    legacy_supervisor(&writer, SECOND, MERGED);
    enable(&writer);
    let receiver = Fixture::new("backfill-receiver");
    seed(&writer, &receiver);
    let since = writer.store.generation().unwrap();
    let plans = writer.store.orphaned_project_reports().unwrap();
    assert_eq!(plans.len(), 1);
    assert_eq!(
        plans[0].reports,
        [
            (FIRST.into(), RETIRED.into()),
            (SECOND.into(), MERGED.into())
        ]
    );
    let adopt = |key| {
        serde_json::from_slice::<Value>(
            &writer
                .store
                .with_principal("test")
                .adopt_orphaned_project_reports(&plans[0], key, 250)
                .unwrap(),
        )
        .unwrap()
    };
    assert_eq!(
        adopt("batch")["result"],
        json!({"changed":true,"moved":2,"generation":since+2})
    );
    assert_eq!(adopt("batch")["result"]["generation"], since + 2);
    assert_eq!(adopt("stale-plan")["result"]["changed"], false);
    assert!(writer.store.orphaned_project_reports().unwrap().is_empty());
    assert_eq!(writer.store.generation().unwrap(), since + 2);
    assert_team(&writer, since, false);
    let body = shared_entry(&writer, since);
    assert_eq!(body["op"], "project.shared");
    assert_eq!(body["tables"], json!({}));
    let cursor = receiver.store.generation().unwrap();
    receiver
        .store
        .apply_remote_entry(&envelope(2, &body, false), None)
        .unwrap();
    assert_team(&receiver, cursor, false);
}
