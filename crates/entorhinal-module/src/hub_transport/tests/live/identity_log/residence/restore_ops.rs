use super::*;
use std::collections::BTreeSet;

#[path = "../../../../../restore_ops/joined_tests.rs"]
mod joined_tests;

const HERE: &str = "restore.here";
const RUN: &str = "test-restore-run";
const LOST_MACHINE: &str = "11112222333344445555666677778888";

async fn here(node: &Node) -> HandlerOutcome {
    node.handler
        .handle_served_request(&body(HERE, json!({})), ROUTE)
        .await
}

async fn configure(rig: &IdentityRig, image: Arc<Image>) {
    for node in [&rig.a, &rig.b] {
        *node.handler.hub_shared_log.lock().unwrap() = Some(node.log.clone());
        bind(&node.handler, subc_protocol::Principal::Direct);
        residence(node, image.clone());
        until(|| node.handler.residence().unwrap().ready()).await;
    }
}

async fn append_create(rig: &IdentityRig, node: &Node, create: AgentOperation) -> String {
    let position = create.plan(node).append().await.unwrap().position.unwrap();
    within(async {
        tokio::join!(
            through(&rig.a.handler, position),
            through(&rig.b.handler, position)
        );
    })
    .await;
    create.new_id.unwrap()
}

async fn claim(rig: &IdentityRig, agent: &str, previous: u64, writer: &str, value: Value) -> u64 {
    let revision = put(rig, agent, previous, writer, value).await;
    for node in [&rig.a, &rig.b] {
        let cached = applied(node, agent, revision).await;
        assert_eq!(
            cached.accepted_revision,
            Some(revision),
            "claim for {agent}: {cached:?}"
        );
        until(|| ready_for(node, agent)).await;
    }
    revision
}

#[tokio::test]
async fn restore_here_on_a_live_hub_requires_fresh_positive_origin_evidence() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    bind(&rig.b.handler, subc_protocol::Principal::Direct);
    assert_eq!(error(here(&rig.b).await), "hub_not_ready");

    const SEEDED: &str = "agent_0000000000000042";
    for node in [&rig.a, &rig.b] {
        migrate_identity(node, SEEDED, "Seeded");
    }
    configure(
        &rig,
        Arc::new(Image(HashMap::from([(SEEDED.into(), (Some(B.into()), 1))]))),
    )
    .await;
    let local = append_create(&rig, &rig.b, AgentOperation::create(1, "Local".into())).await;
    let remote = append_create(&rig, &rig.a, AgentOperation::create(2, "Elsewhere".into())).await;
    let previous = claim(&rig, &local, 0, B, record(B, B, 1, false)).await;
    claim(&rig, &remote, 0, A, record(A, A, 1, false)).await;

    assert_eq!(
        result(here(&rig.b).await),
        json!({"here_now":[
            {"what":"fonsos","count":1,"ids":[local],"names":["Local"]}
        ]})
    );

    claim(&rig, &local, previous, B, record(B, B, 2, false)).await;
    let cut = append_create(&rig, &rig.b, AgentOperation::create(3, "Cut".into())).await;
    let mut cut_record = record(B, B, 1, false);
    cut_record["cut_id"] = json!("22".repeat(16));
    claim(&rig, &cut, 0, B, cut_record).await;
    let forced = append_create(&rig, &rig.a, AgentOperation::create(4, "Forced".into())).await;
    claim(&rig, &forced, 0, B, record(B, B, 2, true)).await;
    let foreign = append_create(&rig, &rig.b, AgentOperation::create(5, "Foreign".into())).await;
    claim(&rig, &foreign, 0, B, record(B, B, 1, false)).await;
    // The verified residence still names B. Change only the creator projection
    // to show that residence alone cannot prove the Fonso was made on B.
    store_of(&rig.b.handler).apply_entry("fixture.creator", "{}", "test", None, |tx| {
        tx.execute("UPDATE hub_log_writer SET box=?1 WHERE position=(SELECT log_position FROM registry_journal
            WHERE op='agent.create' AND json_extract(payload_json,'$.entry.agent_id')=?2)", [A, &foreign])?;
        Ok(())
    }).unwrap();
    let mut seeded_record = record(B, B, 1, false);
    seeded_record["seeded"] = json!(true);
    claim(&rig, SEEDED, 0, B, seeded_record).await;

    assert_eq!(
        result(here(&rig.b).await),
        json!({"here_now":[],"refused":{
            "code":"fonso_not_made_here","values":{
                "ids":[local, cut, forced, foreign, SEEDED],"names":["Local","Cut","Forced","Foreign","Seeded"]
            }
        }})
    );
}

async fn remove_lost_member(rig: &IdentityRig) {
    let expected = rig.stream.clone().info().await.unwrap().state.last_sequence;
    let anchor = hub_membership::tests::anchor(A, &rig.keys);
    let id = hub_write::new_op_id().unwrap();
    let signed = fleet_record::prepare(
        &ClaustrumCredentialResolver::with_target(rig.keys.clone(), 0), rig.keys.as_ref(),
        &Header { kind: "member.removed".into(), key: LOG_SUBJECT.into(), writer: B.into(), writer_ep: 0, entry_id: id.clone() },
        &json!({"box_id":A,"epoch":2,"removal_id":"restore-remove-a","key_history":[anchor.fleet_record_ed25519]}),
    ).await.unwrap();
    rig.b
        .leaf
        .session()
        .append(
            signed.into_bytes(),
            expected,
            &id,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    within(through(&rig.b.handler, expected + 1)).await;
}

#[tokio::test]
async fn joined_restore_waits_for_removal_retires_leaves_first_and_retries_without_writes() {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    configure(&rig, Arc::default()).await;
    const WORKSPACE: &str = "ws-0123456789abcdef";
    const PROJECT: &str = "pj-0123456789abcdef";
    for node in [&rig.a, &rig.b] {
        let store = store_of(&node.handler);
        store
            .with_principal("test")
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: WORKSPACE.into(),
                    name: "Restore test".into(),
                },
                700,
            )
            .unwrap();
        store
            .register(entorhinal_core::RegisterRequest {
                project_id: Some(PROJECT.into()),
                name: "Restore project".into(),
                workspace_id: Some(WORKSPACE.into()),
                roots: vec![RegistryStore::canonical_mutation_root(
                    store.store_folder().to_str().unwrap(),
                )
                .unwrap()],
                ..Default::default()
            })
            .unwrap();
    }
    let mut create = AgentOperation::create(1, "Supervisor".into());
    create.params["role"] = json!("workspace_head");
    create.params["workspace_id"] = json!(WORKSPACE);
    let supervisor = append_create(&rig, &rig.b, create).await;
    let mut create = AgentOperation::create(2, "Project head".into());
    create.params["role"] = json!("head");
    create.params["project_id"] = json!(PROJECT);
    create.params["supervisor_agent_id"] = json!(supervisor);
    let head = append_create(&rig, &rig.b, create).await;
    let mut create = AgentOperation::create(3, "Hiree".into());
    create.params["role"] = json!("hiree");
    create.params["project_id"] = json!(PROJECT);
    create.params["supervisor_agent_id"] = json!(head);
    let report = append_create(&rig, &rig.b, create).await;
    for local in [&supervisor, &head, &report] {
        claim(&rig, local, 0, B, record(B, B, 1, false)).await;
    }
    let lost = append_create(&rig, &rig.a, AgentOperation::create(4, "Lost".into())).await;
    let lost_revision = claim(&rig, &lost, 0, A, record(A, A, 1, false)).await;
    let unclaimed =
        append_create(&rig, &rig.a, AgentOperation::create(5, "Unclaimed".into())).await;
    let archived = append_create(&rig, &rig.a, AgentOperation::create(6, "Archived".into())).await;
    let prev = claim(&rig, &archived, 0, A, record(A, A, 1, false)).await;
    let mut archive = record(A, A, 2, false);
    archive["holder"] = json!({"kind":"archive", "archive_id":"33".repeat(16)});
    let archive_revision = claim(&rig, &archived, prev, A, archive).await;

    let handler = &rig.b.handler;
    let store = store_of(handler);
    store
        .apply_entry("fixture.machine", "{}", "test", None, |tx| {
            tx.execute(
                "INSERT INTO member_box(author,box_id) VALUES(?1,?2)",
                [A, LOST_MACHINE],
            )?;
            Ok(())
        })
        .unwrap();
    let retirement = [supervisor.clone(), head.clone(), report.clone()];
    let confirmed = BTreeSet::from(retirement.clone());
    let deadline = Instant::now() + Duration::from_secs(30);
    let check = handler
        .check_joined_restore_take(RUN, LOST_MACHINE, None, None, deadline)
        .await
        .unwrap();
    assert_eq!(check.target_agent_ids, [lost.clone(), unclaimed.clone()]);
    assert_eq!(
        check
            .made_here
            .iter()
            .map(|f| f.agent_id.clone())
            .collect::<Vec<_>>(),
        retirement
    );
    assert_eq!(check.skipped_archived, std::slice::from_ref(&archived));
    assert_eq!(
        handler
            .execute_joined_restore_take(RUN, LOST_MACHINE, &BTreeSet::new(), false, None, deadline)
            .await
            .unwrap_err()
            .code,
        "plan_changed"
    );
    assert_eq!(rig.stream.info().await.unwrap().state.last_sequence, 6);

    let (result, ()) = tokio::join!(
        handler.execute_joined_restore_take(RUN, LOST_MACHINE, &confirmed, false, None, deadline),
        async {
            within(through(handler, 9)).await;
            // All retirements committed, but neither takeover can land until
            // the lost computer is removed from membership.
            assert_eq!(
                rig.kv
                    .entry(format!("residence.{lost}"))
                    .await
                    .unwrap()
                    .unwrap()
                    .revision,
                lost_revision
            );
            assert!(rig
                .kv
                .entry(format!("residence.{unclaimed}"))
                .await
                .unwrap()
                .is_none());
            remove_lost_member(&rig).await;
        },
    );
    let result = result.unwrap();
    assert_eq!(result.retired, [report, head, supervisor]);
    assert_eq!(result.taken, [lost.clone(), unclaimed.clone()]);
    assert!(result.already_here.is_empty());
    assert_eq!(result.skipped_archived, std::slice::from_ref(&archived));
    let service = handler.residence().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    for target in [&lost, &unclaimed] {
        until_async(|| async {
            service
                .restore_claim(target, deadline)
                .await
                .ok()
                .flatten()
                .is_some_and(|(record, _)| record.computer() == Some(B))
        })
        .await;
    }
    let head_before_retry = rig.stream.info().await.unwrap().state.last_sequence;
    let retry = handler
        .execute_joined_restore_take(RUN, LOST_MACHINE, &confirmed, false, None, deadline)
        .await
        .unwrap();
    assert!(retry.retired.is_empty() && retry.taken.is_empty());
    assert_eq!(retry.already_here, [lost, unclaimed]);
    assert_eq!(retry.skipped_archived, std::slice::from_ref(&archived));
    assert_eq!(
        rig.stream.info().await.unwrap().state.last_sequence,
        head_before_retry
    );
    assert_eq!(
        rig.kv
            .entry(format!("residence.{archived}"))
            .await
            .unwrap()
            .unwrap()
            .revision,
        archive_revision
    );
}

/// B follows the shared list past a computer it never paired with, so it can't
/// verify where that computer's Fonsos live.
#[tokio::test]
async fn restore_passes_over_fonsos_recorded_by_a_computer_it_never_met() {
    const UNMET: &str = "cccccccccccccccccccccccccccccccc";
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    configure(&rig, Arc::new(Image(HashMap::new()))).await;
    let local = append_create(&rig, &rig.b, AgentOperation::create(1, "Local".into())).await;
    claim(&rig, &local, 0, B, record(B, B, 1, false)).await;
    let lost = append_create(&rig, &rig.a, AgentOperation::create(2, "Lost".into())).await;
    claim(&rig, &lost, 0, A, record(A, A, 1, false)).await;
    let mut beyond = Vec::new();
    for (number, name, holder) in [(3, "Theirs", UNMET), (4, "Handed over", A)] {
        let agent = append_create(&rig, &rig.a, AgentOperation::create(number, name.into())).await;
        put(&rig, &agent, 0, UNMET, record(UNMET, holder, 1, false)).await;
        let service = rig.b.handler.residence().unwrap();
        until(|| service.unmet_writer(&agent).as_deref() == Some(UNMET)).await;
        beyond.push(agent);
    }
    let handed_over = beyond.pop().unwrap();

    assert_eq!(
        result(here(&rig.b).await),
        json!({"here_now":[{"what":"fonsos","count":1,"ids":[local],"names":["Local"]}]})
    );

    let handler = &rig.b.handler;
    store_of(handler)
        .apply_entry("fixture.machine", "{}", "test", None, |tx| {
            tx.execute(
                "INSERT INTO member_box(author,box_id) VALUES(?1,?2)",
                [A, LOST_MACHINE],
            )?;
            Ok(())
        })
        .unwrap();
    remove_lost_member(&rig).await;
    let confirmed = BTreeSet::from([local]);
    let deadline = Instant::now() + Duration::from_secs(30);
    let lived_there = BTreeSet::from([lost.clone(), handed_over.clone()]);

    // The backup says that one of them lived on the lost computer. The others
    // come back at once, and the refusal is one that the takeover retries.
    let refusal = handler
        .execute_joined_restore_take(
            RUN,
            LOST_MACHINE,
            &confirmed,
            true,
            Some(&lived_there),
            deadline,
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "hub_not_ready");
    assert!(refusal.message.contains(UNMET), "{}", refusal.message);
    let service = handler.residence().unwrap();
    until_async(|| async {
        service
            .restore_claim(&lost, deadline)
            .await
            .ok()
            .flatten()
            .is_some_and(|(record, _)| record.computer() == Some(B))
    })
    .await;

    // Without a list nobody knows whether they lived there.
    assert!(handler
        .execute_joined_restore_take(RUN, LOST_MACHINE, &confirmed, true, None, deadline)
        .await
        .is_err());

    let lived_there = BTreeSet::from([lost.clone()]);
    let done = handler
        .execute_joined_restore_take(
            RUN,
            LOST_MACHINE,
            &confirmed,
            true,
            Some(&lived_there),
            deadline,
        )
        .await
        .unwrap();
    assert_eq!(done.already_here, [lost]);
    assert!(done.taken.is_empty());
}
