use super::*;
use crate::{served_vectors::Approve, RouteAdmission, RouteKey};
use entorhinal_core::agent::retirement::DISPOSE_MANY;

const ROUTE: RouteKey = (127, 1);

async fn retire(node: &Node, ids: &[String], key: &str) -> HandlerOutcome {
    let params = json!({"agent_ids":ids,"request_key":key,"actor":"ck-agents"});
    node.handler
        .handle_served_request(&body(DISPOSE_MANY, params), ROUTE)
        .await
}

#[tokio::test]
async fn hub_retirement_batch_replays_and_a_fresh_rerun_skips_retired_agents() {
    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    let confirmer = Arc::new(Approve {
        summaries: StdMutex::default(),
    });
    rig.a.handler.operator_confirmer = confirmer.clone();
    *rig.a.handler.hub_shared_log.lock().unwrap() = Some(rig.a.log.clone());
    rig.a.handler.route_admissions().insert(
        ROUTE,
        RouteAdmission {
            principal: Some(subc_protocol::Principal::Direct),
            ..Default::default()
        },
    );
    residence::residence(&rig.a, Arc::new(residence::Image::default()));
    within(async {
        while !rig.a.handler.residence().unwrap().ready() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let mut ids = Vec::new();
    for (i, name) in ["Ada", "Grace", "Emmy"].into_iter().enumerate() {
        let sequence = i as u64 + 1;
        let create = AgentOperation::create(sequence, name.into());
        create.plan(&rig.a).append().await.unwrap();
        within(through(&rig.a.handler, sequence)).await;
        ids.push(create.new_id.unwrap());
    }

    let (committed, first_written) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *rig.a.leaf.gate.lock().unwrap() = Some(Gate::LoseAck(committed, released));
    // Hold the first write's reply until a remote rename has changed a later agent.
    let (outcome, ()) = within(async {
        tokio::join!(retire(&rig.a, &ids, "first-batch"), async {
            first_written.await.unwrap();
            through(&rig.b.handler, 4).await;
            AgentOperation {
                method: "agent.rename",
                params: json!({"agent_id":ids[2],"name":"Renamed elsewhere","request_key":"remote-rename"}),
                time: 800,
                new_id: None,
            }
            .plan(&rig.b)
            .append()
            .await
            .unwrap();
            release.send(()).unwrap();
        })
    })
    .await;
    let HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = outcome
    else {
        panic!("expected stale approval with partial progress, got {outcome:?}");
    };
    assert_eq!(code, "operator_approval_stale");
    assert!(message.contains(&ids[2]), "{message}");
    assert_eq!(detail["batch"]["agents"][0]["status"], "retired");
    assert_eq!(detail["batch"]["agents"][1]["status"], "pending");
    assert_eq!(rig.stream.info().await.unwrap().state.last_sequence, 5);

    let fresh = result(retire(&rig.a, &ids, "fresh-batch").await);
    assert_eq!(fresh["agents"][0]["status"], "already retired");
    assert_eq!(fresh["agents"][1]["status"], "retired");
    assert_eq!(fresh["agents"][2]["status"], "retired");
    assert_eq!(result(retire(&rig.a, &ids, "fresh-batch").await), fresh);
    within(through(&rig.b.handler, 7)).await;
    for node in [&rig.a, &rig.b] {
        let store = node.log.sql.test_store();
        for id in &ids {
            assert_eq!(store.agent_row(id).unwrap().unwrap().status, "retired");
        }
    }
    assert_eq!(rig.stream.info().await.unwrap().state.last_sequence, 7);
    let prompts = confirmer.summaries.lock().unwrap();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[0].contains(r#""Ada" (assistant), "Grace" (assistant), "Emmy" (assistant)"#));
    assert!(prompts[1].contains(r#""Ada" (assistant; already retired)"#));
    assert!(prompts[1].contains(r#""Renamed elsewhere" (assistant)"#));
}
