use super::*;
use crate::{
    agent_ops::{tests::Yes, OperatorConfirmError, OperatorConfirmer},
    tests::{app_stamp, phone_stamp, reserved},
    ModuleHandler, RouteBindRequest, RouteHandle,
};
use subc_protocol::{scope::ScopeStamp, Principal};

const PHONE: RouteKey = (69, 1);
const DESKTOP: RouteKey = (70, 1);

async fn bind(machine: &ArchiveMachine, route: RouteKey, principal: Principal, stamp: ScopeStamp) {
    machine
        .machine
        .handler
        .on_bind(
            &RouteBindRequest::new(
                RouteHandle::detached(route.0, route.1),
                subc_protocol::RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("paired-device-test", "test"),
            )
            .with_principal(principal)
            .with_scope(stamp),
        )
        .await;
}

async fn bind_phone(machine: &ArchiveMachine) {
    machine
        .machine
        .handler
        .health
        .origin
        .set_daemon(Some(machine.box_id.into()));
    let mut stamp = phone_stamp(None);
    stamp.attributes.federated.as_mut().unwrap().peer_name = "Asking phone".into();
    bind(machine, PHONE, reserved("callosum"), stamp).await;
}

#[derive(Default)]
struct Prompt {
    decline: bool,
    calls: Mutex<Vec<String>>,
}

impl Prompt {
    fn assert_calls(&self, actions: &[&str]) {
        let calls = self.calls.lock().unwrap();
        assert_eq!(calls.len(), actions.len(), "{calls:?}");
        for (summary, action) in calls.iter().zip(actions) {
            assert!(summary.starts_with(action), "{summary}");
            assert!(
                summary.ends_with("; on ‹computer aaaaaaaa›, asked from ‹Asking phone›"),
                "{summary}"
            );
        }
    }
}

#[async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert_eq!(route, PHONE);
        self.calls.lock().unwrap().push(summary.into());
        if self.decline {
            Err(OperatorConfirmError::Declined)
        } else {
            Ok(())
        }
    }

    async fn confirm_operation(
        &self,
        _: &str,
        _: RouteKey,
        _: &str,
    ) -> Result<(), OperatorConfirmError> {
        panic!("a paired phone must confirm on the asking route");
    }
}

pub(super) async fn moves_list() -> MoveRecords {
    let world = World::new().await;
    let mut a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    bind_phone(&a).await;
    bind(&a, DESKTOP, reserved("callosum"), app_stamp()).await;

    let mut records = MoveRecords::default();
    let decline = Arc::new(Prompt {
        decline: true,
        ..Prompt::default()
    });
    a.machine.handler.operator_confirmer = decline.clone();
    let reply = records
        .call_on(
            "phone-move-declined",
            &a,
            PHONE,
            MOVE,
            move_request(B, "declined"),
        )
        .await;
    assert_eq!(reply["code"], "operator_declined", "{reply}");
    decline.assert_calls(&["move Fonso "]);
    assert!(a.machine.store().list_agent_moves().unwrap().is_empty());

    let prompt = Arc::new(Prompt::default());
    a.machine.handler.operator_confirmer = prompt.clone();
    let first = move_request(B, "first-move");
    let accepted = records
        .call_on("phone-move-accepted", &a, PHONE, MOVE, first.clone())
        .await;
    let finished_cut = records.cut(&accepted);
    let replay = records
        .call_on("phone-move-replay", &a, PHONE, MOVE, first)
        .await;
    assert_eq!(
        replay,
        json!({"result":{"cut_id":finished_cut, "step":"preparing"}})
    );
    prompt.assert_calls(&["move Fonso "]);

    a.drive_to(&finished_cut, MoveStep::Exported).await;
    let abort_request = json!({"cut_id":finished_cut,"request_key":"abort-first-move"});
    let reply = records
        .call_on("phone-abort-accepted", &a, PHONE, ABORT, abort_request)
        .await;
    assert_eq!(
        reply["result"]["abort_requested"]["reason"], "operator",
        "{reply}"
    );
    prompt.assert_calls(&["move Fonso ", "abort move "]);

    script(
        &a,
        "agent_data.abort",
        "digest_mismatch",
        "Runner cannot verify its frozen data",
    );
    a.tick(&finished_cut).await;
    assert!(a.row(&finished_cut).abort_stuck());
    let retry = json!({"cut_id":finished_cut,"request_key":"retry-first-abort"});
    let reply = records
        .call_on("phone-abort-stuck-refused", &a, PHONE, ABORT, retry.clone())
        .await;
    assert_eq!(reply["code"], "caller_forbidden", "{reply}");
    let desktop = a.call(DESKTOP, ABORT, retry.clone()).await;
    assert!(matches!(desktop, HandlerOutcome::Error { code, .. } if code == "caller_forbidden"));
    prompt.assert_calls(&["move Fonso ", "abort move "]);

    a.machine.handler.operator_confirmer = Arc::new(Yes);
    let direct = a.call(DIRECT, ABORT, retry).await;
    assert!(matches!(direct, HandlerOutcome::Response(_)), "{direct:?}");
    assert!(a.worker().consume_abort_retry(&finished_cut).await.unwrap());
    a.drive_to(&finished_cut, MoveStep::Aborted).await;

    a.machine.handler.operator_confirmer = prompt.clone();
    let reply = records
        .call_on(
            "phone-second-move",
            &a,
            PHONE,
            MOVE,
            move_request(B, "second-move"),
        )
        .await;
    let open_cut = records.cut(&reply);
    let open = records
        .call_on(
            "phone-move-status",
            &a,
            PHONE,
            STATUS,
            json!({"cut_id":open_cut}),
        )
        .await;
    assert_eq!(open["result"]["step"], "preparing", "{open}");
    let list = records
        .call_on("phone-moves", &a, PHONE, MOVES, json!({}))
        .await;
    let rows = list["result"]["moves"]
        .as_array()
        .expect("expected move list");
    assert_eq!(rows.len(), 2, "{list}");
    assert_eq!(rows[0], open["result"]);
    assert_eq!(rows[0]["side"], "source");
    assert_eq!(rows[0]["request_key"], "second-move");
    assert_eq!(rows[1]["cut_id"], finished_cut);
    assert_eq!(rows[1]["step"], "aborted");
    assert_eq!(rows[1]["side"], "source");
    assert_eq!(rows[1]["request_key"], "first-move");
    prompt.assert_calls(&["move Fonso ", "abort move ", "move Fonso "]);

    ArchiveMachine::close_all([a, b]).await;
    records
}

#[tokio::test]
async fn paired_app_agent_move_refuses_untrusted_and_flow_routes() {
    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let mut flow = phone_stamp(None);
    flow.attributes.flow_id = Some("fl-test".into());
    for (principal, stamp, expected) in [
        (Principal::Unverified, phone_stamp(None), "caller_forbidden"),
        (reserved("unrelated"), phone_stamp(None), "caller_forbidden"),
        (reserved("callosum"), flow, "flow_scope_not_admitted"),
    ] {
        bind(&a, PHONE, principal, stamp).await;
        for method in [MOVE, ABORT] {
            let reply = a.call(PHONE, method, json!({})).await;
            assert!(
                matches!(&reply, HandlerOutcome::Error { code, .. } if code == expected),
                "{method}: {reply:?}"
            );
        }
    }
    ArchiveMachine::close_all([a]).await;
}

pub(super) async fn targets() -> MoveRecords {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    let b = world.machine(B, SOURCE);
    let c = world.machine(C, SOURCE);
    let d = world.machine(D, &[]);
    ready(&a, &b).await;
    bind_phone(&a).await;
    c.publish_node().await;
    advertise_edited(&world, &c, &a, |node| {
        let runner = node["participants"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|participant| participant["module"] == "runner")
            .unwrap();
        runner["formats"]["reads"] = json!(["test/v2"]);
    })
    .await;

    let mut records = MoveRecords::default();
    let request = json!({"agent_id":AGENT});
    let reply = records
        .call_on("live-targets", &a, PHONE, TARGETS, request.clone())
        .await;
    assert_eq!(reply["result"]["agent_id"], AGENT, "{reply}");
    let rows = reply["result"]["targets"]
        .as_array()
        .expect("expected targets");
    assert_eq!(rows.len(), 4, "{reply}");
    assert_eq!(rows[1]["box"], B);
    assert_eq!(rows[1]["can_take"], true);
    assert_eq!(rows[1]["reasons"], json!([]));
    assert!(rows[1]["record_written_at"].is_i64());
    assert_eq!(rows[2]["box"], C);
    assert_eq!(rows[2]["can_take"], false);
    assert_eq!(
        rows[2]["reasons"],
        json!([{
            "kind":"version_pair_untested","module":"runner","ref_kind":"agent",
            "writes":"test/v1","reads":["test/v2"]
        }])
    );
    assert_eq!(
        rows[3],
        json!({"box":D,"name":null,"can_take":false,"reasons":[{"kind":"unknown"}]})
    );

    // D advertises waiting support, but runs neither data module.
    d.publish_node().await;
    let reply = records
        .call_on("live-target-missing-modules", &a, PHONE, TARGETS, request)
        .await;
    let missing = &reply["result"]["targets"][3];
    assert_eq!(missing["box"], D, "{reply}");
    assert_eq!(missing["can_take"], true);
    assert_eq!(
        missing["reasons"],
        json!([
            {"kind":"waits_for_module","module":"optional"},
            {"kind":"waits_for_module","module":"runner"},
        ])
    );
    assert!(missing["record_written_at"].is_i64());

    ArchiveMachine::close_all([a, b, c, d]).await;
    records
}

pub(super) async fn folder_missing() -> MoveRecords {
    let world = World::new().await;
    let mut a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    let c = world.machine(C, &[]);
    let d = world.machine(D, &[]);
    ready(&a, &b).await;
    c.publish_node().await;
    d.publish_node().await;
    a.residence_caught_up().await;
    assert!(a
        .hub
        .fleet_advertises(entorhinal_core::folder_presence::OP)
        .await
        .unwrap());
    bind_phone(&a).await;
    let prompt = Arc::new(Prompt::default());
    a.machine.handler.operator_confirmer = prompt.clone();

    let store = a.machine.store();
    store
        .apply_entry("fixture.folders", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO project(project_id,name,rootless) VALUES('pj-field','Field notes',0)",
                [],
            )?;
            tx.execute(
                "INSERT INTO workspace(workspace_id,name) VALUES('wk-field','Field work')",
                [],
            )?;
            tx.execute(
                "INSERT INTO folder_presence VALUES(?1,'project','pj-field',NULL)",
                [A],
            )?;
            tx.execute(
                "INSERT INTO folder_presence VALUES(?1,'workspace','wk-field',NULL)",
                [A],
            )?;
            tx.execute(
                "UPDATE agent SET role='head',project_id='pj-field' WHERE agent_id=?1",
                [AGENT],
            )?;
            Ok(())
        })
        .unwrap();
    let mut records = MoveRecords::default();
    let reply = records
        .call_on(
            "project-folder-missing",
            &a,
            PHONE,
            MOVE,
            move_request(B, "project-folder"),
        )
        .await;
    assert_eq!(reply["code"], "project_not_checked_out", "{reply}");
    assert_eq!(
        reply["detail"],
        json!({
            "project_id":"pj-field","project_name":"Field notes","peer":B,"peer_name":"Computer B"
        })
    );

    store.apply_entry("fixture.workspace_head", "{}", "fixture", None, |tx| {
        tx.execute("UPDATE agent SET role='workspace_head',project_id=NULL,workspace_id='wk-field' WHERE agent_id=?1", [AGENT])?;
        Ok(())
    }).unwrap();
    let reply = records
        .call_on(
            "workspace-folder-missing",
            &a,
            PHONE,
            MOVE,
            move_request(B, "workspace-folder"),
        )
        .await;
    assert_eq!(reply["code"], "workspace_not_checked_out", "{reply}");
    assert_eq!(
        reply["detail"],
        json!({
            "workspace_id":"wk-field","workspace_name":"Field work","peer":B,"peer_name":"Computer B"
        })
    );
    prompt.assert_calls(&[]);
    assert!(store.list_agent_moves().unwrap().is_empty());
    drop(store);

    ArchiveMachine::close_all([a, b, c, d]).await;
    records
}
