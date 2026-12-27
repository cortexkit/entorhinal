use super::*;
use crate::{
    tests::{flow_stamp, scratch_descriptor},
    HandlerOutcome,
};
use entorhinal_core::{RegisterRequest, RegistryStore};

const DIRECT: RouteKey = (202, 1);
const RESERVED: RouteKey = (202, 2);
const FLOW: RouteKey = (202, 3);
const LOCAL: &str = "agent_0123456789abcdef";

struct Cleanup(std::path::PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn here(handler: &ProjectsHandler, route: RouteKey, params: Value) -> HandlerOutcome {
    handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":HERE,"params":params})).unwrap(),
            route,
        )
        .await
}

fn reply(outcome: HandlerOutcome) -> Value {
    let HandlerOutcome::Response(bytes) = outcome else {
        panic!("expected a restore inventory, got {outcome:?}")
    };
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
}

#[tokio::test]
async fn restore_here_is_direct_only_and_never_prompts() {
    let (dir, descriptor) = scratch_descriptor("restore-here-admission");
    let _cleanup = Cleanup(dir);
    let handler = ProjectsHandler::with_runtime("restore-test".into(), || 700);
    *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    for (route, principal, flow) in [
        (DIRECT, Principal::Direct, None),
        (
            RESERVED,
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            None,
        ),
        (
            FLOW,
            Principal::Direct,
            Some(flow_stamp(Some("fl_restore"))),
        ),
    ] {
        handler.route_admissions().insert(
            route,
            RouteAdmission::from_bind(Some(principal), flow.as_ref()),
        );
    }
    assert_eq!(
        reply(here(&handler, DIRECT, json!({})).await),
        json!({"here_now":[]})
    );
    for (route, params, expected) in [
        (RESERVED, json!({}), "caller_forbidden"),
        (FLOW, json!({}), "flow_scope_not_admitted"),
        (DIRECT, json!({"restore_run":"test-run"}), "invalid_request"),
        (DIRECT, Value::Null, "invalid_request"),
        (DIRECT, json!([]), "invalid_request"),
    ] {
        let outcome = here(&handler, route, params).await;
        assert!(
            matches!(outcome, HandlerOutcome::Error{ref code,..} if code == expected),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn restore_here_lists_local_entities_and_refuses_adopted_fonsos() {
    let (dir, descriptor) = scratch_descriptor("restore-here-local");
    let _cleanup = Cleanup(dir.clone());
    let store = RegistryStore::open(&descriptor).unwrap();
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    store
        .with_principal("direct")
        .agent_mutation_with_id(
            "agent.create",
            json!({
                "role":"assistant","name":"Local","tag":"test","request_key":"restore-here-create"
            }),
            10,
            Some(LOCAL),
        )
        .unwrap();
    let workspace = "ws-0123456789abcdef";
    store
        .with_principal("test")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: workspace.into(),
                name: "Workspace".into(),
            },
            11,
        )
        .unwrap();
    store
        .register(RegisterRequest {
            project_id: Some("pj-0123456789abcdef".into()),
            name: "Project".into(),
            workspace_id: Some(workspace.into()),
            roots: vec![RegistryStore::canonical_mutation_root(dir.to_str().unwrap()).unwrap()],
            ..Default::default()
        })
        .unwrap();
    store.apply_entry("fixture.pin", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO catalog_install_pin(name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,set_at_ms)
            VALUES('@example/restore', '1.0.0', 'plugin', ?1, ?1, ?1, 'person', 12)", ["a".repeat(64)])?;
        Ok(())
    }).unwrap();
    let handler = ProjectsHandler::with_runtime("restore-test".into(), || 700);
    *handler.store.lock().unwrap() = Some(store.clone());
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    assert_eq!(
        reply(here(&handler, DIRECT, json!({})).await),
        json!({"here_now":[
            {"what":"fonsos","count":1,"ids":[LOCAL],"names":["Local"]},
            {"what":"projects","count":1}, {"what":"workspaces","count":1}, {"what":"packages","count":1}
        ]})
    );
    store
        .apply_replacement_restore("synthetic-computer", "test-run", false, 13)
        .unwrap();
    assert_eq!(
        reply(here(&handler, DIRECT, json!({})).await),
        json!({"here_now":[],"refused":{
            "code":"fonso_not_made_here","values":{"ids":[LOCAL],"names":["Local"]}
        }})
    );
}

#[test]
fn restore_here_report_truncates_pairs_and_hashes_every_sorted_id_with_a_newline() {
    let fonsos: Vec<_> = (0..201)
        .map(|i| LiveFonso {
            agent_id: format!("agent_{i:016x}"),
            name: format!("Fonso {i}"),
        })
        .collect();
    let short = &here_rows(&fonsos[..200], None)[0];
    assert!(short.get("ids_sha256").is_none());
    let rows = here_rows(&fonsos, None);
    assert_eq!(
        rows,
        vec![json!({"what":"fonsos","count":201,
            "ids": fonsos[..200].iter().map(|f| &f.agent_id).collect::<Vec<_>>(),
            "names": fonsos[..200].iter().map(|f| &f.name).collect::<Vec<_>>(),
            "ids_sha256":"3834b9d4d1a6e1cbe3189b3f81fb0efe1a8ba9a2b115e442b220858915cca17d",
        })]
    );
}
