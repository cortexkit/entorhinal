use super::*;
use crate::agents_ever_here::METHOD;

const HERE: &str = "11111111111111111111111111111111";
const LOCAL: RouteKey = (968, 1);
const PAIRED: RouteKey = (969, 1);

#[tokio::test]
async fn agents_ever_here_served_local_inventory() {
    let f = Fixture::empty(
        "agents-ever-here",
        Arc::new(Approve {
            summaries: Default::default(),
        }),
    );
    f.settle_startup_jobs().await;
    f.handler.health.origin.set_daemon(Some(HERE.into()));
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    f.handler.health.origin.check(&store).unwrap();
    for (route, scope) in [
        (LOCAL, None),
        (PAIRED, Some(crate::tests::phone_stamp(None))),
    ] {
        f.handler.route_admissions().insert(
            route,
            RouteAdmission::from_bind(Some(reserved("callosum")), scope.as_ref()),
        );
    }
    for route in [DIRECT, CORE, READER, PAIRED] {
        assert_eq!(
            refusal(f.outcome(route, METHOD, json!({})).await)["code"],
            "caller_forbidden"
        );
    }
    assert_eq!(
        refusal(f.outcome(LOCAL, METHOD, json!({"machine":"other"})).await)["code"],
        "invalid_params"
    );

    let mut records = Vec::new();
    for (case, expected) in [("empty", false), ("local-fonso", true)] {
        if expected {
            store
                .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
                .unwrap();
            store.with_principal("reserved:prefrontal").agent_mutation_with_id(
                "agent.create", json!({"name":"Ada","role":"assistant","tag":"assistant","request_key":"create"}), 10, Some(HEAD),
            ).unwrap();
        }
        let HandlerOutcome::Response(bytes) = f.outcome(LOCAL, METHOD, json!({})).await else {
            panic!("expected a local inventory reply");
        };
        let parsed: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed, json!({"result":{"ever":expected}}));
        let body = String::from_utf8(bytes).unwrap();
        records.push(format!("  {{\"case\":{case:?},\"request\":{{\"method\":{METHOD:?},\"params\":{{}}}},\"principal\":{{\"kind\":\"reserved\",\"moduleId\":\"callosum\"}},\"reply\":{body}}}"));
    }
    let _ = f.handler.store.lock().unwrap().take();
    assert_eq!(
        refusal(f.outcome(LOCAL, METHOD, json!({})).await)["code"],
        "storage_unavailable"
    );
    published_file("agent-identity-reads-v1", "agents-ever-here.json", records);
}
