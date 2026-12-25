//! Role declarations read from the daemon's catalog, through a real handler.

use super::*;
use crate::fake_daemon::{DaemonCall, DaemonSnapshot, FakeDaemon};

const MODULE: &str = "service-connections";
const GITHUB: &str = "watch.github";

fn entry(module: &str, first_party: bool, roles: &[&str]) -> Value {
    json!({
        "module_id": module, "state": "running", "roles": [], "control_ops": [],
        "first_party": first_party,
        "role_declarations": {"role-lease/v1": {"roles": roles}},
    })
}

fn snapshot(generation: u64, entries: Vec<Value>) -> DaemonSnapshot {
    DaemonSnapshot::new(generation, vec![], entries)
}

fn catalog_reads(daemon: &FakeDaemon) -> usize {
    daemon
        .calls()
        .iter()
        .filter(|call| **call == DaemonCall::CatalogList)
        .count()
}

/// A handler whose route `ROUTE` speaks for `module`, with a hub backend and
/// the fake daemon as its catalog. The declaration reader isn't started.
fn handler(module: &str, hub: &Arc<Hub>, daemon: &FakeDaemon) -> ProjectsHandler {
    let mut handler = ProjectsHandler::with_runtime("role-test".into(), || 0);
    handler.route_admissions().insert(
        ROUTE,
        crate::RouteAdmission::from_bind(Some(crate::tests::reserved(module)), None),
    );
    handler.participant_discovery = Arc::new(daemon.clone());
    handler.provider_resolver = Arc::new(daemon.clone());
    let leases = Arc::get_mut(&mut handler.role_leases).unwrap();
    let clock = hub.clone();
    leases.sample_clock(move || clock.now());
    leases.attach(Some(Arc::new(Peer::new(A, hub, true))));
    handler
}

#[tokio::test(start_paused = true)]
async fn a_withdrawn_declaration_ends_the_open_lease_watch() {
    let hub = Hub::new(None, false);
    let daemon = FakeDaemon::new(snapshot(1, vec![entry(MODULE, true, &["watch.*"])]));
    let handler = Arc::new(handler(MODULE, &hub, &daemon));
    handler.start_role_declarations();
    pump().await;
    assert_eq!(catalog_reads(&daemon), 1);

    let (tx, mut notices) = mpsc::unbounded_channel();
    let server = handler.clone();
    let task = tokio::spawn(async move {
        let body = serde_json::to_vec(&json!({"method": WATCH, "params": {"role": GITHUB}}));
        server.serve_watch(&Sink(tx), &body.unwrap(), ROUTE).await
    });
    pump().await;
    let notice = notices.try_recv().expect("role lease notice");
    // Acks are admitted from the declarations on hand, without a read.
    handler
        .ack_role_lease(json!({"role": GITHUB, "seq": notice.seq}), ROUTE)
        .unwrap();
    assert_eq!(catalog_reads(&daemon), 1);
    assert!(!task.is_finished());

    // The module replaces its declaration live; it no longer covers the role.
    daemon.restart(snapshot(2, vec![entry(MODULE, true, &["watch.gmail"])]));
    daemon.catalog_notice(Some(2));
    pump().await;
    assert_eq!(catalog_reads(&daemon), 2);
    assert!(task.is_finished(), "the watch must end");
    {
        let lines = handler.role_leases.log_lines.lock().unwrap();
        assert!(
            lines.iter().any(|line| line.starts_with(&format!(
                "declaration_withdrawn role=\"{GITHUB}\" module=\"{MODULE}\" channel=3 epoch=1"
            ))),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|line| line.contains("watch_end")
                && line.contains(GITHUB)
                && line.contains("reason=declaration_withdrawn")),
            "{lines:?}"
        );
    }
    let error = handler
        .ack_role_lease(json!({"role": GITHUB, "seq": notice.seq}), ROUTE)
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");

    // Declared again, the old watch is still gone: the caller opens a new one.
    daemon.restart(snapshot(3, vec![entry(MODULE, true, &["watch.*"])]));
    daemon.catalog_notice(Some(3));
    pump().await;
    let error = handler
        .ack_role_lease(json!({"role": GITHUB, "seq": notice.seq}), ROUTE)
        .unwrap_err();
    assert_eq!(error.code, "lease_watch_closed");
}

#[tokio::test(start_paused = true)]
async fn opening_a_watch_rereads_the_catalog_before_refusing() {
    let hub = Hub::new(None, false);
    // The module has just started, and the last read doesn't list it.
    let daemon = FakeDaemon::new(snapshot(1, vec![]));
    let handler = handler(MODULE, &hub, &daemon);
    handler.start_role_declarations();
    pump().await;
    assert_eq!(catalog_reads(&daemon), 1);
    let params = json!({"role": GITHUB});
    let error = handler
        .admit_role_lease_watch(params.clone(), ROUTE)
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");

    daemon.restart(snapshot(2, vec![entry(MODULE, true, &["watch.*"])]));
    let role = handler
        .open_role_lease_watch(params.clone(), ROUTE)
        .await
        .unwrap();
    assert_eq!(role, GITHUB);
    assert_eq!(catalog_reads(&daemon), 2);

    // A third-party declaration is refused.
    daemon.restart(snapshot(3, vec![entry(MODULE, false, &["watch.*"])]));
    daemon.catalog_notice(Some(3));
    pump().await;
    assert_eq!(catalog_reads(&daemon), 3);
    let error = handler
        .open_role_lease_watch(params.clone(), ROUTE)
        .await
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");
    assert_eq!(error.detail, None);
    assert_eq!(catalog_reads(&daemon), 4);

    // Two first-party declarations of one name: refused, naming both. The
    // open below is first refused by the older read, so it reads again and
    // finds the conflict without a change notice.
    daemon.restart(snapshot(
        4,
        vec![
            entry(MODULE, true, &["watch.*"]),
            entry("mail-bridge", true, &[GITHUB]),
        ],
    ));
    let error = handler
        .open_role_lease_watch(params.clone(), ROUTE)
        .await
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");
    assert_eq!(
        error.detail,
        Some(json!({
            "reason": "role_declaration_conflict",
            "role": GITHUB,
            "modules": ["mail-bridge", MODULE],
        }))
    );
    // Acks and the other controls refuse the same way, without a read.
    let error = handler
        .ack_role_lease(json!({"role": GITHUB, "seq": 1}), ROUTE)
        .unwrap_err();
    assert_eq!(error.detail.unwrap()["reason"], "role_declaration_conflict");
    assert_eq!(catalog_reads(&daemon), 5);
    let lines = handler.role_leases.log_lines.lock().unwrap();
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.starts_with("role_declaration_conflict"))
            .count(),
        1,
        "logged once: {lines:?}"
    );
    assert!(
        lines.iter().any(|line| line
            == &format!("role_declaration_ignored module=\"{MODULE}\" reason=not_first_party")),
        "{lines:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn magic_context_built_in_roles_hold_until_it_declares() {
    let hub = Hub::new(None, false);
    let mut magic_context = entry("magic-context", true, &[]);
    magic_context
        .as_object_mut()
        .unwrap()
        .remove("role_declarations");
    let daemon = FakeDaemon::new(snapshot(1, vec![magic_context]));
    let handler = handler("magic-context", &hub, &daemon);
    let params = json!({"role": "dreamer.global"});
    // Before the first read, and after a read where Magic Context declares
    // nothing, its built-in `dreamer.*` role is admitted. `connector_home` is not.
    handler
        .admit_role_lease_watch(params.clone(), ROUTE)
        .unwrap();
    assert_eq!(
        handler
            .admit_role_lease_watch(json!({"role": "connector_home"}), ROUTE)
            .unwrap_err()
            .code,
        "caller_forbidden"
    );
    handler.start_role_declarations();
    pump().await;
    assert_eq!(catalog_reads(&daemon), 1);
    handler
        .admit_role_lease_watch(params.clone(), ROUTE)
        .unwrap();

    daemon.restart(snapshot(
        2,
        vec![entry("magic-context", true, &["dreamer.global"])],
    ));
    daemon.catalog_notice(Some(2));
    pump().await;
    assert_eq!(catalog_reads(&daemon), 2);
    let error = handler
        .open_role_lease_watch(json!({"role": "dreamer.pj-fern_01"}), ROUTE)
        .await
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");
    handler.open_role_lease_watch(params, ROUTE).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn plexus_has_no_built_in_connector_home_fallback() {
    let hub = Hub::new(None, false);
    let mut plexus = entry("plexus", true, &[]);
    plexus.as_object_mut().unwrap().remove("role_declarations");
    let daemon = FakeDaemon::new(snapshot(1, vec![plexus]));
    let handler = handler("plexus", &hub, &daemon);
    let params = json!({"role": "connector_home"});

    // Before any catalog read, `reserved:plexus` cannot lease `connector_home`
    // without a declaration.
    let error = handler
        .admit_role_lease_watch(params.clone(), ROUTE)
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");
    handler.start_role_declarations();
    pump().await;
    assert_eq!(catalog_reads(&daemon), 1);
    let before_open = catalog_reads(&daemon);
    let error = handler
        .open_role_lease_watch(params.clone(), ROUTE)
        .await
        .unwrap_err();
    assert_eq!(error.code, "caller_forbidden");
    assert!(catalog_reads(&daemon) > before_open);

    // An explicit `role-lease/v1` declaration is required and sufficient.
    let before_notice = catalog_reads(&daemon);
    daemon.restart(snapshot(
        2,
        vec![entry("plexus", true, &["connector_home"])],
    ));
    daemon.catalog_notice(Some(2));
    pump().await;
    assert_eq!(catalog_reads(&daemon), before_notice + 1);
    handler.open_role_lease_watch(params, ROUTE).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn without_a_catalog_change_signal_declarations_are_read_on_a_timer() {
    let hub = Hub::new(None, false);
    let daemon = FakeDaemon::new(snapshot(1, vec![]));
    let handler = Arc::new(handler(MODULE, &hub, &daemon));
    handler
        .role_leases
        .read_declarations(Arc::new(daemon.clone()), None);
    pump().await;
    assert_eq!(catalog_reads(&daemon), 1);
    daemon.restart(snapshot(2, vec![entry(MODULE, true, &["watch.*"])]));
    tick(DECLARATION_TTL.as_millis() as u64 - 1).await;
    assert_eq!(catalog_reads(&daemon), 1);
    tick(1).await;
    assert_eq!(catalog_reads(&daemon), 2);
    handler
        .admit_role_lease_watch(json!({"role": GITHUB}), ROUTE)
        .unwrap();
}
