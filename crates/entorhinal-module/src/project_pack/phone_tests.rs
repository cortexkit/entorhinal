use super::{
    served_preview_tests::{
        attach, clear_call, ReplyKind, BUNDLED_DEFAULT, CONFLICTING_DEFAULTS, DOMAIN_DEFAULT,
        UNRESOLVED_DEFAULT,
    },
    *,
};
use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};
use crate::fake_registry::hold_paused_clock;
use crate::project_pack::PREVIEW;
use std::sync::Mutex;
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{scope::RemoteClaim, BindIdentity, RouteTarget};

const DOMAIN: &str = "project.set_domain";
const KIND: &str = "@example/software";
const PROJECT: &str = "pj-vector-served-project";

#[derive(Default)]
struct PhoneConfirmation {
    calls: Mutex<Vec<(String, String, RouteKey)>>,
    decline: std::sync::atomic::AtomicBool,
    on_confirm: Option<Box<dyn Fn() + Send + Sync>>,
}

#[async_trait::async_trait]
impl OperatorConfirmer for PhoneConfirmation {
    async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
        panic!("a paired phone must confirm on its own route with the operation name");
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        route: RouteKey,
        operation: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.calls
            .lock()
            .unwrap()
            .push((operation.into(), summary.into(), route));
        if let Some(task) = &self.on_confirm {
            task();
        }
        if self.decline.load(Ordering::SeqCst) {
            Err(OperatorConfirmError::Declined)
        } else {
            Ok(())
        }
    }
}

async fn bind(f: &Fixture, channel: u16, claim: Option<RemoteClaim>, flow: bool) -> RouteKey {
    let handle = RouteHandle::detached(channel, 1);
    let mut stamp = crate::tests::phone_stamp(claim);
    if flow {
        stamp.attributes.flow_id = Some("remote-flow".into());
    }
    f.handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:012345", "peer"),
            )
            .with_principal(crate::tests::reserved("callosum"))
            .with_scope(stamp),
        )
        .await;
    crate::route_key(&handle)
}

fn domain(key: &str, value: Option<&str>) -> Value {
    json!({"project_id":PROJECT,"request_key":key,"domain":value})
}

async fn capture(
    f: &Fixture,
    route: RouteKey,
    case: &str,
    method: &str,
    request: Value,
    records: &mut Vec<String>,
) -> Value {
    let reply = match f.outcome(route, method, request.clone()).await {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        outcome => refusal(outcome).to_string(),
    };
    records.push(format!(
        "  {{\"case\":{},\"method\":{},\"request\":{request},\"reply\":{reply}}}",
        json!(case),
        json!(method),
    ));
    serde_json::from_str(&reply).unwrap()
}

#[tokio::test]
async fn phone_project_settings_kind_and_pack_confirm_each_edit() {
    let (registry, pack) = registry().await;
    let mut f = Fixture::new("phone-project-settings").await;
    connect(&mut f.handler, &registry);
    install_fixture_pack(
        &f.handler.with_store(|store| Ok(store.clone())).unwrap(),
        &pack,
    );
    let confirm = Arc::new(PhoneConfirmation::default());
    f.handler.operator_confirmer = confirm.clone();
    let phone = bind(&f, 47, None, false).await;

    let mut kinds = Vec::new();
    for (case, value) in [("set-kind", Some(KIND)), ("clear-kind", None)] {
        let reply = capture(&f, phone, case, DOMAIN, domain(case, value), &mut kinds).await;
        assert_eq!(reply["result"]["project_id"], PROJECT, "{reply}");
        assert_eq!(reply["result"]["domain"], json!(value));
    }

    let mut packs = Vec::new();
    let preview = capture(
        &f,
        phone,
        "preview-pack",
        crate::project_pack::PREVIEW,
        json!({"project_id":PROJECT,"name":PACK}),
        &mut packs,
    )
    .await;
    assert_eq!(preview["result"]["target_pack"], pack, "{preview}");
    assert!(confirm
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(op, _, _)| op == DOMAIN));
    let request = set("set-pack", None);
    let reply = capture(&f, phone, "set-pack", SET, request.clone(), &mut packs).await;
    assert_eq!(reply["result"]["pack"], pack, "{reply}");
    assert_eq!(f.success(phone, SET, request).await, reply["result"]);
    assert_eq!(
        f.success(phone, SET, set("set-noop", None)).await["noop"],
        true
    );
    let reply = capture(
        &f,
        phone,
        "clear-pack",
        CLEAR,
        clear("clear-pack"),
        &mut packs,
    )
    .await;
    assert_eq!(reply["result"]["state"], "unset", "{reply}");
    assert_eq!(
        f.success(phone, CLEAR, clear("clear-noop")).await["noop"],
        true
    );

    let calls = confirm.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert!(calls.iter().all(|(_, _, route)| *route == phone));
    assert_eq!(calls[0].0, DOMAIN);
    assert_eq!(
        calls[0].1,
        "set domain of project Served project to @example/software"
    );
    assert_eq!(calls[1].0, DOMAIN);
    assert_eq!(calls[1].1, "set domain of project Served project to unset");
    assert_eq!(calls[2].0, SET);
    assert!(calls[2]
        .1
        .contains("@example/project-memory 1.0.0 for project Served project"));
    assert_eq!(calls[3].0, CLEAR);
    assert!(calls[3]
        .1
        .starts_with("Clear the memory pack for project Served project?"));

    published_file("project-pack-v1", "phone-kind.json", kinds);
    published_file("project-pack-v1", "phone-pack.json", packs);
}

#[tokio::test(start_paused = true)]
async fn phone_project_settings_pack_picker_previews() {
    let _clock = hold_paused_clock();
    let (registry, pack) = registry().await;
    let mut f = Fixture::new("phone-project-pack-picker").await;
    connect(&mut f.handler, &registry);
    let version = pack["version"].as_str().unwrap();
    f.handler
        .fetch_project_pack_root_for_test(PACK, version)
        .await;
    install_fixture_pack(
        &f.handler.with_store(|store| Ok(store.clone())).unwrap(),
        &pack,
    );
    let confirm = Arc::new(PhoneConfirmation::default());
    f.handler.operator_confirmer = confirm.clone();
    let phone = bind(&f, 47, None, false).await;
    let mut records = Vec::new();

    attach(&mut f, true, ReplyKind::Affected, None);
    let preview = capture(
        &f,
        phone,
        "preview-version",
        PREVIEW,
        json!({"project_id":PROJECT,"name":PACK,"version":version}),
        &mut records,
    )
    .await;
    assert_eq!(preview["result"]["target_pack"], pack, "{preview}");
    assert_eq!(preview["result"]["affected"], 3, "{preview}");
    assert!(confirm.calls.lock().unwrap().is_empty());

    let reply = capture(
        &f,
        phone,
        "set-previewed-version",
        SET,
        set("set-previewed-version", Some(version)),
        &mut records,
    )
    .await;
    assert_eq!(reply["result"]["pack"], pack, "{reply}");
    assert_eq!(reply["result"]["noop"], false, "{reply}");

    attach(&mut f, true, ReplyKind::Clear(BUNDLED_DEFAULT), None);
    let clear_preview = json!({"project_id":PROJECT});
    let counted = capture(
        &f,
        phone,
        "preview-clear-fallback",
        PREVIEW,
        clear_preview.clone(),
        &mut records,
    )
    .await;
    assert_eq!(
        counted["result"],
        json!({"project_id":PROJECT,"current_pack":pack,"target_pack":null,"affected":1,
            "default":{"state":"chosen","name":"@cortexkit/memory-swe",
                "version":"1.1.0","selected_by":"bundled_default"}})
    );

    attach(&mut f, false, ReplyKind::Clear(BUNDLED_DEFAULT), None);
    let unavailable = capture(
        &f,
        phone,
        "preview-clear-unavailable",
        PREVIEW,
        clear_preview,
        &mut records,
    )
    .await;
    assert_eq!(
        unavailable["result"],
        json!({"project_id":PROJECT,"current_pack":pack,"target_pack":null,
            "count_unavailable":{"reason":"capability_absent"}})
    );

    let stale = capture(
        &f,
        phone,
        "set-stale-version",
        SET,
        set("set-stale-version", Some("0.9.0")),
        &mut records,
    )
    .await;
    assert_eq!(stale["code"], "pin_conflict", "{stale}");
    assert_eq!(stale["detail"]["pinned_version"], version);

    let calls = confirm.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "only the matching set should prompt");
    let (operation, summary, route) = &calls[0];
    assert_eq!(operation, SET);
    assert_eq!(*route, phone);
    assert!(summary.contains(&format!("{PACK} {version} for project Served project")));
    assert!(summary.contains("Nightly upkeep skips 3 memories"));

    published_file("project-pack-v1", "phone-preview.json", records);
}

#[tokio::test(start_paused = true)]
async fn phone_project_settings_kind_preview() {
    let _clock = hold_paused_clock();
    let confirm = Arc::new(Approve {
        summaries: Mutex::default(),
    });
    let mut f = Fixture::with_confirmer("project-kind-preview", confirm.clone()).await;
    f.success(CORE, DOMAIN, domain("stored-kind", Some(KIND)))
        .await;
    let phone = bind(&f, 47, None, false).await;
    let (registry, pack) = registry().await;
    connect(&mut f.handler, &registry);
    install_fixture_pack(
        &f.handler.with_store(|store| Ok(store.clone())).unwrap(),
        &pack,
    );

    let mut records = Vec::new();
    for (route_name, route, current_pack) in
        [("phone", phone, Value::Null), ("direct", DIRECT, pack)]
    {
        if route == DIRECT {
            attach(&mut f, false, ReplyKind::Affected, None);
            let reply = f.success(DIRECT, SET, set("explicit-pack", None)).await;
            assert_eq!(reply["pack"], current_pack);
        }
        for (case, proposed_domain, response, count, fallback) in [
            (
                "kind-with-default",
                Some("@example/domain-clear"),
                DOMAIN_DEFAULT,
                3,
                json!({"state":"chosen","name":"@example/memory-clear",
                    "version":"1.0.0","selected_by":"domain_default"}),
            ),
            (
                "kind-without-default",
                Some("@example/domain-clear-unknown"),
                UNRESOLVED_DEFAULT,
                4,
                json!({"state":"unresolved"}),
            ),
            (
                "kind-with-conflicting-defaults",
                Some("@example/domain-clear-conflict"),
                CONFLICTING_DEFAULTS,
                4,
                json!({"state":"conflict","candidates":["@example/memory-clear-a","@example/memory-clear-z"]}),
            ),
            (
                "no-kind",
                None,
                BUNDLED_DEFAULT,
                1,
                json!({"state":"chosen","name":"@cortexkit/memory-swe",
                    "version":"1.1.0","selected_by":"bundled_default"}),
            ),
        ] {
            let mc = attach(&mut f, true, ReplyKind::Clear(response), None);
            let reply = capture(
                &f,
                route,
                &format!("{route_name}-{case}"),
                PREVIEW,
                json!({"project_id":PROJECT,"domain":proposed_domain}),
                &mut records,
            )
            .await;
            assert_eq!(
                reply["result"],
                json!({"project_id":PROJECT,"current_pack":current_pack,"target_pack":null,
                    "affected":count,"default":fallback}),
                "{reply}"
            );
            assert_eq!(*mc.calls.lock().unwrap(), [clear_call(proposed_domain)]);
        }

        let absent = attach(&mut f, false, ReplyKind::Clear(DOMAIN_DEFAULT), None);
        let reply = capture(
            &f,
            route,
            &format!("{route_name}-kind-count-unavailable"),
            PREVIEW,
            json!({"project_id":PROJECT,"domain":"@example/domain-clear"}),
            &mut records,
        )
        .await;
        assert_eq!(
            reply["result"],
            json!({"project_id":PROJECT,"current_pack":current_pack,"target_pack":null,
                "count_unavailable":{"reason":"capability_absent"}})
        );
        assert!(absent.calls.lock().unwrap().is_empty());

        let mc = attach(&mut f, true, ReplyKind::Affected, None);
        let reply = capture(
            &f,
            route,
            &format!("{route_name}-kind-with-pack-name"),
            PREVIEW,
            json!({"project_id":PROJECT,"domain":KIND,"name":PACK}),
            &mut records,
        )
        .await;
        assert_eq!(reply["code"], "invalid_params", "{reply}");
        for (params, code) in [
            (json!({"domain":"@Example/software"}), "invalid_domain"),
            (json!({"domain":true}), "invalid_params"),
            (json!({"domain":KIND,"version":"1.0.0"}), "invalid_params"),
            (json!({"domain":null,"name":PACK}), "invalid_params"),
            (json!({"domain":KIND,"name":null}), "invalid_params"),
            (json!({"domain":KIND,"version":null}), "invalid_params"),
        ] {
            let mut request = params;
            request["project_id"] = json!(PROJECT);
            assert_eq!(
                refusal(f.outcome(route, PREVIEW, request).await)["code"],
                code
            );
        }
        assert!(mc.calls.lock().unwrap().is_empty());

        f.success(route, PREVIEW, json!({"project_id":PROJECT}))
            .await;
        assert_eq!(*mc.calls.lock().unwrap(), [clear_call(Some(KIND))]);
    }
    assert_eq!(
        confirm.summaries.lock().unwrap().len(),
        1,
        "only the pack set should prompt"
    );
    published_file("project-pack-v1", "kind-preview.json", records);
}

#[tokio::test]
async fn phone_project_settings_declines_and_claims_write_nothing() {
    let mut f = Fixture::new("phone-project-refusals").await;
    let confirm = Arc::new(PhoneConfirmation::default());
    confirm.decline.store(true, Ordering::SeqCst);
    f.handler.operator_confirmer = confirm.clone();
    let phone = bind(&f, 47, None, false).await;
    let mut records = Vec::new();
    let decline = capture(
        &f,
        phone,
        "declined",
        DOMAIN,
        domain("declined", Some(KIND)),
        &mut records,
    )
    .await;
    assert_eq!(decline["code"], "operator_declined");

    let claimed = bind(
        &f,
        48,
        Some(RemoteClaim::agent("agent_0000000000000042")),
        false,
    )
    .await;
    let flow_claim = bind(
        &f,
        49,
        Some(RemoteClaim::flow("fl-remote", 1, "set", "a".repeat(64))),
        false,
    )
    .await;
    let flow_scope = bind(&f, 50, None, true).await;
    let refused = capture(
        &f,
        claimed,
        "claimed-route",
        SET,
        set("claimed-route", None),
        &mut records,
    )
    .await;
    assert_eq!(refused["code"], "caller_forbidden");
    for (route, code) in [
        (claimed, "caller_forbidden"),
        (flow_claim, "caller_forbidden"),
        (flow_scope, "flow_scope_not_admitted"),
    ] {
        assert_eq!(
            refusal(
                f.outcome(route, DOMAIN, domain("not-allowed", Some(KIND)))
                    .await
            )["code"],
            code
        );
        assert_eq!(
            refusal(f.outcome(route, SET, set("not-allowed", None)).await)["code"],
            code
        );
        assert_eq!(
            refusal(f.outcome(route, CLEAR, clear("not-allowed")).await)["code"],
            code
        );
    }
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
    let current = f
        .success(READER, "project.get_domain", json!({"project_id":PROJECT}))
        .await;
    assert!(current["domain"].is_null());
    published_file("project-pack-v1", "phone-refusals.json", records);
}

#[tokio::test]
async fn phone_project_settings_domain_refuses_stale_confirmation() {
    let mut f = Fixture::new("phone-project-stale-kind").await;
    let db = f.dir.join("store.db");
    f.handler.operator_confirmer = Arc::new(PhoneConfirmation {
        on_confirm: Some(Box::new(move || {
            Connection::open(&db)
                .unwrap()
                .execute(
                    "UPDATE project SET name='Renamed' WHERE project_id=?1",
                    [PROJECT],
                )
                .unwrap();
        })),
        ..Default::default()
    });
    let phone = bind(&f, 47, None, false).await;
    let reply = f.outcome(phone, DOMAIN, domain("stale", Some(KIND))).await;
    assert_eq!(refusal(reply)["code"], "operator_approval_stale");
    let read = f
        .success(READER, "project.get_domain", json!({"project_id":PROJECT}))
        .await;
    assert!(read["domain"].is_null());
}

#[tokio::test]
async fn phone_project_settings_pack_refuses_stale_confirmation() {
    let (registry, pack) = registry().await;
    let mut f = Fixture::new("phone-project-stale-pack").await;
    connect(&mut f.handler, &registry);
    install_fixture_pack(
        &f.handler.with_store(|store| Ok(store.clone())).unwrap(),
        &pack,
    );
    let outside = OutsideChange(Arc::downgrade(&f.handler.store));
    f.handler.operator_confirmer = Arc::new(PhoneConfirmation {
        on_confirm: Some(Box::new(move || outside.change())),
        ..Default::default()
    });
    let phone = bind(&f, 47, None, false).await;
    let reply = f.outcome(phone, SET, set("stale", None)).await;
    assert_eq!(refusal(reply)["code"], "operator_approval_stale");
    let read = f.success(READER, GET, json!({"project_id":PROJECT})).await;
    assert_eq!(read["pack"]["name"], "@example/other");
}
