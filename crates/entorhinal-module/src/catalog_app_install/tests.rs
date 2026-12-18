use super::*;
use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};

use crate::served_vectors::{published_file, refusal};
use entorhinal_catalog::{archive, sha256_hex};

use subc_client_rs::{HandlerOutcome, ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};

#[path = "../catalog_hire/tests.rs"]
mod hire;
#[path = "phone_review_tests.rs"]
mod phone_review_tests;
#[path = "../catalog_install_target/review_v2_tests.rs"]
pub(crate) mod review_v2_tests;

const FIRST_PARTY: &str = "@cortexkit/alpha-skill";

const APPROVE_REVIEW_WITH_PICKS: &str = "catalog.app_install_review_presence";

#[derive(Default)]
pub(super) struct AppConfirmation {
    pub(super) calls: Mutex<Vec<(Option<String>, String, RouteKey)>>,
    refusal: Mutex<Option<OperatorConfirmError>>,
}

impl AppConfirmation {
    fn answer(
        &self,
        summary: &str,
        route: RouteKey,
        operation: Option<&str>,
    ) -> Result<(), OperatorConfirmError> {
        self.calls
            .lock()
            .unwrap()
            .push((operation.map(str::to_owned), summary.into(), route));
        self.refusal.lock().unwrap().map_or(Ok(()), Err)
    }
}

#[async_trait]
impl OperatorConfirmer for AppConfirmation {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.answer(summary, route, None)
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        route: RouteKey,
        op: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.answer(summary, route, Some(op))
    }
}

pub(super) fn configure_first_party(f: &mut Fixture) {
    let statements = vectors("statements");
    let publisher = &statements["keys"]["cortexkit_publish"][0];
    let status_key = &statements["keys"]["registry_status"][0];
    let cert = &statements["ck-key-cert/v1"]["cases"][0]["served"];
    let store = f.store();
    if let Some(url) = store.catalog_registry_for_scope("@cortexkit").unwrap() {
        store.catalog_registry_remove(&url).unwrap();
    }
    store.catalog_registry_remove(URL).unwrap();
    store
        .catalog_registry_add_test(
            URL,
            &["@example".into(), "@cortexkit".into()],
            false,
            "test-registry-1",
            status_key["public_key_hex"].as_str().unwrap(),
            clock(),
        )
        .unwrap();
    let url = f.registry.url.clone();
    let root = statements["keys"]["root"]["public_key_hex"]
        .as_str()
        .unwrap()
        .to_owned();
    f.tools.handler.catalog_agent.sources = Arc::new(move |store, scope| {
        let client = RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE);
        let mut trust =
            CatalogTrust::with_client(store, scope, client)?.with_test_root(root.clone());
        trust.clock = clock;
        Ok(trust)
    });
    f.registry.serve("/v1/scopes/cortexkit", Reply::bytes(json!({"scope":"cortexkit","keys":[{
        "public_key":publisher["public_key_hex"],"fingerprint":publisher["fingerprint"],
        "valid_from":cert["statement"]["valid_from"],"valid_until":cert["statement"]["valid_until"],
        "revocation":null,"rotation":null,"cert":cert,
    }]}).to_string()));
    let feed = Reply::bytes(
        json!({"schema":"ck-status-feed/v1","scope":"cortexkit","feed_seq":0,"records":[]})
            .to_string(),
    );
    f.registry
        .serve("/v1/scopes/cortexkit/status", feed.clone());
    f.registry
        .serve("/v1/scopes/cortexkit/status?after=0", feed);
}

fn serve_first_party(f: &mut Fixture, dependency: bool) {
    serve_first_party_with_title(f, dependency, None);
}

fn serve_first_party_with_title(f: &mut Fixture, dependency: bool, title: Option<&str>) {
    configure_first_party(f);
    let statements = vectors("statements");
    let publisher = &statements["keys"]["cortexkit_publish"][0];
    let status_key = &statements["keys"]["registry_status"][0];
    let records = vectors("record");
    let template = &records["packages"]["skill"];
    let mut manifest: Value =
        serde_json::from_str(template["manifest_text"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(FIRST_PARTY);
    if let Some(title) = title {
        manifest["title"] = json!(title);
    }
    manifest["body"]["scripts"] = json!([]);
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .retain(|file| file["path"] == "SKILL.md");
    if dependency {
        manifest["requires"]["packages"] = json!({(NAME):"^1.0.0"});
    }
    let manifest = manifest.to_string();
    let body = template["members"][1]["content"].as_str().unwrap();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("SKILL.md", body.as_bytes()),
    ])
    .unwrap();
    let mut record = records["valid"][0]["record"].clone();
    record["name"] = json!(FIRST_PARTY);
    record["public_key"] = publisher["public_key_hex"].clone();
    record["manifest_sha256"] = json!(sha256_hex(&manifest));
    record["archive_sha256"] = json!(sha256_hex(&bytes));
    record["archive_bytes"] = json!(bytes.len());
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(FIRST_PARTY);
    status["publisher_key"] = publisher["fingerprint"].clone();
    status["archive_sha256"] = record["archive_sha256"].clone();
    let signed_record = signed(record.clone(), publisher);
    f.registry.serve("/v1/packages/cortexkit/alpha-skill", Reply::bytes(json!({"name":FIRST_PARTY,"versions":[{
        "version":"1.0.0","record":record,"signature":signed_record["signature"],"status":signed(status,status_key)
    }]}).to_string()));
    f.registry.serve(
        "/v1/packages/cortexkit/alpha-skill/1.0.0/ck.json",
        Reply::bytes(manifest),
    );
    f.registry.serve(
        &format!(
            "/v1/archives/{}",
            record["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(bytes),
    );
}

pub(crate) fn record(
    case: &str,
    method: &str,
    params: &Value,
    outcome: HandlerOutcome,
    records: &mut Vec<String>,
) -> Value {
    let request = json!({"method":method,"params":params}).to_string();
    let (kind, reply) = match outcome {
        HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
        other => ("error", refusal(other).to_string()),
    };
    let value: Value = serde_json::from_str(&reply).unwrap();

    records.push(format!(
        "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
        json!(case),
        json!(request),
        json!(kind),
        json!(reply)
    ));
    value
}

fn target_args(name: &str, key: &str) -> Value {
    json!({"add":[{"name":name,"version":"1.0.0"}],"request_key":key})
}

async fn app(f: &Fixture, method: &str, params: Value) -> HandlerOutcome {
    f.op(Principal::Direct, method, params).await
}

async fn review_status(f: &Fixture, reviewer: &str, id: &Value) -> Value {
    result(
        f.op(
            crate::tests::reserved(reviewer),
            crate::catalog_card_status::METHOD,
            json!({"card_id":id}),
        )
        .await,
    )
}

fn assert_connect_ref(value: &Value) -> &str {
    let value = value.as_str().expect("check must carry a connect_ref");
    assert!(entorhinal_catalog::is_hex(value, 32));
    value
}

#[tokio::test]
async fn catalog_install_target_binds_phone_confirmation_and_does_not_approve_publisher() {
    use crate::catalog_install_target::SET;
    use subc_protocol::scope::RemoteClaim;
    let mut f = Fixture::new().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Verified skill"});
    let handler = &f.tools.handler;
    let handle = RouteHandle::detached(47, 6);
    let bind_phone = |claim| async move {
        handler
            .on_bind(
                &RouteBindRequest::new(
                    handle,
                    RouteTarget::ToolProvider {
                        module_id: crate::MODULE_ID.into(),
                    },
                    BindIdentity::new("fed-phone:012345", "peer"),
                )
                .with_principal(crate::tests::reserved("callosum"))
                .with_scope(crate::tests::phone_stamp(claim)),
            )
            .await;
    };
    bind_phone(None).await;
    let key = crate::route_key(&handle);
    let install = |params| async move {
        handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":SET,"params":params})).unwrap(),
                key,
            )
            .await
    };

    *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::PresenceUnavailable);
    assert_eq!(
        error_code(install(target_args(NAME, "phone-refused")).await),
        "operator_presence_unavailable"
    );
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());

    for (claim, request_key) in [
        (RemoteClaim::agent("agent_0000000000000042"), "remote-agent"),
        (
            RemoteClaim::flow("fl-remote", 1, "install", "a".repeat(64)),
            "remote-flow",
        ),
    ] {
        bind_phone(Some(claim)).await;
        assert_eq!(
            error_code(install(target_args(NAME, request_key)).await),
            "caller_forbidden"
        );
    }
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);

    bind_phone(None).await;
    *confirm.refusal.lock().unwrap() = None;
    assert_eq!(
        result(install(target_args(NAME, "phone-install")).await)["noop"],
        false
    );
    let work = handler.install_work();
    assert_eq!(
        work.reconcile(|| Ok("not-ready".into()), 110)
            .await
            .unwrap_err()
            .code,
        "publisher_trust_required"
    );
    assert!(confirm
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(op, _, route)| op.as_deref() == Some(SET) && *route == key));

    let before = f.store().generation().unwrap();
    assert_eq!(
        result(
            f.op(
                Principal::Direct,
                SET,
                target_args(NAME, "computer-approval")
            )
            .await
        )["noop"],
        true
    );
    assert_eq!(f.store().generation().unwrap(), before);
    assert_eq!(confirm.calls.lock().unwrap().last().unwrap().0, None);
    assert!(work
        .reconcile(|| Ok("target-ready".into()), 120)
        .await
        .unwrap());
}

#[tokio::test]
async fn catalog_install_target_certified_named_confirmation_keeps_unrelated_publisher_waiting() {
    use crate::catalog_install_target::SET;
    let mut f = Fixture::new().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    serve_first_party(&mut f, false);
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Verified skill"});
    let handler = &f.tools.handler;
    let handle = RouteHandle::detached(83, 1);
    handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:123456", "peer"),
            )
            .with_principal(crate::tests::reserved("callosum"))
            .with_scope(crate::tests::phone_stamp(None)),
        )
        .await;
    let response = handler
        .handle_served_request(
            &serde_json::to_vec(
                &json!({"method":SET,"params":target_args(NAME,"phone-pending-publisher")}),
            )
            .unwrap(),
            crate::route_key(&handle),
        )
        .await;
    assert_eq!(result(response)["noop"], false);
    assert_eq!(
        result(
            f.op(
                Principal::Direct,
                SET,
                target_args(FIRST_PARTY, "desktop-certified")
            )
            .await
        )["noop"],
        false
    );
    assert_eq!(
        confirm.calls.lock().unwrap().last().unwrap().0.as_deref(),
        Some(SET)
    );
    let error = handler
        .install_work()
        .reconcile(|| Ok("not-ready".into()), 110)
        .await
        .unwrap_err();
    assert_eq!(error.code, "publisher_trust_required");
}

#[tokio::test]
async fn catalog_target_review_expiring_during_confirmation_writes_nothing() {
    use crate::catalog_install_target::SET;
    use std::sync::atomic::AtomicI64;
    static NOW: AtomicI64 = AtomicI64::new(100);
    fn time() -> i64 {
        NOW.load(Ordering::SeqCst)
    }
    struct Advance;
    #[async_trait]
    impl OperatorConfirmer for Advance {
        async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
            NOW.fetch_add(crate::consent::CARD_LIFETIME_MS + 1, Ordering::SeqCst);
            Ok(())
        }
    }
    let mut f = Fixture::new().await;
    NOW.store(clock(), Ordering::SeqCst);
    f.tools.handler.clock = time;
    f.tools.handler.operator_confirmer = Arc::new(Advance);
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({
        "ok":true,"card_section":"Review the package","card_facts":{"reason":"fixture"},
    });
    let mut request = target_args(NAME, "expiring-target-review");
    let review = result(app(&f, SET, request.clone()).await);
    assert_eq!(review["state"], "review");
    let before = f.store().generation().unwrap();
    request["approve"] = json!({"review_digest":review["review_digest"]});
    assert_eq!(error_code(app(&f, SET, request).await), "review_expired");
    assert_eq!(f.store().generation().unwrap(), before);
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
}
