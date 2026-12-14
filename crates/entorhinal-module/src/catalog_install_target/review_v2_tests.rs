//! Install review v2 through the served handler, on the local, paired desktop
//! and paired phone routes. The published samples under
//! `test-vectors/catalog-review-v2/` are these exchanges, byte for byte.
use super::*;
use crate::catalog_install_target::review_v2::{APPLY, COMPARE, GET, PREPARE, SOURCE, STATUS};
use crate::catalog_install_target::SET;
use std::collections::BTreeMap;
use subc_protocol::scope::ScopeStamp;

const DIR: &str = "catalog-review-v2";
const CTO: &str = "@example/persona-cto";
const BOARD_TIDY: &str = "@example/flow-board-tidy";
const REMIND_AT: &str = "@example/flow-remind-at";

type Answer = Arc<dyn Fn(&Value) -> Value + Send + Sync>;

/// Stand-in consumers: Automations (`basal`, flows) and Agent Coordination
/// (`prefrontal`, skills and personas). Each answers checks with a script the
/// test sets; prefetch always reports ready.
#[derive(Default)]
struct Modules {
    answers: Mutex<BTreeMap<&'static str, Answer>>,
    calls: Mutex<Vec<(String, String, Value)>>,
}

struct Route(Arc<Modules>, &'static str);

#[async_trait]
impl LogTransport for Route {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        self.0
            .calls
            .lock()
            .unwrap()
            .push((self.1.into(), method.into(), params.clone()));
        let result = if method == "catalog_consumer.check" {
            let answer = self.0.answers.lock().unwrap()[self.1].clone();
            answer(&params)
        } else {
            json!({"ready":true})
        };
        Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
    }
}

struct Daemon(Arc<Modules>);

#[async_trait]
impl ConsumerDiscovery for Daemon {
    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        Ok(crate::fake_daemon::DaemonSnapshot::new(1, vec![], vec![
            json!({"module_id":"basal","display_name":"Automations","ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::FLOW],"requires":[]}}),
            json!({"module_id":"prefrontal","display_name":"Agent Coordination","ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::SKILL,catalog_consumer::PERSONA],"requires":[]}}),
        ]).catalog)
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        Ok(Arc::new(Route(
            self.0.clone(),
            match module {
                "basal" => "basal",
                "prefrontal" => "prefrontal",
                other => panic!("unexpected module {other}"),
            },
        )))
    }
}

impl Modules {
    fn answer(
        &self,
        module: &'static str,
        answer: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) {
        self.answers
            .lock()
            .unwrap()
            .insert(module, Arc::new(answer));
    }

    fn checks(&self, module: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, method, _)| m == module && method == "catalog_consumer.check")
            .map(|(_, _, params)| params.clone())
            .collect()
    }
}

fn board_tidy_script() -> Vec<u8> {
    // Over 16 KiB, so it never fits the old per-entry limit and must be read
    // through `catalog.review_source`.
    let mut script = b"// Tidy the project board: archive done cards, merge duplicates.\n".to_vec();
    while script.len() < 20_000 {
        script.extend_from_slice(
            b"export const step = (card) => card.done ? archive(card) : card;\n",
        );
    }
    script
}

fn remind_at_script() -> Vec<u8> {
    b"export default async function remind(at, text) { await notify(at, text); }\n".to_vec()
}

/// The v2 view Automations returns for one requested flow package.
fn flow_view(package: &Value, scripts: &BTreeMap<String, Vec<u8>>) -> Value {
    let name = package["name"].as_str().unwrap();
    let script = &scripts[name];
    json!({
        "name":name,"version":package["version"],
        "status":package.get("status").cloned().unwrap_or(json!("added")),
        "flow":{
            "title":format!("Flow {}", name.trim_start_matches("@example/flow-")),
            "purpose":"Keep the project board tidy.",
            "explanation":"Runs on a schedule and changes only the project board.",
            "runs":"Every weekday at 9 a.m.",
            "can_read":["Project board"],
            "can_change":[],
            "extra":[],
            "warnings":[],
            "source":{"language":"javascript","member":"flow.js","sha256":sha256_hex(script),"bytes":script.len()},
        },
    })
}

fn scripts() -> BTreeMap<String, Vec<u8>> {
    BTreeMap::from([
        (BOARD_TIDY.to_owned(), board_tidy_script()),
        (REMIND_AT.to_owned(), remind_at_script()),
    ])
}

/// Automations answers v2 when asked, and old-shape text otherwise.
fn automations(scripts: BTreeMap<String, Vec<u8>>) -> impl Fn(&Value) -> Value {
    move |params| {
        let packages = params["packages"].as_array().unwrap();
        if params["review"] == "compact/v2" {
            json!({"ok":true,"review":"compact/v2",
                "flows":packages.iter().map(|p| flow_view(p, &scripts)).collect::<Vec<_>>()})
        } else {
            json!({"ok":true,"card_section":"Installs flows that tidy the project board."})
        }
    }
}

/// Automations with `edit` applied to its v2 answers only.
fn edited_v2(edit: impl Fn(&mut Value) + Send + Sync + 'static) -> impl Fn(&Value) -> Value {
    let inner = automations(scripts());
    move |params| {
        let mut reply = inner(params);
        if params["review"] == "compact/v2" {
            edit(&mut reply);
        }
        reply
    }
}

fn coordination(params: &Value) -> Value {
    let names: Vec<_> = params["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap().to_owned())
        .collect();
    json!({"ok":true,"card_section":format!("Adds {} to this computer's Alfonsos.", names.join(", "))})
}

/// Serves a flow package cloned from the hello-flow vector, with `script` as
/// its `flow.js`, signed so the test registry verifies it.
fn serve_flow(registry: &FakeRegistry, name: &str, version: &str, script: &[u8]) {
    use base64::Engine as _;
    let records = vectors("record");
    let flow = &records["packages"]["flow"];
    let template = base64::engine::general_purpose::STANDARD
        .decode(flow["archive_base64"].as_str().unwrap())
        .unwrap();
    let parsed = archive::read(&template).unwrap();
    let mut flow_doc: Value =
        serde_json::from_str(std::str::from_utf8(parsed["flow.json"]).unwrap()).unwrap();
    flow_doc["id"] = json!(entorhinal_catalog::names::map_name(name).unwrap().id);
    let flow_bytes = flow_doc.to_string().into_bytes();
    let mut manifest: Value =
        serde_json::from_str(flow["manifest_text"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(name);
    manifest["version"] = json!(version);
    for file in manifest["files"].as_array_mut().unwrap() {
        let bytes: &[u8] = if file["path"] == "flow.json" {
            &flow_bytes
        } else {
            script
        };
        file["sha256"] = json!(sha256_hex(bytes));
        file["bytes"] = json!(bytes.len());
    }
    let manifest = manifest.to_string();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("flow.json", &flow_bytes),
        archive::Member::regular("flow.js", script),
    ])
    .unwrap();
    serve_signed(
        registry,
        name,
        version,
        manifest,
        bytes,
        flow_doc["version"].clone(),
    );
}

fn serve_persona_with_flows(registry: &FakeRegistry, name: &str, flows: &[&str]) {
    let prompt = b"You are the CTO: keep the board tidy and remember deadlines.\n";
    let manifest = json!({
        "schema":"ck-package/v1","name":name,"version":"1.0.0","kind":"persona",
        "summary":"A chief technology officer","license":"MIT",
        "source":"https://example.invalid/persona",
        "requires":{"capabilities":[],"packages":flows.iter().map(|f| (f.to_string(), json!("*"))).collect::<serde_json::Map<_, _>>()},
        "files":[{"path":"PROMPT.md","sha256":sha256_hex(prompt),"bytes":prompt.len()}],
        "body":{"prompt":"PROMPT.md","capabilities":[],"skills":[],
            "flows":flows.iter().map(|f| json!({"flow":f,"need":"mandatory"})).collect::<Vec<_>>()},
    })
    .to_string();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();
    serve_signed(registry, name, "1.0.0", manifest, bytes, Value::Null);
}

fn serve_signed(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    manifest: String,
    bytes: Vec<u8>,
    flow_version: Value,
) {
    let records = vectors("record");
    let key = &records["keys"]["trusted"];
    let mut record = records["valid"][0]["record"].clone();
    record["name"] = json!(name);
    record["version"] = json!(version);
    record["public_key"] = key["public_key_hex"].clone();
    record["manifest_sha256"] = json!(sha256_hex(&manifest));
    record["archive_sha256"] = json!(sha256_hex(&bytes));
    record["archive_bytes"] = json!(bytes.len());
    if flow_version.is_null() {
        record.as_object_mut().unwrap().remove("flow_version");
    } else {
        record["flow_version"] = flow_version;
    }
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(name);
    status["version"] = json!(version);
    status["registry_key_id"] = json!("test-registry-1");
    status["publisher_key"] = key["fingerprint"].clone();
    status["archive_sha256"] = record["archive_sha256"].clone();
    let status_key = &vectors("statements")["keys"]["registry_status"][0];
    let signed_record = signed(record.clone(), key);
    let path = format!("/v1/packages/{}", &name[1..]);
    registry.serve(&path, Reply::bytes(json!({"name":name,"versions":[{
        "version":version,"record":record,"signature":signed_record["signature"],"status":signed(status,status_key),
    }]}).to_string()));
    registry.serve(&format!("{path}/{version}/ck.json"), Reply::bytes(manifest));
    registry.serve(
        &format!(
            "/v1/archives/{}",
            record["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(bytes),
    );
}

struct V2 {
    f: Fixture,
    modules: Arc<Modules>,
    confirm: Arc<AppConfirmation>,
}

async fn v2_fixture() -> V2 {
    let mut f = Fixture::new().await;
    let modules = Arc::new(Modules::default());
    modules.answer("basal", automations(scripts()));
    modules.answer("prefrontal", coordination);
    f.tools.handler.catalog_agent.consumers = Arc::new(Daemon(modules.clone()));
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    serve_flow(&f.registry, BOARD_TIDY, "1.0.0", &board_tidy_script());
    serve_flow(&f.registry, REMIND_AT, "1.0.0", &remind_at_script());
    serve_persona_with_flows(&f.registry, CTO, &[BOARD_TIDY, REMIND_AT]);
    V2 {
        f,
        modules,
        confirm,
    }
}

async fn bind(f: &Fixture, id: u16, stamp: ScopeStamp) -> RouteKey {
    let handle = RouteHandle::detached(id, 1);
    f.tools
        .handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-device:012345", "peer"),
            )
            .with_principal(crate::tests::reserved("callosum"))
            .with_scope(stamp),
        )
        .await;
    crate::route_key(&handle)
}

async fn on_route(f: &Fixture, route: RouteKey, method: &str, params: &Value) -> HandlerOutcome {
    f.tools
        .handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            route,
        )
        .await
}

/// Calls `method` on the local operator route and records the exchange.
async fn local(
    f: &Fixture,
    records: &mut Vec<String>,
    case: &str,
    method: &str,
    params: Value,
) -> Value {
    record(
        case,
        method,
        &params,
        app(f, method, params.clone()).await,
        records,
    )
}

async fn routed(
    f: &Fixture,
    route: RouteKey,
    records: &mut Vec<String>,
    case: &str,
    method: &str,
    params: Value,
) -> Value {
    record(
        case,
        method,
        &params,
        on_route(f, route, method, &params).await,
        records,
    )
}

fn add(name: &str) -> Value {
    json!({"change":{"add":{"name":name,"version":"1.0.0"}},"review":"v2"})
}

fn apply(review: &Value, key: &str) -> Value {
    json!({"request_key":key,"review_id":review["review_id"],"review_digest":review["review_digest"]})
}

/// Replaces each random review id with a stable placeholder, in order of
/// first appearance.
fn publish(name: &str, mut records: Vec<String>) {
    let mut ids: Vec<String> = Vec::new();
    for row in &records {
        let mut rest = row.as_str();
        while let Some(at) = rest.find("review-") {
            let candidate: String = rest[at + 7..].chars().take(32).collect();
            if candidate.len() == 32 && entorhinal_catalog::is_hex(&candidate, 32) {
                let id = format!("review-{candidate}");
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
            rest = &rest[at + 7..];
        }
    }
    for row in &mut records {
        for (index, id) in ids.iter().enumerate() {
            *row = row.replace(id, &format!("<review-{}>", index + 1));
        }
    }
    published_file(DIR, name, records);
}

fn installed(f: &Fixture) -> Vec<(String, String)> {
    f.store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .into_iter()
        .map(|pin| (pin.name, pin.version))
        .collect()
}

/// Prepares this computer's generation for the current selection, as the
/// background reconciler would.
async fn prepare_generation(f: &Fixture, id: &'static str) {
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok(id.into()), clock())
        .await
        .unwrap());
}

#[tokio::test]
async fn catalog_review_v2_cto_pair_vectors() {
    let V2 {
        f,
        modules,
        confirm,
    } = v2_fixture().await;
    // Board tidy is already installed, through the existing path.
    let held = result(
        app(
            &f,
            SET,
            json!({"request_key":"board-tidy","add":[{"name":BOARD_TIDY,"version":"1.0.0"}]}),
        )
        .await,
    );
    assert_eq!(held["noop"], false, "{held}");
    prepare_generation(&f, "generation:install:board-tidy").await;
    let acked = result(
        f.op(
            crate::tests::reserved("basal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"generation:install:board-tidy"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active", "{acked}");
    confirm.calls.lock().unwrap().clear();
    let generation = f.store().generation().unwrap();
    let mut records = Vec::new();

    let review = local(&f, &mut records, "prepare-cto", PREPARE, add(CTO)).await["result"].clone();
    assert_eq!(review["state"], "review");
    assert_eq!(review["complete"], true);
    assert!(review.get("requested_by").is_none());
    assert_eq!(
        review["subject"],
        json!({"name":CTO,"version":"1.0.0","kind":"persona","summary":"A chief technology officer"})
    );
    let statuses: Vec<_> = review["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["name"].as_str().unwrap(),
                row["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [
            (BOARD_TIDY, "present"),
            (REMIND_AT, "added"),
            (CTO, "added")
        ]
    );
    assert_eq!(review["packages"][0]["parents"], json!([CTO]));
    assert_eq!(review["packages"][0]["publisher"]["scope"], "@example");
    let flows = &review["sections"][0];
    assert_eq!(flows["module_id"], "basal");
    assert_eq!(flows["label"], "Flows (Automations)");
    assert_eq!(flows["facts"][0]["package"], BOARD_TIDY);
    assert_eq!(flows["facts"][0]["status"], "present");
    assert_eq!(flows["facts"][1]["status"], "added");
    assert_eq!(flows["facts"][0]["flow"]["can_change"], json!([]));
    assert!(flows["facts"][0]["flow"]["source"].get("member").is_none());
    assert!(
        !review.to_string().contains("archive done cards"),
        "no script text in a review"
    );
    let coordination = &review["sections"][1];
    assert_eq!(coordination["module_id"], "prefrontal");
    assert_eq!(
        coordination["packages"],
        json!([{"package":CTO,"version":"1.0.0"}])
    );
    let sources = review["sources"].as_array().unwrap();
    assert_eq!(sources.len(), 2);
    let tidy = sources.iter().find(|s| s["package"] == BOARD_TIDY).unwrap();
    assert_eq!(tidy["bytes"], board_tidy_script().len());
    assert_eq!(
        flows["facts"][0]["flow"]["source"]["source_ref"],
        tidy["source_ref"]
    );
    // Flow checks asked for v2 and sent the present flow with its status.
    let check = modules.checks("basal").pop().unwrap();
    assert_eq!(check["review"], "compact/v2");
    assert_eq!(check["packages"][0]["status"], "present");
    // Read-only: no prompt, no selection, pin or journal change.
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert_eq!(f.store().generation().unwrap(), generation);
    assert_eq!(installed(&f), [(BOARD_TIDY.to_owned(), "1.0.0".to_owned())]);

    let got = local(
        &f,
        &mut records,
        "get",
        GET,
        json!({"review_id":review["review_id"]}),
    )
    .await;
    assert_eq!(got["result"], review);

    // The script is served in chunks and re-verified against the review.
    let script = board_tidy_script();
    let mut read = Vec::new();
    for (case, offset) in [("source-first-chunk", 0), ("source-last-chunk", 16_384)] {
        let chunk = local(&f, &mut records, case, SOURCE,
            json!({"review_id":review["review_id"],"source_ref":tidy["source_ref"],"offset":offset,"length":16_384})).await;
        let chunk = &chunk["result"];
        assert_eq!(chunk["total"], script.len());
        assert_eq!(chunk["sha256"], sha256_hex(&script));
        use base64::Engine as _;
        read.extend(
            base64::engine::general_purpose::STANDARD
                .decode(chunk["bytes"].as_str().unwrap())
                .unwrap(),
        );
    }
    assert_eq!(read, script);
    let unknown = local(&f, &mut records, "source-unknown", SOURCE,
        json!({"review_id":review["review_id"],"source_ref":"src-00000000000000000000000000000000"})).await;
    assert_eq!(unknown["code"], "source_unknown");

    let applied = local(
        &f,
        &mut records,
        "apply",
        APPLY,
        apply(&review, "cto-apply"),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    assert_eq!(confirm.calls.lock().unwrap().len(), 1, "one device check");
    assert_eq!(
        installed(&f),
        [
            (BOARD_TIDY.to_owned(), "1.0.0".to_owned()),
            (REMIND_AT.to_owned(), "1.0.0".to_owned()),
            (CTO.to_owned(), "1.0.0".to_owned()),
        ]
    );
    let status = local(
        &f,
        &mut records,
        "status",
        STATUS,
        json!({"request_key":"cto-apply"}),
    )
    .await;
    assert_eq!(status["result"]["state"], "applied");
    assert_eq!(
        status["result"]["generation"],
        applied["result"]["generation"]
    );

    // Readiness on a paired desktop: the board-tidy generation is acknowledged
    // and the new packages still wait for their consumers.
    prepare_generation(&f, "generation:install:cto").await;
    let desktop = bind(&f, 61, crate::tests::app_stamp()).await;
    let inventory = routed(
        &f,
        desktop,
        &mut records,
        "installed-on-desktop",
        crate::catalog_installed::METHOD,
        json!({}),
    )
    .await;
    let here: Vec<_> = inventory["result"]["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["name"].as_str().unwrap(), row["here"].as_str().unwrap()))
        .collect();
    assert_eq!(
        here,
        [
            (BOARD_TIDY, "active"),
            (REMIND_AT, "waiting"),
            (CTO, "waiting")
        ],
        "{inventory}"
    );
    publish("cto-pair.json", records);
}

#[tokio::test]
async fn catalog_review_v2_plain_skill_and_phone_vectors() {
    let V2 { f, confirm, .. } = v2_fixture().await;
    let phone = bind(&f, 62, crate::tests::phone_stamp(None)).await;
    let mut records = Vec::new();
    let review = routed(
        &f,
        phone,
        &mut records,
        "phone-prepare-skill",
        PREPARE,
        add(NAME),
    )
    .await["result"]
        .clone();
    assert_eq!(review["subject"]["kind"], "skill");
    assert_eq!(
        review["sections"][0]["text"],
        format!("Adds {NAME} to this computer's Alfonsos.")
    );
    assert_eq!(review["sources"], json!([]));
    assert!(review["packages"][0]["publisher"]
        .get("first_party")
        .is_none());
    let applied = routed(
        &f,
        phone,
        &mut records,
        "phone-apply",
        APPLY,
        apply(&review, "skill-apply"),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    let calls = confirm.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].0.as_deref(),
        Some(SET),
        "the phone confirms like install_target_set"
    );
    assert_eq!(calls[0].2, phone);
    // The same key answers the same way, without another prompt or write.
    let again = routed(
        &f,
        phone,
        &mut records,
        "phone-apply-again",
        APPLY,
        apply(&review, "skill-apply"),
    )
    .await;
    assert_eq!(again, applied);
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
    let by_review = routed(
        &f,
        phone,
        &mut records,
        "phone-status-by-review",
        STATUS,
        json!({"review_id":review["review_id"]}),
    )
    .await;
    assert_eq!(by_review["result"]["state"], "applied");
    let unseen = routed(
        &f,
        phone,
        &mut records,
        "phone-status-unknown",
        STATUS,
        json!({"request_key":"never-sent"}),
    )
    .await;
    assert_eq!(unseen["result"], json!({"state":"unknown"}));
    publish("plain-skill.json", records);
}

#[tokio::test]
async fn catalog_review_v2_outside_publisher_dependency_vectors() {
    let V2 { mut f, .. } = v2_fixture().await;
    serve_first_party(&mut f, true);
    let mut records = Vec::new();
    let review =
        local(&f, &mut records, "prepare", PREPARE, add(FIRST_PARTY)).await["result"].clone();
    let rows = review["packages"].as_array().unwrap();
    let first = rows.iter().find(|r| r["name"] == FIRST_PARTY).unwrap();
    let outside = rows.iter().find(|r| r["name"] == NAME).unwrap();
    assert_eq!(first["publisher"]["first_party"], true);
    assert_eq!(outside["publisher"]["scope"], "@example");
    assert!(outside["publisher"].get("first_party").is_none());
    assert_eq!(outside["parents"], json!([FIRST_PARTY]));
    publish("outside-publisher.json", records);
}

#[tokio::test]
async fn catalog_review_v2_refusals_vectors() {
    let V2 {
        mut f,
        modules,
        confirm,
    } = v2_fixture().await;
    let mut records = Vec::new();

    // A change after the review: nothing is written and the new review is in
    // the refusal.
    let review =
        local(&f, &mut records, "prepare-flow", PREPARE, add(REMIND_AT)).await["result"].clone();
    modules.answer(
        "basal",
        edited_v2(|reply| {
            for flow in reply["flows"].as_array_mut().unwrap() {
                flow["flow"]["warnings"] = json!(["Now also posts to the team channel."]);
            }
        }),
    );
    let refused = local(
        &f,
        &mut records,
        "apply-changed",
        APPLY,
        apply(&review, "changed"),
    )
    .await;
    assert_eq!(refused["code"], "review_changed");
    let next = refused["detail"].clone();
    assert_ne!(next["review_id"], review["review_id"]);
    assert_eq!(
        next["sections"][0]["facts"][0]["flow"]["warnings"][0],
        "Now also posts to the team channel."
    );
    assert!(
        confirm.calls.lock().unwrap().is_empty(),
        "a changed review never prompts"
    );
    assert!(installed(&f).is_empty());
    let status = local(
        &f,
        &mut records,
        "status-changed",
        STATUS,
        json!({"request_key":"changed"}),
    )
    .await;
    assert_eq!(
        status["result"],
        json!({"state":"refused","code":"review_changed"})
    );
    let replay = local(
        &f,
        &mut records,
        "apply-changed-again",
        APPLY,
        apply(&review, "changed"),
    )
    .await;
    assert_eq!(replay, refused);
    // The replaced review can no longer be applied under a new key.
    let replaced = local(
        &f,
        &mut records,
        "apply-replaced",
        APPLY,
        apply(&review, "replaced"),
    )
    .await;
    assert_eq!(replaced["code"], "review_replaced");
    assert_eq!(replaced["detail"]["review_id"], next["review_id"]);

    // A request key is bound to one review, digest and selections.
    let mut other = apply(&next, "changed");
    other["review_digest"] = next["review_digest"].clone();
    let conflict = local(&f, &mut records, "request-key-conflict", APPLY, other).await;
    assert_eq!(conflict["code"], "request_key_conflict");

    // A script the consumer names must be the signed file.
    modules.answer(
        "basal",
        edited_v2(|reply| {
            reply["flows"][0]["flow"]["source"]["sha256"] = json!("0".repeat(64));
        }),
    );
    let wrong = local(
        &f,
        &mut records,
        "prepare-wrong-script",
        PREPARE,
        add(BOARD_TIDY),
    )
    .await;
    assert_eq!(wrong["code"], "consumer_contract_violation");
    assert_eq!(wrong["detail"]["package"], BOARD_TIDY);

    // A consumer reply over 1 MiB is refused with the packages it covered.
    modules.answer(
        "basal",
        edited_v2(|reply| {
            reply["flows"][0]["flow"]["explanation"] = json!("x".repeat(1_100_000));
        }),
    );
    let large = local(
        &f,
        &mut records,
        "prepare-too-large",
        PREPARE,
        add(BOARD_TIDY),
    )
    .await;
    assert_eq!(large["code"], "review_too_large");
    assert_eq!(
        large["detail"]["packages"],
        json!([{"package":BOARD_TIDY,"version":"1.0.0"}])
    );

    // A flow consumer that answers the old shape cannot serve a v2 review.
    modules.answer("basal", |_| json!({"ok":true,"card_section":"Old text"}));
    let old = local(
        &f,
        &mut records,
        "prepare-old-flow-consumer",
        PREPARE,
        add(BOARD_TIDY),
    )
    .await;
    assert_eq!(old["code"], "consumer_unavailable");
    modules.answer("basal", automations(scripts()));

    // Replacing: only a current review of the same change.
    let first =
        local(&f, &mut records, "prepare-first", PREPARE, add(BOARD_TIDY)).await["result"].clone();
    let mut again = add(BOARD_TIDY);
    again["replaces"] = first["review_id"].clone();
    let second = local(
        &f,
        &mut records,
        "prepare-replacement",
        PREPARE,
        again.clone(),
    )
    .await["result"]
        .clone();
    let race = local(&f, &mut records, "prepare-replace-race", PREPARE, again).await;
    assert_eq!(race["code"], "review_replaced");
    assert_eq!(race["detail"]["review_id"], second["review_id"]);
    let mut mismatch = add(REMIND_AT);
    mismatch["replaces"] = second["review_id"].clone();
    let mismatch = local(
        &f,
        &mut records,
        "prepare-replace-mismatch",
        PREPARE,
        mismatch,
    )
    .await;
    assert_eq!(mismatch["code"], "replace_mismatch");
    let stale = local(
        &f,
        &mut records,
        "apply-replaced-first",
        APPLY,
        apply(&first, "first"),
    )
    .await;
    assert_eq!(stale["code"], "review_replaced");

    // The archive is re-checked on every read; a review whose recorded digest
    // no longer matches the member refuses `source_mismatch`.
    let store = f.store();
    let id = second["review_id"].as_str().unwrap();
    let mut internal = store.catalog_review_v2(id).unwrap().unwrap().internal;
    internal["sources"][0]["sha256"] = json!("1".repeat(64));
    store
        .catalog_review_v2_set_internal_for_test(id, &internal)
        .unwrap();
    let mismatch = local(
        &f,
        &mut records,
        "source-mismatch",
        SOURCE,
        json!({"review_id":id,"source_ref":second["sources"][0]["source_ref"]}),
    )
    .await;
    assert_eq!(mismatch["code"], "source_mismatch");

    // Expired: no effect.
    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    let expired = local(
        &f,
        &mut records,
        "apply-expired",
        APPLY,
        apply(&second, "expired"),
    )
    .await;
    assert_eq!(expired["code"], "review_expired");
    assert!(installed(&f).is_empty());
    publish("refusals.json", records);
}

#[tokio::test]
async fn catalog_review_v2_compare_vectors() {
    let V2 { f, .. } = v2_fixture().await;
    let before = script_free_version(&f.registry, "1.0.0");
    assert_eq!(
        result(app(&f, SET, target_args(NAME, "skill-1")).await)["noop"],
        false
    );
    let next = script_free_version(&f.registry, "2.0.0");
    f.registry.serve(
        "/v1/packages/example/hello-skill",
        Reply::bytes(json!({"name":NAME,"versions":[before,next]}).to_string()),
    );
    let mut records = Vec::new();
    let review = local(
        &f,
        &mut records,
        "prepare-update",
        PREPARE,
        json!({"change":{"update":{"name":NAME,"version":"2.0.0"}},"review":"v2"}),
    )
    .await["result"]
        .clone();
    let row = &review["update"]["rows"][0];
    assert_eq!(row["package"], NAME);
    assert_eq!(row["from"]["version"], "1.0.0");
    assert_eq!(row["to"]["version"], "2.0.0");
    assert!(row["to"]["archive_sha256"].is_string());
    assert_eq!(review["packages"][0]["status"], "updated");
    assert_eq!(review["packages"][0]["from_version"], "1.0.0");
    let compared = local(
        &f,
        &mut records,
        "compare",
        COMPARE,
        json!({"review_id":review["review_id"],"package":NAME}),
    )
    .await;
    let preview = result(
        app(
            &f,
            crate::catalog_install_target::UPDATE_PREVIEW,
            json!({"package":NAME,"version":"2.0.0"}),
        )
        .await,
    );
    assert_eq!(compared["result"]["diff_sha256"], preview["diff_sha256"]);
    let missing = local(
        &f,
        &mut records,
        "compare-not-in-review",
        COMPARE,
        json!({"review_id":review["review_id"],"package":FIRST_PARTY}),
    )
    .await;
    assert_eq!(missing["code"], "not_in_review");
    publish("compare.json", records);
}

#[tokio::test]
async fn catalog_review_v2_admits_apps_only() {
    let V2 { f, .. } = v2_fixture().await;
    for principal in [
        crate::tests::reserved("prefrontal"),
        crate::tests::reserved("basal"),
    ] {
        let refused = f.op(principal, PREPARE, add(NAME)).await;
        assert_eq!(
            crate::tool_provider::tests::error_code(refused),
            "caller_forbidden"
        );
    }
    let unknown = refusal(app(&f, GET, json!({"review_id":"review-0"})).await);
    assert_eq!(unknown["code"], "review_unknown");
}

fn hire_request(key: &str) -> Value {
    json!({"package":CTO,"project_id":"P","request_key":key,"agent_id":"agent_5f00000000000001",
        "review":"v2","requested_by":{"agent_id":"agent_5f00000000000009"}})
}

fn hire_create(review: &Value, key: &str) -> Value {
    json!({"role":"hiree","name":"Catalog hire","tag":"test","project_id":"P","request_key":key,
        "install":{"review_id":review["review_id"],"review_digest":review["review_digest"],
            "requested_by":{"agent_id":"agent_5f00000000000009"}}})
}

#[tokio::test]
async fn catalog_review_v2_hire_is_bound_to_its_proposal_vectors() {
    let V2 { f, confirm, .. } = v2_fixture().await;
    let prefrontal = crate::tests::reserved("prefrontal");
    let mut records = Vec::new();
    let params = hire_request("hire-cto");
    let review = record(
        "hire-prepare",
        crate::catalog_hire::METHOD,
        &params,
        f.op(
            prefrontal.clone(),
            crate::catalog_hire::METHOD,
            params.clone(),
        )
        .await,
        &mut records,
    )["result"]
        .clone();
    assert_eq!(
        review["requested_by"],
        json!({"agent_id":"agent_5f00000000000009"})
    );
    assert_eq!(review["agent_id"], "agent_5f00000000000001");
    let bound = local(
        &f,
        &mut records,
        "apply-proposal-review",
        APPLY,
        apply(&review, "standalone"),
    )
    .await;
    assert_eq!(bound["code"], "review_bound_to_proposal");
    let got = local(
        &f,
        &mut records,
        "app-reads-proposal-review",
        GET,
        json!({"review_id":review["review_id"]}),
    )
    .await;
    assert_eq!(got["result"]["review_digest"], review["review_digest"]);
    let mut wrong = hire_create(&review, "hire-wrong-requester");
    wrong["install"]["requested_by"]["agent_id"] = json!("agent_5f00000000000008");
    let mismatch = record(
        "create-wrong-requester",
        "agent.create",
        &wrong,
        f.op(prefrontal.clone(), "agent.create", wrong.clone())
            .await,
        &mut records,
    );
    assert_eq!(mismatch["code"], "invalid_request");
    let create = hire_create(&review, "hire-create");
    let created = record(
        "create-with-review",
        "agent.create",
        &create,
        f.op(prefrontal.clone(), "agent.create", create.clone())
            .await,
        &mut records,
    );
    assert_eq!(
        created["result"]["install"]["state"], "installed",
        "{created}"
    );
    assert!(
        confirm.calls.lock().unwrap().is_empty(),
        "the hire card was the approval"
    );
    assert!(installed(&f).iter().any(|(name, _)| name == CTO));
    publish("hire.json", records);
}

#[tokio::test]
async fn catalog_review_v2_old_hire_form_requires_a_review_after_cutover() {
    let V2 { mut f, .. } = v2_fixture().await;
    let prefrontal = crate::tests::reserved("prefrontal");
    let old = json!({"role":"hiree","name":"Catalog hire","tag":"test","project_id":"P",
        "request_key":"old-client","install":{"ask_id":"hire-ask-1","review_id":"review-0","review_digest":"0".repeat(64)}});
    let before = crate::tool_provider::tests::error_code(
        f.op(prefrontal.clone(), "agent.create", old.clone()).await,
    );
    assert_ne!(
        before, "review_required",
        "the old form still works until the cutover"
    );
    f.tools.handler.legacy_review_retired = true;
    let mut records = Vec::new();
    let refused = record(
        "old-client-after-cutover",
        "agent.create",
        &old,
        f.op(prefrontal, "agent.create", old.clone()).await,
        &mut records,
    );
    assert_eq!(refused["code"], "review_required");
    publish("old-client.json", records);
}

/// The `catalog_install` card for `NAME`, after the card is answered.
async fn tool_card(cutover: bool) -> (V2, Value) {
    let mut v2 = v2_fixture().await;
    v2.f.tools.handler.legacy_review_retired = cutover;
    v2.f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let reply = tool_result(v2.f.install_package(NAME).await);
    assert_eq!(reply["state"], "installed", "{reply}");
    let card =
        v2.f.cingulate
            .calls()
            .into_iter()
            .find(|call| call.method == "consent.request")
            .unwrap()
            .params;
    (v2, card)
}

#[tokio::test]
async fn catalog_review_v2_tool_card_carries_a_review_only_after_cutover() {
    let (_, card) = tool_card(false).await;
    assert!(!card.to_string().contains("review_id"), "{card}");

    let (v2, card) = tool_card(true).await;
    let text = card.to_string();
    let at = text
        .find("\"review_id\":\"")
        .expect("the card carries a review id")
        + 13;
    let id = &text[at..at + 39];
    let review = result(app(&v2.f, GET, json!({"review_id":id})).await);
    assert_eq!(review["requested_by"]["agent_id"], v2.f.tools.agents[0]);
    assert_eq!(review["subject"]["name"], NAME);
    // The approved card ran the review's rechecks: a v2 check after the card.
    assert!(
        v2.modules
            .checks("prefrontal")
            .iter()
            .filter(|params| params["review"] == "compact/v2")
            .count()
            >= 2
    );
}
