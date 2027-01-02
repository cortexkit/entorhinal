//! Install review v2 through the served handler, on the local, paired desktop
//! and paired phone routes. The published samples under
//! `test-vectors/catalog-review-v2/` are these exchanges, byte for byte.
use super::*;
use crate::catalog_install_target::review_v2::{
    APPLY, APPLY_CHECKED, COMPARE, GET, PREPARE, SOURCE, STATUS,
};
use crate::catalog_install_target::SET;
use std::collections::BTreeMap;
use subc_protocol::scope::ScopeStamp;

const DIR: &str = "catalog-review-v2";
const CTO: &str = "@example/persona-cto";
const BOARD_TIDY: &str = "@example/flow-board-tidy";
const REMIND_AT: &str = "@example/flow-remind-at";

#[path = "review_v2_tests/active_persona.rs"]
mod active_persona;
#[path = "review_v2_tests/agent_plugins.rs"]
mod agent_plugins;
#[path = "review_v2_tests/approve_here.rs"]
mod approve_here;
#[path = "review_v2_tests/auto_updates.rs"]
mod auto_updates;
#[path = "review_v2_tests/changelog.rs"]
mod changelog;
#[path = "review_v2_tests/desktop_update.rs"]
mod desktop_update;
#[path = "review_v2_tests/flow_asks.rs"]
mod flow_asks;
#[path = "review_v2_tests/github_updates.rs"]
mod github_updates;
#[path = "review_v2_tests/google_slack.rs"]
mod google_slack;
#[path = "review_v2_tests/incomplete.rs"]
mod incomplete;
#[path = "review_v2_tests/option_grants.rs"]
mod option_grants;
#[path = "review_v2_tests/phone_key_provider.rs"]
mod phone_key_provider;
#[path = "review_v2_tests/plugin_picks.rs"]
mod plugin_picks;
#[path = "review_v2_tests/replaces.rs"]
mod replaces;
#[path = "review_v2_tests/shared_dependency.rs"]
mod shared_dependency;
#[path = "review_v2_tests/withdrawn.rs"]
mod withdrawn;

type Answer = Arc<dyn Fn(&Value) -> Vec<u8> + Send + Sync>;

/// Stand-in consumers answer checks with replies supplied by the test;
/// prefetch always reports ready.
#[derive(Default)]
struct Modules {
    answers: Mutex<BTreeMap<&'static str, Answer>>,
    calls: Mutex<Vec<(String, String, Value)>>,
    next_v2_check: Mutex<Option<Arc<Gate>>>,
    no_automations: std::sync::atomic::AtomicBool,
    prefrontal_stopped: std::sync::atomic::AtomicBool,
    prefrontal_plugins: std::sync::atomic::AtomicBool,
    prefrontal_roles: std::sync::atomic::AtomicBool,
    flow_check_replaces: std::sync::atomic::AtomicBool,
    plugin_check_replaces: std::sync::atomic::AtomicBool,
    memory_check_replaces: std::sync::atomic::AtomicBool,
    ability_check_replaces: std::sync::atomic::AtomicBool,
    refusal: Mutex<Option<TransportError>>,
    /// The daemon's installed module list cannot be read, while the running
    /// list that capability tokens come from still can.
    installed_unreadable: std::sync::atomic::AtomicBool,
    /// More daemon catalog rows, for modules that consume no package kind.
    listed: Mutex<Vec<Value>>,
    /// More capabilities of Service Connections.
    plexus_provides: Mutex<Vec<&'static str>>,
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
        if method == "catalog_consumer.check" {
            if let Some(error) = self.0.refusal.lock().unwrap().clone() {
                return Err(error);
            }
            if params["review"] == "compact/v2" {
                let gate = self.0.next_v2_check.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.pause().await;
                }
            }
            let answer = self.0.answers.lock().unwrap()[self.1].clone();
            return Ok(answer(&params));
        }
        Ok(br#"{"result":{"ready":true}}"#.to_vec())
    }
}

struct Daemon(Arc<Modules>);

#[async_trait]
impl ConsumerDiscovery for Daemon {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        let stopped = self
            .0
            .prefrontal_stopped
            .load(std::sync::atomic::Ordering::Relaxed);
        let state = if stopped { "disabled" } else { "running" };
        let mut modules = vec![
            json!({"module_id":"prefrontal","display_name":"Agent Coordination","state":state,"ready":!stopped,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::SKILL,catalog_consumer::PERSONA],"requires":[]}}),
        ];
        if self
            .0
            .prefrontal_plugins
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            modules[0]["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(json!(catalog_consumer::PLUGIN));
        }
        if self
            .0
            .prefrontal_roles
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            modules[0]["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(json!(catalog_consumer::ROLE));
        }
        if !self
            .0
            .no_automations
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            let mut provides = vec![catalog_consumer::FLOW];
            if self
                .0
                .flow_check_replaces
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                provides.push(catalog_consumer::CHECK_REPLACES);
            }
            modules.push(json!({"module_id":"basal","display_name":"Automations","ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":provides,"requires":[]}}));
        }
        let answers = self.0.answers.lock().unwrap();
        for (module, label, capability) in [
            ("plexus", "Service Connections", catalog_consumer::PLUGIN),
            (
                "cerebellum",
                "Browser and Computer Use",
                catalog_consumer::ABILITY,
            ),
            (
                "magic-context",
                "Magic Context",
                catalog_consumer::MEMORY_PROFILE,
            ),
        ] {
            if answers.contains_key(module) {
                let mut provides = vec![capability];
                if module == "plexus"
                    && self
                        .0
                        .plugin_check_replaces
                        .load(std::sync::atomic::Ordering::Relaxed)
                {
                    provides.push(replaces::CAPABILITY);
                }
                if module == "plexus" {
                    provides.extend(self.0.plexus_provides.lock().unwrap().iter());
                }
                if module == "magic-context"
                    && self
                        .0
                        .memory_check_replaces
                        .load(std::sync::atomic::Ordering::Relaxed)
                {
                    provides.push(catalog_consumer::CHECK_REPLACES);
                }
                if module == "cerebellum"
                    && self
                        .0
                        .ability_check_replaces
                        .load(std::sync::atomic::Ordering::Relaxed)
                {
                    provides.push(catalog_consumer::CHECK_REPLACES);
                }
                modules.push(json!({"module_id":module,"display_name":label,"ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":provides,"requires":[]}}));
            }
        }
        modules.extend(self.0.listed.lock().unwrap().iter().cloned());
        Ok(crate::module_table::ModuleTable::from_catalog(
            crate::fake_daemon::DaemonSnapshot::new(1, vec![], modules).catalog,
        ))
    }

    async fn installed_table(
        &self,
    ) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        if self
            .0
            .installed_unreadable
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(TransportError::Unavailable);
        }
        self.table().await
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        Ok(Arc::new(Route(
            self.0.clone(),
            match module {
                "basal" => "basal",
                "prefrontal" => "prefrontal",
                "plexus" => "plexus",
                "cerebellum" => "cerebellum",
                "magic-context" => "magic-context",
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
        self.answer_bytes(module, move |params| {
            serde_json::to_vec(&json!({"result":answer(params)})).unwrap()
        });
    }

    fn answer_bytes(
        &self,
        module: &'static str,
        answer: impl Fn(&Value) -> Vec<u8> + Send + Sync + 'static,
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
    json!({"ok":true,"card_section":format!("Adds {} to this computer's Fonsos.", names.join(", "))})
}

/// Serves a flow package cloned from the hello-flow vector, with `script` as
/// its `flow.js`, signed so the test registry verifies it.
fn serve_flow(registry: &FakeRegistry, name: &str, version: &str, script: &[u8]) {
    serve_flow_with_readme(registry, name, version, script, None);
}

fn serve_flow_with_readme(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    script: &[u8],
    readme: Option<&[u8]>,
) {
    serve_flow_release(registry, name, version, "flow.js", script, readme);
}

fn serve_flow_release(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    script_member: &str,
    script: &[u8],
    readme: Option<&[u8]>,
) {
    let row = flow_release(registry, name, version, script_member, script, readme);
    list_section_versions(registry, name, &[row]);
}

pub(crate) fn flow_release(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    script_member: &str,
    script: &[u8],
    readme: Option<&[u8]>,
) -> Value {
    flow_release_needing(
        registry,
        name,
        version,
        script_member,
        script,
        readme,
        Default::default(),
    )
}

#[derive(Default)]
struct FlowOptions<'a> {
    capabilities: &'a [&'a str],
    revision: Option<u64>,
}

fn flow_release_needing(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    script_member: &str,
    script: &[u8],
    readme: Option<&[u8]>,
    FlowOptions {
        capabilities,
        revision,
    }: FlowOptions<'_>,
) -> Value {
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
    if let Some(revision) = revision {
        flow_doc["version"] = json!(revision);
    }
    let flow_bytes = flow_doc.to_string().into_bytes();
    let mut manifest: Value =
        serde_json::from_str(flow["manifest_text"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(name);
    manifest["version"] = json!(version);
    manifest["body"]["script"] = json!(script_member);
    if !capabilities.is_empty() {
        manifest["requires"]["capabilities"] = json!(capabilities);
    }
    for file in manifest["files"].as_array_mut().unwrap() {
        let bytes: &[u8] = if file["path"] == "flow.json" {
            &flow_bytes
        } else {
            file["path"] = json!(script_member);
            script
        };
        file["sha256"] = json!(sha256_hex(bytes));
        file["bytes"] = json!(bytes.len());
    }
    if let Some(readme) = readme {
        manifest["files"].as_array_mut().unwrap().push(json!({
            "path":"README.md","sha256":sha256_hex(readme),"bytes":readme.len(),
        }));
    }
    let manifest = manifest.to_string();
    let mut members = vec![
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("flow.json", &flow_bytes),
        archive::Member::regular(script_member, script),
    ];
    if let Some(readme) = readme {
        members.push(archive::Member::regular("README.md", readme));
    }
    let bytes = archive::write(&members).unwrap();
    let key = if name.starts_with("@cortexkit/") {
        vectors("statements")["keys"]["cortexkit_publish"][0].clone()
    } else {
        records["keys"]["trusted"].clone()
    };
    serve_signed_archive(
        registry,
        name,
        version,
        manifest,
        bytes,
        flow_doc["version"].clone(),
        &key,
    )
}

fn serve_persona_with_flows(registry: &FakeRegistry, name: &str, flows: &[&str]) {
    serve_persona_with_title(registry, name, flows, None);
}

fn serve_persona_with_title(
    registry: &FakeRegistry,
    name: &str,
    flows: &[&str],
    title: Option<&str>,
) {
    serve_persona_version(registry, name, "1.0.0", flows, title);
}

fn serve_persona_version(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    flows: &[&str],
    title: Option<&str>,
) {
    let flows: Vec<_> = flows.iter().map(|name| (*name, "*")).collect();
    let row = persona_release(registry, name, version, &flows, title);
    list_section_versions(registry, name, &[row]);
}

pub(crate) fn persona_release(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    flows: &[(&str, &str)],
    title: Option<&str>,
) -> Value {
    let prompt = b"You are the CTO: keep the board tidy and remember deadlines.\n";
    let mut manifest = json!({
        "schema":"ck-package/v1","name":name,"version":version,"kind":"persona",
        "summary":"A chief technology officer","license":"MIT",
        "source":"https://example.invalid/persona",
        "requires":{"capabilities":[],"packages":flows.iter().map(|(f, range)| (f.to_string(), json!(range))).collect::<serde_json::Map<_, _>>()},
        "files":[{"path":"PROMPT.md","sha256":sha256_hex(prompt),"bytes":prompt.len()}],
        "body":{"prompt":"PROMPT.md","capabilities":[],"skills":[],
            "flows":flows.iter().map(|(f, _)| json!({"flow":f,"need":"mandatory"})).collect::<Vec<_>>()},
    });
    if let Some(title) = title {
        manifest["title"] = json!(title);
    }
    let manifest = manifest.to_string();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();
    serve_signed_archive(
        registry,
        name,
        version,
        manifest,
        bytes,
        Value::Null,
        &vectors("record")["keys"]["trusted"],
    )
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
    let row = serve_signed_archive(
        registry,
        name,
        version,
        manifest,
        bytes,
        flow_version,
        &records["keys"]["trusted"],
    );
    registry.serve(
        &format!("/v1/packages/{}", &name[1..]),
        Reply::bytes(json!({"name":name,"versions":[row]}).to_string()),
    );
}

fn serve_signed_archive(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    manifest: String,
    bytes: Vec<u8>,
    flow_version: Value,
    key: &Value,
) -> Value {
    let records = vectors("record");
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
    registry.serve(
        &format!("/v1/packages/{}/{version}/ck.json", &name[1..]),
        Reply::bytes(manifest),
    );
    registry.serve(
        &format!(
            "/v1/archives/{}",
            record["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(bytes),
    );
    json!({"version":version,"record":record,"signature":signed_record["signature"],"status":signed(status,status_key)})
}

struct V2 {
    f: Fixture,
    modules: Arc<Modules>,
    confirm: Arc<AppConfirmation>,
}

#[derive(Default)]
struct Gate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl Gate {
    async fn pause(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }

    async fn wait(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(10), self.entered.notified())
            .await
            .expect("request did not reach the gate");
    }
}

#[async_trait]
impl OperatorConfirmer for Gate {
    async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
        self.pause().await;
        Ok(())
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        key: RouteKey,
        _: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.confirm_operator(summary, key).await
    }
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

fn publish(name: &str, mut records: Vec<String>) {
    // Keep the published inventory reads from before local approval markers.
    if matches!(name, "cto-pair.json" | "phone.json") {
        for row in &mut records {
            if row.contains(r#"\"method\":\"catalog.installed\""#) {
                *row = row.replace(r#"\"approval_here\":\"needed\","#, "");
            }
        }
    }
    normalize_review_handles(&mut records);
    if matches!(
        name,
        "phone-checked.json"
            | "approve-here.json"
            | "cto-pair.json"
            | "compare.json"
            | "dependency-flow-update.json"
            | "in-use.json"
            | "incomplete.json"
            | "multi-update-direct.json"
            | "multi-update-flows.json"
            | "phone.json"
            | "plugin-picks-packages.json"
            | "plugin-update-connector-added.json"
            | "plugin-update-connector-dropped.json"
            | "plugin-update-picks-note.json"
            | "plugin-update-picks-preselected.json"
            | "plugin-update-action-rows.json"
            | "plugin-update-action-rows-keeps-access.json"
            | "plugin-update-keeps-access.json"
            | "plugin-update-sign-in-added.json"
            | "plugin-update-sign-in-changed.json"
            | "plugin-update-tools-changed.json"
            | "plugin-update-url.json"
            | "removal.json"
            | "sections.json"
            | "update-removed-and-github.json"
    ) {
        mask_review_digests(&mut records);
    }
    published_file(DIR, name, records);
}

/// Replaces random review, source and connection handles in order of first
/// appearance. Connection handles have no prefix in the reply value.
fn normalize_review_handles(records: &mut [String]) {
    for (prefix, label, keep_prefix) in [
        ("review-", "review", true),
        ("src-", "source", true),
        (r#"\"connect_ref\":\""#, "connect-ref", false),
    ] {
        let mut ids = Vec::new();
        for row in records.iter() {
            let mut rest = row.as_str();
            while let Some(at) = rest.find(prefix) {
                rest = &rest[at + prefix.len()..];
                let candidate: String = rest.chars().take(32).collect();
                if entorhinal_catalog::is_hex(&candidate, 32) && candidate != "0".repeat(32) {
                    let id = if keep_prefix {
                        format!("{prefix}{candidate}")
                    } else {
                        candidate
                    };
                    if !ids.contains(&id) {
                        ids.push(id);
                    }
                }
            }
        }
        for row in records.iter_mut() {
            for (index, id) in ids.iter().enumerate() {
                *row = row.replace(id, &format!("<{label}-{}>", index + 1));
            }
        }
    }
}

/// Reviews based on an existing install bind its randomly allocated identities.
fn mask_review_digests(records: &mut [String]) {
    let marker = "\\\"review_digest\\\":\\\"";
    let mut digests = Vec::new();
    for row in records.iter() {
        for (at, _) in row.match_indices(marker) {
            let start = at + marker.len();
            if let Some(digest) = row.get(start..start + 64) {
                if entorhinal_catalog::is_hex(digest, 64)
                    && !digests.iter().any(|seen| seen == digest)
                {
                    digests.push(digest.to_owned());
                }
            }
        }
    }
    for row in records {
        for (index, digest) in digests.iter().enumerate() {
            *row = row.replace(digest, &format!("<review-digest-{}>", index + 1));
        }
    }
}

#[tokio::test]
async fn catalog_review_v2_and_legacy_package_title_samples() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    serve_first_party_with_title(&mut f, false, Some("Alpha"));
    serve_persona_with_title(&f.registry, CTO, &[REMIND_AT], Some("Engineering lead"));
    modules.answer(
        "prefrontal",
        |_| json!({"ok":true,"card_section":"Verified package","card_facts":{"checked":true}}),
    );
    let mut legacy_samples = Vec::new();
    let mut v2_samples = Vec::new();
    for (case, name, title) in [
        ("titled", FIRST_PARTY, Some("Alpha")),
        ("untitled", NAME, None),
        ("third-party-titled", CTO, Some("Engineering lead")),
    ] {
        let legacy = local(&f, &mut legacy_samples, case, SET, target_args(name, case)).await;
        let v2 = local(&f, &mut v2_samples, case, PREPARE, add(name)).await;
        for reply in [&legacy, &v2] {
            let review = &reply["result"];
            assert_eq!(review["state"], "review", "{case}: {reply}");
            assert_eq!(review["subject"]["name"], name);
            assert_eq!(
                review["subject"].get("title").and_then(Value::as_str),
                title
            );
            assert_eq!(review["subject"].get("title").is_some(), title.is_some());
            for package in review["packages"].as_array().into_iter().flatten() {
                assert!(package.get("title").is_none());
            }
        }
        if name == CTO {
            assert_eq!(legacy["result"]["publisher"]["scope"], "@example");
            let packages = v2["result"]["packages"].as_array().unwrap();
            assert!(packages.iter().any(|row| row["name"] == REMIND_AT));
            assert!(packages
                .iter()
                .any(|row| { row["name"] == CTO && row["publisher"]["scope"] == "@example" }));
        }
        assert_eq!(
            result(app(&f, SET, target_args(name, case)).await),
            legacy["result"]
        );
        let id = legacy["result"]["review_id"].as_str().unwrap();
        let index = legacy_samples.len();
        let row = legacy_samples.last_mut().unwrap();
        *row = row.replace(id, &format!("<review-{index}>"));
    }
    published_file(
        "catalog-install-review-v1",
        "subject-titles.json",
        legacy_samples,
    );
    publish("subject-titles.json", v2_samples);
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
async fn catalog_target_swap_runtime_stop_holds_active_persona_and_flows() {
    let V2 { f, modules, .. } = v2_fixture().await;
    let review = result(app(&f, PREPARE, add(CTO)).await);
    let applied = result(app(&f, APPLY, apply(&review, "swap-cto")).await);
    assert_eq!(applied["state"], "applied");
    prepare_generation(&f, "before-swap").await;
    for (module, state) in [("basal", "ready"), ("prefrontal", "active")] {
        let acked = result(
            f.op(
                crate::tests::reserved(module),
                crate::catalog_agent::ACK_ACTIVATION,
                json!({"target":"install","generation":"before-swap"}),
            )
            .await,
        );
        assert_eq!(acked["generation"]["state"], state, "{acked}");
    }
    let changed = result(
        app(
            &f,
            SET,
            json!({"request_key":"swap-promote-board-tidy","add":[{"name":BOARD_TIDY,"version":"1.0.0"}]}),
        )
        .await,
    );
    assert_eq!(changed["noop"], false, "{changed}");

    modules
        .prefrontal_stopped
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let error = f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("during-swap".into()), clock())
        .await
        .expect_err("reconciliation built a generation without the stopped consumer");
    assert_eq!(error.code, "consumer_unavailable");
    assert_eq!(error.detail.unwrap()["module_id"], "prefrontal");
    let held = f.store().catalog_install_generations().unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].0.generation_id, "before-swap");

    modules
        .prefrontal_stopped
        .store(false, std::sync::atomic::Ordering::Relaxed);
    prepare_generation(&f, "after-swap").await;
    let generations = f.store().catalog_install_generations().unwrap();
    let (ready, facts) = generations
        .iter()
        .find(|(g, _)| g.state == "ready")
        .unwrap();
    assert_eq!(ready.generation_id, "after-swap");
    assert!(facts.skipped.is_empty());
    assert_eq!(
        ready
            .closure
            .iter()
            .map(|pin| pin.name.as_str())
            .collect::<Vec<_>>(),
        [BOARD_TIDY, REMIND_AT, CTO]
    );
}

async fn install_active_board_tidy(f: &Fixture) {
    let held = result(
        app(
            f,
            SET,
            json!({"request_key":"board-tidy","add":[{"name":BOARD_TIDY,"version":"1.0.0"}]}),
        )
        .await,
    );
    assert_eq!(held["noop"], false, "{held}");
    prepare_generation(f, "generation:install:board-tidy").await;
    let acked = result(
        f.op(
            crate::tests::reserved("basal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"generation:install:board-tidy"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active", "{acked}");
}

#[tokio::test]
async fn catalog_review_v2_cto_pair_vectors() {
    let V2 {
        f,
        modules,
        confirm,
    } = v2_fixture().await;
    install_active_board_tidy(&f).await;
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
    assert_eq!(flows["label"], "Automations");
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

const BOARD_TIDY_UPDATE_README: &[u8] = b"Board tidy archives completed cards.\n";

fn offer_board_tidy_update(f: &Fixture, modules: &Modules) -> Value {
    let path = "/v1/packages/example/flow-board-tidy";
    let version = || {
        let listing: Value =
            serde_json::from_slice(&f.registry.replies.lock().unwrap()[path].body).unwrap();
        listing["versions"][0].clone()
    };
    let old = version();
    serve_flow_with_readme(
        &f.registry,
        BOARD_TIDY,
        "2.0.0",
        &board_tidy_script(),
        Some(BOARD_TIDY_UPDATE_README),
    );
    f.registry.serve(
        path,
        Reply::bytes(json!({"name":BOARD_TIDY,"versions":[old,version()]}).to_string()),
    );
    // The archive gains a README, but the flow's behavior has not changed.
    modules.answer(
        "basal",
        edited_v2(|reply| {
            for entry in reply["flows"].as_array_mut().unwrap() {
                if entry["name"] == BOARD_TIDY && entry["version"] == "2.0.0" {
                    entry["flow"]["update"] = json!({"from_version":1,"changes":null,"rows":[]});
                }
            }
        }),
    );
    json!({"review":"v2","change":{"update":{"name":BOARD_TIDY,"version":"2.0.0"}}})
}

async fn report_board_tidy_uses(
    f: &Fixture,
    agents: std::ops::RangeInclusive<usize>,
) -> Vec<Value> {
    report_uses(f, BOARD_TIDY, "basal", agents).await
}

async fn report_uses(
    f: &Fixture,
    package: &str,
    owner: &str,
    agents: std::ops::RangeInclusive<usize>,
) -> Vec<Value> {
    let store = f.store();
    let lock = store.catalog_install_selection().unwrap();
    let incarnation = lock.incarnation(package);
    let key = format!("board-tidy-uses-{}", agents.start());
    let users: Vec<_> = agents
        .map(|n| {
            let id = format!("agent_{n:016x}");
            store
                .with_principal("reserved:prefrontal")
                .agent_mutation_with_id(
                    "agent.create",
                    json!({"role":"assistant","tag":"test","name":format!("Fixture Alfonso {n}"),
                        "request_key":format!("board-tidy-user-{n}")}),
                    clock(),
                    Some(&id),
                )
                .unwrap();
            json!({"kind":"agent","id":id})
        })
        .collect();
    let uses: Vec<_> = users
        .iter()
        .map(|user| json!({"package":package,"incarnation":incarnation,"user":user}))
        .collect();
    let reported = result(
        f.op(
            crate::tests::reserved(owner),
            crate::catalog_use::SYNC,
            json!({"request_key":key,"owner":owner,"users":users,"uses":uses,
                "seen":[{"package":package,"incarnation":incarnation}]}),
        )
        .await,
    );
    assert_eq!(reported["noop"], false, "{reported}");
    users
}

#[tokio::test]
async fn catalog_review_v2_in_use_vectors() {
    let V2 { f, modules, .. } = v2_fixture().await;
    install_active_board_tidy(&f).await;
    let update = offer_board_tidy_update(&f, &modules);
    let routes = [
        ("app", bind(&f, 73, crate::tests::app_stamp()).await),
        ("phone", bind(&f, 74, crate::tests::phone_stamp(None)).await),
    ];
    let mut records = Vec::new();
    let mut users = Vec::new();
    // Each sync can report up to 256 uses. Report disjoint sets of Alfonsos
    // so the second sync adds to the first and crosses the review's list cap.
    for (case, agents, listed, total) in [
        ("two-users", 1..=2, 2, 2),
        ("clipped-users", 3..=257, 256, 257),
    ] {
        users.extend(report_board_tidy_uses(&f, agents).await);
        let expected = json!(users[..listed]
            .iter()
            .map(|user| json!({"package":BOARD_TIDY,"user":user,"owner":"basal","detach":"auto"}))
            .collect::<Vec<_>>());
        for (prefix, route) in routes {
            let prepared = routed(
                &f,
                route,
                &mut records,
                &format!("{prefix}-prepare-{case}"),
                PREPARE,
                update.clone(),
            )
            .await;
            let review = &prepared["result"];
            assert_eq!(review["complete"], true, "{prepared}");
            let summary = &review["update"];
            assert_eq!(summary["package"], BOARD_TIDY);
            assert_eq!(summary["used_by"], expected);
            assert_eq!(summary["used_by_total"], total);
            assert_eq!(summary["truncated"], listed < total);
            if listed < total {
                let compared = routed(
                    &f,
                    route,
                    &mut records,
                    &format!("{prefix}-compare-clipped-users"),
                    COMPARE,
                    json!({"review_id":review["review_id"],"package":BOARD_TIDY}),
                )
                .await;
                assert_eq!(compared["result"]["used_by"], expected);
                assert_eq!(compared["result"]["used_by_total"], total);
                assert_eq!(compared["result"]["truncated"], true);
            }
        }
    }
    publish("in-use.json", records);
}

#[tokio::test]
async fn catalog_review_v2_phone_vectors() {
    use base64::Engine as _;

    let V2 {
        f,
        modules,
        confirm,
    } = v2_fixture().await;
    install_active_board_tidy(&f).await;
    confirm.calls.lock().unwrap().clear();
    let phone = bind(&f, 68, crate::tests::phone_stamp(None)).await;
    let mut records = Vec::new();

    let review = routed(
        &f,
        phone,
        &mut records,
        "phone-prepare-cto",
        PREPARE,
        add(CTO),
    )
    .await["result"]
        .clone();
    assert_eq!(review["complete"], true);
    assert_eq!(review["subject"]["name"], CTO);
    assert_eq!(review["sources"].as_array().unwrap().len(), 2);
    let got = routed(
        &f,
        phone,
        &mut records,
        "phone-get",
        GET,
        json!({"review_id":review["review_id"]}),
    )
    .await;
    assert_eq!(got["result"], review);

    let tidy = review["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|source| source["package"] == BOARD_TIDY)
        .unwrap();
    let script = board_tidy_script();
    for (case, offset) in [
        ("phone-source-first-chunk", 0),
        ("phone-source-last-chunk", 16_384),
    ] {
        let chunk = routed(&f, phone, &mut records, case, SOURCE,
            json!({"review_id":review["review_id"],"source_ref":tidy["source_ref"],"offset":offset,"length":16_384})).await;
        let chunk = &chunk["result"];
        assert_eq!(chunk["offset"], offset);
        assert_eq!(chunk["total"], script.len());
        assert_eq!(chunk["sha256"], sha256_hex(&script));
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(chunk["bytes"].as_str().unwrap())
            .unwrap();
        assert_eq!(bytes, script[offset..(offset + 16_384).min(script.len())]);
    }
    assert!(confirm.calls.lock().unwrap().is_empty());

    let applied = routed(
        &f,
        phone,
        &mut records,
        "phone-apply-cto",
        APPLY_CHECKED,
        apply(&review, "phone-cto-apply"),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    assert!(applied["result"]["generation"].is_i64());
    let status = routed(
        &f,
        phone,
        &mut records,
        "phone-status-by-key",
        STATUS,
        json!({"request_key":"phone-cto-apply"}),
    )
    .await;
    assert_eq!(status["result"]["state"], "applied");
    assert_eq!(
        status["result"]["generation"],
        applied["result"]["generation"]
    );

    // Phone confirmation changes the selection but does not approve the new
    // third-party packages for activation on this computer.
    let activation = f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("generation:install:cto".into()), clock())
        .await
        .unwrap_err();
    assert_eq!(activation.code, "publisher_trust_required");
    let inventory = routed(
        &f,
        phone,
        &mut records,
        "phone-installed",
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
        ]
    );

    let update = routed(
        &f,
        phone,
        &mut records,
        "phone-prepare-board-tidy-update",
        PREPARE,
        offer_board_tidy_update(&f, &modules),
    )
    .await;
    let review = &update["result"];
    assert_eq!(review["complete"], true, "{update}");
    assert_eq!(review["update"]["rows"][0]["from"]["version"], "1.0.0");
    assert_eq!(review["update"]["rows"][0]["to"]["version"], "2.0.0");
    let compared = routed(
        &f,
        phone,
        &mut records,
        "phone-compare-board-tidy-update",
        COMPARE,
        json!({"review_id":review["review_id"],"package":BOARD_TIDY}),
    )
    .await;
    let added = compared["result"]["diff"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["path"] == "README.md")
        .unwrap();
    assert_eq!(added["change"], "added");
    assert_eq!(added["new_sha256"], sha256_hex(BOARD_TIDY_UPDATE_README));
    let calls = confirm.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, None);
    assert_eq!(calls[0].2, phone);
    publish("phone.json", records);
}

#[tokio::test]
async fn catalog_review_v2_checked_install_preserves_desktop_apply() {
    for (method, paired, expected_operation) in [
        (APPLY, false, Some(SET)),
        (APPLY_CHECKED, false, None),
        (APPLY_CHECKED, true, None),
    ] {
        let V2 { mut f, confirm, .. } = v2_fixture().await;
        serve_first_party(&mut f, false);
        let review = result(app(&f, PREPARE, add(FIRST_PARTY)).await);
        assert_eq!(review["packages"][0]["publisher"]["first_party"], true);
        let args = apply(&review, "desktop-first-party");
        let desktop = if paired {
            Some(bind(&f, 63, crate::tests::app_stamp()).await)
        } else {
            None
        };
        let applied = match desktop {
            Some(route) => result(on_route(&f, route, method, &args).await),
            None => result(app(&f, method, args.clone()).await),
        };
        assert_eq!(applied["state"], "applied");
        let phone = bind(&f, 62, crate::tests::phone_stamp(None)).await;
        assert_eq!(
            result(on_route(&f, phone, APPLY_CHECKED, &args).await),
            applied
        );
        let calls = confirm.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0.as_deref(), expected_operation);
        if let Some(route) = desktop {
            assert_eq!(calls[0].2, route);
            assert!(calls[0].1.ends_with(", asked from ‹Paired device›"));
        }
    }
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
        format!("Adds {NAME} to this computer's Fonsos.")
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
        APPLY_CHECKED,
        apply(&review, "skill-apply"),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    let calls = confirm.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, None);
    assert_eq!(calls[0].2, phone);
    // The same key answers the same way, without another prompt or write.
    let again = routed(
        &f,
        phone,
        &mut records,
        "phone-apply-again",
        APPLY_CHECKED,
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

    let V2 { f, .. } = v2_fixture().await;
    let mut params = hire_request("hire-workspace-cto");
    params.as_object_mut().unwrap().remove("project_id");
    params["workspace_id"] = json!("W");
    let workspace_review = record(
        "hire-prepare-workspace",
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
    let mut params = hire_create(&workspace_review, "hire-create-workspace");
    params.as_object_mut().unwrap().remove("project_id");
    params["role"] = json!("workspace_head");
    params["workspace_id"] = json!("W");
    let workspace_head = record(
        "create-workspace-head-with-review",
        "agent.create",
        &params,
        f.op(prefrontal, "agent.create", params.clone()).await,
        &mut records,
    );
    assert_eq!(workspace_head["result"]["agent"]["workspace_id"], "W");
    assert_eq!(workspace_head["result"]["install"]["state"], "installed");
    publish("hire.json", records);
}

#[tokio::test]
async fn catalog_review_v2_hire_for_the_person_vectors() {
    use super::hire::{fixture, PERSONA};
    use crate::catalog_app_install::APPROVE_REVIEW_WITH_PICKS;
    use entorhinal_core::catalog_agent::hire_args_digest;
    use entorhinal_core::catalog_install_target::InstalledBy;

    let prefrontal = crate::tests::reserved("prefrontal");
    let method = crate::catalog_hire::METHOD;
    let mut records = Vec::new();
    for (case, with_picks, source) in [
        ("person", false, "desktop_skipped"),
        ("person-with-picks", true, "computer_prompt"),
    ] {
        let mut f = fixture().await;
        f.tools.handler.legacy_review_retired = true;
        let confirm = Arc::new(AppConfirmation::default());
        f.tools.handler.operator_confirmer = confirm.clone();
        if with_picks {
            *f.consumers.consumer.check_reply.lock().unwrap() =
                card_picks_case("check_answer_with_picks")["reply"].clone();
        }
        let mut prepare = hire_request(&format!("prepare-{case}"));
        prepare["package"] = json!(PERSONA);
        let requester = prepare
            .as_object_mut()
            .unwrap()
            .remove("requested_by")
            .unwrap();
        let review = record(
            &format!("prepare-{case}"),
            method,
            &prepare,
            f.op(prefrontal.clone(), method, prepare.clone()).await,
            &mut records,
        );
        assert_eq!(review["result"]["state"], "review", "{review}");
        let review = &review["result"];
        assert!(review.get("requested_by").is_none());
        assert_eq!(review.get("picks").is_some(), with_picks);
        assert!(confirm.calls.lock().unwrap().is_empty());

        let mut create = hire_create(review, &format!("create-{case}"));
        create["install"]
            .as_object_mut()
            .unwrap()
            .remove("requested_by");
        if with_picks {
            create["install"]["selections"] =
                card_picks_case("approve_answer")["request"]["selections"].clone();
            *confirm.refusal.lock().unwrap() = Some(OperatorConfirmError::Declined);
            let declined = record(
                "decline-person-with-picks",
                "agent.create",
                &create,
                f.op(prefrontal.clone(), "agent.create", create.clone())
                    .await,
                &mut records,
            );
            assert_eq!(declined["code"], "operator_declined");
            assert!(installed(&f).is_empty());
            assert!(f
                .store()
                .agent_row(review["agent_id"].as_str().unwrap())
                .unwrap()
                .is_none());
            *confirm.refusal.lock().unwrap() = None;
        } else {
            let mut proposed = prepare.clone();
            proposed["request_key"] = json!("prepare-proposed");
            proposed["requested_by"] = requester.clone();
            let proposed_review = record(
                "prepare-proposed",
                method,
                &proposed,
                f.op(prefrontal.clone(), method, proposed.clone()).await,
                &mut records,
            );
            assert_eq!(proposed_review["result"]["requested_by"], requester);
            let mut omit_requester = hire_create(&proposed_review["result"], "omit-requester");
            omit_requester["install"]
                .as_object_mut()
                .unwrap()
                .remove("requested_by");
            let add_requester = hire_create(review, "add-requester");
            for (name, input) in [
                ("omit-requester", omit_requester),
                ("add-requester", add_requester),
            ] {
                let refused = record(
                    name,
                    "agent.create",
                    &input,
                    f.op(prefrontal.clone(), "agent.create", input.clone())
                        .await,
                    &mut records,
                );
                assert_eq!(refused["code"], "invalid_request");
                assert_eq!(
                    refused["message"],
                    "requested_by does not match the hire review"
                );
            }
            let refused = refusal(app(&f, APPLY, apply(review, "standalone-person-hire")).await);
            assert_eq!(refused["code"], "review_bound_to_proposal");
            assert_eq!(
                error_code(app(&f, "agent.create", create.clone()).await),
                "caller_forbidden"
            );
            assert!(installed(&f).is_empty());
        }

        let created = record(
            &format!("create-{case}"),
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
        assert_eq!(created["result"]["agent"]["agent_id"], review["agent_id"]);
        let calls = confirm.calls.lock().unwrap();
        assert_eq!(calls.len(), if with_picks { 2 } else { 0 });
        for (operation, summary, _) in calls.iter() {
            assert_eq!(operation.as_deref(), Some(APPROVE_REVIEW_WITH_PICKS));
            assert!(summary.contains(PERSONA));
        }
        let store = f.store();
        let selection = store.catalog_install_selection().unwrap();
        let root = selection
            .pins
            .iter()
            .find(|pin| pin.name == PERSONA)
            .unwrap();
        assert_eq!(root.installed_by, InstalledBy::Person);
        assert_eq!(root.card_id.as_deref(), review["review_id"].as_str());
        let receipt = store
            .catalog_hire_install_request(
                create["request_key"].as_str().unwrap(),
                &hire_args_digest(&create).unwrap(),
            )
            .unwrap()
            .unwrap();
        let plan = store
            .consent_write_plan(&receipt.identity)
            .unwrap()
            .unwrap();
        assert_eq!(plan.target["approval"]["source"], source);
    }
    publish("hire-person.json", records);
}

#[tokio::test]
async fn catalog_review_v2_hire_for_the_person_workspace_vectors() {
    use super::hire::{fixture, PERSONA};
    use entorhinal_core::catalog_agent::hire_args_digest;
    use entorhinal_core::catalog_install_target::InstalledBy;

    let prefrontal = crate::tests::reserved("prefrontal");
    let method = crate::catalog_hire::METHOD;
    let mut records = Vec::new();
    let mut f = fixture().await;
    f.tools.handler.legacy_review_retired = true;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();

    // A person hire placed on a workspace: no requested_by, workspace placement.
    let mut prepare = hire_request("prepare-person-workspace");
    prepare["package"] = json!(PERSONA);
    prepare.as_object_mut().unwrap().remove("requested_by");
    prepare.as_object_mut().unwrap().remove("project_id");
    prepare["workspace_id"] = json!("W");
    let review = record(
        "prepare-person-workspace",
        method,
        &prepare,
        f.op(prefrontal.clone(), method, prepare.clone()).await,
        &mut records,
    );
    assert_eq!(review["result"]["state"], "review", "{review}");
    let review = &review["result"];
    assert!(review.get("requested_by").is_none());
    assert_eq!(review["agent_id"], "agent_5f00000000000001");

    let mut create = hire_create(review, "create-person-workspace");
    create["install"]
        .as_object_mut()
        .unwrap()
        .remove("requested_by");
    create.as_object_mut().unwrap().remove("project_id");
    create["role"] = json!("workspace_head");
    create["workspace_id"] = json!("W");
    let created = record(
        "create-person-workspace",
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
    assert_eq!(created["result"]["agent"]["workspace_id"], "W");
    assert_eq!(created["result"]["agent"]["role"], "workspace_head");
    assert_eq!(created["result"]["agent"]["agent_id"], review["agent_id"]);
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(installed(&f).iter().any(|(name, _)| name == PERSONA));
    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    let root = selection
        .pins
        .iter()
        .find(|pin| pin.name == PERSONA)
        .unwrap();
    assert_eq!(root.installed_by, InstalledBy::Person);
    assert_eq!(root.card_id.as_deref(), review["review_id"].as_str());
    let receipt = store
        .catalog_hire_install_request(
            create["request_key"].as_str().unwrap(),
            &hire_args_digest(&create).unwrap(),
        )
        .unwrap()
        .unwrap();
    let plan = store
        .consent_write_plan(&receipt.identity)
        .unwrap()
        .unwrap();
    assert_eq!(plan.target["approval"]["source"], "desktop_skipped");
    publish("hire-person-workspace.json", records);
}

#[tokio::test]
async fn catalog_review_v2_hire_with_github_skills_vectors() {
    const SOFTWARE_HEAD: &str = "@example/persona-software-head";
    const SKILLS: [(&str, &str, &str); 2] = [
        (
            "github:cortexkit/skills#board-usage",
            "0123456789abcdef0123456789abcdef01234567",
            "abcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefff",
        ),
        (
            "github:cortexkit/skills#release-notes",
            "fedcba9876543210fedcba9876543210fedcba98",
            "1234567812345678123456781234567812345678123456781234567812345678",
        ),
    ];

    let V2 { mut f, confirm, .. } = v2_fixture().await;
    f.tools.handler.legacy_review_retired = true;

    let prompt = b"You are the Software Head: lead software delivery with pinned skills.\n";
    let manifest = json!({
        "schema":"ck-package/v1","name":SOFTWARE_HEAD,"version":"1.0.0","kind":"persona",
        "summary":"Software Head with GitHub-pinned skills","license":"MIT",
        "source":"https://example.invalid/software-head",
        "requires":{"capabilities":[],"packages":{}},
        "files":[{"path":"PROMPT.md","sha256":sha256_hex(prompt),"bytes":prompt.len()}],
        "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],
            "skills":SKILLS.iter().map(|(skill, commit, hash)| json!({
                "skill":skill,"need":"mandatory","commit":commit,"content_sha256":hash,
            })).collect::<Vec<_>>()},
    })
    .to_string();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();
    let row = serve_signed_archive(
        &f.registry,
        SOFTWARE_HEAD,
        "1.0.0",
        manifest,
        bytes,
        Value::Null,
        &vectors("record")["keys"]["trusted"],
    );
    list_section_versions(&f.registry, SOFTWARE_HEAD, &[row]);

    // Prefrontal's hire reader sees `packages` rows from hire_prepare and
    // review_get, so pin their exact served fields here. A GitHub-pinned skill
    // has no catalog publisher: its commit is `version`, `source` is "github",
    // and `parents` names the persona that pulls it in.
    let check_packages = |review: &Value| {
        assert_eq!(review["state"], "review", "{review}");
        assert_eq!(review["complete"], true, "{review}");
        let packages = review["packages"].as_array().expect("packages array");
        let persona: Vec<_> = packages
            .iter()
            .filter(|row| row["name"] == SOFTWARE_HEAD)
            .collect();
        assert_eq!(persona.len(), 1, "{packages:?}");
        assert_eq!(persona[0]["kind"], "persona");
        assert!(persona[0]["publisher"].is_object(), "{packages:?}");
        assert_eq!(persona[0]["publisher"]["scope"], "@example");
        assert!(persona[0].get("source").is_none());

        let github_rows: Vec<_> = packages
            .iter()
            .filter(|row| row.get("source").is_some())
            .collect();
        assert_eq!(github_rows.len(), SKILLS.len(), "{packages:?}");
        for (name, commit, hash) in SKILLS {
            let matching: Vec<_> = github_rows
                .iter()
                .filter(|row| row["name"] == name)
                .collect();
            assert_eq!(
                matching.len(),
                1,
                "expected GitHub skill {name}: {packages:?}"
            );
            let row = matching[0];
            assert_eq!(row["kind"], "skill");
            assert_eq!(row["status"], "added");
            assert_eq!(row["source"], "github");
            assert_eq!(row["version"], commit);
            assert_eq!(row["content_sha256"], hash);
            assert_eq!(row["parents"], json!([SOFTWARE_HEAD]));
            assert!(row.get("publisher").is_none(), "{row}");
        }
    };

    let prefrontal = crate::tests::reserved("prefrontal");
    let method = crate::catalog_hire::METHOD;
    let mut proposed = hire_request("hire-github-skills-fonso");
    proposed["package"] = json!(SOFTWARE_HEAD);

    let mut person = hire_request("hire-github-skills-person");
    person["package"] = json!(SOFTWARE_HEAD);
    person.as_object_mut().unwrap().remove("requested_by");
    person.as_object_mut().unwrap().remove("project_id");
    person["workspace_id"] = json!("W");
    person["agent_id"] = json!("agent_5f00000000000002");

    let mut records = Vec::new();
    for (case, prepare, by_fonso) in [
        ("fonso-hire", proposed, true),
        ("person-hire", person, false),
    ] {
        let prepared = record(
            &format!("{case}-prepare"),
            method,
            &prepare,
            f.op(prefrontal.clone(), method, prepare.clone()).await,
            &mut records,
        );
        let review = &prepared["result"];
        check_packages(review);
        if by_fonso {
            assert_eq!(
                review["requested_by"],
                json!({"agent_id":"agent_5f00000000000009"})
            );
        } else {
            assert!(review.get("requested_by").is_none());
        }

        let got = local(
            &f,
            &mut records,
            &format!("{case}-review-get"),
            GET,
            json!({"review_id":review["review_id"]}),
        )
        .await;
        check_packages(&got["result"]);
        assert_eq!(got["result"]["packages"], review["packages"]);
        assert_eq!(got["result"]["review_digest"], review["review_digest"]);
    }
    assert!(confirm.calls.lock().unwrap().is_empty());
    publish("hire-github-skills.json", records);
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

#[tokio::test]
async fn catalog_review_v2_rejects_signed_non_executable_source() {
    let V2 { f, modules, .. } = v2_fixture().await;
    let readme = b"This document describes the flow.";
    serve_flow_with_readme(
        &f.registry,
        BOARD_TIDY,
        "1.0.0",
        &board_tidy_script(),
        Some(readme),
    );
    modules.answer("basal", edited_v2(move |reply| {
        reply["flows"][0]["flow"]["source"] = json!({
            "member":"README.md","language":"javascript","sha256":sha256_hex(readme),"bytes":readme.len(),
        });
    }));
    let reply = app(&f, PREPARE, add(BOARD_TIDY)).await;
    assert_eq!(
        crate::tool_provider::tests::error_code(reply),
        "consumer_contract_violation"
    );
    assert!(installed(&f).is_empty());
}

#[tokio::test]
async fn catalog_consumer_card_words_are_not_requested_by_app_reviews() {
    let V2 { f, modules, .. } = v2_fixture().await;
    modules.listed.lock().unwrap().push(json!({
        "module_id":"cingulate", "ready":true, "roles":[], "control_ops":[],
        "capabilities":{"provides":[crate::consent_words::CAPABILITY],"requires":[]}
    }));
    let first = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    modules.answer(
        "basal",
        edited_v2(|reply| {
            reply["card_section_words"] =
                json!({"join":"lines","of":[{"code":"not_for_app_reviews"}]});
        }),
    );
    let second = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    assert_eq!(first["review_digest"], second["review_digest"]);
    let checks = modules.checks("basal");
    assert_eq!(checks.len(), 2);
    for check in checks {
        assert!(!check["accepts"]
            .as_array()
            .unwrap()
            .contains(&json!(crate::consent_words::ACCEPTS)));
    }
}

#[tokio::test]
async fn catalog_review_v2_source_references_are_review_local() {
    let V2 { f, .. } = v2_fixture().await;
    let first = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    let second = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    assert_ne!(
        first["sources"][0]["source_ref"],
        second["sources"][0]["source_ref"]
    );
    let wrong = app(
        &f,
        SOURCE,
        json!({"review_id":second["review_id"],"source_ref":first["sources"][0]["source_ref"]}),
    )
    .await;
    assert_eq!(
        crate::tool_provider::tests::error_code(wrong),
        "source_unknown"
    );
}

#[tokio::test]
async fn catalog_review_v2_source_refuses_replaced_review() {
    let V2 { f, .. } = v2_fixture().await;
    let first = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    let mut replacement = add(BOARD_TIDY);
    replacement["replaces"] = first["review_id"].clone();
    let second = result(app(&f, PREPARE, replacement).await);
    let refused = refusal(
        app(
            &f,
            SOURCE,
            json!({"review_id":first["review_id"],"source_ref":first["sources"][0]["source_ref"]}),
        )
        .await,
    );
    assert_eq!(refused["code"], "review_replaced");
    assert_eq!(refused["detail"]["review_id"], second["review_id"]);
}

async fn prepare_skill_update(f: &Fixture) -> Value {
    let before = script_free_version(&f.registry, "1.0.0");
    assert_eq!(
        result(app(f, SET, target_args(NAME, "seed")).await)["noop"],
        false
    );
    let next = script_free_version(&f.registry, "2.0.0");
    f.registry.serve(
        "/v1/packages/example/hello-skill",
        Reply::bytes(json!({"name":NAME,"versions":[before,next]}).to_string()),
    );
    json!({"change":{"update":{"name":NAME,"version":"2.0.0"}},"review":"v2"})
}

#[tokio::test]
async fn catalog_review_v2_compare_refuses_replaced_or_expired_review() {
    let V2 { mut f, .. } = v2_fixture().await;
    let mut update = prepare_skill_update(&f).await;
    let first = result(app(&f, PREPARE, update.clone()).await);
    update["replaces"] = first["review_id"].clone();
    let second = result(app(&f, PREPARE, update).await);
    let compare = |review: &Value| json!({"review_id":review["review_id"],"package":NAME});
    let replaced = refusal(app(&f, COMPARE, compare(&first)).await);
    assert_eq!(replaced["code"], "review_replaced");
    assert_eq!(replaced["detail"]["review_id"], second["review_id"]);
    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    let expired = refusal(app(&f, COMPARE, compare(&second)).await);
    assert_eq!(expired["code"], "review_expired");
}

#[tokio::test]
async fn catalog_review_v2_bounds_consumer_refusal() {
    let V2 { f, modules, .. } = v2_fixture().await;
    let answer = automations(scripts());
    modules.answer("basal", move |params| {
        if params["review"] == "compact/v2" {
            json!({"ok":false,"refusals":[{"message":"a".repeat(1_048_577)}]})
        } else {
            answer(params)
        }
    });
    let refused = refusal(app(&f, PREPARE, add(BOARD_TIDY)).await);
    assert_eq!(refused["code"], "review_too_large");
    assert_eq!(
        refused["detail"]["packages"],
        json!([{"package":BOARD_TIDY,"version":"1.0.0"}])
    );
}

#[tokio::test]
async fn catalog_review_v2_bounds_flow_script() {
    let V2 { f, modules, .. } = v2_fixture().await;
    let script = vec![b'x'; 1_048_577];
    serve_flow(&f.registry, BOARD_TIDY, "1.0.0", &script);
    modules.answer(
        "basal",
        automations(BTreeMap::from([(BOARD_TIDY.to_owned(), script)])),
    );
    assert_eq!(
        crate::tool_provider::tests::error_code(app(&f, PREPARE, add(BOARD_TIDY)).await),
        "review_too_large"
    );
}

#[tokio::test]
async fn catalog_review_v2_status_and_retry_age_out() {
    let V2 { mut f, confirm, .. } = v2_fixture().await;
    let review = result(app(&f, PREPARE, add(NAME)).await);
    let args = apply(&review, "aged-out");
    assert_eq!(
        result(app(&f, APPLY, args.clone()).await)["state"],
        "applied"
    );
    f.tools.handler.clock = || clock() + 31 * 24 * 60 * 60 * 1000;
    for bound in [
        json!({"request_key":"aged-out"}),
        json!({"review_id":review["review_id"]}),
    ] {
        assert_eq!(result(app(&f, STATUS, bound).await)["state"], "unknown");
    }
    let retry = refusal(app(&f, APPLY, args).await);
    assert_eq!(retry["code"], "review_expired");
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_review_v2_fleet_key_cannot_replay_legacy_receipt() {
    let V2 { f, .. } = v2_fixture().await;
    let key = "v2-remove";
    let old_fleet_key = format!("review-apply:{}", sha256_hex(key));
    assert_eq!(
        result(app(&f, SET, target_args(NAME, "install-first")).await)["noop"],
        false
    );
    let removed = result(
        app(
            &f,
            SET,
            json!({"request_key":old_fleet_key,"remove":[NAME]}),
        )
        .await,
    );
    assert_eq!(removed["noop"], false);
    assert_eq!(
        result(app(&f, SET, target_args(NAME, "install-again")).await)["noop"],
        false
    );
    let review = result(
        app(
            &f,
            PREPARE,
            json!({"review":"v2","change":{"remove":{"name":NAME}}}),
        )
        .await,
    );
    let applied = result(app(&f, APPLY, apply(&review, key)).await);
    assert_ne!(applied["generation"], removed["generation"]);
    assert!(installed(&f).is_empty());
}

#[tokio::test]
async fn catalog_review_v2_states_vectors() {
    let mut records = Vec::new();
    record_pending_apply_replacement(&mut records).await;
    record_incomplete_review(&mut records).await;
    let first_update = records.len();
    record_stale_review_reads(&mut records).await;
    mask_review_digests(&mut records[first_update..]);
    record_lost_apply_reply(&mut records).await;
    publish("states.json", records);
}

async fn record_pending_apply_replacement(records: &mut Vec<String>) {
    let V2 { mut f, .. } = v2_fixture().await;
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 64, crate::tests::phone_stamp(None)).await;
    let review =
        routed(&f, route, records, "phone-prepare", PREPARE, add(NAME)).await["result"].clone();
    let args = apply(&review, "pending-replacement");
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        let mut replacement = add(NAME);
        replacement["replaces"] = review["review_id"].clone();
        let replaced = local(&f, records, "replace-while-applying", PREPARE, replacement).await;
        gate.release.notify_one();
        assert_eq!(replaced["code"], "review_applying");
    });
    let applied = record(
        "pending-apply-commits",
        APPLY_CHECKED,
        &args,
        applied,
        records,
    );
    assert_eq!(applied["result"]["state"], "applied");
}

async fn record_stale_review_reads(records: &mut Vec<String>) {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    assert_eq!(
        result(app(&f, SET, target_args(BOARD_TIDY, "flow-v1")).await)["noop"],
        false
    );
    let mut update = offer_board_tidy_update(&f, &modules);
    let first =
        local(&f, records, "prepare-update", PREPARE, update.clone()).await["result"].clone();
    update["replaces"] = first["review_id"].clone();
    let second = local(&f, records, "replace-update", PREPARE, update).await["result"].clone();

    let source = |review: &Value| {
        let handle = review["sources"][0]["source_ref"].as_str().unwrap();
        json!({"review_id":review["review_id"],"source_ref":handle})
    };
    let compare = |review: &Value| json!({"review_id":review["review_id"],"package":BOARD_TIDY});

    // Both reads would fail on the missing archives if they reached the blob
    // store. A stale review must refuse on its review state first.
    let store = f.store();
    let root = entorhinal_core::catalog_blob::blob_root(store.store_folder());
    let row = &second["update"]["rows"][0];
    for side in ["from", "to"] {
        let digest = row[side]["archive_sha256"].as_str().unwrap();
        std::fs::remove_file(root.join(digest)).unwrap();
    }
    assert_eq!(
        refusal(app(&f, SOURCE, source(&second)).await)["code"],
        "source_mismatch"
    );
    assert_eq!(
        refusal(app(&f, COMPARE, compare(&second)).await)["code"],
        "blob_unknown"
    );
    for (case, method, params) in [
        ("source-replaced", SOURCE, source(&first)),
        ("compare-replaced", COMPARE, compare(&first)),
    ] {
        let replaced = local(&f, records, case, method, params).await;
        assert_eq!(replaced["code"], "review_replaced");
        assert_eq!(replaced["detail"]["review_id"], second["review_id"]);
    }
    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    for (case, method, params) in [
        ("source-expired", SOURCE, source(&second)),
        ("compare-expired", COMPARE, compare(&second)),
    ] {
        let expired = local(&f, records, case, method, params).await;
        assert_eq!(expired["code"], "review_expired");
    }
}

#[tokio::test]
async fn catalog_review_v2_expiry_during_confirmation_prevents_write() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static EXPIRED: AtomicBool = AtomicBool::new(false);
    let V2 { mut f, .. } = v2_fixture().await;
    f.tools.handler.clock = || {
        clock()
            + if EXPIRED.load(Ordering::Relaxed) {
                crate::consent::CARD_LIFETIME_MS
            } else {
                0
            }
    };
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 65, crate::tests::phone_stamp(None)).await;
    let review = result(on_route(&f, route, PREPARE, &add(NAME)).await);
    let args = apply(&review, "expires-during-prompt");
    let before = f.store().generation().unwrap();
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        EXPIRED.store(true, Ordering::Relaxed);
        gate.release.notify_one();
    });
    assert_eq!(
        crate::tool_provider::tests::error_code(applied),
        "review_expired"
    );
    assert_eq!(f.store().generation().unwrap(), before);
    assert!(installed(&f).is_empty());
}

#[tokio::test]
async fn catalog_review_v2_conflicting_key_precedes_lease_and_review_lookup() {
    let V2 { mut f, .. } = v2_fixture().await;
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 66, crate::tests::phone_stamp(None)).await;
    let review = result(on_route(&f, route, PREPARE, &add(NAME)).await);
    let args = apply(&review, "conflicting-key");
    let (applied, conflict) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        let mut other = args.clone();
        other["review_id"] = json!("never-prepared");
        let conflict = app(&f, APPLY, other).await;
        gate.release.notify_one();
        conflict
    });
    assert_eq!(
        crate::tool_provider::tests::error_code(conflict),
        "request_key_conflict"
    );
    assert_eq!(result(applied)["state"], "applied");
}

#[tokio::test]
async fn catalog_review_v2_route_closed_after_confirmation_cancels_apply() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    let confirm = Arc::new(Gate::default());
    let recheck = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let route = bind(&f, 67, crate::tests::phone_stamp(None)).await;
    let review = result(on_route(&f, route, PREPARE, &add(NAME)).await);
    let args = apply(&review, "gone-after-confirmation");
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        confirm.wait().await;
        *modules.next_v2_check.lock().unwrap() = Some(recheck.clone());
        confirm.release.notify_one();
        recheck.wait().await;
        f.tools
            .handler
            .on_route_gone(&RouteHandle::detached(67, 1))
            .await;
        recheck.release.notify_one();
    });
    assert_eq!(
        crate::tool_provider::tests::error_code(applied),
        "operator_declined"
    );
    assert!(installed(&f).is_empty());
}

async fn record_lost_apply_reply(records: &mut Vec<String>) {
    let V2 { mut f, confirm, .. } = v2_fixture().await;
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    let review =
        local(&f, records, "prepare-lost-reply", PREPARE, add(NAME)).await["result"].clone();
    let args = apply(&review, "lost-reply");
    let applied = local(&f, records, "apply-reply-lost", APPLY, args.clone()).await;
    assert_eq!(applied["result"]["state"], "applied");
    assert!(applied["result"]["generation"].is_i64());
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
    let original = result(app(&f, STATUS, json!({"request_key":"lost-reply"})).await);
    // Reproduce an install that committed before the attempt's result was recorded.
    db.execute("UPDATE catalog_review_v2_attempt SET state='pending', reply_json=NULL WHERE request_key='lost-reply'", []).unwrap();
    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    let status = local(
        &f,
        records,
        "status-after-lost-reply",
        STATUS,
        json!({"request_key":"lost-reply"}),
    )
    .await;
    assert_eq!(status["result"], original);
    assert_eq!(status["result"]["state"], "applied");
    assert_eq!(
        status["result"]["generation"],
        applied["result"]["generation"]
    );
    let replay = local(&f, records, "retry-after-lost-reply", APPLY, args).await;
    assert_eq!(replay["result"]["state"], "applied");
    assert_eq!(replay["result"]["generation"], original["generation"]);
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_review_v2_binds_exact_archive_across_registries() {
    let V2 { mut f, .. } = v2_fixture().await;
    let other = FakeRegistry::start().await;
    other.serve_vectors();
    let upstream = vectors("record");
    let mut manifest: Value = serde_json::from_str(
        upstream["packages"]["skill"]["manifest_text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let skill = b"# Hello\n\nGreet the caller with a different example.\n";
    manifest["body"]["scripts"] = json!([]);
    manifest["files"] = json!([{"path":"SKILL.md","sha256":sha256_hex(skill),"bytes":skill.len()}]);
    let manifest = manifest.to_string();
    let archive = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("SKILL.md", skill),
    ])
    .unwrap();
    // The second registry has a different archive but shows the same summary and publisher.
    serve_signed(&other, NAME, "1.0.0", manifest, archive, Value::Null);
    let store = f.store();
    let status_key = vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
        .as_str()
        .unwrap()
        .to_owned();
    store.catalog_registry_remove(URL).unwrap();
    store
        .catalog_registry_add_test(URL, &[], true, "test-registry-1", &status_key, clock())
        .unwrap();
    const OTHER: &str = "https://second-registry.example.invalid";
    other.serve(
        "/v1/registry/keys",
        Reply::bytes(crate::fake_registry::key_list(OTHER, &[]).to_string()),
    );
    let listing: Value = serde_json::from_slice(
        &other.replies.lock().unwrap()["/v1/packages/example/hello-skill"].body,
    )
    .unwrap();
    let mut entry = listing["versions"][0]["status"].clone();
    entry["feed_seq"] = json!(1);
    other.serve(
        "/v1/scopes/example/status",
        Reply::bytes(
            json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[entry]})
                .to_string(),
        ),
    );
    let urls = (f.registry.url.clone(), other.url.clone());
    f.tools.handler.catalog_agent.sources = Arc::new(move |store, scope| {
        let url = if store.catalog_registry_for_scope(scope).unwrap().as_deref() == Some(OTHER) {
            &urls.1
        } else {
            &urls.0
        };
        let mut trust = CatalogTrust::with_client(
            store,
            scope,
            RegistryClient::loopback(url, std::slice::from_ref(url), Limits::MODULE),
        )?;
        trust.clock = clock;
        Ok(trust)
    });
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 68, crate::tests::phone_stamp(None)).await;
    let review = result(on_route(&f, route, PREPARE, &add(NAME)).await);
    let args = apply(&review, "archive-changed");
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        store
            .catalog_registry_add_test(
                OTHER,
                &["@example".into()],
                false,
                "test-registry-1",
                &status_key,
                clock(),
            )
            .unwrap();
        gate.release.notify_one();
    });
    let changed = refusal(applied);
    assert_eq!(changed["code"], "review_changed");
    assert_eq!(changed["detail"]["subject"], review["subject"]);
    assert!(installed(&f).is_empty());
}

#[tokio::test]
async fn catalog_review_v2_tool_card_installs_the_reviewed_version() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    let path = "/v1/packages/example/hello-skill";
    let before = script_free_version(&f.registry, "1.0.0");
    let old = f.registry.replies.lock().unwrap()[path].clone();
    let next = script_free_version(&f.registry, "2.0.0");
    let both = Reply::bytes(json!({"name":NAME,"versions":[before,next]}).to_string());
    f.registry.serve(path, old);
    let replies = f.registry.replies.clone();
    modules.answer("prefrontal", move |params| {
        if params["review"] != "compact/v2" {
            replies.lock().unwrap().insert(path.into(), both.clone());
        }
        coordination(params)
    });
    f.tools.handler.legacy_review_retired = true;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let applied = tool_result(f.install_package(NAME).await);
    assert_eq!(applied["state"], "installed");
    let card = f
        .cingulate
        .calls()
        .into_iter()
        .find(|call| call.method == "consent.request")
        .unwrap()
        .params;
    let text = card.to_string();
    let at = text.find("\"review_id\":\"").unwrap() + 13;
    let review = result(app(&f, GET, json!({"review_id":&text[at..at + 39]})).await);
    assert_eq!(applied["version"], review["subject"]["version"]);
    assert_eq!(installed(&f)[0].1, review["subject"]["version"]);
}

#[tokio::test]
async fn catalog_review_v2_prepare_does_not_persist_revocation() {
    let V2 { f, .. } = v2_fixture().await;
    let listing: Value = serde_json::from_slice(
        &f.registry.replies.lock().unwrap()["/v1/packages/example/flow-board-tidy"].body,
    )
    .unwrap();
    let status = listing["versions"][0]["status"]["record"].clone();
    let saved = result(app(&f, SET, target_args(BOARD_TIDY, "before-revocation")).await);
    assert_eq!(saved["noop"], false);
    prepare_generation(&f, "generation:install:revocation").await;
    let _ = f
        .op(
            crate::tests::reserved("basal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"generation:install:revocation"}),
        )
        .await;
    let before = f.store().catalog_install_generations().unwrap();
    assert_eq!(before[0].0.state, "active");
    let mut revoked = status;
    revoked["state"] = json!("revoked");
    revoked["sequence"] = json!(2);
    revoked["reason"] = json!("test publisher compromise");
    revoked["compromise_from"] = json!("2026-01-02T00:00:00Z");
    revoked["changed_at"] = json!("2026-11-15T00:00:00Z");
    let mut entry = signed(
        revoked,
        &vectors("statements")["keys"]["registry_status"][0],
    );
    entry["feed_seq"] = json!(2);
    f.registry.serve(
        "/v1/scopes/example/status?after=1",
        Reply::bytes(
            json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":2,"records":[entry]})
                .to_string(),
        ),
    );
    let statuses = || {
        f.store()
            .catalog_statuses(URL)
            .unwrap()
            .into_iter()
            .map(|status| status.canonical)
            .collect::<Vec<_>>()
    };
    let status_before = statuses();
    let _ = app(&f, PREPARE, add(REMIND_AT)).await;
    assert_eq!(
        serde_json::to_value(f.store().catalog_install_generations().unwrap()).unwrap(),
        serde_json::to_value(before).unwrap()
    );
    assert_eq!(statuses(), status_before);
}

async fn record_incomplete_review(records: &mut Vec<String>) {
    let V2 {
        f,
        modules,
        confirm,
    } = v2_fixture().await;
    modules
        .no_automations
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let review = local(
        &f,
        records,
        "prepare-without-flow-consumer",
        PREPARE,
        add(BOARD_TIDY),
    )
    .await["result"]
        .clone();
    assert_eq!(review["complete"], false);
    let refused = local(
        &f,
        records,
        "apply-incomplete",
        APPLY,
        apply(&review, "incomplete"),
    )
    .await;
    assert_eq!(refused["code"], "review_incomplete");
    assert!(confirm.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_review_v2_held_manifest_is_required_for_removal() {
    let V2 { f, .. } = v2_fixture().await;
    assert_eq!(
        result(app(&f, SET, target_args(NAME, "before-missing")).await)["noop"],
        false
    );
    let store = f.store();
    let pin = store.catalog_install_selection().unwrap().closure.remove(0);
    let digest = &pin.source.catalog().unwrap().manifest_sha256;
    let path = entorhinal_core::catalog_blob::blob_root(store.store_folder()).join(digest);
    std::fs::remove_file(path).unwrap();
    let remove = json!({"review":"v2","change":{"remove":{"name":NAME}}});
    assert_eq!(
        crate::tool_provider::tests::error_code(app(&f, PREPARE, remove).await),
        "review_incomplete"
    );
}

#[tokio::test]
async fn catalog_review_v2_removed_first_party_package_keeps_its_provenance() {
    let V2 { mut f, .. } = v2_fixture().await;
    serve_first_party_with_title(&mut f, true, Some("Alpha"));
    let proposed = result(app(&f, PREPARE, add(FIRST_PARTY)).await);
    assert_eq!(
        result(app(&f, SET, target_args(FIRST_PARTY, "pin-first-party")).await)["noop"],
        false
    );
    let removed = result(
        app(
            &f,
            PREPARE,
            json!({
                "review":"v2", "change":{"remove":{"name":FIRST_PARTY}},
            }),
        )
        .await,
    );
    let root = removed["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == FIRST_PARTY)
        .unwrap();
    assert_eq!(root["status"], "removed");
    assert_eq!(root["publisher"]["first_party"], true);
    assert_eq!(root["summary"], proposed["subject"]["summary"]);
    assert!(root.get("title").is_none());
    assert_eq!(removed["subject"]["title"], "Alpha");
}

#[tokio::test]
async fn catalog_review_v2_removal_vectors() {
    let V2 { mut f, .. } = v2_fixture().await;
    serve_first_party(&mut f, true);
    assert_eq!(
        result(app(&f, SET, target_args(NAME, "base-root")).await)["noop"],
        false
    );
    assert_eq!(
        result(app(&f, SET, target_args(FIRST_PARTY, "dependent-root")).await)["noop"],
        false
    );
    let remove = |name| json!({"review":"v2","change":{"remove":{"name":name}}});
    let mut records = Vec::new();
    let review = local(
        &f,
        &mut records,
        "prepare-remove-retained-root",
        PREPARE,
        remove(NAME),
    )
    .await["result"]
        .clone();
    assert_eq!(review["complete"], true);
    assert_eq!(review["subject"]["name"], NAME);
    assert_eq!(review["packages"][0]["status"], "present");
    assert_eq!(review["packages"][0]["parents"], json!([FIRST_PARTY]));
    let args = apply(&review, "remove-root");
    let refused = refusal(app(&f, APPLY_CHECKED, args.clone()).await);
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert_eq!(refused["detail"]["field"], "review_id");
    let applied = local(
        &f,
        &mut records,
        "apply-remove-retained-root",
        APPLY,
        args.clone(),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied");
    assert_eq!(refusal(app(&f, APPLY_CHECKED, args).await), refused);
    let selection = f.store().catalog_install_selection().unwrap();
    assert!(!selection.pins.iter().any(|pin| pin.name == NAME));
    assert!(selection.closure.iter().any(|pin| pin.name == NAME));

    let review = local(
        &f,
        &mut records,
        "prepare-remove-last-root",
        PREPARE,
        remove(FIRST_PARTY),
    )
    .await["result"]
        .clone();
    assert_eq!(review["complete"], true);
    assert_eq!(review["subject"]["name"], FIRST_PARTY);
    let packages: Vec<_> = review["packages"]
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
    assert_eq!(packages, [(FIRST_PARTY, "removed"), (NAME, "removed")]);
    let applied = local(
        &f,
        &mut records,
        "apply-remove-last-root",
        APPLY,
        apply(&review, "remove-last-root"),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied");
    assert!(installed(&f).is_empty());
    publish("removal.json", records);
}

#[tokio::test]
async fn catalog_review_v2_flow_update_requires_consumer_before_after() {
    let V2 { f, .. } = v2_fixture().await;
    let path = "/v1/packages/example/flow-board-tidy";
    let old =
        serde_json::from_slice::<Value>(&f.registry.replies.lock().unwrap()[path].body).unwrap();
    assert_eq!(
        result(app(&f, SET, target_args(BOARD_TIDY, "flow-v1")).await)["noop"],
        false
    );
    serve_flow(&f.registry, BOARD_TIDY, "2.0.0", &board_tidy_script());
    let new =
        serde_json::from_slice::<Value>(&f.registry.replies.lock().unwrap()[path].body).unwrap();
    f.registry.serve(
        path,
        Reply::bytes(
            json!({"name":BOARD_TIDY,"versions":[old["versions"][0],new["versions"][0]]})
                .to_string(),
        ),
    );
    let update = json!({"review":"v2","change":{"update":{"name":BOARD_TIDY,"version":"2.0.0"}}});
    let refusal = refusal(app(&f, PREPARE, update).await);
    assert_eq!(refusal["code"], "consumer_contract_violation");
}

#[tokio::test]
async fn catalog_review_v2_cutover_retires_legacy_target_offer_and_approval() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    modules.answer("prefrontal", |_| {
        card_picks_case("check_answer_with_picks")["reply"].clone()
    });
    let args = target_args(NAME, "old-target");
    let old = result(app(&f, SET, args.clone()).await);
    assert_eq!(old["state"], "review");
    let mut approve = args.clone();
    approve["approve"] = json!({"review_digest":old["review_digest"]});
    assert_ne!(
        crate::tool_provider::tests::error_code(app(&f, SET, approve.clone()).await),
        "review_required"
    );
    f.tools.handler.legacy_review_retired = true;
    for params in [args, approve, target_args(NAME, "new-legacy-target")] {
        assert_eq!(
            crate::tool_provider::tests::error_code(app(&f, SET, params).await),
            "review_required"
        );
    }
    assert!(installed(&f).is_empty());
}

#[tokio::test]
async fn catalog_review_v2_binds_the_base_selection() {
    use entorhinal_core::catalog_install_target::{InstallPinRequest, InstallSelection};
    let V2 { mut f, .. } = v2_fixture().await;
    assert_eq!(
        result(app(&f, SET, target_args(NAME, "unrelated-root")).await)["noop"],
        false
    );
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 69, crate::tests::phone_stamp(None)).await;
    let review = result(on_route(&f, route, PREPARE, &add(BOARD_TIDY)).await);
    let args = apply(&review, "peer-edited");
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        let store = f.store();
        let held = store.catalog_install_selection().unwrap();
        store
            .with_principal("peer")
            .catalog_set_install_pins(
                InstallPinRequest {
                    request_key: "peer-edit".into(),
                    request_digest: "peer-edit".into(),
                    base_pin_digest: held.digest().unwrap(),
                    base_incarnation_digest: held.incarnation_digest(),
                    confirmation_stamp: store.catalog_install_confirmation_stamp(&[]).unwrap(),
                    selection: InstallSelection::default(),
                },
                clock(),
            )
            .unwrap();
        gate.release.notify_one();
    });
    assert_eq!(
        crate::tool_provider::tests::error_code(applied),
        "review_changed"
    );
    assert!(installed(&f).is_empty());
}

fn seed_many_skill_uses(f: &Fixture) -> rusqlite::Connection {
    let db = rusqlite::Connection::open(f.tools.root.join("store.db")).unwrap();
    let held = f.store().catalog_install_selection().unwrap();
    db.execute("WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<256) INSERT INTO catalog_use SELECT ?1,'project',printf('project_%04d',i),'plexus','auto',?2 FROM n", (NAME, held.incarnation(NAME))).unwrap();
    db
}

#[tokio::test]
async fn catalog_review_v2_binds_uses_outside_the_visible_prefix() {
    let V2 { mut f, .. } = v2_fixture().await;
    let update = prepare_skill_update(&f).await;
    let db = seed_many_skill_uses(&f);
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 70, crate::tests::phone_stamp(None)).await;
    let review = result(on_route(&f, route, PREPARE, &update).await);
    assert_eq!(review["update"]["used_by_total"], 257);
    let args = apply(&review, "hidden-use-change");
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        assert_eq!(
            db.execute(
                "UPDATE catalog_use SET user_id='project_0257' WHERE user_id='project_0256'",
                []
            )
            .unwrap(),
            1
        );
        gate.release.notify_one();
    });
    let changed = refusal(applied);
    assert_eq!(changed["code"], "review_changed");
    assert_eq!(
        changed["detail"]["update"]["used_by"],
        review["update"]["used_by"]
    );
    assert_eq!(installed(&f)[0].1, "1.0.0");
}

#[tokio::test]
async fn catalog_review_v2_compare_keeps_the_review_use_total() {
    let V2 { f, .. } = v2_fixture().await;
    let update = prepare_skill_update(&f).await;
    let _db = seed_many_skill_uses(&f);
    let review = result(app(&f, PREPARE, update).await);
    assert_eq!(review["update"]["used_by_total"], 257);
    let compared = result(
        app(
            &f,
            COMPARE,
            json!({"review_id":review["review_id"],"package":NAME}),
        )
        .await,
    );
    assert_eq!(compared["used_by_total"], 257);
    assert_eq!(compared["used_by"].as_array().unwrap().len(), 256);
    assert_eq!(compared["truncated"], true);
}

#[tokio::test]
async fn catalog_review_v2_applies_picks_offered_only_by_v2() {
    let V2 { f, modules, .. } = v2_fixture().await;
    modules.answer("prefrontal", |params| {
        if params["review"] == "compact/v2" {
            card_picks_case("check_answer_with_picks")["reply"].clone()
        } else {
            coordination(params)
        }
    });
    let review = result(app(&f, PREPARE, add(NAME)).await);
    assert!(review["picks"].is_object());
    let mut args = apply(&review, "v2-picks-only");
    args["selections"] = json!({"calendar":["cal-personal"],"digest":["room-updates"]});
    let applied = result(app(&f, APPLY, args).await);
    assert_eq!(applied["state"], "applied");
}

#[tokio::test]
async fn catalog_review_v2_new_provider_need_changes_review() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 71, crate::tests::phone_stamp(None)).await;
    modules.answer("prefrontal", |params| {
        let mut answer = coordination(params);
        if params["review"] == "compact/v2" {
            answer["needs"] =
                json!([{"provider":"existing","resource":"https://resource.example/"}]);
        }
        answer
    });
    let review = result(on_route(&f, route, PREPARE, &add(NAME)).await);
    let args = apply(&review, "provider-added");
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        modules.answer("prefrontal", |params| {
            let mut answer = coordination(params);
            if params["review"] == "compact/v2" {
                answer["needs"] = json!([{"provider":"existing","resource":"https://resource.example/"},{"provider":"example"}]);
            }
            answer
        });
        gate.release.notify_one();
    });
    assert_eq!(
        crate::tool_provider::tests::error_code(applied),
        "review_changed"
    );
    assert!(installed(&f).is_empty());
}

#[tokio::test]
async fn catalog_review_v2_proof_uses_v2_facts_and_pick_labels() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    let gate = Arc::new(Gate::default());
    f.tools.handler.operator_confirmer = gate.clone();
    let route = bind(&f, 72, crate::tests::phone_stamp(None)).await;
    let legacy_changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let changed = legacy_changed.clone();
    modules.answer("prefrontal", move |params| {
        let v2 = params["review"] == "compact/v2";
        let mut answer = card_picks_case("check_answer_with_picks")["reply"].clone();
        let text = if v2 {
            "Approved v2 facts"
        } else if changed.load(std::sync::atomic::Ordering::Relaxed) {
            "Unreviewed legacy facts"
        } else {
            "Earlier legacy facts"
        };
        answer["card_facts"] = json!({"proof":text});
        if !v2 {
            answer["card_picks"]["sections"][0]["options"][1]["label"] =
                json!("Different meaning, same id");
        }
        answer
    });
    let review = result(on_route(&f, route, PREPARE, &add(NAME)).await);
    let mut args = apply(&review, "v2-approved-facts");
    args["selections"] = json!({"calendar":["cal-personal"],"digest":["room-updates"]});
    let (applied, ()) = tokio::join!(on_route(&f, route, APPLY_CHECKED, &args), async {
        gate.wait().await;
        legacy_changed.store(true, std::sync::atomic::Ordering::Relaxed);
        gate.release.notify_one();
    });
    assert_eq!(result(applied)["state"], "applied");
    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    let proof = review_status(&f, "prefrontal", &json!(card)).await;
    assert_eq!(proof["facts"]["prefrontal"]["proof"], "Approved v2 facts");
    let mut picks = review["picks"].clone();
    for section in picks["sections"].as_array_mut().unwrap() {
        let section = section.as_object_mut().unwrap();
        section.remove("package");
        section.remove("version");
    }
    let picks = entorhinal_core::catalog_agent::CardPicks::from_check(&picks).unwrap();
    assert_eq!(proof["picks_digest"], picks.picks_digest);
    assert_eq!(proof["selections"]["prefrontal"], args["selections"]);
}

#[tokio::test]
async fn catalog_review_v2_cutover_refuses_an_existing_legacy_tool_card() {
    let V2 { mut f, .. } = v2_fixture().await;
    let awaiting = Arc::new(tokio::sync::Notify::new());
    f.cingulate
        .script("consent.await", Effect::SignalAndHang(awaiting.clone()));
    let input = json!({"package":NAME});
    let mut call = Box::pin(f.tools.call("catalog_install", input.clone()));
    tokio::select! {
        _ = awaiting.notified() => {},
        reply = &mut call => panic!("card was not offered: {reply:?}"),
    }
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(111)).await;
    assert_eq!(tool_result(call.await)["state"], "waiting_for_approval");
    tokio::time::resume();
    f.tools.handler.legacy_review_retired = true;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    let refused = f.tools.call("catalog_install", input).await;
    assert_eq!(
        crate::tool_provider::tests::error_code(refused),
        "review_required"
    );
    assert!(installed(&f).is_empty());
}

#[tokio::test]
async fn catalog_review_v2_hire_cap_includes_the_agent_id() {
    let V2 { f, modules, .. } = v2_fixture().await;
    let prepare = |key| {
        f.op(
            crate::tests::reserved("prefrontal"),
            crate::catalog_hire::METHOD,
            hire_request(key),
        )
    };
    let small = result(prepare("measure-hire").await);
    let before = entorhinal_catalog::jcs::to_string(&small).unwrap().len();
    let target = 2 * 1_048_576 + 1;
    let params = modules
        .checks("basal")
        .into_iter()
        .find(|params| params["review"] == "compact/v2")
        .unwrap();
    let raw = automations(scripts())(&params);
    let flow_padding = 1_048_576 - entorhinal_catalog::jcs::to_string(&raw).unwrap().len();
    let persona_padding = target - before - flow_padding;
    modules.answer(
        "basal",
        edited_v2(move |reply| {
            let existing = reply["flows"][0]["flow"]["explanation"].as_str().unwrap();
            reply["flows"][0]["flow"]["explanation"] =
                json!(format!("{existing}{}", "x".repeat(flow_padding)));
        }),
    );
    modules.answer("prefrontal", move |params| {
        let mut reply = coordination(params);
        if params["review"] == "compact/v2" {
            reply["card_section"] = json!(format!(
                "{}{}",
                reply["card_section"].as_str().unwrap(),
                "x".repeat(persona_padding)
            ));
        }
        reply
    });
    assert_eq!(
        crate::tool_provider::tests::error_code(prepare("oversize-hire").await),
        "review_too_large"
    );
    assert!(f
        .store()
        .catalog_review_v2_for_hire("oversize-hire")
        .unwrap()
        .is_none());
}

struct RecordedFlow {
    name: &'static str,
    version: &'static str,
    member: &'static str,
    digest: &'static str,
    bytes: u64,
    present: bool,
    updating: bool,
}

#[tokio::test]
async fn catalog_review_v2_builds_sections_from_real_automations_replies() {
    use crate::catalog_consumer::review_v2::{self, ReviewPackage};
    use crate::catalog_install_target::review_v2::assemble;
    use entorhinal_catalog::{record, Kind};
    use entorhinal_core::{
        catalog_agent::{CatalogPin, PreparedPackage},
        catalog_pin_source::{CatalogDigests, PinSource},
    };

    const CTO_FLOWS: &[RecordedFlow] = &[
        RecordedFlow {
            name: "@cortexkit/flow-board-tidy",
            version: "5.0.0",
            member: "flow.js",
            digest: "e97c91727822181c5f8d5f2c49bbb35d966e78757b7f5169869d0683f37ca5c8",
            bytes: 39_334,
            present: false,
            updating: false,
        },
        RecordedFlow {
            name: "@cortexkit/flow-remind-at",
            version: "6.0.0",
            member: "flow.js",
            digest: "7a4aaaffe935f7362aff3d5a74b94a3c69659c0355fed2e67f86a706e606aee5",
            bytes: 3_979,
            present: false,
            updating: false,
        },
    ];
    const PRESENT_AND_ADDED: &[RecordedFlow] = &[
        RecordedFlow {
            name: "@example/flow-watch",
            version: "1.0.0",
            member: "src/main.js",
            digest: "f70d3f188acd6e6342dd8982a6c8be4cc11b46e0456b3833a37829d585d9beed",
            bytes: 34,
            present: true,
            updating: false,
        },
        RecordedFlow {
            name: "@example/flow-note",
            version: "1.0.0",
            member: "src/main.js",
            digest: "03ccf94258869a1d57d7ec8cef1da2f5df6f3de4b5cdfd14ecb027d0c8ad71ba",
            bytes: 25,
            present: false,
            updating: false,
        },
    ];
    const UPDATE: RecordedFlow = RecordedFlow {
        name: "@example/flow-watch",
        version: "2.0.0",
        member: "src/main.js",
        digest: "b12614db51d35b77d3f5d09c5c33fe9f810e17b649a3ba22a83289ab27a2cece",
        bytes: 33,
        present: false,
        updating: true,
    };
    const CHANGED: RecordedFlow = RecordedFlow {
        digest: "77f5db919b73e1c328e225521d1451de67caf659111992ce75c4ed4fd59b70b7",
        ..UPDATE
    };
    let cto = include_str!("../../tests/fixtures/catalog-flow-view-v2/cto-added.json");
    let legacy = include_str!("../../tests/fixtures/catalog-flow-view-v2/cto-added-legacy.json");
    let present = include_str!("../../tests/fixtures/catalog-flow-view-v2/present-and-added.json");
    let empty = include_str!("../../tests/fixtures/catalog-flow-view-v2/update-empty.json");
    let changed = include_str!("../../tests/fixtures/catalog-flow-view-v2/update-changed.json");
    let too_large: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/catalog-flow-view-v2/review-too-large.json"
    ))
    .unwrap();
    let modules = Arc::new(Modules::default());
    let registry = vectors("record");
    for (recording, flows, expected_error) in [
        (cto, CTO_FLOWS, None),
        (present, PRESENT_AND_ADDED, None),
        (empty, &[UPDATE][..], None),
        (changed, &[CHANGED][..], None),
        (legacy, CTO_FLOWS, Some("consumer_unavailable")),
        (cto, CTO_FLOWS, Some("review_too_large")),
    ] {
        let reply: Value = serde_json::from_str(recording).unwrap();
        let returned = reply.clone();
        modules.answer("basal", move |params| {
            assert_eq!(params["review"], "compact/v2");
            returned.clone()
        });
        if expected_error == Some("review_too_large") {
            *modules.refusal.lock().unwrap() = Some(TransportError::Refusal {
                code: "review_too_large".into(),
                message: too_large["message"].as_str().map(str::to_owned),
                detail: Some(too_large["detail"].clone()),
            });
        }
        // The recordings contain replies, not the archives. Give the assembler
        // independent manifest-side expectations for those exact source members.
        let mut candidates = BTreeMap::new();
        let packages: Vec<_> = flows
            .iter()
            .map(|flow| {
                let mut record: record::Record =
                    serde_json::from_value(registry["valid"][0]["record"].clone()).unwrap();
                record.name = flow.name.into();
                record.version = flow.version.into();
                if flow.updating {
                    record.flow_version = Some(2);
                }
                let mut manifest: record::Manifest = serde_json::from_str(
                    registry["packages"]["flow"]["manifest_text"]
                        .as_str()
                        .unwrap(),
                )
                .unwrap();
                manifest.name = flow.name.into();
                manifest.version = flow.version.into();
                manifest.body = json!({"script":flow.member});
                manifest.files = vec![record::File {
                    path: flow.member.into(),
                    sha256: flow.digest.into(),
                    bytes: flow.bytes,
                }];
                let source = PinSource::Catalog(CatalogDigests {
                    archive_sha256: record.archive_sha256.clone(),
                    manifest_sha256: record.manifest_sha256.clone(),
                    publisher_fingerprint: "00".repeat(32),
                });
                candidates.insert(
                    (flow.name.into(), flow.version.into()),
                    (
                        record::VerifiedPackage {
                            record,
                            manifest,
                            canonical_record: String::new(),
                            bundled_skills: Vec::new(),
                        },
                        false,
                    ),
                );
                PreparedPackage {
                    pin: CatalogPin {
                        name: flow.name.into(),
                        version: flow.version.into(),
                        kind: Kind::Flow,
                        role: None,
                        source,
                        root: true,
                        range: None,
                    },
                    trust: "verified".into(),
                    capabilities: vec![],
                    has_scripts: true,
                    root_certified: false,
                }
            })
            .collect();
        let consumers = catalog_consumer::discover(&Daemon(modules.clone()), &packages)
            .await
            .unwrap();
        let before: Vec<_> = packages
            .iter()
            .zip(flows)
            .map(|(pkg, flow)| {
                flow.updating.then(|| CatalogPin {
                    version: "1.0.0".into(),
                    ..pkg.pin.clone()
                })
            })
            .collect();
        let offered: Vec<_> = packages
            .iter()
            .zip(flows)
            .zip(&before)
            .map(|((package, flow), before)| ReviewPackage {
                package,
                present: flow.present,
                before: before.as_ref(),
            })
            .collect();
        let checked = review_v2::check(
            &consumers,
            "real-recording",
            &offered,
            &BTreeMap::new(),
            &BTreeMap::new(),
            None,
            review_v2::AcceptedFeatures::default(),
        )
        .await;
        if let Some(code) = expected_error {
            let error = checked.err().expect("fixture should refuse");
            assert_eq!(error.code, code);
            if code == "review_too_large" {
                assert_eq!(error.detail, Some(too_large["detail"].clone()));
            }
            continue;
        }
        let (sections, sources, _, _, proof) =
            assemble(checked.unwrap(), &candidates, "unissued").unwrap();
        assert_eq!(sections[0]["module_id"], "basal");
        assert_eq!(sources.len(), flows.len());
        assert_eq!(
            proof[0].card_facts,
            reply["card_facts"].as_object().cloned()
        );
        for flow in flows {
            let expected = reply["flows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["name"] == flow.name)
                .unwrap();
            let fact = sections[0]["facts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["package"] == flow.name)
                .unwrap();
            assert_eq!(
                fact["status"],
                if flow.present { "present" } else { "added" }
            );
            let actual_source = &fact["flow"]["source"];
            assert_eq!(actual_source["bytes"], flow.bytes);
            assert!(actual_source["source_ref"]
                .as_str()
                .unwrap()
                .starts_with("src-"));
            assert!(actual_source.get("member").is_none());
            let mut shown = fact["flow"]["update"].clone();
            if flow.updating {
                let access = shown.as_object_mut().unwrap().remove("access");
                assert_eq!(
                    access.as_ref(),
                    Some(&reply["card_facts"][flow.name]["update"])
                );
            }
            assert_eq!(shown, expected["flow"]["update"]);
        }
    }
}

const REVIEWED: &str = "@cortexkit/plugin-reviewed-zero";
const SERVER: &str = "@cortexkit/plugin-server-listed";
const LINEAR: &str = "@cortexkit/plugin-linear";
const ABILITY: &str = "@cortexkit/ability-install-check";
const PACK: &str = "@example/memory-project-pack";

const LINEAR_URL: &str = "https://mcp.linear.app/mcp";
const RESOURCE: &str = "https://Mcp.example.com/Team-A/mcp";
const NEW_URL: &str = "https://New.example.com/Team/mcp";

const REVIEWED_REPLY: &str =
    include_str!("../../tests/fixtures/plugin-review-v2/reviewed-zero.json");
const SERVER_REPLY: &str =
    include_str!("../../tests/fixtures/plugin-review-v2/from-server-resource.json");
const LINEAR_REPLY: &str = include_str!("../../tests/fixtures/plugin-review-v2/old-mode.json");
const UPDATE_REPLY: &str = include_str!("../../tests/fixtures/plugin-review-v2/update-url.json");
// Browser and Computer Use's own Install check 1.1.0 exchange. The stand-in
// consumer answers with the recorded reply bytes unchanged.
const ABILITY_VERSION: &str = "1.1.0";
const ABILITY_REQUEST: &str =
    include_str!("../../tests/fixtures/ability-install-review-package-asks/check.request.json");
const ABILITY_REPLY: &str =
    include_str!("../../tests/fixtures/ability-install-review-package-asks/check.reply.json");
const PACK_TEXT: &str =
    "Adds a project memory pack for Magic Context to use when a project selects it.";

fn recorded_reply(bytes: &str) -> Value {
    serde_json::from_str::<Value>(bytes).unwrap()["result"].clone()
}

fn section_package(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    kind: &str,
    summary: &str,
    body: Value,
    files: &[(&str, &[u8])],
) -> Value {
    let manifest = json!({
        "schema":"ck-package/v1","name":name,"version":version,"kind":kind,
        "summary":summary,"license":"MIT","source":"https://example.invalid/",
        "requires":{"capabilities":[],"packages":{}},"body":body,
        "files":files.iter().map(|(path,bytes)| json!({"path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len()})).collect::<Vec<_>>(),
    })
    .to_string();
    let members = std::iter::once(archive::Member::regular("ck.json", manifest.as_bytes()))
        .chain(
            files
                .iter()
                .map(|(path, bytes)| archive::Member::regular(path, bytes)),
        )
        .collect::<Vec<_>>();
    let bytes = archive::write(&members).unwrap();
    let key = if name.starts_with("@cortexkit/") {
        vectors("statements")["keys"]["cortexkit_publish"][0].clone()
    } else {
        vectors("record")["keys"]["trusted"].clone()
    };
    serve_signed_archive(registry, name, version, manifest, bytes, Value::Null, &key)
}

fn list_section_versions(registry: &FakeRegistry, name: &str, versions: &[Value]) {
    registry.serve(
        &format!("/v1/packages/{}", &name[1..]),
        Reply::bytes(json!({"name":name,"versions":versions}).to_string()),
    );
}

// The recordings are consumer replies, not archives. Serve synthetic archives
// with the same package identities and connector settings through the registry.
fn plugin_version(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    url: &str,
    oauth: Option<&str>,
    writes: Option<u64>,
) -> Value {
    let auth = match oauth {
        Some(profile) => json!({"method":"oauth","oauth_profile":profile}),
        None => json!({"method":"none"}),
    };
    let mut connector = json!({"manifest":"connector.json","auth":auth});
    if let Some(writes) = writes {
        connector["actions"] = json!({"reads":2,"writes":writes});
    } else {
        connector["tools"] = json!("from_server");
    }
    let config = json!({"name":"Linear","type":"mcp_remote","url":url}).to_string();
    section_package(
        registry,
        name,
        version,
        "plugin",
        "Linear service connection",
        json!({"skills":[],"flows":[],"connector":connector,"capability":{
            "tag":format!("plugin:cortexkit.{}/v1", name.trim_start_matches("@cortexkit/plugin-").replace('-', "_")),
            "title":"Linear","summary":"Review Linear issues","guide":"GUIDE.md",
        }}),
        &[
            ("connector.json", config.as_bytes()),
            ("GUIDE.md", b"Linear issues.\n"),
        ],
    )
}

fn serve_sections(f: &mut Fixture, modules: &Modules) {
    configure_first_party(f);
    f.tools.handler.install_platform_override = Some("macos");
    let registry = &f.registry;
    list_section_versions(
        registry,
        REVIEWED,
        &[plugin_version(
            registry,
            REVIEWED,
            "1.0.0",
            LINEAR_URL,
            None,
            Some(0),
        )],
    );
    list_section_versions(
        registry,
        SERVER,
        &[plugin_version(
            registry,
            SERVER,
            "2.3.4",
            RESOURCE,
            Some("mcp"),
            None,
        )],
    );
    list_section_versions(
        registry,
        LINEAR,
        &[
            plugin_version(
                registry,
                LINEAR,
                "1.0.0",
                LINEAR_URL,
                Some("linear"),
                Some(3),
            ),
            plugin_version(registry, LINEAR, "2.0.0", NEW_URL, None, Some(3)),
        ],
    );
    list_section_versions(
        registry,
        ABILITY,
        &[section_package(
            registry,
            ABILITY,
            ABILITY_VERSION,
            "ability",
            "Install check",
            json!({
                "ability":{"module":"install-check.wasm","manifest":"ability.json","actions":{"reads":1,"acts":0},"platforms":["macos"]},
                "capability":{"tag":"ability:cortexkit.install_check/v1","title":"Install check","summary":"Install check","guide":"GUIDE.md"},
            }),
            &[
                ("install-check.wasm", b"\0asm\x01\0\0\0"),
                ("ability.json", br#"{"sites":["https://example.com"]}"#),
                ("GUIDE.md", b"Install check.\n"),
            ],
        )],
    );
    list_section_versions(
        registry,
        PACK,
        &[section_package(
            registry,
            PACK,
            "1.0.0",
            "memory-profile",
            "Project memory pack",
            json!({"role":"project"}),
            &[],
        )],
    );
    modules.answer("plexus", |params| {
        let package = &params["packages"][0];
        let recording = match (
            package["name"].as_str().unwrap(),
            package["version"].as_str().unwrap(),
        ) {
            (REVIEWED, "1.0.0") => REVIEWED_REPLY,
            (SERVER, "2.3.4") => SERVER_REPLY,
            (LINEAR, "1.0.0") => LINEAR_REPLY,
            (LINEAR, "2.0.0") => UPDATE_REPLY,
            _ => panic!("no Plexus recording for {package}"),
        };
        recorded_reply(recording)
    });
    let recorded: Value = serde_json::from_str(ABILITY_REQUEST).unwrap();
    let recorded = recorded["params"]["packages"][0].clone();
    modules.answer_bytes("cerebellum", move |params| {
        // The served archive is synthetic, so its digests differ from the
        // recording; the package identity must still be the recorded one.
        let package = &params["packages"][0];
        for field in ["name", "version", "kind", "root"] {
            assert_eq!(package[field], recorded[field], "Cerebellum check {field}");
        }
        // The recording ends in a newline that is not part of the frame.
        ABILITY_REPLY
            .strip_suffix('\n')
            .unwrap()
            .as_bytes()
            .to_vec()
    });
    modules.answer(
        "magic-context",
        |_| json!({"ok":true,"card_section":PACK_TEXT}),
    );
}

fn section_change(op: &str, name: &str, version: &str) -> Value {
    json!({"change":{(op):{"name":name,"version":version}},"review":"v2"})
}

struct SectionRecorder<'a> {
    f: &'a Fixture,
    route: RouteKey,
    prefix: &'static str,
    records: &'a mut Vec<String>,
}

impl SectionRecorder<'_> {
    async fn call(&mut self, case: &str, method: &str, params: Value) -> Value {
        let reply = routed(
            self.f,
            self.route,
            self.records,
            &format!("{}-{case}", self.prefix),
            method,
            params,
        )
        .await;
        reply
            .get("result")
            .unwrap_or_else(|| panic!("{}-{case}: {reply}", self.prefix))
            .clone()
    }

    async fn prepare(&mut self, case: &str, params: Value) -> Value {
        let review = self.call(case, PREPARE, params).await;
        assert_eq!(review["complete"], true, "{}-{case}: {review}", self.prefix);
        review
    }
}

async fn record_plugin_sections(recorder: &mut SectionRecorder<'_>) {
    let f = recorder.f;
    let before = result(app(f, PREPARE, add(LINEAR)).await);
    assert_eq!(
        result(app(f, APPLY, apply(&before, "hold-linear-v1")).await)["state"],
        "applied"
    );

    for (case, input, reply) in [
        ("plugin-reviewed-zero", add(REVIEWED), REVIEWED_REPLY),
        (
            "plugin-from-server",
            section_change("add", SERVER, "2.3.4"),
            SERVER_REPLY,
        ),
        (
            "plugin-update-url",
            section_change("update", LINEAR, "2.0.0"),
            UPDATE_REPLY,
        ),
    ] {
        let review = recorder.prepare(case, input).await;
        let expected = recorded_reply(reply);
        assert_eq!(
            review["sections"],
            json!([{
                "module_id":"plexus","label":"Plugins (Service Connections)","facts":expected["facts"],
            }])
        );
        if case == "plugin-from-server" {
            let connect_ref = review["needs"][0]["connect_ref"].as_str().unwrap();
            assert!(entorhinal_catalog::is_hex(connect_ref, 32));
            assert_eq!(
                review["needs"],
                json!([{
                    "provider":"mcp","resource":RESOURCE,"consumer":"plexus","connect_ref":connect_ref,
                    "package":SERVER,"version":"2.3.4",
                }])
            );
        } else {
            assert!(review.get("needs").is_none());
        }
        if case == "plugin-update-url" {
            let row = &review["update"]["rows"][0];
            assert_eq!(row["package"], LINEAR);
            assert_eq!(row["from"]["version"], "1.0.0");
            assert_eq!(row["to"]["version"], "2.0.0");
        }
    }
}

async fn record_text_sections(recorder: &mut SectionRecorder<'_>) {
    let ability_text = recorded_reply(ABILITY_REPLY)["card_section"].clone();
    for (case, package, version, module, label, text) in [
        (
            "ability",
            ABILITY,
            ABILITY_VERSION,
            "cerebellum",
            "Abilities (Browser and Computer Use)",
            ability_text,
        ),
        (
            "memory-pack",
            PACK,
            "1.0.0",
            "magic-context",
            "Memory profiles (Magic Context)",
            json!(PACK_TEXT),
        ),
    ] {
        let review = recorder
            .prepare(case, section_change("add", package, version))
            .await;
        assert_eq!(
            review["sections"],
            json!([{
                "module_id":module,"label":label,"text":text,"packages":[{"package":package,"version":version}],
            }])
        );
    }
}

fn offer_picks(modules: &Modules, picks: &Value) {
    let answer = modules.answers.lock().unwrap()["basal"].clone();
    let picks = picks.clone();
    modules.answer_bytes("basal", move |params| {
        let bytes = answer(params);
        if params["review"] != "compact/v2" {
            return bytes;
        }
        let mut reply: Value = serde_json::from_slice(&bytes).unwrap();
        reply["result"]["card_picks"] = picks.clone();
        serde_json::to_vec(&reply).unwrap()
    });
}

fn assert_picks(review: &Value, picks: &Value, version: &str) {
    let mut expected = picks.clone();
    for section in expected["sections"].as_array_mut().unwrap() {
        section["package"] = json!(BOARD_TIDY);
        section["version"] = json!(version);
    }
    assert_eq!(review["picks"], expected);
}

async fn record_pick_sections(recorder: &mut SectionRecorder<'_>, modules: &Modules, method: &str) {
    let picks = card_picks_case("check_answer_with_picks")["reply"]["card_picks"].clone();
    offer_picks(modules, &picks);
    let review = recorder
        .prepare("install-with-picks", add(BOARD_TIDY))
        .await;
    assert_picks(&review, &picks, "1.0.0");
    let mut args = apply(&review, "install-with-picks");
    args["selections"] = card_picks_case("approve_answer")["request"]["selections"].clone();
    let applied = recorder
        .call("apply-with-selections", method, args.clone())
        .await;
    assert_eq!(applied["state"], "applied");
    let store = recorder.f.store();
    let id = store.catalog_pending_install_card().unwrap().unwrap();
    let card = store.catalog_install_card(&id).unwrap().unwrap();
    let (module, picks_proof) = card.picks.as_ref().unwrap();
    assert_eq!(module, "basal");
    assert_eq!(
        card.verify_picks(picks_proof, card.settlement.as_ref().unwrap())
            .unwrap(),
        &args["selections"]
    );

    let update = offer_board_tidy_update(recorder.f, modules);
    offer_picks(modules, &picks);
    let reviewed = recorder.prepare("update-with-picks", update).await;
    assert_picks(&reviewed, &picks, "2.0.0");
    assert_eq!(reviewed["packages"][0]["status"], "updated");
}

#[tokio::test]
async fn catalog_review_v2_sections_vectors() {
    let mut records = Vec::new();
    for (prefix, stamp, method) in [
        ("app", crate::tests::app_stamp(), APPLY),
        ("phone", crate::tests::phone_stamp(None), APPLY_CHECKED),
    ] {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        serve_sections(&mut f, &modules);
        let route = bind(&f, 73, stamp).await;
        let mut recorder = SectionRecorder {
            f: &f,
            route,
            prefix,
            records: &mut records,
        };
        record_plugin_sections(&mut recorder).await;
        record_text_sections(&mut recorder).await;
        record_pick_sections(&mut recorder, &modules, method).await;
    }
    publish("sections.json", records);
}
