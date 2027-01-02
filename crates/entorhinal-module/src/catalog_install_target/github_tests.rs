use super::*;
use crate::served_vectors::published_file;
use crate::ProjectsHandler;

const NAME: &str = "github:cortexkit/skills#board-usage";
const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const NEXT: &str = "fedcba9876543210fedcba9876543210fedcba98";
const HASH: &str = "abcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefff";
const OTHER: &str = "1234567812345678123456781234567812345678123456781234567812345678";
const DIR: &str = "catalog-github-skills-v1";

#[derive(Clone)]
struct SkillConsumer {
    prefetch_reply: Arc<Mutex<Value>>,
    samples: Arc<Mutex<Vec<String>>>,
}

impl SkillConsumer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            prefetch_reply: Arc::new(Mutex::new(json!({"ready":true}))),
            samples: Arc::default(),
        })
    }

    fn report(&self, hash: &str) {
        *self.prefetch_reply.lock().unwrap() =
            json!({"ready":true,"github_skills":[{"name":NAME,"content_sha256":hash}]});
    }
}

#[async_trait]
impl ConsumerDiscovery for SkillConsumer {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(crate::fake_daemon::DaemonSnapshot::new(1, vec![], vec![json!({"module_id":crate::WRITER_MODULE,"display_name":"Agent Coordination","ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::SKILL,catalog_consumer::PLUGIN],"requires":[]}})]).catalog))
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        assert_eq!(module, crate::WRITER_MODULE);
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl LogTransport for SkillConsumer {
    async fn call(&self, method: &str, mut params: Value) -> Result<Vec<u8>, TransportError> {
        for package in params["packages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| p["name"] == NAME)
        {
            assert_eq!(package["source"], "github");
            assert_eq!(package["repository"], "cortexkit/skills");
            assert_eq!(package["skill"], "board-usage");
            for field in [
                "role",
                "manifest_sha256",
                "archive_sha256",
                "publisher_fingerprint",
                "publisher",
            ] {
                assert!(package.get(field).is_none(), "unexpected {field}");
            }
        }
        let result = match method {
            "catalog_consumer.check" => {
                json!({"ok":true,"card_section":"Skill text from Prefrontal."})
            }
            "catalog_consumer.prefetch" => self.prefetch_reply.lock().unwrap().clone(),
            _ => panic!("unexpected method {method}"),
        };
        if params.get("connect_ref").is_some() {
            params["connect_ref"] = json!("0".repeat(32));
        }
        let request = json!({"method":method,"params":params});
        let reply = json!({"result":result}).to_string();
        self.samples.lock().unwrap().push(format!(
            "  {}",
            json!({"request_bytes":request.to_string(),"reply_bytes":reply})
        ));
        Ok(reply.into_bytes())
    }
}

pub(crate) fn configure_skill(handler: &mut ProjectsHandler) {
    handler.catalog_agent.consumers = SkillConsumer::new();
}

fn consumer() -> Principal {
    Principal::Reserved {
        module_id: crate::WRITER_MODULE.into(),
    }
}

fn add() -> Value {
    json!({"request_key":"add-github","add":[{"name":NAME,"commit":COMMIT,"content_sha256":HASH}]})
}

fn approved(params: &Value, review: &Value) -> Value {
    let mut params = params.clone();
    params["approve"] = json!({"review_digest":review["review_digest"]});
    params
}

async fn approve_edit(f: &Fixture, params: Value) -> Value {
    let review = result(f.op(Principal::Direct, SET, params.clone()).await);
    assert_eq!(review["state"], "review");
    assert!(matches!(
        f.op(Principal::Direct, SET, approved(&params, &review))
            .await,
        HandlerOutcome::Response(_)
    ));
    review
}

#[tokio::test]
async fn github_skills_served_install_review_and_hash_gate() {
    let mut f = Fixture::new().await;
    let skill = SkillConsumer::new();
    f.tools.handler.catalog_agent.consumers = skill.clone();
    f.tools.handler.participant_discovery = Arc::new(crate::fake_daemon::FakeDaemon::new(
        crate::fake_daemon::DaemonSnapshot::new(
            1,
            vec![],
            vec![
                json!({"module_id":crate::WRITER_MODULE,"ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::SKILL],"requires":[]}}),
            ],
        ),
    ));
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let mut records = vec![];
    let add = add();
    let review = result(
        call(
            &f,
            &mut records,
            "add_review",
            Principal::Direct,
            SET,
            add.clone(),
        )
        .await,
    );
    assert_eq!(review["state"], "review");
    assert!(review.get("publisher").is_none());
    assert!(review["sections"]
        .to_string()
        .contains("From GitHub. CortexKit doesn't check it and can't take it back."));
    result(
        call(
            &f,
            &mut records,
            "add_approve",
            Principal::Direct,
            SET,
            approved(&add, &review),
        )
        .await,
    );
    let work = f.tools.handler.install_work();
    let prep = |name: &'static str| work.reconcile(move || Ok(name.into()), 100);

    let no_report = prep("missing-report").await.unwrap();
    assert!(
        !no_report,
        "without a report the selection is still preparing"
    );
    skill.report(OTHER);
    let error = prep("mismatch").await.unwrap_err();
    assert_eq!(error.code, "source_hash_mismatch");
    assert_eq!(error.detail.as_ref().unwrap()["name"], NAME);
    records.push(format!("  {}", json!({"case":"prefetch_mismatch","error":{"code":error.code,"message":error.message,"detail":error.detail}})));
    let failed = result(
        call(
            &f,
            &mut records,
            "degraded_pending",
            consumer(),
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        failed["pending_error"],
        json!({"code":"source_hash_mismatch"})
    );
    assert_eq!(failed["ready"], json!([]));
    assert!(failed["active"].is_null());

    for reports in [
        json!([{"name":"github:other/repo#other","content_sha256":HASH}]),
        json!([{"name":NAME,"content_sha256":HASH},{"name":NAME,"content_sha256":HASH}]),
    ] {
        *skill.prefetch_reply.lock().unwrap() = json!({"ready":true,"github_skills":reports});
        assert_eq!(
            prep("malformed-report").await.unwrap_err().code,
            "consumer_unavailable"
        );
    }
    *skill.prefetch_reply.lock().unwrap() = json!({
        "ready":false,"refusals":[],"github_skills":[{"name":"github:other/repo#other","content_sha256":HASH}]
    });
    assert_eq!(
        prep("malformed-refusal").await.unwrap_err().code,
        "consumer_unavailable"
    );
    skill.report(HASH);
    assert!(prep("verified-github").await.unwrap());
    crate::served_vectors::make_install_generation_legacy(&f.store(), "verified-github");
    let ready = result(call(&f, &mut records, "ready", consumer(), GENERATION, json!({})).await);
    let pin = &ready["ready"][0]["closure"][0];
    assert_eq!(pin["content_sha256"], HASH);
    assert_eq!(pin["version"], COMMIT);
    assert!(pin.get("publisher").is_none());
    assert!(ready["ready"][0].get("pinned_status").is_none());
    assert!(ready.get("pending_error").is_none());
    assert!(f.store().catalog_served_statuses().unwrap().is_empty());
    result(
        f.op(
            consumer(),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"verified-github"}),
        )
        .await,
    );

    let inventory = result(
        call(
            &f,
            &mut records,
            "installed",
            Principal::Direct,
            "catalog.installed",
            json!({}),
        )
        .await,
    );
    assert_eq!(inventory["packages"][0]["source"], "github");
    assert!(inventory["packages"][0].get("publisher").is_none());
    assert_eq!(inventory["packages"][0]["here"], "active");
    assert_eq!(inventory["packages"][0]["pinned"], true);
    // Keep the published GitHub sample's original reply shape. The installed
    // inventory vectors record the complete reply with local readiness.
    let old_record = records.last_mut().unwrap();
    let mut record: Value = serde_json::from_str(old_record).unwrap();
    let mut historical = inventory;
    let row = historical["packages"][0].as_object_mut().unwrap();
    row.remove("here");
    row.remove("pinned");
    record["reply_bytes"] = json!(json!({"result":historical}).to_string());
    *old_record = format!("  {record}");
    assert!(!f
        .store()
        .catalog_pinned_scopes()
        .unwrap()
        .iter()
        .any(|s| s.contains("cortexkit")));

    let update = json!({"request_key":"move-github","update":{"name":NAME,"commit":NEXT,"content_sha256":OTHER}});
    let moved = result(
        call(
            &f,
            &mut records,
            "update_review",
            Principal::Direct,
            SET,
            update.clone(),
        )
        .await,
    );
    assert_eq!(moved["update"]["from"], COMMIT);
    assert_eq!(moved["update"]["to"], NEXT);
    assert_eq!(moved["update"]["from_content_sha256"], HASH);
    assert_eq!(moved["update"]["to_content_sha256"], OTHER);
    assert_ne!(moved["review_digest"], review["review_digest"]);
    assert_eq!(
        error_code(
            f.op(
                Principal::Direct,
                "catalog.update_preview",
                json!({"package":NAME,"version":NEXT})
            )
            .await
        ),
        "diff_unavailable"
    );
    result(
        call(
            &f,
            &mut records,
            "update_approve",
            Principal::Direct,
            SET,
            approved(&update, &moved),
        )
        .await,
    );
    let update_failure = prep("unverified-update").await.unwrap_err();
    assert_eq!(update_failure.code, "source_hash_mismatch");
    let unchanged = result(f.op(consumer(), GENERATION, json!({})).await);
    assert_eq!(unchanged["active"]["generation_id"], "verified-github");
    assert_eq!(unchanged["ready"], json!([]));
    assert_eq!(unchanged["pending_error"]["code"], "source_hash_mismatch");
    let inventory = result(
        f.op(Principal::Direct, "catalog.installed", json!({}))
            .await,
    );
    assert_eq!(inventory["packages"][0]["here"], "active");
    assert_eq!(inventory["packages"][1]["here"], "unknown");
    assert_eq!(inventory["packages"][1]["version"], NEXT);
    let store = f.store();
    let sel = store.catalog_install_selection().unwrap();
    assert_eq!(sel.pins[0].version, NEXT);
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    assert_eq!(store.catalog_install_selection().unwrap(), sel);
    assert_eq!(
        error_code(
            f.op(
                consumer(),
                "catalog.read_blob",
                json!({"sha256":HASH,"offset":0,"length":64})
            )
            .await
        ),
        "blob_unknown"
    );
    assert_eq!(
        error_code(
            f.op(
                consumer(),
                "catalog.read_member",
                json!({"archive_sha256":HASH,"path":"SKILL.md"})
            )
            .await
        ),
        "blob_not_found"
    );

    let incarnation = sel.incarnation(NAME);
    for row in &mut records {
        *row = row
            .replace(incarnation, &"0".repeat(32))
            .replace(
                review["review_id"].as_str().unwrap(),
                "review-00000000000000000000000000000001",
            )
            .replace(
                moved["review_id"].as_str().unwrap(),
                "review-00000000000000000000000000000002",
            );
    }
    published_file(DIR, "install.json", records);
    let samples = skill.samples.lock().unwrap();
    let check = samples
        .iter()
        .find(|r| r.contains("catalog_consumer.check"))
        .unwrap()
        .clone();
    let prefetch = samples
        .iter()
        .find(|r| r.contains("verified-github") && r.contains("catalog_consumer.prefetch"))
        .unwrap()
        .clone();
    published_file(DIR, "consumer.json", vec![check, prefetch]);
}

#[tokio::test]
async fn github_skills_edit_validates_source_fields() {
    let f = Fixture::new().await;
    for (entry, field, code) in [
        (
            json!({"name":"github:owner/..#skill","commit":COMMIT,"content_sha256":HASH}),
            "name",
            "source_invalid",
        ),
        (
            json!({"name":NAME,"commit":"main","content_sha256":HASH}),
            "commit",
            "source_invalid",
        ),
        (
            json!({"name":NAME,"commit":COMMIT,"content_sha256":64}),
            "content_sha256",
            "source_invalid",
        ),
        (
            json!({"name":NAME,"commit":COMMIT}),
            "content_sha256",
            "source_invalid",
        ),
        (
            json!({"name":NAME,"commit":COMMIT,"content_sha256":HASH,"version":null}),
            "version",
            "source_invalid",
        ),
        (
            json!({"name":NAME,"commit":COMMIT,"content_sha256":HASH,"kind":"role"}),
            "kind",
            "kind_not_allowed",
        ),
        (
            json!({"name":"@example/skill","commit":COMMIT}),
            "commit",
            "source_invalid",
        ),
    ] {
        let response = f
            .op(
                Principal::Direct,
                SET,
                json!({"request_key":"invalid","add":[entry]}),
            )
            .await;
        match response {
            HandlerOutcome::ErrorWithDetail {
                code: actual,
                detail,
                ..
            } => {
                assert_eq!(actual, code);
                assert_eq!(detail["field"], field);
            }
            other => panic!("expected a field refusal, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn github_skills_alfonso_proposes_even_in_no_question_mode() {
    let mut f = Fixture::new().await;
    configure_skill(&mut f.tools.handler);
    crate::agent_requests::apply_for_test(
        &f.tools.handler,
        json!({"agent_requests":"no_question"}),
    )
    .await;
    let request = json!({"package":NAME,"commit":COMMIT,"content_sha256":HASH});
    let first = f.tools.call("catalog_install", request.clone()).await;
    let response = tool_result(first);
    assert_eq!(response["state"], "waiting_for_approval");
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .pins
        .is_empty());
    let card_id = response["card_id"].as_str().unwrap().to_owned();
    let card = f.cingulate.record(&card_id);
    assert!(!card.to_string().contains("approve_always_publisher"));
    assert!(card
        .to_string()
        .contains("From GitHub. CortexKit doesn't check it and can't take it back."));
    f.cingulate.answer(&card_id, "approve_once");
    let installed = tool_result(f.tools.call("catalog_install", request.clone()).await);
    assert_eq!(installed["state"], "installed");
    assert_eq!(
        f.store().catalog_install_selection().unwrap().pins[0].installed_by,
        InstalledBy::AgentRequest
    );
    assert!(f.store().publisher_grants().unwrap().is_empty());

    let samples = [("propose", response), ("approved", installed)].into_iter().map(|(case, reply)| {
        format!("  {}", json!({"case":case, "request_bytes":json!({"name":"catalog_install","arguments":request}).to_string(), "reply_bytes":reply.to_string().replace(&card_id,"elicitation-fixture")}))
    }).collect();
    published_file(DIR, "alfonso-proposal.json", samples);
}

#[tokio::test]
async fn github_skills_persona_review_lists_unsigned_leaf() {
    let mut f = Fixture::new().await;
    configure_skill(&mut f.tools.handler);
    const PERSONA: &str = "@example/persona-with-github-skill";
    let prompt = b"Use the pinned GitHub skill.\n";
    let text = json!({
        "schema":"ck-package/v1","name":PERSONA,"version":"1.0.0","kind":"persona",
        "summary":"Persona with a GitHub skill","license":"MIT","source":"https://example.invalid/persona",
        "requires":{"capabilities":[],"packages":{}},
        "files":[{"path":"PROMPT.md","sha256":entorhinal_catalog::sha256_hex(prompt),"bytes":prompt.len()}],
        "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],
            "skills":[{"skill":NAME,"need":"mandatory","commit":COMMIT,"content_sha256":HASH}]},
    }).to_string();
    use entorhinal_catalog::archive::{write, Member};
    let archive = write(&[
        Member::regular("ck.json", text.as_bytes()),
        Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();
    serve_install_archive(&f.registry, PERSONA, text, archive);

    let review = result(
        f.op(
            crate::tests::reserved("prefrontal"),
            "catalog.hire_prepare",
            json!({
                "request_key":"github-persona-hire","project_id":"P","package":PERSONA,
                "agent_id":"agent_5f00000000000001",
            }),
        )
        .await,
    );
    assert_eq!(review["state"], "review");
    assert_eq!(
        review["packages"],
        json!([
            {"name":PERSONA,"version":"1.0.0","kind":"persona","summary":"Persona with a GitHub skill","status":"added"},
            {"name":NAME,"kind":"skill","status":"added","commit":COMMIT,"content_sha256":HASH},
        ])
    );
}

#[tokio::test]
async fn github_skills_leaf_moves_without_promoting_and_leaves_with_last_declarer() {
    let mut f = Fixture::new().await;
    configure_skill(&mut f.tools.handler);
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let mut manifest: Value = serde_json::from_str(
        vectors("record")["packages"]["skill"]["manifest_text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    manifest["name"] = json!(PLUGIN);
    manifest["kind"] = json!("plugin");
    manifest["body"] =
        json!({"skills":[{"skill":NAME,"commit":COMMIT,"content_sha256":HASH}],"flows":[]});
    manifest["requires"] = json!({"capabilities":[],"packages":{}});
    manifest["files"] = json!([]);
    let text = manifest.to_string();
    let archive =
        entorhinal_catalog::archive::write(&[entorhinal_catalog::archive::Member::regular(
            "ck.json",
            text.as_bytes(),
        )])
        .unwrap();
    serve_install_archive(&f.registry, PLUGIN, text, archive);

    approve_edit(
        &f,
        json!({"request_key":"plugin-add","add":[{"name":PLUGIN,"version":"1.0.0"}]}),
    )
    .await;
    let check = |version: &str| {
        let selection = f.store().catalog_install_selection().unwrap();
        assert_eq!(selection.pins.len(), 1);
        assert_eq!(selection.pins[0].name, PLUGIN);
        let leaf = selection
            .closure
            .iter()
            .find(|pin| pin.name == NAME)
            .unwrap();
        assert!(!leaf.root);
        assert_eq!(leaf.version, version);
    };
    check(COMMIT);
    approve_edit(&f, json!({"request_key":"leaf-move","update":{"name":NAME,"commit":NEXT,"content_sha256":OTHER}})).await;
    check(NEXT);
    let change = json!({"request_key":"plugin-remove","remove":[PLUGIN]});
    result(f.op(Principal::Direct, SET, change).await);
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
}
