use super::*;
use crate::{
    agent::{AgentPrecheck, OperatorApproval, PlacementConfirmation},
    RegisterRequest,
};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use entorhinal_catalog::sha256_hex;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture {
    store: RegistryStore,
    root: PathBuf,
    _cleanup: crate::scratch_cleanup::ScratchCleanup,
}
impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/memory-context")
            .join(format!(
                "{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
        std::fs::create_dir_all(root.join("checkout")).unwrap();
        let store = RegistryStore::open(&StorageDescriptor {
            module_id: "entorhinal".into(),
            storage_namespace: "test".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: root.join("store.db").to_string_lossy().into(),
            },
        })
        .unwrap();
        let f = Self {
            store,
            // The registry's own canonical form, not std's: on Windows
            // `std::fs::canonicalize` returns a verbatim `\\?\` path, which
            // registration refuses as not canonical.
            root: std::path::PathBuf::from(
                RegistryStore::canonical_mutation_root(&root.to_string_lossy()).unwrap(),
            ),
            _cleanup: crate::scratch_cleanup::ScratchCleanup(root),
        };
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "Project".into(),
                workspace_id: Some("W".into()),
                roots: vec![f.folder()],
                ..Default::default()
            })
            .unwrap();
        f
    }
    fn folder(&self) -> String {
        self.root.join("checkout").to_string_lossy().into()
    }
    fn approval(&self, op: &str, request: Value) -> PlacementConfirmation {
        let approval = match self
            .store
            .precheck_agent_confirmation(op, request, 700)
            .unwrap()
        {
            AgentPrecheck::Placement(plan) => OperatorApproval::for_placement(plan),
            AgentPrecheck::Domain {
                summary,
                prior_domain,
            } => OperatorApproval::for_domain(summary, prior_domain),
            _ => panic!("expected confirmation"),
        };
        PlacementConfirmation::Approved(approval)
    }
    fn verify(&self) {
        let report = self.store.verify().unwrap();
        assert!(report.ok, "{report:?}");
        self.store.rebuild().unwrap();
        assert!(self.store.verify().unwrap().ok);
    }
}
fn code(error: RegistryError) -> String {
    match error {
        RegistryError::Domain { code, .. } => code,
        _ => panic!("{error}"),
    }
}
#[test]
fn memory_domain_canonical_shared_replay_and_direct_confirmation() {
    let f = Fixture::new();
    for value in [
        "no-scope",
        "@Scope/Name",
        "@scope/a_b",
        "@scope/a/extra",
        "@/name",
        "@scope/-name",
    ] {
        assert_eq!(
            code(validate_domain(Some(value)).unwrap_err()),
            "invalid_domain"
        );
        assert_eq!(
            code(
                f.store
                    .register(RegisterRequest {
                        domain: Some(value.into()),
                        ..Default::default()
                    })
                    .unwrap_err()
            ),
            "invalid_domain"
        );
    }
    for (n, domain) in [Some("@third-party/project"), None].into_iter().enumerate() {
        let req = SetProjectDomainRequest {
            project_id: "pj-P".into(),
            domain: domain.map(str::to_owned),
            request_key: format!("domain-{n}"),
        };
        assert_eq!(
            code(
                f.store
                    .with_principal("direct")
                    .set_project_domain_at(req.clone(), 700)
                    .unwrap_err()
            ),
            "operator_approval_stale"
        );
        let approval = f.approval("project.set_domain", json!(req));
        f.store
            .with_principal("direct")
            .with_confirmation(approval)
            .set_project_domain_at(req, 700)
            .unwrap();
        assert_eq!(
            f.store.context_project(&f.folder(), "fixed").unwrap()["domain"],
            json!(domain)
        );
        f.verify();
    }
    let register = RegisterRequest {
        project_id: Some("pj-P".into()),
        name: "Project".into(),
        domain: Some("@scope/new".into()),
        ..Default::default()
    };
    assert_eq!(
        code(
            f.store
                .with_principal("direct")
                .with_confirmation(PlacementConfirmation::NoPrompt)
                .register(register.clone())
                .unwrap_err()
        ),
        "operator_approval_stale"
    );
    assert_eq!(
        code(
            f.store
                .with_principal("direct")
                .register(register.clone())
                .unwrap_err()
        ),
        "operator_approval_stale"
    );
    let approval = f.approval("register", json!(register));
    f.store
        .with_principal("direct")
        .with_confirmation(approval)
        .register(register.clone())
        .unwrap();
    f.verify();
    assert!(matches!(
        f.store
            .precheck_agent_confirmation("register", json!(register), 700)
            .unwrap(),
        AgentPrecheck::NoPrompt
    ));
    f.store
        .with_principal("direct")
        .with_confirmation(PlacementConfirmation::NoPrompt)
        .register(RegisterRequest {
            project_id: Some("pj-P".into()),
            name: "Project".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        f.store.context_project(&f.folder(), "fixed").unwrap()["domain"],
        "@scope/new"
    );
    let mut req = SetProjectDomainRequest {
        project_id: "pj-P".into(),
        domain: None,
        request_key: "long".into(),
    };
    f.store
        .register(RegisterRequest {
            project_id: Some("pj-P".into()),
            name: "x".repeat(200),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        code(
            f.store
                .precheck_domain_confirmation(json!(req))
                .err()
                .unwrap()
        ),
        "operator_summary_too_long"
    );
    req.project_id = "missing".into();
    assert_eq!(
        code(
            f.store
                .with_principal("reserved:prefrontal-core")
                .set_project_domain_at(req, 700)
                .unwrap_err()
        ),
        "project_unknown"
    );
}

#[test]
fn memory_domain_approval_refuses_a_domain_changed_while_the_prompt_was_open() {
    const SOFTWARE: &str = "@example/software";
    const PERSONAL: &str = "@example/personal";
    let f = Fixture::new();
    let request = |domain: Option<&str>, key: String| SetProjectDomainRequest {
        project_id: "pj-P".into(),
        domain: domain.map(str::to_owned),
        request_key: key,
    };
    let current = || f.store.context_project(&f.folder(), "fixed").unwrap()["domain"].clone();
    for principal in ["direct", "reserved:callosum"] {
        for prior in [None, Some(SOFTWARE)] {
            let key = |step: &str| format!("{principal}-{prior:?}-{step}");
            let other_device = |domain: Option<&str>, step: &str| {
                f.store
                    .with_principal("reserved:prefrontal")
                    .set_project_domain_at(request(domain, key(step)), 700)
                    .unwrap();
            };
            other_device(prior, "prior");

            let stale = request(Some("@example/research"), key("stale"));
            let approval = f.approval("project.set_domain", json!(stale));
            other_device(Some(PERSONAL), "intervening");
            let before = f.store.generation().unwrap();
            assert_eq!(
                code(
                    f.store
                        .with_principal(principal)
                        .with_confirmation(approval)
                        .set_project_domain_at(stale.clone(), 701)
                        .unwrap_err()
                ),
                "operator_approval_stale"
            );
            assert_eq!(current(), PERSONAL);
            assert_eq!(f.store.generation().unwrap(), before);

            // The refusal is not cached: approving against the current domain
            // lets the same request commit.
            let approval = f.approval("project.set_domain", json!(stale));
            f.store
                .with_principal(principal)
                .with_confirmation(approval)
                .set_project_domain_at(stale, 702)
                .unwrap();
            assert_eq!(current(), "@example/research");
        }
    }
    f.verify();
}

#[test]
fn memory_context_project_is_one_read_transaction() {
    let f = Fixture::new();
    let before = f.store.generation().unwrap();
    let writer = f.store.clone();
    crate::context::CHECKPOINT.with(|c| {
        *c.borrow_mut() = Some(Box::new(move || {
            writer
                .register(RegisterRequest {
                    project_id: Some("pj-P".into()),
                    name: "Changed".into(),
                    domain: Some("@scope/new".into()),
                    ..Default::default()
                })
                .unwrap();
        }))
    });
    let snapshot = f.store.context_project(&f.folder(), "fixed").unwrap();
    // The write lands inside the first read pass. When that pass needed a
    // root it had not probed, the read runs again in a fresh snapshot, so the
    // reply may show either side of the write, but never a mix of the two.
    let after = f.store.generation().unwrap();
    assert!(after > before);
    if snapshot["stamp"]["generation"] == before {
        assert_eq!(snapshot["domain"], Value::Null);
    } else {
        assert_eq!(snapshot["stamp"]["generation"], after);
        assert_eq!(snapshot["domain"], "@scope/new");
    }
    assert_eq!(snapshot["stamp"]["logPosition"], 0);
    assert_eq!(snapshot["members_digest"], sha256_hex("pj-P"));
    assert_eq!(
        f.store.context_project(&f.folder(), "fixed").unwrap()["domain"],
        "@scope/new"
    );
}

#[test]
fn memory_context_session_is_one_read_transaction() {
    let f = Fixture::new();
    let id = "agent_0000000000000001";
    // Insert a fixture agent without importing the executive's identity database:
    // this test isolates concurrent reads from that separate ownership transfer.
    // Context reads, like agent.where, work before agents can be mutated.
    f.store.apply_entry("fixture","{}","test",None,|tx|tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'Ada','','assistant',1,1)",[id]).map(|_|())).unwrap();
    let before = f.store.generation().unwrap();
    let writer = f.store.clone();
    crate::context::CHECKPOINT.with(|c|*c.borrow_mut()=Some(Box::new(move||{
  writer.apply_entry("fixture","{}","test",None,|tx|tx.execute("UPDATE agent SET terminal_reason='retired',terminal_at_ms=2 WHERE agent_id=?1",[id]).map(|_|())).unwrap();
 })));
    let snapshot = f.store.context_session(id, "fixed").unwrap();
    assert_eq!(snapshot["agent"]["status"], "live");
    assert_eq!(snapshot["where"]["status"], "unclaimed");
    assert_eq!(snapshot["stamp"]["generation"], before);
    assert_eq!(
        code(f.store.context_session(id, "fixed").unwrap_err()),
        "gone"
    );
    assert_eq!(
        code(f.store.context_session("missing", "fixed").unwrap_err()),
        "unknown_agent"
    );
}

#[test]
fn memory_context_session_includes_only_active_install_pins_and_live_install_generations() {
    let f = Fixture::new();
    let id = "agent_0000000000000001";
    f.store.apply_entry("fixture","{}","test",None,|tx|{
  tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'Ada','','assistant',1,1)",[id])?;
  for (n,state) in ["active","ready","degraded","superseded","installed"].into_iter().enumerate(){
   let plan=format!("plan-{n}");let generation=format!("generation-{n}");
   tx.execute("INSERT INTO catalog_plan(plan_id,agent_id,operation,spec,state,base_pin_digest,created_at_ms) VALUES(?1,?2,'install','{}','ready','',1)",params![plan,id])?;
   tx.execute("INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms) VALUES(?1,?2,?3,?4,'[]','',1)",params![generation,id,plan,state])?;
  }Ok(())
 }).unwrap();
    let pins: Vec<_> = [
        ("@example/memory", entorhinal_catalog::Kind::MemoryProfile),
        ("@example/persona", entorhinal_catalog::Kind::Persona),
        ("@example/skill", entorhinal_catalog::Kind::Skill),
    ]
    .into_iter()
    .map(|(name, kind)| crate::catalog_agent::CatalogPin {
        name: name.into(),
        kind,
        role: (kind == entorhinal_catalog::Kind::MemoryProfile)
            .then_some(entorhinal_catalog::record::MemoryRole::Agent),
        version: "1.0.0".into(),
        source: crate::catalog_pin_source::PinSource::Catalog(
            crate::catalog_pin_source::CatalogDigests {
                manifest_sha256: "a".repeat(64),
                archive_sha256: "b".repeat(64),
                publisher_fingerprint: "c".repeat(64),
            },
        ),
        root: true,
        range: Some("*".into()),
    })
    .collect();
    f.store.apply_entry("fixture","{}","test",None,|tx| {
        let graph = json!({"pins":[],"requires":{"@example/persona":["@example/memory"]},"dependency_of":{}}).to_string();
        for state in ["active","ready","superseded"] {
            let closure = if state == "degraded" || state == "active" { json!(pins) } else { json!([]) };
            tx.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,install_pins) VALUES(?1,'install',?1,?2,'',2,?3)", params![state,closure.to_string(),graph])?;
        }
        tx.execute("INSERT INTO catalog_use VALUES('@example/persona','agent',?1,'prefrontal','auto','legacy')", [id])?;
        Ok(())
    }).unwrap();
    let reply = f.store.context_session(id, "fixed").unwrap();
    assert_eq!(
        reply["catalog_generations"],
        json!([{"generation_id":"active","state":"active"},{"generation_id":"ready","state":"ready"}])
    );
    assert_eq!(reply["pins"].as_array().unwrap().len(), 2);
    assert_eq!(reply["pins"][0]["name"], "@example/memory");
    assert_eq!(reply["pins"][1]["kind"], "persona");
    // No status record yet reads as null, never a guessed state.
    assert_eq!(reply["pins"][0]["status"], Value::Null);
    // A revocation reaches the pin in the same read. A revocation with no
    // compromise window blocks; a withdrawal is reported but doesn't block.
    f.store
        .apply_entry("fixture", "{}", "test", None, |tx| {
            tx.execute("UPDATE catalog_generation SET state='degraded' WHERE target='install' AND state='active'", [])?;
            for (name, state) in [("@example/memory", "revoked"), ("@example/persona", "withdrawn")] {
                let canonical = json!({"name":name,"version":"1.0.0","state":state,"published_at":"2026-10-01T00:00:00Z"}).to_string();
                tx.execute(
                    "INSERT INTO catalog_status(name,version,sequence,changed_at,published_at,signer_index,canonical,signature) VALUES(?1,'1.0.0',2,'2026-10-02T00:00:00Z','2026-10-01T00:00:00Z',0,?2,'')",
                    params![name, canonical],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let reply = f.store.context_session(id, "fixed").unwrap();
    assert_eq!(
        reply["pins"][0]["status"],
        json!({"state":"revoked","blocked":true})
    );
    assert_eq!(
        reply["pins"][1]["status"],
        json!({"state":"withdrawn","blocked":false})
    );
    let agent: Value = serde_json::from_slice(
        &f.store
            .agent_read("agent.resolve", json!({"agent_id":id}))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["agent"], agent["result"]);
    assert_eq!(reply["where"], json!(f.store.agent_where(id).unwrap()));
}

#[test]
fn memory_registration_combines_domain_and_name_carry_in_one_approval() {
    let f = Fixture::new();
    let id = "agent_0000000000000001";
    f.store.apply_entry("agent.cutover","{}","test",None,|tx|{
  tx.execute("DELETE FROM project_workspace WHERE project_id='pj-P'",[])?;
  tx.execute("DELETE FROM workspace_member WHERE project_id='pj-P'",[])?;
  tx.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES(?1,'Ada','','head','pj-P',1,1)",[id])?;
  tx.execute("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES(?1,'workspace','pj-P','ada','Ada',1)",[id])?;
  Ok(())
 }).unwrap();
    let request = RegisterRequest {
        project_id: Some("pj-P".into()),
        name: "Project".into(),
        workspace_id: Some("W".into()),
        domain: Some("@example/software".into()),
        ..Default::default()
    };
    let AgentPrecheck::Placement(plan) = f
        .store
        .precheck_agent_confirmation("register", json!(request), 700)
        .unwrap()
    else {
        panic!("approval required")
    };
    assert!(plan.summary.contains("Ada"));
    assert!(plan
        .summary
        .contains("set domain of project Project to @example/software"));
    assert!(plan.summary.chars().count() <= 200);
    assert_eq!(
        code(
            f.store
                .with_principal("direct")
                .register(request.clone())
                .unwrap_err()
        ),
        "operator_approval_stale"
    );
    assert_eq!(
        code(
            f.store
                .with_principal("direct")
                .with_confirmation(PlacementConfirmation::Approved(OperatorApproval::new(
                    plan.summary.clone(),
                )))
                .register_at(request.clone(), 700)
                .unwrap_err()
        ),
        "operator_approval_stale"
    );
    f.store
        .with_principal("direct")
        .with_confirmation(PlacementConfirmation::Approved(
            OperatorApproval::for_placement(plan),
        ))
        .register_at(request, 700)
        .unwrap();
    assert_eq!(
        f.store.context_project(&f.folder(), "fixed").unwrap()["domain"],
        "@example/software"
    );
    assert!(f
        .store
        .agent_claims(id)
        .unwrap()
        .iter()
        .any(|c| c.namespace_key == "W" && c.released_at_ms.is_none()));
}
