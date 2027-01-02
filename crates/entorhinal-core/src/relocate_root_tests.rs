use super::*;
use crate::{mutations::tests::Fixture, RemoveRootRequest};
use std::fs;

const PROJECT: &str = "pj-0123456789abcdef";

fn register(f: &Fixture, root: &str, bind: bool) {
    f.store
        .register(
            serde_json::from_value(json!({
                "projectId": PROJECT, "name": "Orchard", "roots": [root],
            }))
            .unwrap(),
        )
        .unwrap();
    if bind {
        f.store.bind_root(root, "operator").unwrap();
    }
}

fn request(from: &str, to: &str) -> Request {
    Request {
        project_id: PROJECT.into(),
        from_root: from.into(),
        to_root: to.into(),
        request_key: None,
        expected_registration_revision: None,
        confirm_token: None,
        actor: None,
    }
}

fn refuse<T>(result: Result<T, RegistryError>, expected: &str) -> Value {
    match result.err().expect("a refusal") {
        RegistryError::Domain { code, detail, .. } => {
            assert_eq!(code, expected);
            detail.unwrap_or(Value::Null)
        }
        error => panic!("expected {expected}, got {error}"),
    }
}

fn plan(f: &Fixture, req: Request) -> Plan {
    let Precheck::Ready(plan) = f.store.precheck_relocate_root(req).unwrap() else {
        panic!("expected a plan")
    };
    *plan
}

fn commit(f: &Fixture, plan: Plan) -> Commit {
    f.store
        .with_principal("test")
        .relocate_root(plan, 123, |_| Ok(()))
        .unwrap()
}

fn relocate(f: &Fixture, req: Request) -> Commit {
    commit(f, plan(f, req))
}

fn registration_revision(f: &Fixture, root: &str) -> String {
    f.store
        .enumerate(None)
        .unwrap()
        .projects
        .into_iter()
        .flat_map(|project| project.root_records.into_iter().flatten())
        .find(|record| record.root == root)
        .unwrap()
        .registration_revision
        .unwrap()
}

#[test]
fn relocate_root_revision_detects_same_tick_unbound_remove_and_readd() {
    let f = Fixture::new("relocate-revision-aba");
    let from = f.dir("orchard");
    let keep = f.dir("keep");
    let to = f.dir("orchard-2027");
    let writer = f.store.with_principal("test");
    writer
        .register_at(
            serde_json::from_value(
                json!({"projectId":PROJECT,"name":"Orchard","roots":[from,keep]}),
            )
            .unwrap(),
            10,
        )
        .unwrap();
    let mut req = request(&from, &to);
    let detail = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target",
    );
    req.confirm_token = detail["confirmToken"].as_str().map(str::to_owned);
    let old = registration_revision(&f, &from);
    f.store
        .remove_root(RemoveRootRequest {
            project_id: PROJECT.into(),
            root: from.clone(),
            actor: None,
        })
        .unwrap();
    writer
        .add_root_at(
            serde_json::from_value(json!({"projectId":PROJECT,"root":from})).unwrap(),
            10,
        )
        .unwrap();
    let new = registration_revision(&f, &from);
    assert_eq!(
        Revision::parse(&old).unwrap().1,
        Revision::parse(&new).unwrap().1,
        "same-tick unbound registration has an identical state hash"
    );
    let stale = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target_stale",
    );
    assert_eq!(stale["nowMatches"], false);
    req.expected_registration_revision = Some(old);
    let detail = refuse(f.store.precheck_relocate_root(req), "binding_stale");
    assert_eq!(detail, json!({"which":"fromRoot","root":from}));
}

#[test]
fn relocate_root_revision_rejects_unbound_to_bound_before_the_first_press() {
    let f = Fixture::new("relocate-revision-bound");
    let from = f.dir("orchard");
    let to = format!("{from}-2027");
    register(&f, &from, false);
    let mut req = request(&from, &to);
    req.expected_registration_revision = Some(registration_revision(&f, &from));
    f.store.bind_root(&from, "operator").unwrap();
    fs::rename(&from, &to).unwrap();
    let detail = refuse(f.store.precheck_relocate_root(req), "binding_stale");
    assert_eq!(detail, json!({"which":"fromRoot","root":from}));
}

#[test]
fn relocate_root_revision_and_confirmation_ignore_unrelated_project_and_agent_writes() {
    let f = Fixture::new("relocate-revision-unrelated");
    let from = f.dir("orchard");
    let to = f.dir("orchard-2027");
    register(&f, &from, false);
    let mut req = request(&from, &to);
    req.expected_registration_revision = Some(registration_revision(&f, &from));
    let initial = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target",
    );
    req.confirm_token = initial["confirmToken"].as_str().map(str::to_owned);
    f.store
        .register(
            serde_json::from_value(
                json!({"projectId":"pj-1111111111111111","name":from,"roots":[f.dir("isolated")]}),
            )
            .unwrap(),
        )
        .unwrap();
    f.store
        .apply_entry(
            "agent.update_tag",
            &json!({"agentId":"agent_0123456789abcdef","projectId":PROJECT,"tag":"sample"})
                .to_string(),
            "fixture",
            None,
            |_| Ok(()),
        )
        .unwrap();
    let checked = plan(&f, req.clone());
    f.store
        .apply_entry(
            "workspace.label",
            &json!({"projectId":PROJECT}).to_string(),
            "fixture",
            None,
            |_| Ok(()),
        )
        .unwrap();
    commit(&f, checked);
}

fn git_config(root: &str, repo: &str) {
    let git = Path::new(root).join(".git");
    fs::create_dir_all(&git).unwrap();
    fs::write(
        git.join("config"),
        format!("[remote \"origin\"]\nurl = https://github.com/orchard/{repo}.git\n"),
    )
    .unwrap();
}

#[test]
#[cfg(unix)]
fn relocate_root_source_matches_registered_path_without_following_symlink() {
    let f = Fixture::new("relocate-symlink");
    let from = f.dir("orchard");
    register(&f, &from, true);
    let to = format!("{from}-2027");
    fs::rename(&from, &to).unwrap();
    let other = f.dir("other-repository");
    git_config(&other, "other");
    std::os::unix::fs::symlink(other, &from).unwrap();
    let reply: Value =
        serde_json::from_slice(&relocate(&f, request(&format!("{from}/./"), &to)).reply).unwrap();
    assert_eq!(reply["result"]["fromRoot"], from);
    assert_eq!(reply["result"]["replacedRoots"], json!([from]));
}

#[test]
fn relocate_root_hard_refuses_different_repository_even_with_matching_checkout_token() {
    let f = Fixture::new("relocate-repository");
    let from = f.dir("orchard");
    git_config(&from, "first");
    register(&f, &from, true);
    f.store.db.with_conn_fenced(|tx| {
        tx.execute("UPDATE project_root SET root_key_kind='remote',root_key='orchard/first' WHERE canonical_root=?1", [&from])?;
        Ok(())
    }).unwrap();
    let to = format!("{from}-2027");
    fs::rename(&from, &to).unwrap();
    git_config(&to, "second");
    let mut req = request(&from, &to);
    req.confirm_token = Some("rel1:old".into());
    let detail = refuse(f.store.precheck_relocate_root(req), "different_repository");
    assert_eq!(
        detail,
        json!({"which":"toRoot","root":to,"oldRepository":"orchard/first","newRepository":"orchard/second"})
    );
}

#[test]
fn relocate_root_reclone_offline_requires_confirmation_and_does_not_create_repository_keys() {
    let f = Fixture::new("relocate-reclone");
    let from = f.dir("orchard");
    let to = f.dir("orchard-2027");
    git_config(&from, "source");
    git_config(&to, "source");
    register(&f, &from, true);
    fs::remove_dir_all(&from).unwrap();
    let mut req = request(&from, &to);
    let detail = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target",
    );
    assert_eq!(detail["reason"], "different_checkout");
    req.confirm_token = detail["confirmToken"].as_str().map(str::to_owned);
    relocate(&f, req);
    let (keys, shared): (i64, i64) = f.store.read(|conn| conn.query_row(
        "SELECT (SELECT count(*) FROM project_root_key), (SELECT count(*) FROM registry_journal WHERE op=?1 AND stream='shared')",
        [OP], |r| Ok((r.get(0)?, r.get(1)?)),
    )).unwrap();
    assert_eq!((keys, shared), (0, 0));
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn relocate_root_retires_container_and_binding_and_carries_only_the_same_repo_override() {
    let f = Fixture::new("relocate-derived");
    let from = f.dir("orchard");
    let to = f.dir("orchard-2027");
    let container = f.dir("worker-container");
    git_config(&from, "source");
    git_config(&to, "source");
    register(&f, &from, true);
    f.store.approve_root(&from, "operator").unwrap();
    f.store
        .set_owned_remotes(
            serde_json::from_value(json!({"root":from,"remotes":["origin"]})).unwrap(),
        )
        .unwrap();
    let source = f
        .store
        .enumerate(None)
        .unwrap()
        .projects
        .remove(0)
        .root_records
        .unwrap()
        .remove(0);
    let epoch = source.registration_epoch.unwrap();
    let incarnation = source.incarnation.unwrap().value;
    f.store.attach_derived_parent(serde_json::from_value(json!({
        "projectId":PROJECT,"root":from,"container":container,"registrationEpoch":epoch,"incarnation":incarnation,
    })).unwrap()).unwrap();
    let mut req = request(&from, &to);
    let detail = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target",
    );
    req.confirm_token = detail["confirmToken"].as_str().map(str::to_owned);
    relocate(&f, req);
    f.store
        .read(|conn| {
            assert_eq!(override_json(conn, &from)?, None);
            assert_eq!(override_json(conn, &to)?.as_deref(), Some("[\"origin\"]"));
            let parent_exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM derived_root_parent WHERE canonical_parent=?1)",
                [&container],
                |r| r.get(0),
            )?;
            assert!(!parent_exists);
            let retired: String = conn.query_row(
                "SELECT reason FROM retired_binding WHERE registration_epoch=?1",
                [&epoch],
                |r| r.get(0),
            )?;
            assert_eq!(retired, "removed");
            Ok(())
        })
        .unwrap();
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn relocate_root_refuses_missing_file_relative_and_symlink_destinations() {
    let f = Fixture::new("relocate-destination");
    let from = f.dir("orchard");
    register(&f, &from, true);
    let base = Path::new(&from).parent().unwrap();
    let missing = base.join("missing").to_str().unwrap().to_owned();
    let file = base.join("file").to_str().unwrap().to_owned();
    fs::write(&file, "not a directory").unwrap();
    let check = |path: &str, code| {
        let detail = refuse(f.store.precheck_relocate_root(request(&from, path)), code);
        assert_eq!(detail, json!({"which":"toRoot","root":path}));
    };
    check(&missing, "root_not_found");
    check(&file, "root_not_a_directory");
    check(
        &format!("{from}{sep}.{sep}", sep = std::path::MAIN_SEPARATOR),
        "not_canonical",
    );
    check(&from, "invalid_request");
    #[cfg(unix)]
    {
        let link = base.join("link").to_str().unwrap().to_owned();
        std::os::unix::fs::symlink(&from, &link).unwrap();
        check(&link, "not_canonical");
    }
}

#[test]
fn relocate_root_supplied_stale_token_refuses_even_when_target_now_matches() {
    let f = Fixture::new("relocate-now-matches");
    let from = f.dir("orchard");
    let to = f.dir("orchard-2027");
    register(&f, &from, true);
    let mut req = request(&from, &to);
    let initial = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target",
    );
    req.confirm_token = initial["confirmToken"].as_str().map(str::to_owned);
    fs::rename(&to, f.root.join("original-target")).unwrap();
    fs::create_dir(&to).unwrap();
    let changed = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target_stale",
    );
    assert_eq!(changed["nowMatches"], false);
    assert_ne!(changed["confirmToken"], initial["confirmToken"]);
    fs::remove_dir(&to).unwrap();
    fs::rename(&from, &to).unwrap();
    let matched = refuse(
        f.store.precheck_relocate_root(req),
        "different_target_stale",
    );
    assert_eq!(matched["nowMatches"], true);
    assert!(matched.get("confirmToken").is_none());
}

#[test]
fn relocate_root_unbound_source_requires_token_and_replays_with_source_and_target_gone() {
    let f = Fixture::new("relocate-cached");
    let from = f.dir("orchard");
    let to = format!("{from}-2027");
    register(&f, &from, false);
    fs::rename(&from, &to).unwrap();
    let mut req = request(&from, &to);
    req.request_key = Some("relocate-req-1".into());
    let detail = refuse(
        f.store.precheck_relocate_root(req.clone()),
        "different_target",
    );
    assert_eq!(detail["reason"], "source_unverified");
    req.confirm_token = detail["confirmToken"].as_str().map(str::to_owned);
    let success = relocate(&f, req.clone());
    fs::remove_dir(&to).unwrap();
    let Precheck::Cached(replay) = f.store.precheck_relocate_root(req.clone()).unwrap() else {
        panic!("expected cached reply")
    };
    assert_eq!(success.reply, replay);
    req.confirm_token = None;
    refuse(f.store.precheck_relocate_root(req), "request_key_conflict");
}

#[test]
fn relocate_root_operator_approval_cannot_commit_a_changed_target() {
    let f = Fixture::new("relocate-approval-drift");
    let from = f.dir("orchard");
    let to = format!("{from}-2027");
    register(&f, &from, true);
    fs::rename(&from, &to).unwrap();
    let checked = plan(&f, request(&from, &to));
    fs::rename(&to, f.root.join("original-target")).unwrap();
    fs::create_dir(&to).unwrap();
    refuse(
        f.store
            .with_principal("test")
            .relocate_root(checked, 123, |_| Ok(())),
        "operator_approval_stale",
    );
    assert_eq!(f.store.enumerate(None).unwrap().projects[0].roots, [from]);
}

#[test]
fn relocate_root_history_caps_deduplicates_and_strips_current_root() {
    let req = request("/work/orchard", "/work/orchard-2027");
    let old: Vec<_> = (0..20).map(|i| format!("/work/old-{i}")).collect();
    let rows = merge_history(
        old.clone(),
        vec![req.to_root.clone(), old[5].clone(), old[16].clone()],
        &req,
    );
    assert_eq!(rows.len(), 16);
    assert_eq!(
        rows[..13],
        old[6..20]
            .iter()
            .filter(|v| *v != &old[16])
            .cloned()
            .collect::<Vec<_>>()
    );
    assert_eq!(rows[13..], [old[5].clone(), old[16].clone(), req.from_root]);
    assert_eq!(
        merge_history(
            vec![],
            vec!["/work/a".into()],
            &request("/work/b", "/work/a")
        ),
        ["/work/b"]
    );
}

#[test]
fn relocate_root_rewrites_open_session_prefixes_but_not_nested_registrations() {
    let f = Fixture::new("relocate-sessions");
    let from = f.dir("orchard");
    let nested = f.dir("orchard/web");
    let to = format!("{from}-2027");
    register(&f, &from, true);
    let worker_path = Path::new(&from)
        .join("apps")
        .join("worker")
        .to_str()
        .unwrap()
        .to_owned();
    let nested_path = Path::new(&nested)
        .join("worker")
        .to_str()
        .unwrap()
        .to_owned();
    f.store.db.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO project_root(canonical_root,project_id,added_at) VALUES (?1,?2,1)", params![nested,PROJECT])?;
        tx.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES ('agent_0123456789abcdef','ORCHARD','worker','head',?1,1,1)", [PROJECT])?;
        for (id, root, ended) in [("open",worker_path.as_str(),None), ("nested",&nested_path,None), ("ended",&from,Some(2_i64)), ("unlocated","",None)] {
            tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,registered_by,registered_at_ms,project_root,ended_at_ms) VALUES ('runner',?1,'agent_0123456789abcdef','codex',?1,'host',1,?2,?3)", params![id,root,ended])?;
        }
        Ok(())
    }).unwrap();
    fs::rename(&from, &to).unwrap();
    let (tx_notify, rx_notify) = std::sync::mpsc::channel();
    f.store
        .set_session_change_listener(std::sync::Arc::new(move |changes| {
            let _ = tx_notify.send(changes);
        }));
    let checked = plan(&f, request(&from, &to));
    assert_eq!(checked.busy_inputs().sessions.len(), 2);
    let success: Value = serde_json::from_slice(&commit(&f, checked).reply).unwrap();
    assert_eq!(
        rx_notify.try_recv().unwrap(),
        crate::SessionChanges {
            keys: vec![crate::SessionChangeKey {
                agent_id: "agent_0123456789abcdef".into(),
                harness: "codex".into(),
                session_id: "open".into(),
            }],
            resync_agent: None,
        }
    );
    assert!(rx_notify.try_recv().is_err());
    let rewritten = Path::new(&to)
        .join("apps")
        .join("worker")
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        success["result"]["affectedAgents"],
        json!([{
            "agentId":"agent_0123456789abcdef", "name":"ORCHARD", "sessionRoots":[{"from":worker_path,"to":rewritten}],
        }])
    );
    assert_eq!(success["result"]["project"]["roots"], json!([to, nested]));
    let rows = f
        .store
        .read(|conn| {
            conn.prepare("SELECT project_root FROM session_binding ORDER BY ref")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(rows, [from, nested_path, rewritten, String::new()]);
}

#[test]
fn relocate_root_replays_all_projections_and_remove_and_adopt_clear_history() {
    let f = Fixture::new("relocate-history");
    let from = f.dir("orchard");
    let keep = f.dir("keep");
    let first = format!("{from}-2027");
    let second = format!("{from}-2028");
    register(&f, &from, true);
    f.store
        .add_root(serde_json::from_value(json!({"projectId":PROJECT,"root":keep})).unwrap())
        .unwrap();
    fs::rename(&from, &first).unwrap();
    relocate(&f, request(&from, &first));
    fs::rename(&first, &second).unwrap();
    relocate(&f, request(&first, &second));
    assert!(f.store.verify().unwrap().ok);
    let before = serde_json::to_value(f.store.enumerate(None).unwrap()).unwrap();
    f.store.rebuild().unwrap();
    assert_eq!(
        serde_json::to_value(f.store.enumerate(None).unwrap()).unwrap(),
        before
    );
    let record = before["projects"][0]["rootRecords"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["root"] == second)
        .unwrap();
    assert_eq!(record["replacedRoots"], json!([from, first]));
    f.store
        .remove_root(RemoveRootRequest {
            project_id: PROJECT.into(),
            root: second.clone(),
            actor: None,
        })
        .unwrap();
    assert!(f
        .store
        .read(|conn| replaced_roots(conn, &second))
        .unwrap()
        .is_empty());
    assert!(f.store.verify().unwrap().ok);

    let moved = format!("{keep}-moved");
    f.store.bind_root(&keep, "operator").unwrap();
    fs::rename(&keep, &moved).unwrap();
    let mut req = request(&keep, &moved);
    req.request_key = Some("adopt-retry".into());
    relocate(&f, req);
    assert_eq!(
        f.store.read(|conn| replaced_roots(conn, &moved)).unwrap(),
        [keep]
    );
    let old = "11111111111111111111111111111111";
    let new = "22222222222222222222222222222222";
    f.store.check_store_origin(Some(old), 198).unwrap();
    f.store.check_store_origin(Some(new), 199).unwrap();
    f.store.adopt_store(new, false, 200).unwrap();
    assert!(f
        .store
        .read(|conn| replaced_roots(conn, &moved))
        .unwrap()
        .is_empty());
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn relocate_root_prompt_uses_shorter_wording_to_keep_both_leaf_names() {
    let f = Fixture::new("deep-summary");
    let from = f.dir("orchard-primary");
    let to = format!("{from}-relocated");
    register(&f, &from, true);
    fs::rename(&from, &to).unwrap();
    let mut plan = plan(&f, request(&from, &to));
    // Keep the summary budget independent of the host's scratch directory.
    plan.request.from_root = "/base/users/workspace/clients/north-region/orchard-primary".into();
    plan.request.to_root = format!("{}-relocated-2027-ext0000", plan.request.from_root);
    let suffix = "; on ‹fixture›, asked from ‹phone›";
    let summary = plan.summary(suffix).unwrap();
    assert!(
        summary.chars().count() <= crate::agent::OPERATOR_SUMMARY_LIMIT,
        "summary exceeded limit ({}): {summary}",
        summary.chars().count()
    );
    assert!(
        summary.starts_with("Update and approve \"Orchard\" from \""),
        "unexpected prefix: {summary}"
    );
    assert!(summary.contains("orchard-primary"), "{summary}");
    assert!(
        summary.contains("orchard-primary-relocated-2027-ext0000"),
        "{summary}"
    );
    assert!(summary.ends_with(suffix), "{summary}");
}

#[test]
fn register_session_keeps_relocated_root_against_stale_reregistration() {
    let f = Fixture::new("stale-reregister");
    let first = f.dir("orchard");
    let second = format!("{first}-v2");
    let third = format!("{first}-v3");
    let unrelated = f.dir("other-repo");
    register(&f, &first, true);
    let agent = "agent_0123456789abcdef";
    f.store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms)
                 VALUES (?1,'ORCHARD','orchard','head',?2,1,1)",
                params![agent, PROJECT],
            )?;
            Ok(())
        })
        .unwrap();

    let reg = |ref_kind: &'static str,
               session_ref: &'static str,
               harness: &'static str,
               session_id: &'static str,
               root: Option<&str>,
               now_ms: i64| {
        f.store
            .register_session(&crate::SessionRegistration {
                agent_id: agent,
                ref_kind,
                session_ref,
                harness,
                session_id,
                project_root: root,
                registered_by: "orchestrator",
                now_ms,
                runner: Some("broca"),
                role: None,
                network: None,
            })
            .unwrap()
    };

    let sub_first = Path::new(&first).join("pkg").to_str().unwrap().to_owned();
    let sub_second = Path::new(&second).join("pkg").to_str().unwrap().to_owned();
    let sub_third = Path::new(&third).join("pkg").to_str().unwrap().to_owned();

    reg(
        "broca-session",
        "exact-ref",
        "broca",
        "s-exact",
        Some(&first),
        10,
    );
    reg(
        "broca-session",
        "sub-ref",
        "broca",
        "s-sub",
        Some(&sub_first),
        11,
    );
    reg(
        "opencode-session",
        "host-ref",
        "opencode",
        "s-host",
        Some(&first),
        12,
    );

    // Relocate first -> second -> third, then re-register a fresh project at `first`.
    fs::rename(&first, &second).unwrap();
    relocate(&f, request(&first, &second));
    fs::rename(&second, &third).unwrap();
    relocate(&f, request(&second, &third));
    fs::create_dir_all(&first).unwrap();
    f.store
        .register(serde_json::from_value(json!({"name": "ReusedPath", "roots": [first]})).unwrap())
        .unwrap();

    // Stale re-registrations naming either replaced path keep the relocated root.
    let exact = reg(
        "broca-session",
        "exact-ref",
        "broca",
        "s-exact",
        Some(&first),
        20,
    );
    assert_eq!(exact.project_root.as_deref(), Some(third.as_str()));
    let exact_mid = reg(
        "broca-session",
        "exact-ref",
        "broca",
        "s-exact",
        Some(&second),
        21,
    );
    assert_eq!(exact_mid.project_root.as_deref(), Some(third.as_str()));

    // Subpaths under either replaced predecessor keep their relocated subpath.
    let sub_old = reg(
        "broca-session",
        "sub-ref",
        "broca",
        "s-sub",
        Some(&sub_first),
        22,
    );
    assert_eq!(sub_old.project_root.as_deref(), Some(sub_third.as_str()));
    let sub_mid = reg(
        "broca-session",
        "sub-ref",
        "broca",
        "s-sub",
        Some(&sub_second),
        23,
    );
    assert_eq!(sub_mid.project_root.as_deref(), Some(sub_third.as_str()));

    // Same-runner host-kind migration carrying the stale path also keeps the relocated root.
    let migrated = reg(
        "opencode2-session",
        "host-ref-v2",
        "opencode2",
        "s-host",
        Some(&first),
        24,
    );
    assert_eq!(migrated.project_root.as_deref(), Some(third.as_str()));

    // A genuinely unrelated folder is not a replaced predecessor and still updates.
    let updated = reg(
        "broca-session",
        "exact-ref",
        "broca",
        "s-exact",
        Some(&unrelated),
        25,
    );
    assert_eq!(updated.project_root.as_deref(), Some(unrelated.as_str()));
}
