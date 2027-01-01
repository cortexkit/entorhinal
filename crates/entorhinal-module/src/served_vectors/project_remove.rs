use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    project_remove::{
        MERGE, MERGE_PREVIEW, PROJECT, PROJECT_PREVIEW, RECEIPTS, REMOVALS, WORKSPACE,
        WORKSPACE_PREVIEW,
    },
};
use std::sync::Mutex;

const PROJECT_ID: &str = "pj-remove-sample";
const WORKSPACE_ID: &str = "wk-remove-sample";
const PHONE: RouteKey = (947, 1);
const APP: RouteKey = (948, 1);
const UNPAIRED: RouteKey = (949, 1);
const CLAIMED: RouteKey = (950, 1);
const FLOW: RouteKey = (951, 1);
const MC: RouteKey = (952, 1);
const DIR: &str = "project-remove-v1";

fn bind(
    fixture: &Fixture,
    route: RouteKey,
    principal: &str,
    scope: Option<&subc_protocol::scope::ScopeStamp>,
) {
    fixture.handler.route_admissions().insert(
        route,
        RouteAdmission::from_bind(Some(reserved(principal)), scope),
    );
}

#[tokio::test]
async fn project_removal_owners_are_bound_not_ignored() {
    let (f, _) = setup("owner-aware-preview", false).await;
    let preview = f
        .success(DIRECT, PROJECT_PREVIEW, json!({"project_id":PROJECT_ID}))
        .await;
    let outcome = f
        .outcome(
            DIRECT,
            PROJECT,
            json!({"project_id":PROJECT_ID,"plan_digest":preview["plan_digest"],
                "request_key":"owner-aware","owners":[]}),
        )
        .await;
    assert_eq!(refusal(outcome)["code"], "operator_approval_stale");
}

#[tokio::test]
async fn project_removal_owners_decline_and_rename_leave_no_receipt() {
    let (f, confirm) = setup("owner-aware-decline", false).await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let author = "ab".repeat(16);
    store.learn_verified_self_author(&author, 700).unwrap();
    name_local_for_removal(&store, &author, "Studio");
    let owners = json!([{"computer":author,"module":"magic-context","scope":"all_computers",
        "shared_with":[author],"review_digest":"d".repeat(64),"selected":[]}]);
    let params = json!({"project_id":PROJECT_ID,"owners":owners});
    let preview = f.success(DIRECT, PROJECT_PREVIEW, params.clone()).await;
    assert_eq!(preview["operator_summary"], "Remove project \"Sample project\" and delete 0 selected groups: 0 on all computers (‹Studio›)");
    let mut request = params.clone();
    request["plan_digest"] = preview["plan_digest"].clone();
    request["request_key"] = json!("confirm-owner-removal");
    confirm
        .decline
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        refusal(f.outcome(DIRECT, PROJECT, request.clone()).await)["code"],
        "operator_declined"
    );
    assert_eq!(
        f.success(DIRECT, RECEIPTS, json!({})).await["receipts"],
        json!([])
    );
    assert_eq!(store.enumerate(None).unwrap().projects.len(), 1);

    let other = store.clone();
    *confirm.on_confirm.lock().unwrap() = Some(Box::new(move || {
        name_local_for_removal(&other, &author, "Studio Renamed");
    }));
    assert_eq!(
        refusal(f.outcome(DIRECT, PROJECT, request.clone()).await)["code"],
        "operator_approval_stale"
    );
    assert_eq!(store.project_removal_receipt_head().unwrap(), 0);
    assert_eq!(store.enumerate(None).unwrap().projects.len(), 1);

    request["plan_digest"] =
        f.success(DIRECT, PROJECT_PREVIEW, params).await["plan_digest"].clone();
    let removed = f.success(DIRECT, PROJECT, request.clone()).await;
    let receipt = store
        .project_removal_receipt(removed["removal_id"].as_str().unwrap(), None)
        .unwrap();
    assert!(receipt.owners[0].selected.is_empty());
    let mut changed = request.clone();
    changed["plan_digest"] = json!("0".repeat(64));
    assert_eq!(
        refusal(f.outcome(DIRECT, PROJECT, changed).await)["code"],
        "request_key_conflict"
    );
    assert_eq!(f.success(DIRECT, PROJECT, request).await, removed);
}

fn name_local_for_removal(store: &RegistryStore, author: &str, name: &str) {
    store
        .apply_entry("fixture.name", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT OR REPLACE INTO member_name(author,display_name) VALUES(?1,?2)",
                [author, name],
            )?;
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn project_remove_phone_is_admitted() {
    let fixture = Fixture::new("project-remove-phone").await;
    bind(
        &fixture,
        PHONE,
        "callosum",
        Some(&crate::tests::phone_stamp(None)),
    );
    let outcome = fixture
        .outcome(
            PHONE,
            "project.remove",
            json!({"project_id":"pj-vector-served-project","plan_digest":"0".repeat(64),"request_key":"phone-remove"}),
        )
        .await;
    assert_eq!(refusal(outcome)["code"], "operator_approval_stale");
}

#[derive(Default)]
struct Confirm {
    calls: Mutex<Vec<(RouteKey, Option<String>, String)>>,
    on_confirm: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    decline: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl OperatorConfirmer for Confirm {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.record(summary, route, None)
    }

    async fn confirm_operation(
        &self,
        summary: &str,
        route: RouteKey,
        method: &str,
    ) -> Result<(), OperatorConfirmError> {
        self.record(summary, route, Some(method.into()))
    }
}

impl Confirm {
    fn record(
        &self,
        summary: &str,
        route: RouteKey,
        op: Option<String>,
    ) -> Result<(), OperatorConfirmError> {
        self.calls.lock().unwrap().push((route, op, summary.into()));
        if self
            .decline
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(OperatorConfirmError::Declined);
        }
        if let Some(task) = self.on_confirm.lock().unwrap().take() {
            task();
        }
        Ok(())
    }
}

async fn setup(label: &str, placed: bool) -> (Fixture, Arc<Confirm>) {
    let confirm = Arc::new(Confirm::default());
    let fixture = Fixture::empty(label, confirm.clone());
    fixture.settle_startup_jobs().await;
    fixture
        .handler
        .health
        .origin
        .set_daemon(Some("ab".repeat(16)));
    seed_project_without_local_checkout(
        &fixture.handler,
        PROJECT_ID,
        "Sample project",
        placed.then_some(WORKSPACE_ID),
    );
    fixture.handler.with_store(|store| {
        // Removal digests cover registration timestamps. Keep fixture identities
        // independent of when the recording runs.
        store.apply_entry("fixture.clock", "{}", "fixture", None, |tx| {
            tx.execute_batch("UPDATE project SET created_at=700,updated_at=700; UPDATE workspace SET created_at=700,updated_at=700;")
        })?;
        Ok(())
    }).unwrap();
    bind(&fixture, APP, "callosum", Some(&crate::tests::app_stamp()));
    bind(
        &fixture,
        PHONE,
        "callosum",
        Some(&crate::tests::phone_stamp(None)),
    );
    bind(&fixture, MC, "magic-context", None);
    bind(&fixture, UNPAIRED, "callosum", None);
    let mut claimed = crate::tests::app_stamp();
    claimed.attributes.federated.as_mut().unwrap().remote_claim =
        Some(subc_protocol::scope::RemoteClaim::agent(HEAD));
    bind(&fixture, CLAIMED, "callosum", Some(&claimed));
    let mut flow = crate::tests::phone_stamp(None);
    flow.attributes.flow_id = Some("sample-flow".into());
    bind(&fixture, FLOW, "callosum", Some(&flow));
    (fixture, confirm)
}

#[derive(Default)]
struct Records(Vec<String>);

impl Records {
    async fn call(
        &mut self,
        fixture: &Fixture,
        route: RouteKey,
        case: &str,
        method: &str,
        request: Value,
    ) -> (Value, String) {
        let reply = match fixture.outcome(route, method, request.clone()).await {
            HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
            failure => refusal(failure).to_string(),
        };
        let caller = match route {
            DIRECT => "local-desktop",
            APP => "paired-desktop",
            PHONE => "paired-phone",
            MC => "magic-context",
            UNPAIRED => "unpaired",
            CLAIMED => "claimed",
            FLOW => "flow",
            CORE => "prefrontal",
            _ => "reader",
        };
        self.0.push(format!(
            "  {{\"case\":{},\"caller\":{},\"method\":{},\"request\":{request},\"reply\":{reply}}}",
            json!(case),
            json!(caller),
            json!(method)
        ));
        (serde_json::from_str(&reply).unwrap(), reply)
    }
}

fn project_request(preview: &Value, key: &str) -> Value {
    json!({"project_id":PROJECT_ID,"request_key":key,"plan_digest":preview["result"]["plan_digest"]})
}

fn workspace_request(preview: &Value, key: &str) -> Value {
    json!({"workspace_id":WORKSPACE_ID,"request_key":key,"plan_digest":preview["result"]["plan_digest"]})
}

#[tokio::test]
async fn project_remove_served_vectors_and_recovery() {
    let mut records = Records::default();
    for (caller, label) in [
        (DIRECT, "local"),
        (APP, "paired-desktop"),
        (PHONE, "paired-phone"),
    ] {
        let (f, confirm) = setup(label, true).await;
        let (project, _) = records
            .call(
                &f,
                caller,
                "placed-project",
                PROJECT_PREVIEW,
                json!({"project_id":PROJECT_ID}),
            )
            .await;
        assert_eq!(project["result"]["workspace"]["workspace_id"], WORKSPACE_ID);
        assert_eq!(project["result"]["shared"], false);
        assert_eq!(
            project["result"]["computers"],
            json!([{"machine_id":"ab".repeat(16),"folders":0}])
        );
        let params = project_request(&project, "remove-project");
        let (reply, bytes) = records
            .call(&f, caller, "remove-project", PROJECT, params.clone())
            .await;
        assert_eq!(reply["result"]["project_id"], PROJECT_ID);
        assert_eq!(reply["result"]["workspace_id"], WORKSPACE_ID);
        assert_eq!(reply["result"].as_object().unwrap().len(), 3);
        let (_, retry) = records
            .call(&f, caller, "repeat-after-lost-reply", PROJECT, params)
            .await;
        assert_eq!(retry, bytes);
        let (list, _) = records
            .call(
                &f,
                caller,
                "enumerate-after-lost-reply",
                "enumerate",
                json!({}),
            )
            .await;
        assert_eq!(list["result"]["projects"], json!([]));
        assert_eq!(list["result"]["workspaces"][0]["workspaceId"], WORKSPACE_ID);
        let (workspace, _) = records
            .call(
                &f,
                caller,
                "empty-workspace",
                WORKSPACE_PREVIEW,
                json!({"workspace_id":WORKSPACE_ID}),
            )
            .await;
        assert_eq!(workspace["result"]["projects_total"], 0);
        let (reply, _) = records
            .call(
                &f,
                caller,
                "remove-empty-workspace",
                WORKSPACE,
                workspace_request(&workspace, "remove-workspace"),
            )
            .await;
        assert_eq!(reply["result"]["projects_unplaced"], 0);
        let calls = confirm.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls
            .iter()
            .all(|(route, _, summary)| *route == caller
                && summary.contains("Folders and files stay.")));
        assert_eq!(calls[0].1.as_deref(), (caller == PHONE).then_some(PROJECT));
        assert_eq!(
            calls[1].1.as_deref(),
            (caller == PHONE).then_some(WORKSPACE)
        );
        assert_eq!(calls[0].2.contains("asked from"), caller == APP);
    }

    let (f, _) = setup("unplace-workspace", true).await;
    let (workspace, _) = records
        .call(
            &f,
            READER,
            "workspace-with-projects",
            WORKSPACE_PREVIEW,
            json!({"workspace_id":WORKSPACE_ID}),
        )
        .await;
    assert_eq!(workspace["result"]["projects_total"], 1);
    let (reply, _) = records
        .call(
            &f,
            DIRECT,
            "remove-workspace-unplaces-project",
            WORKSPACE,
            workspace_request(&workspace, "remove-workspace"),
        )
        .await;
    assert_eq!(reply["result"]["projects_unplaced"], 1);
    let (project, _) = records
        .call(
            &f,
            READER,
            "unplaced-project",
            PROJECT_PREVIEW,
            json!({"project_id":PROJECT_ID}),
        )
        .await;
    assert!(project["result"].get("workspace").is_none());
    let (reply, _) = records
        .call(
            &f,
            DIRECT,
            "remove-unplaced-project",
            PROJECT,
            project_request(&project, "remove-unplaced"),
        )
        .await;
    assert!(reply["result"].get("workspace_id").is_none());
    let (feed, _) = records
        .call(&f, MC, "project-removals", REMOVALS, json!({"limit":1}))
        .await;
    assert_eq!(feed["result"]["removals"][0]["project_id"], PROJECT_ID);
    let (page, _) = records
        .call(
            &f,
            MC,
            "project-removals-next-page",
            REMOVALS,
            json!({"after_seq":feed["result"]["next_after_seq"]}),
        )
        .await;
    assert_eq!(page["result"]["removals"], json!([]));
    published_file(DIR, "standalone.json", records.0);
}

#[tokio::test]
async fn project_remove_refusal_vectors() {
    let mut records = Records::default();
    let (f, confirm) = setup("removal-refusals", true).await;
    drop(f.snapshot());
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
    let (preview, _) = records
        .call(
            &f,
            READER,
            "before-agent-created",
            PROJECT_PREVIEW,
            json!({"project_id":PROJECT_ID}),
        )
        .await;
    let request = project_request(&preview, "refused");
    for (route, label, code) in [
        (UNPAIRED, "unpaired", "caller_forbidden"),
        (CLAIMED, "agent-claimed", "caller_forbidden"),
        (FLOW, "flow-scoped", "flow_scope_not_admitted"),
        (CORE, "prefrontal", "caller_forbidden"),
    ] {
        let (reply, _) = records
            .call(&f, route, label, PROJECT, request.clone())
            .await;
        assert_eq!(reply["code"], code);
    }
    let mut unknown = request.clone();
    unknown["successor_project_id"] = json!("pj-not-allowed");
    let (reply, _) = records
        .call(&f, DIRECT, "no-merge-member", PROJECT, unknown)
        .await;
    assert_eq!(reply["code"], "invalid_params");
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert_eq!(
        refusal(
            f.outcome(DIRECT, "remove", json!({"projectId":PROJECT_ID}))
                .await
        )["code"],
        "unknown_method"
    );

    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    *confirm.on_confirm.lock().unwrap() = Some(Box::new(move || {
        store.with_principal("reserved:prefrontal").agent_mutation_with_id(
            "agent.create", json!({"role":"head","name":"Live head","tag":"Lead","project_id":PROJECT_ID,"request_key":"head"}), 700, Some(HEAD),
        ).unwrap();
    }));
    let (reply, _) = records
        .call(&f, PHONE, "stale-after-agent-created", PROJECT, request)
        .await;
    assert_eq!(reply["code"], "operator_approval_stale");
    let (project, _) = records
        .call(
            &f,
            READER,
            "project-bound",
            PROJECT_PREVIEW,
            json!({"project_id":PROJECT_ID}),
        )
        .await;
    assert_eq!(project["code"], "bound_by_live_agent");
    assert_eq!(project["detail"]["agent_ids"], json!([HEAD]));
    assert_eq!(
        project["detail"]["agents"],
        json!([{"agent_id":HEAD,"name":"Live head"}])
    );
    assert_eq!(project["message"], "Live head still works on this project. Move or retire Live head before removing the project.");
    let (workspace, _) = records
        .call(
            &f,
            READER,
            "workspace-bound",
            WORKSPACE_PREVIEW,
            json!({"workspace_id":WORKSPACE_ID}),
        )
        .await;
    assert_eq!(workspace["code"], "bound_by_live_agent");
    assert_eq!(workspace["detail"]["agent_ids"], json!([HEAD]));
    assert_eq!(confirm.calls.lock().unwrap().len(), 1);

    let (f, confirm) = setup("removal-with-job", true).await;
    let (preview, _) = records
        .call(
            &f,
            PHONE,
            "before-folder-job",
            PROJECT_PREVIEW,
            json!({"project_id":PROJECT_ID}),
        )
        .await;
    let request = project_request(&preview, "remove-during-folder-job");
    f.handler.with_store(|store| {
        store.apply_entry("fixture.folder_jobs", "{}", "fixture", None, |tx| {
            tx.execute_batch("INSERT INTO project_folder_job(job_id,request_key,request_digest,parent,parent_file_id,name,status,target_workspace_id,target_project_id) VALUES
                ('job-project','job-project','digest','/folder','identity','project','{\"state\":\"cloning\"}','wk-remove-sample','pj-remove-sample'),
                ('job-workspace','job-workspace','digest','/folder','identity','new','{\"state\":\"preparing\"}','wk-remove-sample',NULL)")
        })?;
        Ok(())
    }).unwrap();
    let (project, _) = records
        .call(&f, PHONE, "project-folder-job", PROJECT, request)
        .await;
    assert_eq!(project["code"], "folder_job_running");
    assert_eq!(project["detail"]["job_ids"], json!(["job-project"]));
    let (workspace, _) = records
        .call(
            &f,
            READER,
            "workspace-folder-job",
            WORKSPACE_PREVIEW,
            json!({"workspace_id":WORKSPACE_ID}),
        )
        .await;
    assert_eq!(workspace["code"], "folder_job_running");
    assert_eq!(workspace["detail"]["job_ids"], json!(["job-workspace"]));
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert_eq!(
        refusal(f.outcome(READER, REMOVALS, json!({})).await)["code"],
        "caller_forbidden"
    );
    published_file(DIR, "refusals.json", records.0);
}

#[tokio::test]
async fn project_remove_names_an_archived_fonso_and_retirement_keeps_its_archive() {
    let (f, _) = setup("removal-with-archived-fonso", true).await;
    drop(f.snapshot());
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    store.with_principal("reserved:prefrontal").agent_mutation_with_id(
        "agent.create", json!({"role":"head","name":"quinn","tag":"Lead","project_id":PROJECT_ID,"request_key":"head"}), 700, Some(HEAD),
    ).unwrap();
    let archive_id = "ab".repeat(16);
    store.apply_entry("fixture", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms,kind,archive_id)
            VALUES('archive-cut',?1,'source','archive','released','[]',1,1,1,700,700,'archive',?2)", params![HEAD,archive_id])?;
        Ok(())
    }).unwrap();
    let record = json!({"v":1,"gen":2,"holder":{"kind":"archive","archive_id":archive_id},"holder_ep":0,"writer":"aa".repeat(16),"forced":false});
    store
        .record_hub_kv(
            &format!("residence.{HEAD}"),
            1,
            Some((b"verified-archive", Some(&record))),
            700,
        )
        .unwrap();

    let args = json!({"project_id":PROJECT_ID});
    let error = refusal(f.outcome(READER, PROJECT_PREVIEW, args.clone()).await);
    assert_eq!(error["code"], "bound_by_live_agent");
    assert_eq!(
        error["detail"],
        json!({"agent_ids":[HEAD],"agents":[{"agent_id":HEAD,"name":"quinn","state":"archived"}]})
    );
    assert_eq!(
        error["message"],
        "quinn is archived and still belongs to this project. Bring it back or retire it first."
    );
    let archived = store.archive_checkpoint(&archive_id).unwrap().unwrap();
    let retire = f
        .outcome(
            DIRECT,
            "agent.dispose",
            json!({"agent_id":HEAD,"request_key":"retire-archived"}),
        )
        .await;
    assert!(matches!(retire, HandlerOutcome::Response(_)), "{retire:?}");
    assert_eq!(
        store
            .archive_checkpoint(&archive_id)
            .unwrap()
            .unwrap()
            .cut_id,
        archived.cut_id
    );
    assert!(matches!(
        f.outcome(READER, PROJECT_PREVIEW, args).await,
        HandlerOutcome::Response(_)
    ));
}

#[tokio::test]
async fn project_remove_merge_rechecks_the_successor_and_confirms_on_phone() {
    let (f, confirm) = setup("merge-successor-changes", true).await;
    let into = "pj-merge-destination";
    seed_project_without_local_checkout(&f.handler, into, "Destination", None);
    let params = json!({"project_id":PROJECT_ID,"into_project_id":into});
    let preview = f.success(PHONE, MERGE_PREVIEW, params.clone()).await;
    assert!(preview.get("workspace").is_none());
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    *confirm.on_confirm.lock().unwrap() = Some(Box::new(move || {
        store
            .apply_entry("fixture.rename", "{}", "fixture", None, |tx| {
                tx.execute(
                    "UPDATE project SET name='Renamed destination' WHERE project_id=?1",
                    [into],
                )?;
                Ok(())
            })
            .unwrap();
    }));
    let request = json!({"project_id":PROJECT_ID,"into_project_id":into,"plan_digest":preview["plan_digest"],"request_key":"merge-stale"});
    assert_eq!(
        refusal(f.outcome(PHONE, MERGE, request).await)["code"],
        "operator_approval_stale"
    );
    let preview = f.success(PHONE, MERGE_PREVIEW, params).await;
    let request = json!({"project_id":PROJECT_ID,"into_project_id":into,"plan_digest":preview["plan_digest"],"request_key":"merge-current"});
    let receipt = f.success(PHONE, MERGE, request).await;
    assert_eq!(receipt["project_id"], PROJECT_ID);
    assert_eq!(receipt["into_project_id"], into);
    let feed = f.success(MC, REMOVALS, json!({})).await;
    assert_eq!(
        feed["removals"],
        json!([{"seq":receipt["generation"],"project_id":PROJECT_ID,"merged_into":into}])
    );
    let calls = confirm.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, PHONE);
    assert_eq!(calls[1].1.as_deref(), Some(MERGE));
    assert!(calls[1].2.contains("Sample project") && calls[1].2.contains("Renamed destination"));
}

#[tokio::test]
async fn project_remove_workspace_digest_covers_projects_past_display_cap() {
    let (f, confirm) = setup("removal-project-display-cap", true).await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    store
        .apply_entry("fixture.workspace_projects", "{}", "fixture", None, |tx| {
            for n in 0..201 {
                let id = format!("pj-cap-{n:03}");
                tx.execute("INSERT INTO project(project_id,name) VALUES(?1,?1)", [&id])?;
                tx.execute(
                    "INSERT INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)",
                    [&id, WORKSPACE_ID],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let request = json!({"workspace_id":WORKSPACE_ID});
    let before = f.success(READER, WORKSPACE_PREVIEW, request.clone()).await;
    assert_eq!(before["projects_total"], 202);
    assert_eq!(before["projects"].as_array().unwrap().len(), 200);
    store
        .apply_entry("fixture.change_tail", "{}", "fixture", None, |tx| {
            tx.execute(
                "DELETE FROM project_workspace WHERE project_id='pj-cap-200'",
                [],
            )?;
            tx.execute(
                "INSERT INTO project(project_id,name) VALUES('pj-cap-new','pj-cap-200')",
                [],
            )?;
            tx.execute(
                "INSERT INTO project_workspace(project_id,workspace_id) VALUES('pj-cap-new',?1)",
                [WORKSPACE_ID],
            )?;
            Ok(())
        })
        .unwrap();
    let after = f.success(READER, WORKSPACE_PREVIEW, request).await;
    assert_eq!(before["projects"], after["projects"]);
    assert_eq!(before["projects_total"], after["projects_total"]);
    assert_ne!(before["plan_digest"], after["plan_digest"]);
    let refused = f.outcome(DIRECT, WORKSPACE, json!({"workspace_id":WORKSPACE_ID,"request_key":"stale","plan_digest":before["plan_digest"]})).await;
    assert_eq!(refusal(refused)["code"], "operator_approval_stale");
    assert!(confirm.calls.lock().unwrap().is_empty());
}
