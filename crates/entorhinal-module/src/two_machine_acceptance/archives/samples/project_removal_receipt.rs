use super::{project_unplace::advertise, *};
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    project_remove::{PROJECT, PROJECT_PREVIEW, RECEIPT, RECEIPTS},
    served_vectors::{
        bus_changes_tests::{Published, KEYS},
        published_file, refusal,
    },
    tests::{app_stamp, reserved},
    tool_provider::tests::response_body,
};
use entorhinal_core::{
    project_removal_receipt::{valid_id, Owner, Scope, OWNERS_BYTE_LIMIT, SHARED_OP},
    shared_entry::canonical_bytes,
};

const ID: &str = "pj-removal-receipt";
const APP: RouteKey = (954, 1);
const MC: RouteKey = (955, 1);

#[derive(Default)]
struct Capture(Mutex<Vec<String>>);

#[async_trait]
impl OperatorConfirmer for Capture {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        if route == APP {
            self.0.lock().unwrap().push(summary.into());
        }
        Ok(())
    }
}

async fn register_on_peer(previewing: &ArchiveMachine, peer: &ArchiveMachine, id: &str) {
    // The preview binds local checkout paths. Register on the peer so the
    // samples don't depend on the fixture's temporary directory.
    response_body(peer.call(DIRECT, "register", json!({
        "projectId":id,"name":"Field notes","roots":[peer.machine.repo(id, &[])],"label":id,"requestKey":id
    })).await);
    peer.machine
        .handler
        .folder_presence_worker()
        .unwrap()
        .reconcile()
        .await
        .unwrap();
    previewing.catch_up_catalog_log().await;
}

async fn name(machine: &ArchiveMachine, key: &str, name: &str) {
    machine
        .append_catalog_fixture(
            key,
            json!({"op":"member.set_name","author":machine.box_id,"display_name":name}),
        )
        .await;
}

fn owners_of_size(bytes: usize) -> Vec<Owner> {
    let mut owners = (0..8)
        .map(|index| Owner {
            computer: A.into(),
            module: format!("sample-owner-{index}"),
            scope: Scope::ThisComputer,
            review_digest: "a".repeat(64),
            selected: (0..64)
                .map(|id| format!("{id:02}-{}", "x".repeat(125)))
                .collect(),
            shared_with: None,
        })
        .collect::<Vec<_>>();
    let mut excess = canonical_bytes(&owners).len() - bytes;
    for selected in owners.iter_mut().flat_map(|owner| &mut owner.selected) {
        // Keep the unique three-byte prefix; truncating the ASCII suffix
        // removes exactly the same number of bytes from canonical JSON.
        let drop = excess.min(selected.len() - 3);
        selected.truncate(selected.len() - drop);
        excess -= drop;
        if excess == 0 {
            break;
        }
    }
    assert_eq!(canonical_bytes(&owners).len(), bytes);
    owners
}

async fn record(
    records: &mut Vec<String>,
    machine: &ArchiveMachine,
    route: RouteKey,
    case: &str,
    method: &str,
    request: Value,
) -> (Value, String) {
    let response = match machine.call(route, method, request.clone()).await {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        failure => refusal(failure).to_string(),
    };
    let caller = match route {
        APP => "paired-desktop",
        DIRECT => "local-desktop",
        MC => "reserved:magic-context",
        _ => unreachable!(),
    };
    records.push(format!(
        "  {{\"case\":{},\"computer\":{},\"caller\":{},\"method\":{},\"request\":{request},\"reply\":{response}}}",
        json!(case), json!(machine.box_id), json!(caller), json!(method),
    ));
    (serde_json::from_str(&response).unwrap(), response)
}

#[tokio::test]
async fn project_removal_owners_hub_receipt_vectors() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let [mut a, b] = [A, B].map(|id| world.machine(id, &[]));
    let capture = Arc::new(Capture::default());
    a.machine.handler.operator_confirmer = capture.clone();
    for machine in [&a, &b] {
        let store = machine.machine.store();
        let handler = &machine.machine.handler;
        handler
            .health
            .origin
            .set_daemon(Some(machine.box_id.into()));
        handler.health.origin.check(&store).unwrap();
        store.record_first_hub_id("folder-presence-hub").unwrap();
        store
            .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                tx.execute_batch("DELETE FROM member_name; DELETE FROM agent;")
            })
            .unwrap();
        store
            .learn_verified_self_author(machine.box_id, 700)
            .unwrap();
        machine.enable_catalog_log();
        machine.publish_node().await;
        machine
            .append_catalog_fixture(
                &format!("box-{}", machine.box_id),
                json!({
                    "op":"member.set_box","author":machine.box_id,"box_id":machine.box_id
                }),
            )
            .await;
        handler.route_admissions().insert(
            APP,
            RouteAdmission::from_bind(Some(reserved("callosum")), Some(&app_stamp())),
        );
        handler.route_admissions().insert(
            MC,
            RouteAdmission::from_bind(Some(reserved("magic-context")), None),
        );
    }

    name(&a, "studio-name", "Studio").await;
    register_on_peer(&a, &b, ID).await;
    let mut records = Vec::new();
    let owners = json!([
        {"computer":A,"scope":"all_computers","module":"magic-context","review_digest":"a".repeat(64),
            "selected":["activity"],"shared_with":[A,B]},
        {"computer":A,"scope":"this_computer","module":"occipital","review_digest":"b".repeat(64),
            "selected":["project-cache","exports"]},
        {"computer":B,"scope":"this_computer","module":"occipital","review_digest":"c".repeat(64),
            "selected":[]},
    ]);
    let params = json!({"project_id":ID,"owners":owners});
    let (unnamed, _) = record(
        &mut records,
        &a,
        APP,
        "unnamed-computer",
        PROJECT_PREVIEW,
        params.clone(),
    )
    .await;
    assert_eq!(unnamed["code"], "operator_summary_too_long", "{unnamed}");
    let mut wrong_issuer = json!({"project_id":ID,"owners":[owners[0].clone()]});
    wrong_issuer["owners"][0]["computer"] = json!(B);
    let (invalid, _) = record(
        &mut records,
        &a,
        APP,
        "shared-review-from-wrong-computer",
        PROJECT_PREVIEW,
        wrong_issuer,
    )
    .await;
    assert_eq!(invalid["code"], "invalid_params");
    assert_eq!(invalid["detail"]["field"], "owners[0].computer");
    let mut unknown_member = json!({"project_id":ID,"owners":[owners[0].clone()]});
    unknown_member["owners"][0]["shared_with"] = json!([A, C]);
    let (invalid, _) = record(
        &mut records,
        &a,
        APP,
        "not-a-fleet-computer",
        PROJECT_PREVIEW,
        unknown_member,
    )
    .await;
    assert_eq!(invalid["code"], "invalid_params");
    assert_eq!(invalid["detail"]["field"], "owners[0].shared_with");

    let over_limit = OWNERS_BYTE_LIMIT + 1;
    let oversized = json!({"project_id":ID,"owners":owners_of_size(over_limit)});
    let (invalid, _) = record(
        &mut records,
        &a,
        APP,
        "owners-json-too-large",
        PROJECT_PREVIEW,
        oversized.clone(),
    )
    .await;
    assert_eq!(invalid["code"], "invalid_params");
    assert_eq!(
        invalid["detail"],
        json!({"limit_bytes":OWNERS_BYTE_LIMIT,"actual_bytes":over_limit})
    );
    let mut oversized_remove = oversized;
    oversized_remove["plan_digest"] = json!("0".repeat(64));
    oversized_remove["request_key"] = json!("oversized-owners");
    assert_eq!(
        refusal(a.call(APP, PROJECT, oversized_remove).await),
        invalid
    );

    name(&b, "long-workshop-name", &"W".repeat(64)).await;
    a.catch_up_catalog_log().await;
    let (too_long, _) = record(
        &mut records,
        &a,
        APP,
        "overlong-prompt",
        PROJECT_PREVIEW,
        params.clone(),
    )
    .await;
    assert_eq!(too_long["code"], "operator_summary_too_long", "{too_long}");
    name(&b, "workshop-name", "Workshop").await;
    a.catch_up_catalog_log().await;
    let (preview, _) = record(
        &mut records,
        &a,
        APP,
        "preview-reviewed-groups",
        PROJECT_PREVIEW,
        params.clone(),
    )
    .await;
    let preview = &preview["result"];
    let summary = preview["operator_summary"]
        .as_str()
        .expect("preview includes exact prompt");
    assert!(summary.starts_with("Remove project \"Field notes\" and delete 3 selected groups: 1 on all computers (‹Studio›, ‹Workshop›), 2 on ‹Studio›, 0 on ‹Workshop›;"), "{summary}");
    assert_eq!(
        preview["affected"][0]["computers"],
        json!([{"id":A,"name":"Studio"},{"id":B,"name":"Workshop"}])
    );
    assert_eq!(preview["affected"][2]["selected_groups"], 0);

    let mut request = params;
    request["plan_digest"] = preview["plan_digest"].clone();
    request["request_key"] = json!("confirm-receipt");
    let mut changed = request.clone();
    changed["owners"][0]["shared_with"] = json!([A]);
    let (stale, _) = record(
        &mut records,
        &a,
        APP,
        "changed-roster-after-preview",
        PROJECT,
        changed.clone(),
    )
    .await;
    assert_eq!(stale["code"], "operator_approval_stale");
    advertise(&world, &b, &[]).await;
    let (old, _) = record(
        &mut records,
        &a,
        APP,
        "peer-build-too-old",
        PROJECT,
        request.clone(),
    )
    .await;
    assert_eq!(old["code"], "peer_build_too_old", "{old}");
    assert_eq!(old["detail"]["op"], SHARED_OP);
    assert_eq!(a.machine.store().project_removal_receipt_head().unwrap(), 0);
    assert!(capture.0.lock().unwrap().is_empty());
    b.publish_node().await;

    let mut published = Published::start(&a.machine.handler, Arc::default());
    let initial = published.take(KEYS).await;
    published.idle().await;
    assert_eq!(initial[SHARED_OP]["generation"], 0);
    let before_remove = crate::unix_millis();
    let (reply, bytes) = record(
        &mut records,
        &a,
        APP,
        "remove-reviewed-groups",
        PROJECT,
        request.clone(),
    )
    .await;
    let id = reply["result"]["removal_id"]
        .as_str()
        .expect("remove returns a receipt id");
    assert!(valid_id(id));
    assert_eq!(&*capture.0.lock().unwrap(), &[summary]);
    let (_, retry) = record(&mut records, &a, APP, "identical-replay", PROJECT, request).await;
    assert_eq!(bytes, retry);
    let (conflict, _) = record(
        &mut records,
        &a,
        APP,
        "same-key-different-shared-with",
        PROJECT,
        changed,
    )
    .await;
    assert_eq!(conflict["code"], "request_key_conflict");

    let moved = published
        .take(&["project.removal", "project.removals", "registry"])
        .await;
    assert_eq!(moved[SHARED_OP]["generation"], 1);
    assert_eq!(
        moved[SHARED_OP]["incarnation"],
        initial[SHARED_OP]["incarnation"]
    );
    let mut marker = moved[SHARED_OP].clone();
    marker["incarnation"] = json!("project-removal-fixture");
    records.push(format!("  {{\"case\":\"marker\",\"topic\":\"entorhinal.changes\",\"key\":\"{SHARED_OP}\",\"value\":{marker}}}"));

    b.catch_up_catalog_log().await;
    let after_remove = crate::unix_millis();
    for machine in [&a, &b] {
        let body = response_body(
            machine
                .call(DIRECT, crate::project_remove::REMOVED, json!({}))
                .await,
        );
        let listed: Value = serde_json::from_slice(&body).unwrap();
        let removed = listed["result"]["projects"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["project_id"] == ID)
            .unwrap();
        let time = removed["removed_at_ms"]
            .as_i64()
            .expect("shared removal has a timestamp");
        assert!(
            (before_remove..=after_remove).contains(&time),
            "{} served {time}",
            machine.box_id
        );
    }
    for (machine, caller, expected) in [(&a, APP, owners.clone()), (&b, MC, json!([owners[0]]))] {
        let (get, _) = record(
            &mut records,
            machine,
            caller,
            "get-receipt",
            RECEIPT,
            json!({"removal_id":id}),
        )
        .await;
        let receipt = &get["result"];
        assert_eq!(receipt["owners"], expected);
        assert_eq!(receipt["removal_id"], id);
        assert_eq!(receipt["project_id"], ID);
        assert_eq!(receipt["removed_at_ms"], 700);
        assert_eq!(receipt.as_object().unwrap().len(), 4);
        let (list, _) = record(
            &mut records,
            machine,
            caller,
            "list-receipts",
            RECEIPTS,
            json!({"project_id":ID}),
        )
        .await;
        assert_eq!(list["result"]["receipts"], json!([receipt]));
    }
    let remote = b.machine.store();
    assert!(remote.enumerate(None).unwrap().projects.is_empty());
    assert!(remote.rebuild().unwrap().replay.ok);
    assert_eq!(
        remote
            .project_removal_receipt(id, None)
            .unwrap()
            .owners
            .len(),
        3
    );

    register_on_peer(&a, &b, "pj-registration-only").await;
    let (plain, _) = record(
        &mut records,
        &a,
        APP,
        "legacy-preview",
        PROJECT_PREVIEW,
        json!({"project_id":"pj-registration-only"}),
    )
    .await;
    assert!(plain["result"].get("operator_summary").is_none());
    let (plain, _) = record(&mut records, &a, APP, "remove-without-owners", PROJECT, json!({"project_id":"pj-registration-only","request_key":"legacy-remove","plan_digest":plain["result"]["plan_digest"]})).await;
    assert!(plain["result"].get("removal_id").is_none());
    assert_eq!(a.machine.store().project_removal_receipt_head().unwrap(), 1);

    // Exercise the real append, including the hub's entry size check, at the
    // exact inclusive owner JSON limit. The earlier refusal is one byte over.
    let max_id = "pj-max-receipt";
    register_on_peer(&a, &b, max_id).await;
    let max_owners = owners_of_size(OWNERS_BYTE_LIMIT);
    let max_preview: Value = serde_json::from_slice(&response_body(
        a.call(
            APP,
            PROJECT_PREVIEW,
            json!({"project_id":max_id,"owners":max_owners}),
        )
        .await,
    ))
    .unwrap();
    let max_reply: Value = serde_json::from_slice(&response_body(a.call(APP, PROJECT, json!({
        "project_id":max_id,"request_key":"max-owners","plan_digest":max_preview["result"]["plan_digest"],"owners":max_owners
    })).await)).unwrap();
    let max_receipt = max_reply["result"]["removal_id"].as_str().unwrap();
    b.catch_up_catalog_log().await;
    let max_record = b
        .machine
        .store()
        .project_removal_receipt(max_receipt, None)
        .unwrap();
    assert_eq!(canonical_bytes(&max_record.owners).len(), OWNERS_BYTE_LIMIT);

    // Keep the served bytes except for the one randomly drawn id. Before
    // substituting it, require that both reads and the raw retry used that id.
    for row in &mut records {
        *row = row.replace(id, "e406b4d621bd4ce9b8cb6196ecb90c5d");
    }
    drop(remote);
    let combined = combined_owners_records(&a, &b).await;
    ArchiveMachine::close_all([a, b]).await;
    published_file("project-removal-v1", "served.json", records);
    published_file("project-removal-v1", "combined-owners.json", combined);
}

#[tokio::test]
async fn project_removal_preview_names_native_hub_peers_without_member_box() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let [a, b] = [A, B].map(|id| world.machine(id, &[]));
    for machine in [&a, &b] {
        let store = machine.machine.store();
        let handler = &machine.machine.handler;
        handler
            .health
            .origin
            .set_daemon(Some(machine.box_id.into()));
        handler.health.origin.check(&store).unwrap();
        store.record_first_hub_id("native-hub-remove").unwrap();
        store
            .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                tx.execute_batch(
                    "DELETE FROM member_name; DELETE FROM member_box; DELETE FROM agent;",
                )
            })
            .unwrap();
        store
            .learn_verified_self_author(machine.box_id, 700)
            .unwrap();
        machine.enable_catalog_log();
        machine.publish_node().await;
    }

    // Native hub fleets publish member.set_name under their 32-hex box id and
    // never write member.set_box.
    name(&a, "kitchen-name", "Kitchen table").await;
    name(&b, "shed-name", "Garden shed").await;
    a.catch_up_catalog_log().await;
    register_on_peer(&a, &b, "pj-native-hub-remove").await;

    let owners = json!([
        {"computer":A,"scope":"this_computer","module":"occipital","review_digest":"a".repeat(64),"selected":[]},
        {"computer":B,"scope":"this_computer","module":"occipital","review_digest":"b".repeat(64),"selected":[]},
    ]);
    let reply: Value = serde_json::from_slice(&response_body(
        a.call(
            DIRECT,
            PROJECT_PREVIEW,
            json!({"project_id":"pj-native-hub-remove","owners":owners}),
        )
        .await,
    ))
    .unwrap();
    let summary = reply["result"]["operator_summary"]
        .as_str()
        .expect("preview must name both native-hub computers without member_box");
    assert!(summary.contains("‹Kitchen table›"), "{summary}");
    assert!(summary.contains("‹Garden shed›"), "{summary}");
    ArchiveMachine::close_all([a, b]).await;
}

async fn combined_owners_records(a: &ArchiveMachine, b: &ArchiveMachine) -> Vec<String> {
    let project_id = "pj-combined-owners";
    register_on_peer(a, b, project_id).await;
    let studio_magic_context_digest = "a".repeat(64);
    let owners = json!([
        {"computer":A,"scope":"all_computers","module":"magic-context","review_digest":studio_magic_context_digest,
            "selected":["memories_shared","answers_shared"],"shared_with":[A,B]},
        {"computer":A,"scope":"this_computer","module":"magic-context","review_digest":studio_magic_context_digest,
            "selected":["memories_local","notes"]},
        {"computer":A,"scope":"this_computer","module":"prefrontal","review_digest":"c".repeat(64),
            "selected":[]},
        {"computer":B,"scope":"this_computer","module":"magic-context","review_digest":"d".repeat(64),
            "selected":[]},
        {"computer":B,"scope":"this_computer","module":"prefrontal","review_digest":"e".repeat(64),
            "selected":[]},
    ]);
    let mut records = Vec::new();
    let mut request = json!({"project_id":project_id,"owners":owners});
    let (preview, _) = record(
        &mut records,
        a,
        APP,
        "preview-reviewed-groups",
        PROJECT_PREVIEW,
        request.clone(),
    )
    .await;
    let studio = json!({"id":A,"name":"Studio"});
    let workshop = json!({"id":B,"name":"Workshop"});
    assert_eq!(
        preview["result"]["affected"],
        json!([
            {"scope":"all_computers","module":"magic-context","computers":[studio,workshop],"selected_groups":2},
            {"scope":"this_computer","module":"magic-context","computers":[studio],"selected_groups":2},
            {"scope":"this_computer","module":"prefrontal","computers":[studio],"selected_groups":0},
            {"scope":"this_computer","module":"magic-context","computers":[workshop],"selected_groups":0},
            {"scope":"this_computer","module":"prefrontal","computers":[workshop],"selected_groups":0},
        ]),
        "preview reply: {preview}"
    );

    request["plan_digest"] = preview["result"]["plan_digest"].clone();
    request["request_key"] = json!("confirm-combined-owners");
    let (reply, _) = record(
        &mut records,
        a,
        APP,
        "remove-reviewed-groups",
        PROJECT,
        request,
    )
    .await;
    let id = reply["result"]["removal_id"]
        .as_str()
        .unwrap_or_else(|| panic!("remove did not return a receipt id: {reply}"));
    assert!(valid_id(id));
    assert_eq!(reply["result"]["project_id"], project_id);
    let (get, _) = record(
        &mut records,
        a,
        APP,
        "get-receipt",
        RECEIPT,
        json!({"removal_id":id}),
    )
    .await;
    let receipt = &get["result"];
    assert_eq!(
        *receipt,
        json!({"removal_id":id,"project_id":project_id,"removed_at_ms":700,"owners":owners})
    );
    let (list, _) = record(
        &mut records,
        a,
        APP,
        "list-receipts",
        RECEIPTS,
        json!({"project_id":project_id}),
    )
    .await;
    assert_eq!(list["result"]["receipts"], json!([receipt]));

    // Replace the random receipt id only after checking both receipt replies.
    records
        .into_iter()
        .map(|row| row.replace(id, "5e1b658a9fbe4a16aa3f08d269abba2b"))
        .collect()
}
