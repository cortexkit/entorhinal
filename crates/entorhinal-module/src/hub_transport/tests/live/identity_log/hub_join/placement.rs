use super::*;

#[tokio::test]
async fn hub_join_reports_inferred_places_and_refuses_a_stale_digest() {
    Box::pin(placement_review()).await;
}

async fn placement_review() {
    let Some(mut local) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let mut fleet = IdentityRig::new_with_members(&[A, B]).await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Workshop").await;
    append(
        &local.b,
        json!({"op":"member.set_name","author":B,"display_name":"Garden"}),
    )
    .await;
    let willow = add_workspace_head(&local.a, 81, "Willow").await;
    through(
        &local.b.handler,
        local
            .a
            .log
            .log_head(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap(),
    )
    .await;
    let keys = add_workspace_head(&local.b, 82, "Keys").await;
    through(
        &local.a.handler,
        local
            .b
            .log
            .log_head(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap(),
    )
    .await;
    let store = local.a.handler.hub_sql().test_store();
    // The creation is independently verified in the log even if the residence
    // delivery could not be accepted. A refused revision is not a place.
    store
        .record_hub_kv(&format!("residence.{keys}"), 1, None, 700)
        .unwrap();
    switch_to_fleet(&local, &mut fleet, "inferred-place-review").await;
    let prompt = confirm(&mut local.a.handler);
    let node = &local.a;
    let server = Box::pin(super::super::epochs::join_server(&fleet)).await;
    let mut records = Vec::new();
    let review = crate::served_vectors::hub_join_vector(
        hub_join::REPORT,
        json!({}),
        Box::pin(ready_report(&node.handler, &server)).await,
        None,
        &mut records,
    );
    assert_eq!(review["agents"][0]["agent_id"], willow);
    assert_eq!(review["agents"][0]["place_from"], "maker");
    assert_eq!(
        review["staying"],
        json!([
            {"agent_id":keys,"name":"Keys","holder":B,"holder_name":"Garden","place_from":"maker"}
        ])
    );
    // Once a verified record arrives, its place wins and the old digest cannot
    // authorize carrying a Fonso that the new report would leave behind.
    residence_on_old_hub(node, &willow, B, 2);
    assert_eq!(
        code(
            served(
                &node.handler,
                hub_join::APPLY,
                json!({"report_digest":review["report_digest"]}),
            )
            .await
        ),
        "join_report_changed"
    );
    assert!(prompt.questions.lock().unwrap().is_empty());

    // Model a store that lost the verified writer for Keys. The cached refusal
    // still can't identify where Keys lives.
    store.apply_entry("fixture.lost_writer", "{}", "test", None, |tx| {
        tx.execute("DELETE FROM hub_log_writer WHERE position IN (SELECT log_position FROM registry_journal WHERE op='agent.create' AND json_extract(payload_json,'$.entry.agent_id')=?1)", [&keys])?;
        Ok(())
    }).unwrap();
    let refused = sample(
        &node.handler,
        hub_join::REPORT,
        json!({}),
        Some("join_residence_unknown"),
        &mut records,
    )
    .await;
    assert_eq!(
        refused["detail"]["fonsos"],
        json!([{"agent_id":keys,"name":"Keys"}])
    );
    assert_eq!(
        refused["detail"]["causes"][0]["code"],
        "join_residence_unknown"
    );
    crate::served_vectors::published_file(
        "hub-join-v1",
        "join-report-inferred-places.json",
        records,
    );
}
