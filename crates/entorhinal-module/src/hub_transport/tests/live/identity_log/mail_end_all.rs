use super::*;

#[tokio::test]
async fn hub_mail_end_all_refuses_to_append_when_a_member_only_supports_single_changes() {
    use entorhinal_core::mail_assignments::{END_ALL_OP, SHARED_OP};

    let Some(rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let store = rig.a.handler.with_store(|store| Ok(store.clone())).unwrap();
    store
        .set_member_name(
            entorhinal_core::shared_entry::MemberName {
                author: B.into(),
                display_name: "Back room Mac".into(),
            },
            "fixture",
        )
        .unwrap();
    rig.advertise_shared_ops(A, Some(&[SHARED_OP, END_ALL_OP]), "21".repeat(16))
        .await;
    rig.advertise_shared_ops(B, Some(&[SHARED_OP]), "22".repeat(16))
        .await;
    let deadline = Instant::now() + Duration::from_secs(8);
    let head = rig.a.log.log_head(deadline).await.unwrap();
    let error = rig.a.log.append(
        PlannedAppend {
            request_key: "end-mail-fixture",
            params_digest: "end-mail-fixture",
            writer_ep: rig.a.log.writer_episode(deadline).await.unwrap(),
            expected: head,
            body: json!({"op":END_ALL_OP,"agent_id":"not-needed-for-capability-check","assignments":[],"lift":null,"now_ms":1}),
        },
        |_, saved| Ok(Replanned::Body(saved.clone())),
        deadline,
    ).await.unwrap_err();
    assert_eq!(error.code, "too_old");
    assert_eq!(
        error.detail,
        Some(json!({"computer_id":B,"computer_name":"Back room Mac"}))
    );
    assert_eq!(rig.a.log.log_head(deadline).await.unwrap(), head);
}
