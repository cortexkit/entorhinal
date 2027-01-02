use super::*;

mod cases;
mod recordings;
pub(super) use recordings::record_end_all;

fn end_all(lift_limit: bool) -> Value {
    json!({"kind":"end_all","lift_limit":lift_limit})
}

fn add(f: &Fixture, n: u8, source: MailSource, pending: bool) -> String {
    let id = format!("{n:032x}");
    f.store()
        .apply_mail_mutation(
            MailMutation::Assign(AssignmentInput {
                assignment_id: id.clone(),
                agent_id: AGENT.into(),
                source,
                module_id: match source {
                    MailSource::Gmail => "plexus",
                    MailSource::AppleMail => "cerebellum",
                }
                .into(),
                computer_id: BOX.into(),
                address_id: format!("adr-{n}"),
                address: format!("mail-{n}@example.com"),
                rule_json: r#"{"all_new":true}"#.into(),
                state: if pending {
                    AssignmentState::Pending
                } else {
                    AssignmentState::Active
                },
                effective_ms: (!pending).then_some(500),
                updated_at_ms: 500,
            }),
            "fixture",
        )
        .unwrap();
    id
}

#[tokio::test]
async fn mail_end_all_rejects_an_assignment_added_after_review() {
    for lift in [false, true] {
        let f = Fixture::new("mail-end-all-stale");
        add(&f, 1, MailSource::Gmail, false);
        let review = f.prepare(OPERATOR_APP, AGENT, end_all(lift)).await;
        add(&f, 2, MailSource::AppleMail, true);
        let before = f.store().mail_assignments_for_agent(AGENT).unwrap();
        let reply = f
            .request(OPERATOR_APP, COMMIT, commit(&review, "end-stale"))
            .await;
        assert_eq!(reply["error"]["code"], "changed_since_review", "{reply}");
        assert_eq!(f.store().mail_assignments_for_agent(AGENT).unwrap(), before);
        assert!(f.prompt.calls.lock().unwrap().is_empty());
    }
}
