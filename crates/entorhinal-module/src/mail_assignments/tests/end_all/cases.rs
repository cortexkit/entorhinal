use super::*;

#[test]
fn mail_end_all_question_keeps_whole_addresses_and_counts_only_when_cut() {
    use crate::mail_assignments::end_all::{desktop, question};

    let short = ["a@x.example", "b@y.example"];
    let shown = question("Mira", &short);
    assert_eq!(shown.summary(), "Let \"Mira\" read all the mail it's allowed to again? It then stops looking after \"a@x.example, b@y.example\".");
    assert_eq!(shown.summary(), desktop("Mira", &short, true));
    assert_eq!(
        desktop("Mira", &short, false),
        "Should \"Mira\" stop looking after \"a@x.example, b@y.example\"?"
    );

    let long = format!("first{}@{}.last.example", "a".repeat(59), "b".repeat(176));
    let alone = question("Mira", &[&long]);
    let words = alone.words();
    let shown = words["values"]["addresses"].as_str().unwrap();
    assert!(shown.starts_with("first") && shown.ends_with(".last.example"));
    assert!(shown.contains('…') && alone.summary().chars().count() <= 180);
    let name = "A very long name that somebody gave to this on a quiet afternoon in the garden";
    let named = question(name, &["office@example.org"]);
    assert_eq!(named.words()["values"]["addresses"], "office@example.org");
    assert!(named.summary().chars().count() <= 180);
    let mut addresses = vec!["next@example.org"; 32];
    addresses[0] = &long;
    let cut = question("Mira", &addresses);
    let words = cut.words();
    let shown = words["values"]["addresses"].as_str().unwrap();
    let whole = shown.strip_suffix(", … (32)").unwrap();
    assert!(whole
        .split(", ")
        .all(|address| address == "next@example.org"));
    assert!(words["values"].get("count").is_none());
    crate::phone_question::assert_listed(&cut);
}

#[tokio::test]
async fn mail_end_all_removes_pending_and_active_mail_and_replays_the_receipt() {
    for lift in [false, true] {
        let f = Fixture::new("mail-end-all-done");
        let first = add(&f, 1, MailSource::Gmail, false);
        let second = add(&f, 2, MailSource::AppleMail, true);
        assert_eq!(
            f.ok(BASAL, ACTIVE, json!({})).await["assignments"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            f.ok(CEREB, ACCESS, json!({"agent_id":AGENT})).await["assignments"][0]["state"],
            "pending"
        );
        let review = f.prepare(OPERATOR_APP, AGENT, end_all(lift)).await;
        assert_eq!(
            review["assignments"],
            json!([
                {"assignment_id":first,"revision":"1","address":"mail-1@example.com","source":"gmail","computer_id":BOX},
                {"assignment_id":second,"revision":"1","address":"mail-2@example.com","source":"apple_mail","computer_id":BOX}
            ])
        );
        assert_eq!(review["needs_presence"], lift);
        assert_eq!(review["limit"]["restricted"], !lift);
        let online = f.source.discovery.lock().unwrap().clone();
        if !lift {
            *f.source.discovery.lock().unwrap() = Err(HandlerError::new(
                "source_unavailable",
                "Fixture is offline",
            ));
        }
        let request = commit(&review, "end-all");
        let result = f.ok(OPERATOR_APP, COMMIT, request.clone()).await;
        let generation = f.store().mail_change_generation().unwrap();
        assert_eq!(
            result["assignments"],
            json!([
                {"assignment_id":first,"revision":"1","state":"removed","removed":true},
                {"assignment_id":second,"revision":"1","state":"removed","removed":true}
            ])
        );
        assert_eq!(review["limit"], result["limit"]);
        assert_eq!(f.ok(OPERATOR_APP, COMMIT, request).await, result);
        assert_eq!(
            f.ok(OPERATOR_APP, RESULT, json!({"request_id":"end-all"}))
                .await,
            result
        );
        assert_eq!(f.store().mail_change_generation().unwrap(), generation);
        let calls = f.prompt.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), usize::from(lift));
        if let Some((_, text)) = calls.first() {
            assert_eq!(text, "Let \"Mail owner\" read all the mail it's allowed to again? It then stops looking after \"mail-1@example.com, mail-2@example.com\".");
        }
        let revision = if lift { "2" } else { "1" };
        *f.source.discovery.lock().unwrap() = online;
        for route in [PLEXUS, CEREB] {
            let access = f.ok(route, ACCESS, json!({"agent_id":AGENT})).await;
            assert_eq!(access["assignments"], json!([]));
            assert_eq!(access["restriction_revision"], revision);
            assert_eq!(access["broad_access_restricted"], !lift);
        }
        assert_eq!(
            f.ok(BASAL, ACTIVE, json!({})).await["assignments"],
            json!([])
        );
        assert_eq!(
            f.ok(CEREB, RESTRICTIONS, json!({})).await["restrictions"],
            json!([
                {"agent_id":AGENT,"restriction_revision":revision,"broad_access_restricted":!lift}
            ])
        );
        let reports = f.store().pending_mail_history(700).unwrap();
        assert_eq!(reports.len(), 2);
        assert_ne!(reports[0].id, reports[1].id);
        assert_eq!(
            (&reports[0].assignment_id, &reports[1].assignment_id),
            (&first, &second)
        );
        assert!(reports.iter().all(|row| row.press
            == entorhinal_core::mail_assignments::history::Press::Remove
            && row.address_count == 1
            && row.verified == lift));
    }
}

#[tokio::test]
async fn mail_end_all_rechecks_the_store_after_presence_and_requires_both_fields() {
    let f = Fixture::new("mail-end-all-presence");
    for change in [
        json!({"kind":"end_all"}),
        json!({"lift_limit":true}),
        json!({"kind":"end_all","lift_limit":null}),
    ] {
        assert_eq!(
            f.request(
                OPERATOR_APP,
                PREPARE,
                json!({"agent_id":AGENT,"change":change})
            )
            .await["error"]["code"],
            "invalid_params"
        );
    }
    for (lift, code) in [(false, "changed_since_review"), (true, "not_restricted")] {
        assert_eq!(
            f.request(
                OPERATOR_APP,
                PREPARE,
                json!({"agent_id":AGENT,"change":end_all(lift)})
            )
            .await["error"]["code"],
            code
        );
    }
    let id = add(&f, 1, MailSource::Gmail, true);
    let review = f.prepare(OPERATOR_APP, AGENT, end_all(true)).await;
    let request = commit(&review, "end-after-presence");
    f.prompt.decline.store(true, Ordering::Release);
    assert_eq!(
        f.request(OPERATOR_APP, COMMIT, request.clone()).await["error"]["code"],
        "not_verified"
    );
    f.prompt.decline.store(false, Ordering::Release);
    let store = f.store();
    let assignment_id = id.clone();
    *f.prompt.on_confirm.lock().unwrap() = Some(Box::new(move || {
        store
            .apply_mail_mutation(
                MailMutation::Activate {
                    assignment_id,
                    expected_revision: 1,
                    effective_ms: 701,
                },
                "fixture",
            )
            .unwrap();
    }));
    assert_eq!(
        f.request(OPERATOR_APP, COMMIT, request).await["error"]["code"],
        "changed_since_review"
    );
    let view = f.store().mail_assignments_for_agent(AGENT).unwrap();
    assert_eq!(view.assignments[0].state, AssignmentState::Active);
    assert!(view.restriction.unwrap().broad_access_restricted);
    f.store()
        .apply_mail_mutation(
            MailMutation::Unassign {
                assignment_id: id,
                expected_revision: 1,
                now_ms: 702,
            },
            "fixture",
        )
        .unwrap();
    let review = f.prepare(OPERATOR_APP, AGENT, end_all(true)).await;
    assert_eq!(review["assignments"], json!([]));
    let done = f
        .ok(OPERATOR_APP, COMMIT, commit(&review, "end-empty-and-lift"))
        .await;
    assert_eq!(done["limit"]["restricted"], false);
    assert_eq!(done["limit"]["restriction_revision"], "2");
}
