use super::*;

fn end_all(agent: &str, lift: bool) -> Value {
    json!({"op":"mail.end_all","agent_id":agent,"now_ms":30,
        "assignments":[{"assignment_id":id(1),"revision":"2"},{"assignment_id":id(2),"revision":"1"}],
        "lift":lift.then_some(json!({"expected_restriction_revision":"1"}))})
}

fn entries(f: &Fixture) -> Vec<Vec<u8>> {
    f.store
        .read(|conn| {
            conn.prepare("SELECT entry FROM registry_journal WHERE stream='shared' ORDER BY seq")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap()
}

#[test]
fn mail_end_all_replays_one_entry_on_another_computer_and_rebuilds() {
    for lift in [false, true] {
        let writer = store("mail-end-all-writer", true);
        let a = agent(&writer, "Owner");
        assign(&writer, assignment(1, &a, true));
        edit_assignment(&writer, &id(1), 1, FILTERED, 22);
        let mut pending = assignment(2, &a, false);
        pending.source = MailSource::AppleMail;
        pending.module_id = "cerebellum".into();
        pending.computer_id = OTHER_BOX.into();
        assign(&writer, pending);
        let before = shared(&writer);
        assert_eq!(before.rows("mail_assignment_history").len(), 1);
        let count = entries(&writer).len();
        let body = end_all(&a, lift);
        let parsed = serde_json::from_value::<MailMutation>(body.clone()).unwrap();
        assert_eq!(json!(parsed), body);
        change(&writer, parsed).unwrap();
        let bytes = entries(&writer);
        assert_eq!(bytes.len(), count + 1);
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes[count]).unwrap(),
            body
        );

        let image = shared(&writer);
        assert!(image.rows("mail_assignment").is_empty());
        assert!(image.rows("mail_assignment_history").is_empty());
        let tombstones = image.rows("mail_assignment_tombstone");
        assert_eq!(tombstones.len(), 2);
        assert!(tombstones.iter().all(|row| row["removed_at_ms"] == 30));
        let restriction = snapshot(&writer, &a).restriction.unwrap();
        assert_eq!(restriction.broad_access_restricted, !lift);
        assert_eq!(
            restriction.restriction_revision,
            if lift { "2" } else { "1" }
        );

        let receiver = store("mail-end-all-follower", true);
        for (i, body) in bytes.into_iter().enumerate() {
            receiver
                .store
                .apply_remote_entry(&envelope(i as i64 + 1, "change", body), None)
                .unwrap();
        }
        for fixture in [&writer, &receiver] {
            assert!(fixture.store.rebuild().unwrap().replay.ok);
            for table in TABLES {
                assert_eq!(shared(fixture).rows(table), image.rows(table), "{table}");
            }
        }
        let mut agents = writer.store.agent_changes(0, None).unwrap().entries;
        agents[0].op = "agent.import".into();
        let mut replacement = image.snapshot(agents);
        assert!(validate_supersede(&before, &replacement).is_ok());
        let blank = store("mail-end-all-snapshot", true);
        blank
            .store
            .apply_remote_entry(
                &envelope(1, "snapshot", canonical_bytes(&replacement)),
                None,
            )
            .unwrap();
        assert_eq!(snapshot(&blank, &a).restriction, Some(restriction));
        replacement
            .tables
            .get_mut("mail_assignment_tombstone")
            .unwrap()
            .upsert
            .pop();
        assert!(validate_supersede(&before, &replacement).is_err());
    }
}

#[test]
fn mail_end_all_shared_entry_requires_the_exact_sorted_current_set() {
    let f = store("mail-end-all-set", false);
    let a = agent(&f, "Owner");
    assign(&f, assignment(1, &a, true));
    edit_assignment(&f, &id(1), 1, FILTERED, 22);
    assign(&f, assignment(2, &a, false));
    let current = snapshot(&f, &a);
    let good = end_all(&a, true);
    let both = good["assignments"].as_array().unwrap();
    for (assignments, code) in [
        (json!([both[0]]), "changed_since_review"),
        (
            json!([{"assignment_id":id(1),"revision":"1"},both[1]]),
            "changed_since_review",
        ),
        (json!([both[1], both[0]]), "invalid_params"),
        (json!([both[0], both[0]]), "invalid_params"),
        (
            json!((1..=33)
                .map(|n| json!({"assignment_id":id(n),"revision":"1"}))
                .collect::<Vec<_>>()),
            "invalid_params",
        ),
    ] {
        let mut wrong = good.clone();
        wrong["assignments"] = assignments;
        assert_refusal(change(&f, serde_json::from_value(wrong).unwrap()), code);
        assert_eq!(snapshot(&f, &a), current);
    }
    let mut stale_lift = good.clone();
    stale_lift["lift"]["expected_restriction_revision"] = json!("2");
    assert_refusal(
        change(&f, serde_json::from_value(stale_lift).unwrap()),
        "changed_since_review",
    );
    assert_eq!(snapshot(&f, &a), current);
    let mut missing = good;
    missing.as_object_mut().unwrap().remove("lift");
    assert!(serde_json::from_value::<MailMutation>(missing).is_err());
}
