use super::*;

fn creator_fixture() -> Fixture {
    let f = Fixture::new("first-residence", "first_place_write_ok");
    let store = f.residence.sql.test_store();
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.create",
            json!({"role":"assistant","tag":"test","name":"Willow","request_key":"create"}),
            1000,
            Some(AGENT),
        )
        .unwrap();
    store
        .apply_entry("fixture.creator", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE registry_journal SET entry_id=?1, log_position=1 WHERE op='agent.create'",
                [CREATE_ID],
            )?;
            tx.execute(
                "INSERT INTO hub_log_writer VALUES(1,?1,?2,0)",
                [CREATE_ID, A],
            )?;
            tx.execute(
                "UPDATE identity_log_state SET last_applied_position=1 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.hub_agent_creator_through(AGENT, 1).unwrap(),
        Some((A.into(), 0))
    );
    f
}

fn rejoin(f: &Fixture) {
    f.backend.applied.store(2, Ordering::Relaxed);
    f.backend.writer_episode.store(2, Ordering::Relaxed);
}

#[tokio::test]
async fn hub_join_first_place_repairs_closed_create_and_peer_accepts_it() {
    let f = creator_fixture();
    f.residence.watched.write().unwrap().initial = true;
    // The ordinary create still owns the job while its episode is open.
    assert!(!f.residence.recover_first_places().await.unwrap());
    assert_eq!(f.backend.writes.load(Ordering::Relaxed), 0);
    rejoin(&f);
    f.residence.watched.write().unwrap().initial = false;
    assert!(!f.residence.recover_first_places().await.unwrap());
    assert_eq!(f.backend.writes.load(Ordering::Relaxed), 0);
    f.residence.watched.write().unwrap().initial = true;
    assert!(!f.residence.recover_first_places().await.unwrap());
    let (writer_ep, key, expected, body) = f
        .backend
        .first_place_write
        .lock()
        .unwrap()
        .take()
        .expect("closed create was repaired");
    assert_eq!(writer_ep, 2);
    assert_eq!(expected, 0);
    assert_eq!(
        body,
        json!({"v":1,"holder":A,"holder_ep":2,"gen":2,"writer":A,"forced":true})
    );

    // Feed the published form to the same unchanged validation older peers use.
    let peer = creator_fixture();
    rejoin(&peer);
    let signer = ClaustrumCredentialResolver::with_target(peer.backend.keys.clone(), 0);
    let bytes = crate::fleet_record::prepare(
        &signer,
        peer.backend.keys.as_ref(),
        &Header {
            kind: "residence".into(),
            key: key.clone(),
            writer: A.into(),
            writer_ep,
            entry_id: CREATE_ID.into(),
        },
        &body,
    )
    .await
    .unwrap()
    .into_bytes();
    assert_eq!(
        peer.residence
            .judge(
                AGENT,
                &key,
                &bytes,
                None,
                &mut None,
                Instant::now() + BUDGET
            )
            .await
            .unwrap()
            .body,
        body
    );
    *f.backend.fenced_residence.lock().unwrap() = Some(hub_write::KvEntry {
        revision: 1,
        value: Some(bytes),
    });
    assert!(!f.residence.recover_first_places().await.unwrap());
    assert_eq!(f.backend.writes.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn hub_join_first_place_never_overwrites_a_bucket_entry() {
    let f = creator_fixture();
    rejoin(&f);
    f.residence.watched.write().unwrap().initial = true;
    // Neither unaccepted bytes nor a tombstone are missing keys, even when
    // replay left no accepted claim in the local cache.
    for value in [Some(b"not accepted".to_vec()), None] {
        *f.backend.fenced_residence.lock().unwrap() =
            Some(hub_write::KvEntry { revision: 7, value });
        assert!(!f.residence.recover_first_places().await.unwrap());
        assert_eq!(f.backend.writes.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn hub_join_first_place_respects_move_join_and_replacement_fences() {
    use entorhinal_core::computer_replacement::{IncomingReplacement, ReplacementState};

    for fence in ["open move", "hold", "join", "replacement"] {
        let f = creator_fixture();
        rejoin(&f);
        f.residence.watched.write().unwrap().initial = true;
        let store = f.residence.sql.test_store();
        match fence {
            "open move" => {
                let mut move_row = crate::session_move::archive_tests::row(
                    &"d0".repeat(16),
                    entorhinal_core::move_store::MoveSide::Source,
                    None,
                    json!({}),
                );
                move_row.agent_id = AGENT.into();
                store.insert_agent_move(&move_row).unwrap();
            }
            "hold" => {
                store
                    .apply_entry("fixture.hold", "{}", "test", None, |tx| {
                        tx.execute(
                        "UPDATE identity_log_state SET hub_move_hold_until_ms=1000000 WHERE id=1",
                        [],
                    )?;
                        Ok(())
                    })
                    .unwrap();
            }
            "join" => assert!(store
                .begin_hub_join("hub", "fleet", "old-fleet", &json!({}))
                .unwrap()),
            "replacement" => {
                store
                    .record_replacement_notice(Some(IncomingReplacement {
                        id: "fixture-replacement".into(),
                        by: Some(B.into()),
                        at_ms: 2000,
                        state: ReplacementState::Replaced,
                        same_key: false,
                    }))
                    .unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            !f.residence.recover_first_places().await.unwrap(),
            "{fence}"
        );
        assert_eq!(f.backend.writes.load(Ordering::Relaxed), 0, "{fence}");
    }
}
