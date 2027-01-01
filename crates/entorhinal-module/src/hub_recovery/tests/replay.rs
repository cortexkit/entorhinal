use super::*;

const SIGNED: &str = include_str!(
    "../../../tests/fixtures/callo-recovery/permission-recovery-signed-bodies-v1/cases.json"
);
const PUBLICATION: &str = include_str!(
    "../../../tests/fixtures/callo-recovery/permission-recovery-publication-v1/cases.json"
);
const RECEIPTS: &str = include_str!(
    "../../../tests/fixtures/callo-recovery/permission-recovery-receipts-v1/cases.json"
);

fn cases(fixture: &str) -> Vec<Value> {
    serde_json::from_str::<Value>(fixture).unwrap()["cases"]
        .as_array()
        .unwrap()
        .clone()
}

fn params(case: &Value) -> &Value {
    &case["request"]["params"]
}

fn name(case: &Value) -> &str {
    case["name"].as_str().unwrap()
}

async fn replay(f: &Fixture, case: &Value) -> Result<Value, HandlerError> {
    f.serve(
        case["request"]["method"].as_str().unwrap(),
        params(case).clone(),
    )
    .await
}

#[tokio::test]
async fn hub_recovery_replays_callosum_signed_bodies() {
    let vectors = cases(SIGNED);
    let f = Fixture::new("recovery-signed", &params(&vectors[0])["body"], E, F);
    f.seed().await;
    for case in vectors {
        let name = name(&case);
        let reply = &case["reply"];
        f.hub.0.lock().unwrap().fill_to(17_920);
        f.hub.0.lock().unwrap().scripted_size = if name == "page_too_large" {
            Some(15_873)
        } else {
            reply["signed_bytes"].as_u64().map(|n| n as usize)
        };
        let writes = f.hub.0.lock().unwrap().submitted.len();
        let result = if name == "read_missing_page" {
            // The caller's missing-page case models a separate reader that
            // has never seen page one, not a deletion from a warmed cache.
            let identity = &f.identity;
            let sample = json!({"incident_id":identity.incident_id,"fleet_id":identity.fleet_id,
                "hub_id":identity.hub_id,"recovery_id":f.recovery});
            let reader = Fixture::new("recovery-signed-missing", &sample, E, F);
            let missing = record::key(Kind::Page, &f.recovery, E, Some(1));
            reader.hub.0.lock().unwrap().values = f
                .hub
                .0
                .lock()
                .unwrap()
                .values
                .iter()
                .filter(|(key, _)| **key != missing)
                .map(|(key, bytes)| (key.clone(), bytes.clone()))
                .collect();
            replay(&reader, &case).await
        } else {
            replay(&f, &case).await
        };
        let actual = match result {
            Ok(result) => result,
            Err(error) => json!({"error":{"code":error.code}}),
        };
        assert_eq!(actual, *reply, "{name}");
        if params(&case)["check_only"] == true {
            assert_eq!(f.hub.0.lock().unwrap().submitted.len(), writes);
        }
    }
    assert_eq!(f.hub.0.lock().unwrap().submitted.len(), 4);
}

#[tokio::test]
async fn hub_recovery_replays_callosum_publication_refusals_and_restarts() {
    let vectors = cases(PUBLICATION);
    let sample = &params(&vectors[0])["body"];
    let f = Fixture::new("recovery-publication", sample, A, B);
    f.seed().await;
    for case in &vectors {
        let name = name(case);
        let code = case["reply"]["code"].as_str();
        f.hub
            .0
            .lock()
            .unwrap()
            .fill_to(if code == Some("recovery_capacity") {
                0
            } else {
                100_000
            });
        let result = match name {
            "invalid_params" => {
                // Callosum scripted this refusal for the same valid request as
                // `full_after_preflight`. Prove ENTO actually checks shape.
                let mut malformed = params(case).clone();
                malformed["body"]["index"] = json!("0");
                f.serve(PUBLISH, malformed).await
            }
            "unknown_incident" => {
                let empty = Fixture::new("recovery-absent", sample, A, B);
                replay(&empty, case).await
            }
            "wrong_scope" => f.serve_as(B, PUBLISH, params(case).clone()).await,
            "different_page" => {
                let other = Fixture::new("recovery-conflict", sample, A, B);
                other.seed().await;
                let mut different = params(case).clone();
                different["body"]["pairs"][0][1] = "7".repeat(64).into();
                assert_eq!(other.serve(PUBLISH, different).await.unwrap(), json!({}));
                replay(&other, case).await
            }
            "hub_not_ready" => {
                f.hub.0.lock().unwrap().cut = Some(Cut::Before);
                replay(&f, case).await
            }
            "vault_unavailable" => {
                // The scripted vault outage precedes a local save. Use a
                // fresh store; the preceding case already saved its envelope.
                let other = Fixture::new("recovery-vault", sample, A, B);
                other.seed().await;
                other.keys.refused.store(true, Ordering::Relaxed);
                replay(&other, case).await
            }
            _ => replay(&f, case).await,
        };
        if let Some(code) = code {
            assert_eq!(result.unwrap_err().code, code, "{name}");
        } else {
            assert_eq!(result.unwrap(), case["reply"]["result"], "{name}");
        }
        if name.contains("before_reply_loss") || name.contains("overtaken_link") {
            f.restart();
        }
    }
    let hub = f.hub.0.lock().unwrap();
    assert_eq!(
        hub.values.len(),
        6,
        "hold, start, two pages, receipt and done"
    );
    assert_eq!(
        hub.submitted[0], hub.submitted[1],
        "saved bytes survive the absent acknowledgment"
    );
    assert_eq!(f.keys.signs.load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn hub_recovery_replays_callosum_receipts_from_verified_envelopes() {
    let v = cases(RECEIPTS);
    let a = Body::parse(Kind::Receipt, v[1]["reply"]["result"]["body"].clone()).unwrap();
    let b = Body::parse(Kind::Receipt, v[9]["reply"]["result"]["body"].clone()).unwrap();
    let page0 = Body::parse(Kind::Page, v[10]["reply"]["result"]["body"].clone()).unwrap();
    let wrong = Body::parse(Kind::Page, v[17]["reply"]["result"]["body"].clone()).unwrap();
    let right = Body::parse(Kind::Page, v[29]["reply"]["result"]["body"].clone()).unwrap();
    for (phase, (begin, end)) in [(0, 3), (3, 6), (6, 12), (12, 18), (18, 24), (24, 30)]
        .into_iter()
        .enumerate()
    {
        let mut f = Fixture::new("recovery-receipts", &a.value, A, B);
        f.seed().await;
        f.put(&a, 0).await;
        if phase >= 1 {
            f.member.episodes.get_mut(&(B.into(), 0)).unwrap().1 = Some(9);
            f.with_db(|db| {
                db.execute("INSERT INTO hub_log_writer VALUES(9,?1,?2,0)", [E, A])
                    .unwrap();
                db.execute(
                    "INSERT INTO hub_membership VALUES(9,'member.removed','{}')",
                    [],
                )
                .unwrap();
            });
        }
        if phase >= 2 {
            f.put(&b, 0).await;
            f.put(&page0, 0).await;
        }
        if phase == 3 {
            f.put(&wrong, 0).await;
        }
        if phase == 4 {
            f.put(&right, 0).await;
            f.serve(READ, params(&v[29]).clone()).await.unwrap();
            f.put(&wrong, 0).await;
        }
        if phase == 5 {
            f.put(&right, 0).await;
        }
        for (i, case) in v.iter().enumerate().take(end).skip(begin) {
            let result = replay(&f, case).await;
            let mut expected = case["reply"]["result"].clone();
            match i {
                // Callosum's fake peer says verified then scripts a missing,
                // a mismatched, or a contested page. ENTO verifies all pages.
                8 | 20 => expected["receipt_state"] = "partial".into(),
                14 => expected["receipt_state"] = "unknown".into(),
                _ => {}
            }
            if matches!(i, 11 | 23) {
                assert_eq!(result.unwrap_err().code, "not_ready", "case {i}");
            } else {
                if expected.get("recovery_revision").is_some() {
                    expected["recovery_revision"] = f.revision().into();
                }
                assert_eq!(result.unwrap(), expected, "case {i}");
            }
        }
    }
}

#[tokio::test]
async fn hub_recovery_each_lost_reply_and_power_cut_reuses_the_saved_envelope() {
    let vectors = cases(SIGNED);
    let f = Fixture::new("recovery-lost-ack", &params(&vectors[0])["body"], E, F);
    f.seed().await;
    for (i, case) in vectors
        .iter()
        .filter(|case| name(case).starts_with("publish_"))
        .enumerate()
    {
        let body = Body::parse(
            serde_json::from_value(params(case)["kind"].clone()).unwrap(),
            params(case)["body"].clone(),
        )
        .unwrap();
        let key = body.key();
        let signs = f.keys.signs.load(Ordering::Relaxed);
        f.hub.0.lock().unwrap().cut = Some(Cut::Before);
        assert_eq!(replay(&f, case).await.unwrap_err().code, "hub_not_ready");
        assert!(!f.hub.0.lock().unwrap().values.contains_key(&key));
        let saved = f
            .sql
            .test_store()
            .hub_recovery_record(&key)
            .unwrap()
            .unwrap();
        f.restart();
        let revision = f.revision();
        assert_eq!(
            f.sql.test_store().hub_recovery_record(&key).unwrap(),
            Some(saved.clone())
        );
        f.hub.0.lock().unwrap().cut = Some(Cut::After);
        assert_eq!(replay(&f, case).await.unwrap_err().code, "hub_not_ready");
        f.restart();
        assert_eq!(replay(&f, case).await.unwrap(), json!({}));
        let entorhinal_core::hub_recovery::StoredRecoveryRecord::Verified { envelope, .. } = saved
        else {
            panic!("lost local envelope")
        };
        let hub = f.hub.0.lock().unwrap();
        assert_eq!(hub.values.get(&key), Some(&envelope));
        assert_eq!(
            &hub.submitted[i * 2..i * 2 + 2],
            &[(key.clone(), envelope.clone()), (key, envelope)]
        );
        assert_eq!(f.keys.signs.load(Ordering::Relaxed), signs + 1);
        assert_eq!(f.revision(), revision);
    }
}

#[tokio::test]
async fn hub_recovery_tampered_and_out_of_scope_records_count_for_nothing() {
    let vectors = cases(SIGNED);
    let page = vectors
        .iter()
        .find(|c| name(c) == "publish_page_zero")
        .unwrap();
    let sample = &params(page)["body"];
    let read = vectors
        .iter()
        .find(|c| name(c) == "read_page_zero")
        .unwrap();
    for case in [
        "changed_byte",
        "other_signer",
        "wrong_fleet",
        "wrong_hub",
        "other_origin",
    ] {
        let f = Fixture::new("recovery-invalid-proof", sample, E, F);
        let (hold, start) = f.start_bodies([Some(0), Some(0)]);
        let good_page = Body::parse(Kind::Page, sample.clone()).unwrap();
        f.put(&hold, 0).await;
        if case == "other_origin" {
            let bytes = f.signed(&start, E, 0, true).await;
            f.hub.0.lock().unwrap().values.insert(start.key(), bytes);
        } else {
            f.put(&start, 0).await;
        }
        let bad = match case {
            "changed_byte" => {
                let mut bytes = f.signed(&good_page, E, 0, true).await;
                let offset = bytes
                    .windows(32)
                    .position(|w| w == b"11111111111111111111111111111111")
                    .unwrap();
                bytes[offset] = b'2';
                bytes
            }
            "other_signer" => f.signed(&good_page, F, 0, false).await,
            "wrong_fleet" | "wrong_hub" => {
                let mut wrong = sample.clone();
                if case == "wrong_fleet" {
                    wrong["fleet_id"] = "0".repeat(32).into();
                } else {
                    wrong["hub_id"] = "0".repeat(64).into();
                }
                f.signed(&Body::parse(Kind::Page, wrong).unwrap(), E, 0, true)
                    .await
            }
            _ => f.signed(&good_page, E, 0, true).await,
        };
        f.hub.0.lock().unwrap().values.insert(good_page.key(), bad);
        assert_eq!(
            replay(&f, read).await.unwrap_err().code,
            "not_ready",
            "{case}"
        );
        assert!(f
            .sql
            .test_store()
            .hub_recovery_record(&good_page.key())
            .unwrap()
            .is_none());
        assert_eq!(f.revision(), if case == "other_origin" { 0 } else { 2 });
    }
}

#[tokio::test]
async fn hub_recovery_reserved_space_still_accepts_move_and_role_renewal() {
    let vectors = cases(PUBLICATION);
    let case = &vectors[0];
    let f = Fixture::new("recovery-reserve", &params(case)["body"], A, B);
    f.seed().await;
    f.hub.0.lock().unwrap().fill_to(0);
    assert_eq!(
        replay(&f, case).await.unwrap_err().code,
        "recovery_capacity"
    );
    let mut hub = f.hub.0.lock().unwrap();
    assert!(hub.submitted.is_empty());
    hub.normal_write("move.test", vec![1; 1024]);
    hub.normal_write("role.executive", vec![2; 1024]);
    hub.normal_write("role.executive", vec![3; 1024]);
    assert_eq!(hub.values["role.executive"], vec![3; 1024]);
}

#[tokio::test]
async fn hub_recovery_null_witness_uses_only_its_first_post_start_episode() {
    let vectors = cases(SIGNED);
    let page = vectors
        .iter()
        .find(|c| name(c) == "publish_page_zero")
        .unwrap();
    let body = Body::parse(Kind::Page, params(page)["body"].clone()).unwrap();
    let read = vectors
        .iter()
        .find(|c| name(c) == "read_page_zero")
        .unwrap();
    let mut f = Fixture::new("recovery-null-witness", &body.value, E, F);
    f.member.episodes.remove(&(E.into(), 0));
    let (hold, start) = f.start_bodies([None, Some(0)]);
    f.put(&hold, 0).await;
    f.put(&start, 0).await;
    let mut witness = params(read).clone();
    witness.as_object_mut().unwrap().remove("index");
    let before = f.serve(WITNESS, witness.clone()).await.unwrap();
    assert_eq!(before["state"], "not_admitted");
    assert_eq!(before["receipt_state"], "absent");
    assert_eq!(before["done"], false);
    f.member
        .episodes
        .insert((E.into(), 1), (8, None, f.keys.keys.public_hex()));
    // Both signatures verify under the stand-in vault key, but only episode 1
    // is the membership episode the start allows this witness to use.
    f.member
        .episodes
        .insert((E.into(), 2), (11, None, f.keys.keys.public_hex()));
    f.put(&body, 2).await;
    assert_eq!(replay(&f, read).await.unwrap_err().code, "not_ready");
    f.put(&body, 1).await;
    assert_eq!(replay(&f, read).await.unwrap(), read["reply"]);
    let after = f.serve(WITNESS, witness).await.unwrap();
    assert_eq!(after["state"], "active_member");
    assert_eq!(after["receipt_state"], "partial");
}

#[tokio::test]
async fn hub_recovery_origin_restarts_after_admission_before_signing_intents() {
    let vectors = cases(PUBLICATION);
    let mut f = Fixture::new("recovery-origin-cut", &params(&vectors[0])["body"], A, B);
    f.member.episodes.remove(&(B.into(), 0));
    let intents = origin_intents(
        &f.identity,
        &f.recovery,
        6,
        &[A.into(), B.into()],
        &[Some(0), None],
    )
    .unwrap();
    let store = f.sql.test_store();
    store
        .record_hub_reconcile_incident(
            &f.identity,
            entorhinal_core::hub_reconcile::Cause::HubLogGap,
            1,
            Some(6),
        )
        .unwrap()
        .unwrap();
    store
        .record_hold_acknowledged(&f.identity.incident_id)
        .unwrap();
    store
        .record_start_plan_with_intents(
            &f.identity.incident_id,
            &f.recovery,
            &[A.into(), B.into()],
            &intents,
        )
        .unwrap();
    drop(store);
    async fn sign(f: &Fixture, confirmed: Option<&str>) {
        let store = f.sql.test_store();
        let signer = ClaustrumCredentialResolver::with_target(f.other_keys.clone(), 0);
        Service {
            sql: f.sql.clone(),
            snapshot: store.hub_recovery_snapshot().unwrap(),
            membership: &f.member,
            signer: &signer,
            vault: &f.keys.keys,
            machine: B,
            bucket: None,
            deadline: Instant::now() + Duration::from_secs(10),
        }
        .sign_intents(
            OriginIntents::new(store.hub_recovery_intents(B).unwrap()),
            confirmed,
        )
        .await
        .unwrap();
    }
    sign(&f, Some(&f.recovery)).await;
    assert_eq!(f.revision(), 0);
    assert_eq!(f.sql.test_store().hub_recovery_intents(B).unwrap().len(), 2);
    f.member
        .episodes
        .insert((B.into(), 1), (8, None, f.other_keys.public_hex()));
    // Admission has reached the applied cursor but no signing has happened.
    f.restart();
    assert_eq!(f.sql.test_store().hub_recovery_intents(B).unwrap().len(), 2);
    sign(&f, None).await;
    assert!(f
        .sql
        .test_store()
        .hub_recovery_intents(B)
        .unwrap()
        .is_empty());
    let store = f.sql.test_store();
    for intent in intents {
        let key = intent.row.key;
        let stored = store.hub_recovery_record(&key).unwrap().unwrap();
        let entorhinal_core::hub_recovery::StoredRecoveryRecord::Verified { envelope, .. } = stored
        else {
            panic!("unsigned intent")
        };
        let wire = UnverifiedRecord::parse(&key, &envelope).unwrap();
        assert_eq!(wire.header().writer_ep, 1);
        assert!(wire.signed_by(&f.other_keys.public_hex()));
    }
    sign(&f, None).await;
    assert_eq!(f.revision(), 2);
    assert!(
        f.hub.0.lock().unwrap().values.is_empty(),
        "part one never puts hold or start in the bucket"
    );
}
