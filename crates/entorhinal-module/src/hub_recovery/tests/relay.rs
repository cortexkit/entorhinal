use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use futures_util::FutureExt;

use super::{
    propagation::{sample, service},
    *,
};

const OUTGOING_CASES: &str = include_str!(
    "../../../tests/fixtures/callo-recovery/permission-recovery-outgoing-v1/cases.json"
);
const INGEST_CASES: &str =
    include_str!("../../../tests/fixtures/callo-recovery/permission-recovery-ingest-v1/cases.json");
const LISTING_CASES: &str = include_str!(
    "../../../tests/fixtures/callo-recovery/permission-recovery-listing-v1/cases.json"
);
const PEER: &str = "11223344556677889900aabbccddeeff";

fn cases(wire: &str) -> Vec<Value> {
    serde_json::from_str::<Value>(wire).unwrap()["cases"]
        .as_array()
        .unwrap()
        .clone()
}

fn with_peer(name: &str) -> Fixture {
    let mut f = Fixture::new(name, &sample(), A, B);
    f.member
        .episodes
        .insert((PEER.into(), 0), (0, None, f.keys.keys.public_hex()));
    f
}

fn changed_signature(bytes: &[u8]) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    let marker = b"\"sig\":\"";
    let first = bytes
        .windows(marker.len())
        .position(|field| field == marker)
        .unwrap()
        + marker.len();
    bytes[first] = if bytes[first] == b'a' { b'b' } else { b'a' };
    bytes
}

#[tokio::test]
async fn hub_recovery_replays_callosum_ingest_and_only_wakes_for_new_evidence() {
    let mut f = with_peer("hub-recovery-ingest-vectors");
    let (hold, start) = f.start_bodies([Some(0), Some(0)]);
    let bytes = f.signed(&hold, B, 0, false).await;
    let signer = ClaustrumCredentialResolver::with_target(f.keys.clone(), 0);
    for case in cases(INGEST_CASES) {
        let name = case["name"].as_str().unwrap();
        let mut p = case["request"]["params"].clone();
        let prompt = f.sql.recovery_changed().notified();
        tokio::pin!(prompt);
        prompt.as_mut().enable();
        let mut wire = bytes.clone();
        match name {
            "accepted" | "hub_not_ready" | "invalid_params" => (),
            "duplicate" => f.member.episodes.get_mut(&(B.into(), 0)).unwrap().1 = Some(12),
            "writer_unknown" => p["peer_machine_id"] = E.into(),
            "not_ready" => {
                f.with_db(|db| {
                    db.execute("UPDATE identity_log_state SET last_applied_position=5", [])
                        .unwrap();
                });
                wire = f.signed(&start, B, 0, false).await;
            }
            "recovery_capacity" => {
                for id in 3..10 {
                    let incident = IncidentIdentity {
                        incident_id: id.to_string().repeat(32),
                        ..f.identity.clone()
                    };
                    let intent = hold_intent(&incident).unwrap();
                    let body =
                        Body::parse(Kind::Hold, serde_json::from_slice(&intent.body).unwrap())
                            .unwrap();
                    service(&f, &signer)
                        .observe_bucket(&body.key(), f.signed(&body, B, 0, false).await)
                        .await
                        .unwrap();
                }
                let incident = IncidentIdentity {
                    incident_id: "a".repeat(32),
                    ..f.identity.clone()
                };
                let intent = hold_intent(&incident).unwrap();
                let body =
                    Body::parse(Kind::Hold, serde_json::from_slice(&intent.body).unwrap()).unwrap();
                wire = f.signed(&body, B, 0, false).await;
            }
            "signature_invalid" => wire = changed_signature(&wire),
            "recovery_scope_mismatch" => wire = f.signed(&hold, A, 0, true).await,
            "recovery_envelope_too_large" => {
                wire = vec![b'x'; entorhinal_core::hub_recovery::ENVELOPE_LIMIT + 1]
            }
            "recovery_conflict" => {
                service(&f, &signer)
                    .observe_bucket(&start.key(), f.signed(&start, B, 0, false).await)
                    .await
                    .unwrap();
                let mut other = start.value.clone();
                other["start_log_position"] = 7.into();
                wire = f
                    .signed(&Body::parse(Kind::Start, other).unwrap(), B, 0, false)
                    .await;
            }
            _ => panic!("unknown fixture {name}"),
        }
        p["envelope_b64url"] = if name == "invalid_params" {
            "*".to_owned()
        } else {
            URL_SAFE_NO_PAD.encode(wire)
        }
        .into();
        let revision = f.revision();
        let result = if name == "hub_not_ready" {
            let service = service(&f, &signer);
            let held = f.slot.lock().unwrap().take();
            let result = service.run(Request::decode(INGEST, p).unwrap()).await;
            *f.slot.lock().unwrap() = held;
            result
        } else {
            f.serve(case["request"]["method"].as_str().unwrap(), p)
                .await
        };
        f.with_db(|db| {
            db.execute("UPDATE identity_log_state SET last_applied_position=12", [])
                .unwrap();
        });
        if case["reply"]["result"].is_object() {
            assert_eq!(result.unwrap(), case["reply"]["result"], "{name}");
            assert_eq!(f.hub.0.lock().unwrap().values[&hold.key()], bytes);
            assert_eq!(f.hub.0.lock().unwrap().submitted.len(), 1);
        } else {
            assert_eq!(
                result.unwrap_err().code,
                case["reply"]["code"].as_str().unwrap(),
                "{name}"
            );
        }
        assert_eq!(f.revision(), revision + u64::from(name == "accepted"));
        if matches!(name, "accepted" | "duplicate" | "signature_invalid") {
            assert_eq!(prompt.as_mut().now_or_never().is_some(), name == "accepted");
        }
        if name == "duplicate" {
            f.member.episodes.get_mut(&(B.into(), 0)).unwrap().1 = None;
        }
    }
}

#[tokio::test]
async fn hub_recovery_replays_callosum_outgoing_snapshot_cursor_and_limits() {
    let mut f = with_peer("hub-recovery-outgoing-vectors");
    let (hold, start) = f.start_bodies([Some(0), Some(0)]);
    let signer = ClaustrumCredentialResolver::with_target(f.keys.clone(), 0);
    let store = service(&f, &signer);
    for body in [&hold, &start] {
        store
            .observe_bucket(&body.key(), f.signed(body, B, 0, false).await)
            .await
            .unwrap();
    }
    let witnesses_sha256 = entorhinal_catalog::sha256_hex(
        entorhinal_catalog::jcs::to_string(&start.value["witnesses"]).unwrap(),
    );
    let mut ordered = vec![hold.key(), start.key()];
    for index in 0..10 {
        let pairs = (0..64)
            .map(|i| {
                json!([
                    format!("residence.{i:02}{}", "x".repeat(144)),
                    "a".repeat(64)
                ])
            })
            .collect::<Vec<_>>();
        let page = Body::parse(
            Kind::Page,
            json!({"v":1,"incident_id":f.identity.incident_id,
            "hub_id":f.identity.hub_id,"fleet_id":f.identity.fleet_id,"recovery_id":f.recovery,
            "signer":B,"index":index,"witnesses_sha256":witnesses_sha256,"pairs":pairs}),
        )
        .unwrap();
        let bytes = f.signed(&page, B, 0, false).await;
        store.observe_bucket(&page.key(), bytes).await.unwrap();
        ordered.push(page.key());
    }
    ordered.sort();
    let mut cursors: BTreeMap<String, Value> = BTreeMap::new();
    let mut first_later = None;
    for case in cases(OUTGOING_CASES) {
        let name = case["name"].as_str().unwrap();
        let mut p = case["request"]["params"].clone();
        if let Some(cursor) = p["cursor"].as_str() {
            p["cursor"] = cursors[cursor].clone();
        }
        match name {
            "verify_while_offline" => {
                // A new key after the boundary does not change this pass's page.
                let mut body = start.value.clone();
                body["recovery_id"] = "f".repeat(64).into();
                let body = Body::parse(Kind::Start, body).unwrap();
                service(&f, &signer)
                    .observe_bucket(&body.key(), f.signed(&body, B, 0, false).await)
                    .await
                    .unwrap();
                f.restart();
            }
            "removal_now_applied" => {
                f.member.episodes.get_mut(&(PEER.into(), 0)).unwrap().1 = Some(12)
            }
            "relist_from_start" => f.member.episodes.get_mut(&(PEER.into(), 0)).unwrap().1 = None,
            "cursor_refused" => {
                let other = IncidentIdentity {
                    incident_id: "0".repeat(32),
                    ..f.identity.clone()
                };
                let body = Body::parse(
                    Kind::Hold,
                    serde_json::from_slice(&hold_intent(&other).unwrap().body).unwrap(),
                )
                .unwrap();
                service(&f, &signer)
                    .observe_bucket(&body.key(), f.signed(&body, B, 0, false).await)
                    .await
                    .unwrap();
            }
            _ => (),
        }
        let mut result = service(&f, &signer)
            .run(Request::decode(case["request"]["method"].as_str().unwrap(), p).unwrap())
            .await;
        if let Some(code) = case["reply"]["code"].as_str() {
            assert_eq!(result.unwrap_err().code, code, "{name}");
            continue;
        }
        let mut expected = case["reply"]["result"].clone();
        let reply = result.as_mut().unwrap();
        let envelopes = reply["envelopes_b64url"].as_array().unwrap();
        let keys: Vec<String> = envelopes
            .iter()
            .map(|value| {
                let bytes = URL_SAFE_NO_PAD.decode(value.as_str().unwrap()).unwrap();
                serde_json::from_slice::<Value>(&bytes).unwrap()["key"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert!(envelopes.len() <= 10 && serde_json::to_vec(reply).unwrap().len() <= 256 * 1024);
        if let Some(placeholder) = expected["next_cursor"].as_str() {
            assert_eq!(keys, ordered[..10]);
            let cursor = reply["next_cursor"].clone();
            assert!(cursor.as_str().is_some_and(|s| !s.is_empty()));
            cursors.insert(placeholder.to_owned(), cursor.clone());
            expected["next_cursor"] = cursor;
        } else {
            assert!(reply.get("next_cursor").is_none());
            if name == "later_page" {
                assert_eq!(keys, ordered[10..]);
                first_later = Some(reply.clone());
            } else if name == "verify_while_offline" {
                assert_eq!(Some(&*reply), first_later.as_ref());
            }
        }
        // The recordings use placeholder envelope bytes and counts on the first page.
        expected["envelopes_b64url"] = reply["envelopes_b64url"].clone();
        assert_eq!(*reply, expected, "{name}");
    }
    for invalid in [json!(null), json!(""), json!("opaque")] {
        assert_eq!(
            Request::decode(OUTGOING, json!({"peer_machine_id":PEER,"cursor":invalid}))
                .err()
                .unwrap()
                .code,
            "invalid_params"
        );
    }
}

#[tokio::test]
async fn hub_recovery_replays_callosum_listing_watch_with_canonical_revisions() {
    use tokio::sync::mpsc;
    struct Sink(mpsc::UnboundedSender<Vec<u8>>);
    #[async_trait::async_trait]
    impl crate::watches::WatchTransport for Sink {
        async fn emit(&self, bytes: Vec<u8>) -> Result<(), HandlerError> {
            self.0.send(bytes).unwrap();
            Ok(())
        }
        async fn ended(&self) {
            std::future::pending::<()>().await;
        }
    }

    let case = &cases(LISTING_CASES)[0];
    let f = with_peer("hub-recovery-listing-vectors");
    f.with_db(|db| {
        db.execute("UPDATE identity_log_state SET recovery_revision=7", [])
            .unwrap();
    });
    let handler = ProjectsHandler::with_runtime("recovery-watch".into(), || 0);
    *handler.store.lock().unwrap() = Some(f.sql.test_store());
    let route = (1, 1);
    handler.route_admissions().insert(
        route,
        crate::RouteAdmission::from_bind(Some(crate::tests::reserved("callosum")), None),
    );
    let (send, mut notices) = mpsc::unbounded_channel();
    let sink = Sink(send);
    let request = serde_json::to_vec(&case["request"]).unwrap();
    let watch = handler.serve_watch(&sink, &request, route);
    let writer = async {
        let initial: Value = serde_json::from_slice(&notices.recv().await.unwrap()).unwrap();
        assert_eq!(initial, case["notices"][0]);
        let signer = ClaustrumCredentialResolver::with_target(f.keys.clone(), 0);
        let (hold, _) = f.start_bodies([Some(0), Some(0)]);
        let mut service = service(&f, &signer);
        service.sql = handler.served_hub_sql();
        let bytes = f.signed(&hold, B, 0, false).await;
        service
            .observe_bucket(&hold.key(), bytes.clone())
            .await
            .unwrap();
        service.observe_bucket(&hold.key(), bytes).await.unwrap();
        let changed: Value = serde_json::from_slice(&notices.recv().await.unwrap()).unwrap();
        assert_ne!(
            changed, case["notices"][1],
            "noncanonical revision is a Callosum rejection case"
        );
        assert_eq!(changed, case["notices"][2]);
        handler.admission_for(route).disconnected.cancel();
    };
    let (outcome, ()) = tokio::join!(watch, writer);
    assert!(matches!(outcome, crate::HandlerOutcome::Streamed));
    let (send, mut notices) = mpsc::unbounded_channel();
    let sink = Sink(send);
    let replacement = (2, 1);
    handler.route_admissions().insert(
        replacement,
        crate::RouteAdmission::from_bind(Some(crate::tests::reserved("callosum")), None),
    );
    let watch = handler.serve_watch(&sink, &request, replacement);
    let reader = async {
        let notice: Value = serde_json::from_slice(&notices.recv().await.unwrap()).unwrap();
        assert_eq!(notice, case["notices"][2]);
        handler.admission_for(replacement).disconnected.cancel();
    };
    let (outcome, ()) = tokio::join!(watch, reader);
    assert!(matches!(outcome, crate::HandlerOutcome::Streamed));
}
