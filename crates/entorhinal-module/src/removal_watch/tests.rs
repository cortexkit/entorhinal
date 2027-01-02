use super::*;
use crate::{
    fake_daemon::{DaemonCall, DaemonSnapshot, FakeDaemon},
    participant_discovery::ParticipantDiscovery,
    tests::scratch_descriptor,
};
use entorhinal_core::{computer_replacement::ComputerFence, RegistryStore};
use serde_json::Value;

fn remote(at_ms: i64) -> RemovalObservation {
    RemovalObservation::Removed {
        at_ms,
        by: RemovedBy::OtherDevice,
        box_id: Some("ac".repeat(16)),
    }
}

fn resting_time(store: &RegistryStore) -> Option<i64> {
    match store.fence() {
        Some(ComputerFence::Removed(row)) => Some(row.at_ms),
        _ => None,
    }
}

#[test]
fn agent_rest_applies_every_keybook_record_from_each_stored_state() {
    let suite: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/key-book-own-removal-v1/cases.json"
    ))
    .unwrap();
    let cases = suite["cases"].as_array().unwrap();
    let first = cases[1]["reply"]["removed_from_account"]["at_ms"]
        .as_i64()
        .unwrap();
    let second = cases[6]["reply"]["removed_from_account"]["at_ms"]
        .as_i64()
        .unwrap();
    let expected = [
        ("in_the_account", [None, None, None]),
        (
            "removed_by_another_device",
            [Some(first), Some(first), None],
        ),
        (
            "in_another_account_whose_work_is_not_confirmed",
            [None, Some(first), None],
        ),
        ("left_by_itself", [None, None, None]),
        (
            "removal_written_down_by_an_older_version",
            [None, None, None],
        ),
        ("back_in_the_account", [None, None, None]),
        (
            "removed_by_another_device_after_an_own_leave_that_never_went_out",
            [Some(second), Some(second), Some(second)],
        ),
    ];
    assert_eq!(cases.len(), expected.len());
    let (dir, descriptor) = scratch_descriptor("agent-rest-keybook");
    let store = RegistryStore::open(&descriptor).unwrap();
    for (case, (name, across_states)) in cases.iter().zip(expected) {
        assert_eq!(case["name"], name);
        let frame = decode(case["reply"].to_string().as_bytes()).unwrap();
        for (start, expected) in across_states.into_iter().enumerate() {
            store
                .record_removal(RemovalObservation::InAccount, true)
                .unwrap();
            if start != 0 {
                store.record_removal(remote(first), true).unwrap();
            }
            if start == 2 {
                assert!(store.end_rest(first, "operator", 90).unwrap());
            }
            store.record_removal(frame.clone(), true).unwrap();
            assert_eq!(resting_time(&store), expected, "{name} from state {start}");
        }
    }
    store
        .record_removal(RemovalObservation::InAccount, false)
        .unwrap();
    store.record_removal(remote(first), true).unwrap();
    for by in [Value::Null, json!("future_word")] {
        let frame =
            json!({"fleet_id":null,"removed_from_account":{"at_ms":first,"by":by},"future":{}});
        store
            .record_removal(decode(frame.to_string().as_bytes()).unwrap(), false)
            .unwrap();
        assert_eq!(resting_time(&store), Some(first));
    }
    store.record_removal(remote(second), false).unwrap();
    assert_eq!(resting_time(&store), Some(second));
    for bad in [
        "{}",
        "null",
        r#"{"error":"unsupported"}"#,
        r#"{"fleet_id":null,"removed_from_account":{"by":"other_device"}}"#,
    ] {
        assert_eq!(decode(bad.as_bytes()), None);
    }
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[async_trait::async_trait]
impl crate::catalog_consumer::ConsumerDiscovery for FakeDaemon {
    async fn catalog_list(
        &self,
    ) -> Result<subc_client_rs::CatalogList, crate::log_client::TransportError> {
        ParticipantDiscovery::catalog_list(self).await
    }

    async fn open(
        &self,
        _: &str,
    ) -> Result<Arc<dyn crate::log_client::LogTransport>, crate::log_client::TransportError> {
        panic!("checking a declaration must not open a route to Agent Coordination")
    }
}

fn catalog(generation: u64, supported: bool) -> DaemonSnapshot {
    DaemonSnapshot::new(
        generation,
        vec![],
        vec![json!({
            "module_id":"prefrontal", "state":"running", "version":"0.1.27", "package_id":"prefrontal",
            "ready":true, "roles":[], "control_ops":[], "capabilities":{"provides": if supported { vec![CAPABILITY] } else { vec![] },"requires":[]},
        })],
    )
}

#[tokio::test]
async fn agent_rest_begins_when_a_new_registration_declares_support() {
    let (dir, descriptor) = scratch_descriptor("agent-rest-registration");
    let store = RegistryStore::open(&descriptor).unwrap();
    let daemon = Arc::new(FakeDaemon::new(catalog(1, false)));
    let mut handler = ProjectsHandler::with_runtime("registration".into(), || 700);
    handler.provider_resolver = daemon.clone();
    *handler.store.lock().unwrap() = Some(store.clone());
    let handler = Arc::new(handler);
    handler
        .apply_removal_observation(remote(20), capable(daemon.as_ref()).await)
        .await
        .unwrap();
    assert!(store.removal_waits_for_capability());
    assert!(store.fence().is_none());

    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let (handler, daemon, stop) = (Arc::downgrade(&handler), daemon.clone(), stop.clone());
        async move { watch_registration(&handler, daemon.as_ref(), &stop).await }
    });
    time::timeout(Duration::from_secs(5), async {
        while daemon
            .calls()
            .iter()
            .filter(|call| **call == DaemonCall::CatalogList)
            .count()
            < 2
        {
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    // Connected Devices sends no further removal notices. The new registration
    // alone must start the pending rest, before the timer retries discovery.
    daemon.restart(catalog(2, true));
    daemon.catalog_notice(Some(2));
    time::timeout(Duration::from_secs(5), async {
        while resting_time(&store) != Some(20) {
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    daemon.restart(DaemonSnapshot::new(3, vec![], vec![]));
    assert!(!capable(daemon.as_ref()).await);
    handler
        .apply_removal_observation(remote(20), false)
        .await
        .unwrap();
    assert_eq!(resting_time(&store), Some(20));
    stop.cancel();
    task.await.unwrap();
    drop(handler);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
