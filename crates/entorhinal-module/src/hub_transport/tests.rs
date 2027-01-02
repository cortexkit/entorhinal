use std::{future::Future, task::Poll};

use futures_util::{poll, stream};

use super::*;
use crate::tests::log_surface_handler;
use subc_client_rs::{HealthStatus, ModuleHandler};

mod live;

#[tokio::test]
async fn health_summarizes_hub_seeding() {
    let handler = crate::ProjectsHandler::with_runtime("hub-seeding-health".into(), || 7);
    handler.health.store_ready.store(true, Ordering::Relaxed);
    let movement = &handler.health.hub.movement;
    movement.set_installed(Some("old-hub".into()));
    movement.observe(crate::hub_move::ConnectionState {
        hub: Some(crate::hub_move::HubRef {
            id: "new-hub".into(),
            generation: 2,
        }),
        moving: false,
    });

    let report = handler.health().await;
    assert_eq!(report.status, HealthStatus::Degraded);
    assert_eq!(report.detail.as_deref(), Some("hub_seeding"));
    assert_eq!(
        report.summary.as_deref(),
        Some("Getting this computer's Fonsos and projects ready to sync.")
    );
}

#[tokio::test]
async fn health_summarizes_a_hub_bucket_reset() {
    let handler = crate::ProjectsHandler::with_runtime("hub-reset-health".into(), || 7);
    handler.health.store_ready.store(true, Ordering::Relaxed);
    handler.health.hub.mark_bucket_reset();

    let report = handler.health().await;
    assert_eq!(report.status, HealthStatus::Degraded);
    assert_eq!(report.detail.as_deref(), Some("hub_bucket_reset"));
    assert_eq!(
        report.summary.as_deref(),
        Some("Your main computer no longer knows where your Fonsos live. It needs a repair.")
    );
}

#[tokio::test]
async fn join_request_and_health_survive_bucket_reset_during_live_hub_switch() {
    let handler = crate::ProjectsHandler::with_runtime("hub-join-reset".into(), || 7);
    handler.health.store_ready.store(true, Ordering::Relaxed);
    let old_hub = "aa".repeat(32);
    let new_hub = crate::hub_move::HubRef {
        id: "bb".repeat(32),
        generation: 2,
    };
    let target = crate::hub_join::Target {
        hub: new_hub.clone(),
        fleet: "fleet-b".into(),
        old_fleet: "fleet-a".into(),
    };
    handler.health.hub.movement.set_installed(Some(old_hub));
    handler.health.hub.mark_bucket_reset();
    handler
        .health
        .hub
        .movement
        .observe(crate::hub_move::ConnectionState {
            hub: Some(new_hub),
            moving: false,
        });
    handler
        .health
        .hub
        .movement
        .set_join_target(Some(target.clone()))
        .unwrap();

    // Health summary matches detail (`hub_join_pending`) rather than showing the
    // stale bucket-reset message or `hub_seeding` while waiting for operator
    // confirmation on this computer.
    let report = handler.health().await;
    assert_eq!(report.status, HealthStatus::Degraded);
    assert_eq!(report.detail.as_deref(), Some("hub_join_pending"));
    assert_eq!(
        report.summary.as_deref(),
        Some("Syncing with another main computer waits for your confirmation on this computer.")
    );

    // Once confirmation starts applying the join, health switches to `hub_seeding`.
    handler
        .health
        .hub
        .movement
        .join_applying
        .store(true, Ordering::Release);
    let applying = handler.health().await;
    assert_eq!(applying.status, HealthStatus::Degraded);
    assert_eq!(applying.detail.as_deref(), Some("hub_seeding"));
    assert_eq!(
        applying.summary.as_deref(),
        Some("Getting this computer's Fonsos and projects ready to sync.")
    );

    handler
        .health
        .hub
        .movement
        .join_applying
        .store(false, Ordering::Release);

    // Writing `wrapreq.<own_box>` onto the new target hub must not deadlock on
    // the old bucket's `bucket_reset` latch; unrelated keys and breaches still refuse.
    assert!(handler
        .health
        .hub
        .require_join_request(&target, "box-b", "wrapreq.box-b")
        .is_ok());
    assert_eq!(
        handler
            .health
            .hub
            .require_join_request(&target, "box-b", "residence.agent")
            .unwrap_err()
            .code,
        "hub_not_ready"
    );

    // After the hub switch settles (`seeding() == false`, `join_target` cleared)
    // while `pending_join` is still publishing writes or claiming Fonsos, health
    // must keep reporting `hub_seeding` instead of flipping to Ok.
    handler
        .health
        .hub
        .movement
        .join_applying
        .store(true, Ordering::Release);
    handler.health.hub.movement.set_join_target(None).unwrap();
    handler
        .health
        .hub
        .movement
        .set_installed(Some(target.hub.id.clone()));
    assert!(!handler.health.hub.movement.seeding());
    assert!(!handler.health.hub.movement.join_waiting_confirmation());
    let mid_apply = handler.health().await;
    assert_eq!(mid_apply.status, HealthStatus::Degraded);
    assert_eq!(mid_apply.detail.as_deref(), Some("hub_seeding"));
    assert_eq!(
        mid_apply.summary.as_deref(),
        Some("Getting this computer's Fonsos and projects ready to sync.")
    );
    handler
        .health
        .hub
        .movement
        .join_applying
        .store(false, Ordering::Release);
    handler
        .health
        .hub
        .movement
        .breach
        .store(true, Ordering::Release);
    assert_eq!(
        handler
            .health
            .hub
            .require_join_request(&target, "box-b", "wrapreq.box-b")
            .unwrap_err()
            .code,
        "hub_not_ready"
    );
}

#[tokio::test]
async fn hub_health_is_absent_for_unswitched_store_and_reads_stay_local() {
    let (dir, handler, _) = log_surface_handler("hub-transport-read");
    let report = handler.health().await.metrics.unwrap();
    for key in [
        "hubConnected",
        "hubLogTailLive",
        "hubKvWatchLive",
        "hubFailures",
        "kvRecordsRefused",
        "epochHeld",
    ] {
        assert!(report.get(key).is_none(), "dormant metric {key}");
    }

    let hub = Hub::new(SubcConnector::default(), handler.health.clone());
    assert!(handler
        .health()
        .await
        .metrics
        .unwrap()
        .get("hubConnected")
        .is_none());
    hub.activate();
    let state = &handler.health.hub;
    let report = handler.health().await.metrics.unwrap();
    assert_eq!(report["hubConnected"], false);
    assert_eq!(report["hubLogTailLive"], false);
    assert_eq!(report["hubKvWatchLive"], false);
    assert_eq!(report["hubFailures"], 0);
    assert_eq!(report["kvRecordsRefused"], 0);
    assert_eq!(report["epochHeld"], Value::Null);
    state.failed();
    state.kv_records_refused.fetch_add(1, Ordering::Relaxed);
    state.epoch_held.store(17, Ordering::Relaxed);
    let report = handler.health().await.metrics.unwrap();
    assert_eq!(report["hubConnected"], false);
    assert_eq!(report["hubFailures"], 1);
    assert_eq!(report["kvRecordsRefused"], 1);
    assert_eq!(report["epochHeld"], 17);
    let local: Value = serde_json::from_slice(
        &handler
            .resolve_project_id(json!({"project_id": "p"}))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(local["result"]["projectId"], "p", "{local}");
    drop(handler);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(start_paused = true)]
async fn hub_health_distinguishes_no_hub_chosen_from_unreachable() {
    use subc_client_rs::HealthStatus;

    let handler = crate::ProjectsHandler::with_runtime("no-hub-chosen".into(), || 7);
    let health = &handler.health;
    health.store_ready.store(true, Ordering::Relaxed);
    health.log_mode.store(3, Ordering::Relaxed);
    Hub::observe_hub_error(
        health,
        &BusError::HubUnavailable(HubUnavailableReason::NotSetUp),
    );
    tokio::time::advance(Duration::from_secs(59)).await;
    assert_eq!(handler.health().await.status, HealthStatus::Ok);
    Hub::observe_hub_error(
        health,
        &BusError::HubUnavailable(HubUnavailableReason::NotSetUp),
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    let report = handler.health().await;
    assert_eq!(report.status, HealthStatus::Degraded);
    assert_eq!(report.detail.as_deref(), Some("hub_not_chosen"));
    assert_eq!(
        report.summary.as_deref(),
        Some("No main computer is chosen, so your computers can't stay in sync.")
    );

    health
        .hub
        .movement
        .set_join_target(Some(crate::hub_join::Target {
            hub: crate::hub_move::HubRef {
                id: "ab".repeat(32),
                generation: 1,
            },
            fleet: "ab".repeat(16),
            old_fleet: "ef".repeat(16),
        }))
        .unwrap();
    let joining = handler.health().await;
    assert_eq!(joining.detail.as_deref(), Some("hub_join_pending"));
    assert_eq!(
        joining.summary.as_deref(),
        Some("Syncing with another main computer waits for your confirmation on this computer.")
    );
    health.hub.movement.set_join_target(None).unwrap();

    health.log_mode.store(0, Ordering::Relaxed);
    assert_eq!(handler.health().await.status, HealthStatus::Ok);
    health.log_mode.store(3, Ordering::Relaxed);
    health.hub_membership.store(1, Ordering::Release);
    health.hub.record_barrier_state(false);
    Hub::observe_hub_error(
        health,
        &BusError::HubUnavailable(HubUnavailableReason::Unreachable),
    );
    tokio::time::advance(Duration::from_secs(60)).await;
    let report = handler.health().await;
    assert_eq!(report.detail.as_deref(), Some("hub_not_ready"));
    assert_eq!(
        report.summary.as_deref(),
        Some("Catching up with your main computer.")
    );
}

#[tokio::test(start_paused = true)]
async fn hub_health_degrades_after_sixty_seconds_at_unready_barrier_and_clears_on_ready() {
    let handler = crate::ProjectsHandler::with_runtime("hub-barrier-health".into(), || 7);
    handler.health.store_ready.store(true, Ordering::Relaxed);
    let hub = Hub::new(SubcConnector::default(), handler.health.clone());
    hub.activate();
    handler.health.hub_membership.store(1, Ordering::Release);
    handler.health.hub.record_barrier_state(false);

    // Brief reconnect waits stay Ok so normal hub hiccups do not flap health.
    let initial = handler.health().await;
    assert_eq!(initial.status, subc_client_rs::HealthStatus::Ok);
    assert!(initial.metrics.unwrap()["hubNotReadySinceMs"].is_i64());

    tokio::time::advance(Duration::from_secs(59)).await;
    assert_eq!(
        handler.health().await.status,
        subc_client_rs::HealthStatus::Ok
    );

    tokio::time::advance(Duration::from_secs(1)).await;
    let degraded = handler.health().await;
    assert_eq!(degraded.status, subc_client_rs::HealthStatus::Degraded);
    assert_eq!(degraded.detail.as_deref(), Some("hub_not_ready"));
    assert!(
        degraded
            .summary
            .as_deref()
            .is_some_and(|s| s.contains("Catching up with your main computer")),
        "{:?}",
        degraded.summary
    );

    handler.health.hub_membership.store(2, Ordering::Release);
    handler.health.hub.record_barrier_state(true);
    let recovered = handler.health().await;
    assert_eq!(recovered.status, subc_client_rs::HealthStatus::Ok);
    assert_eq!(recovered.detail, None);
    assert_eq!(recovered.summary, None);
    assert!(recovered
        .metrics
        .unwrap()
        .get("hubNotReadySinceMs")
        .is_none());
}

#[tokio::test(start_paused = true)]
async fn hub_watch_and_tail_resume_their_cursor_after_transient_errors() {
    let health = Arc::new(HealthGauges::default());
    for log in [false, true] {
        let opens = Arc::new(AtomicU64::new(0));
        let count = opens.clone();
        let open = move |cursor| {
            let attempt = count.fetch_add(1, Ordering::Relaxed);
            assert_eq!(
                cursor,
                if attempt == 0 {
                    log.then_some(15)
                } else {
                    Some(16)
                }
            );
            async move {
                let deliveries = match attempt {
                    0 => [
                        Ok((16, "before error")),
                        Err(Failure::code("MissingHeartbeat")),
                    ],
                    1 => [Ok((16, "already delivered")), Ok((17, "restored"))],
                    _ => panic!("unexpected reopen"),
                };
                Ok(Subscription::new(None, stream::iter(deliveries)))
            }
        };
        let mut feed = if log {
            Feed::log(health.clone(), 15, open)
        } else {
            Feed::kv(health.clone(), open)
        };
        assert_eq!(feed.next().await, "before error");
        assert_eq!(feed.next().await, "restored");
        assert_eq!(opens.load(Ordering::Relaxed), 2);
        assert!(health.hub.connected.load(Ordering::Relaxed));
        assert_eq!(health.hub.log_tail_live.load(Ordering::Relaxed), log);
        assert_ne!(health.hub.kv_watch_live.load(Ordering::Relaxed), log);
    }
    assert_eq!(health.hub.failures.load(Ordering::Relaxed), 2);
    assert!(!health.hub.log_tail_live.load(Ordering::Relaxed));
}

#[tokio::test(start_paused = true)]
async fn hub_subscription_backoff_caps_and_logs_only_changes_and_recovery() {
    let health = Arc::new(HealthGauges::default());
    let start = Instant::now();
    let mut attempts = 0;
    let mut feed = Feed::log(health.clone(), 9, move |cursor| {
        assert_eq!(cursor, Some(9));
        let index = attempts;
        attempts += 1;
        // Check the complete retry schedule against elapsed time since startup.
        assert_eq!(
            start.elapsed().as_secs(),
            [0, 1, 3, 7, 15, 31, 63, 123, 183][index]
        );
        async move {
            match index {
                0..=2 => Err(Failure::code("NoResponders")),
                3..=7 => Err(Failure::code("TimedOut")),
                8 => Ok(Subscription::new(
                    None,
                    stream::iter([Ok((10, "recovered")), Ok((11, "live"))]),
                )),
                _ => unreachable!(),
            }
        }
    });
    assert_eq!(feed.next().await, "recovered");
    assert_eq!(feed.next().await, "live");
    assert_eq!(health.hub.failures.load(Ordering::Relaxed), 8);
    assert_eq!(
        feed.logged(),
        [
            "unavailable NoResponders",
            "unavailable TimedOut",
            "recovered after 8"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn hub_subscription_recovers_within_five_seconds_after_hub_unavailable() {
    let health = Arc::new(HealthGauges::default());
    let available = Arc::new(AtomicBool::new(false));
    let opens_available = available.clone();
    let mut feed = Feed::log(health, 9, move |_| {
        let available = opens_available.load(Ordering::Relaxed);
        async move {
            if available {
                Ok(Subscription::new(None, stream::iter([Ok((10, "live"))])))
            } else {
                Err(Failure::code("hub_unavailable"))
            }
        }
    });

    // Seven failures would reach the ordinary 60-second cap.
    for _ in 0..7 {
        assert!(matches!(feed.next_event().await, FeedEvent::Disconnected));
    }
    available.store(true, Ordering::Relaxed);

    let event = tokio::time::timeout(Duration::from_secs(5), feed.next_event())
        .await
        .expect("feed did not retry within five seconds of hub recovery");
    assert!(matches!(event, FeedEvent::Connected));
    assert_eq!(feed.next().await, "live");
    assert_eq!(
        feed.logged(),
        ["unavailable hub_unavailable", "recovered after 7"]
    );
}

#[tokio::test(start_paused = true)]
async fn hub_subscription_retries_on_connection_recovery_before_its_timer() {
    let health = Arc::new(HealthGauges::default());
    let (recovered, changes) = watch::channel(0);
    let mut feed = Feed::log(health, 9, move |_| {
        let changes = changes.clone();
        async move {
            if *changes.borrow() == 0 {
                Err(Failure::code(HUB_UNAVAILABLE).with_hub_recovery(&changes))
            } else {
                Ok(Subscription::new(None, stream::iter([Ok((10, "live"))])))
            }
        }
    });
    assert!(matches!(feed.next_event().await, FeedEvent::Disconnected));

    let ((), event) = tokio::join!(
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            recovered.send_replace(1);
        },
        tokio::time::timeout(Duration::from_millis(500), feed.next_event()),
    );
    assert!(matches!(
        event.expect("the recovery signal did not wake the feed before its one-second timer"),
        FeedEvent::Connected
    ));
    assert_eq!(feed.next().await, "live");
}

#[tokio::test(start_paused = true)]
async fn hub_tail_reopens_from_last_delivery_after_credential_replacement() {
    let health = Arc::new(HealthGauges::default());
    let (signal, changes) = watch::channel(0);
    let mut opens = 0;
    let mut feed = Feed::log(health, 7, move |cursor| {
        opens += 1;
        let changes = changes.clone();
        async move {
            match (opens, cursor) {
                (1, Some(7)) => Ok(Subscription::new(
                    Some(changes),
                    stream::iter([Ok((8, 8))]).chain(stream::pending()),
                )),
                (2, Some(8)) => Ok(Subscription::new(
                    None,
                    stream::iter([Ok((8, 8)), Ok((9, 9))]),
                )),
                _ => panic!("unexpected open {opens} at {cursor:?}"),
            }
        }
    });
    assert_eq!(feed.next().await, 8);
    let mut next = std::pin::pin!(feed.next());
    assert_eq!(poll!(next.as_mut()), Poll::Pending);
    signal.send_replace(1);
    assert_eq!(next.await, 9);
}

#[tokio::test(start_paused = true)]
async fn hub_identity_log_feed_reopens_from_commit_and_delivers_snapshot_prefix_again() {
    let health = Arc::new(HealthGauges::default());
    let (signal, changes) = watch::channel(0);
    let mut opens = 0;
    let mut feed = Feed::log(health, 7, move |cursor| {
        opens += 1;
        let mut changes = changes.clone();
        changes.borrow_and_update();
        async move {
            let (sequence, label) = match (opens, cursor) {
                (1, Some(7)) => (8, "part one"),
                (2, Some(7)) => (8, "part one again"),
                (3, Some(8)) => (9, "next entry"),
                _ => panic!("unexpected open {opens} at {cursor:?}"),
            };
            Ok(Subscription::new(
                Some(changes),
                stream::iter([Ok((sequence, label))]).chain(stream::pending()),
            ))
        }
    })
    .with_durable_cursor();

    assert_eq!(feed.next().await, "part one");
    signal.send_replace(1);
    assert_eq!(feed.next().await, "part one again");
    feed.applied(8);
    signal.send_replace(2);
    assert_eq!(feed.next().await, "next entry");
}

async fn within<F: Future>(future: F) -> F::Output {
    within_step("NATS rig", future).await
}

async fn within_step<F: Future>(step: &str, future: F) -> F::Output {
    // The future decides when the rig is ready or an operation has completed.
    // This guard only prevents a missing signal from hanging the test.
    // Boxed so the guard's extra layers don't grow the test thread's stack:
    // some live rigs' futures are already close to the default test stack.
    tokio::time::timeout(Duration::from_secs(120), Box::pin(future))
        .await
        .unwrap_or_else(|_| panic!("{step} timed out"))
}
