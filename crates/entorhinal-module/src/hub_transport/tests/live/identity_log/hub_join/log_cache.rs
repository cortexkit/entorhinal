use super::*;
use crate::fleet_record::LOG_KEY;
use crate::hub_transport::RoundTrips;

struct Preview {
    local: IdentityRig,
    fleet: IdentityRig,
    selected: Arc<Leaf>,
    server: Arc<Controller<Leaf, TestKeys>>,
    keys: Arc<ScopedKeys>,
}

impl Preview {
    async fn new(name: &str) -> Option<Self> {
        let local = IdentityRig::new().await?;
        let mut fleet = IdentityRig::new().await.unwrap();
        seed_registry(&fleet.b, B, "Studio").await;
        let server = Box::pin(super::super::epochs::join_server(&fleet)).await;
        start_on_old_hub(&local).await;
        seed_registry(&local.a, A, "Workshop").await;
        let (keys, selected) = switch_to_fleet_with_leaf(&local, &mut fleet, name).await;
        Some(Self {
            local,
            fleet,
            selected,
            server,
            keys,
        })
    }

    fn handler(&self) -> &ProjectsHandler {
        &self.local.a.handler
    }

    fn forget_prefix(&self) {
        let movement = &self.handler().health.hub.movement;
        let target = movement.join_target().unwrap();
        movement.clear_join_log(&target.hub.id, &target.fleet);
    }

    fn requests(&self) -> Vec<u64> {
        std::mem::take(&mut *self.selected.join.reads.lock().unwrap())
    }

    async fn head(&self) -> u64 {
        self.fleet
            .b
            .log
            .log_head(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap()
    }

    async fn warm(&self) -> Value {
        result(Box::pin(ready_report(self.handler(), &self.server)).await)
    }

    async fn report(&self) -> Value {
        result(served(self.handler(), hub_join::REPORT, json!({})).await)
    }

    async fn rename(&self, name: &str) {
        append(
            &self.fleet.b,
            json!({"op":"member.set_name","author":B,"display_name":name}),
        )
        .await;
    }

    async fn announce_key(&self, head: u64) {
        let keys = &self.fleet.keys;
        let public = keys.public_hex();
        let version = keys.key_version();
        let body = json!({"box_id":B,"fingerprint":B,"version":version,"pub":public,
            "history":[{"version":version,"pub":public}]});
        let (id, bytes) = signed(keys.clone(), B, LOG_KEY, "member.key", body).await;
        self.fleet
            .b
            .leaf
            .session()
            .append(bytes, head, &id, Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        within(through(&self.fleet.b.handler, head + 1)).await;
    }

    async fn history(&self) -> Vec<Vec<u8>> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut entries = Vec::new();
        for position in 1..=self.head().await {
            entries.push(
                self.fleet
                    .b
                    .leaf
                    .log_entry(position, deadline)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        entries
    }
}

#[tokio::test]
async fn hub_join_cached_report_checks_only_the_tip_and_reads_appends_once() {
    let Some(preview) = Preview::new("cached-report").await else {
        return;
    };
    let head = preview.head().await;
    preview.warm().await;
    preview.forget_prefix();
    preview.requests();
    let original = preview.report().await;
    assert_eq!(preview.requests(), (1..=head).collect::<Vec<_>>());

    assert_eq!(preview.report().await, original);
    assert_eq!(preview.requests(), vec![head]);

    for name in ["First", "Second", "Third"] {
        preview.rename(name).await;
    }
    let grown = preview.report().await;
    assert_ne!(grown["report_digest"], original["report_digest"]);
    assert_eq!(grown["fleet_computers"], json!(["Third"]));
    assert_eq!(preview.requests(), (head..=head + 3).collect::<Vec<_>>());
}

#[tokio::test]
async fn hub_join_report_overlaps_sixteen_log_reads() {
    let Some(preview) = Preview::new("overlap-report").await else {
        return;
    };
    for n in preview.head().await..16 {
        preview.rename(&format!("Studio {n}")).await;
    }
    assert_eq!(preview.head().await, 16);
    let expected = preview.warm().await;
    preview.forget_prefix();
    preview.requests();
    // No answer is available until the full batch has been sent.
    *preview.selected.join.barrier.lock().unwrap() = Some(Arc::new(Barrier::new(16)));
    assert_eq!(preview.report().await, expected);
    assert_eq!(preview.requests(), (1..=16).collect::<Vec<_>>());
}

#[tokio::test]
async fn hub_join_report_resumes_at_first_missing_entry_after_deadline() {
    let Some(preview) = Preview::new("deadline-report").await else {
        return;
    };
    for n in preview.head().await..20 {
        preview.rename(&format!("Studio {n}")).await;
    }
    let expected = preview.warm().await;
    let history = preview.history().await;
    let head = history.len() as u64;
    *preview.selected.join.history.lock().unwrap() = Some(history);
    preview.forget_prefix();
    preview.requests();

    let stalled = Arc::new(tokio::sync::Notify::new());
    *preview.selected.join.stall.lock().unwrap() = Some((9, stalled.clone()));
    let interrupted = served(preview.handler(), hub_join::REPORT, json!({}));
    tokio::pin!(interrupted);
    tokio::select! {
        _ = stalled.notified() => {},
        reply = &mut interrupted => panic!("report did not reach the stalled batch: {reply:?}"),
    }
    tokio::time::pause();
    tokio::time::advance(crate::catch_up::READ_DEADLINE).await;
    tokio::time::resume();
    let failure = code(interrupted.await);
    assert!(
        matches!(failure.as_str(), "hub_unavailable" | "hub_sql_timeout"),
        "{failure}"
    );
    *preview.selected.join.stall.lock().unwrap() = None;
    preview.requests();

    assert_eq!(preview.report().await, expected);
    assert_eq!(preview.requests(), (8..=head).collect::<Vec<_>>());
}

#[tokio::test]
async fn hub_join_report_drops_a_rewound_or_replaced_prefix() {
    let Some(preview) = Preview::new("replaced-report").await else {
        return;
    };
    preview.rename("First branch").await;
    preview.rename("Rewound branch").await;
    let original = preview.warm().await;
    preview.requests();
    let mut history = preview.history().await;

    history.pop().unwrap();
    let short_head = history.len() as u64;
    *preview.selected.join.history.lock().unwrap() = Some(history.clone());
    preview.report().await;
    assert_eq!(preview.requests(), (1..=short_head).collect::<Vec<_>>());

    // Replace the tip in place, keeping the head and first entry unchanged.
    let (_, replacement) = signed(
        preview.fleet.keys.clone(),
        B,
        LOG_KEY,
        "member.set_name",
        json!({"op":"member.set_name","author":B,"display_name":"New branch"}),
    )
    .await;
    *history.last_mut().unwrap() = replacement;
    *preview.selected.join.history.lock().unwrap() = Some(history);
    let replaced = preview.report().await;
    assert_eq!(replaced["fleet_computers"], json!(["New branch"]));
    assert_ne!(replaced["report_digest"], original["report_digest"]);
    // The reader that looks for keys in the background may find the changed tip
    // at the same moment and read the entries, too. So don't count the reads.
    let mut reads = preview.requests();
    assert_eq!(reads.first(), Some(&short_head));
    reads.remove(0);
    reads.sort_unstable();
    reads.dedup();
    assert_eq!(reads, (1..=short_head).collect::<Vec<_>>());
    preview.forget_prefix();
    assert_eq!(preview.report().await, replaced);
}

#[tokio::test]
async fn hub_join_report_retries_when_another_reader_rewinds_its_prefix() {
    let Some(preview) = Preview::new("concurrent-rewind").await else {
        return;
    };
    preview.rename("First branch").await;
    preview.rename("Rewound branch").await;
    let original = preview.warm().await;
    assert_eq!(original["fleet_computers"], json!(["Rewound branch"]));
    let mut history = preview.history().await;
    *preview.selected.join.history.lock().unwrap() = Some(history.clone());

    let (opened, ready) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    *preview.selected.join.opened.lock().unwrap() = Some((opened, proceed));
    let report = served(preview.handler(), hub_join::REPORT, json!({}));
    tokio::pin!(report);
    tokio::select! {
        ready = ready => ready.unwrap(),
        reply = &mut report => panic!("report did not reach its opened reader: {reply:?}"),
    }

    history.pop().unwrap();
    let short_head = history.len() as u64;
    *preview.selected.join.history.lock().unwrap() = Some(history);
    let movement = &preview.handler().health.hub.movement;
    let target = movement.join_target().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let second = preview
        .selected
        .for_join(&target, &movement.join_log(&target), deadline)
        .await
        .unwrap();
    assert_eq!(second.log_head(deadline).await.unwrap(), short_head);
    release.send(()).unwrap();

    let rewound = result(report.await);
    assert_eq!(rewound["fleet_computers"], json!(["First branch"]));
    assert_ne!(rewound["report_digest"], original["report_digest"]);
}

#[tokio::test]
async fn hub_join_report_does_not_check_the_old_tip_when_the_target_changes() {
    let Some(preview) = Preview::new("old-target").await else {
        return;
    };
    preview.warm().await;
    let movement = &preview.handler().health.hub.movement;
    let previous_cache = movement.join_log(&movement.join_target().unwrap());
    let mut other = IdentityRig::new().await.unwrap();
    seed_registry(&other.b, B, "Other studio").await;
    let (keys, selected) =
        switch_to_fleet_with_leaf(&preview.local, &mut other, "new-target").await;
    within(async {
        while preview
            .handler()
            .health
            .hub
            .movement
            .join_target()
            .unwrap()
            .fleet
            != keys.new
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!Arc::ptr_eq(
        &previous_cache,
        &movement.join_log(&movement.join_target().unwrap()),
    ));
    let server = Box::pin(super::super::epochs::join_server(&other)).await;
    let report = result(Box::pin(ready_report(preview.handler(), &server)).await);
    assert_eq!(report["fleet_computers"], json!(["Other studio"]));
    let head = other
        .b
        .log
        .log_head(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(*selected.join.reads.lock().unwrap(), vec![head]);
}

#[tokio::test]
async fn hub_join_apply_reuses_the_prefix_but_the_installed_tail_does_not() {
    let Some(mut preview) = Preview::new("apply-cached").await else {
        return;
    };
    confirm(&mut preview.local.a.handler);
    let report = preview.warm().await;
    let head = preview.head().await;
    preview.requests();
    result(
        Box::pin(while_serving(
            &preview.server,
            served(
                preview.handler(),
                hub_join::APPLY,
                json!({"report_digest":report["report_digest"]}),
            ),
        ))
        .await,
    );
    assert_eq!(preview.requests(), vec![head; 3]);

    preview.rename("After the join").await;
    let base = preview
        .handler()
        .with_store(RegistryStore::hub_log_base)
        .unwrap()
        .unwrap();
    within(through_base(preview.handler(), base, preview.head().await)).await;
    assert!(preview.requests().is_empty());
}

async fn drive_slow_hub<F: std::future::Future>(future: F) -> F::Output {
    tokio::pin!(future);
    tokio::time::pause();
    // Let the real socket and SQLite threads make progress without letting the
    // idle current-thread runtime jump straight to a deadline during I/O.
    let tick = async {
        loop {
            let wall = std::time::Instant::now();
            while wall.elapsed() < Duration::from_millis(1) {
                tokio::task::yield_now().await;
            }
            // Twice real time keeps the simulated delays short. Running further
            // ahead would use up a request's deadline on a busy machine.
            tokio::time::advance(Duration::from_millis(2)).await;
        }
    };
    let result = tokio::select! {
        result = &mut future => result,
        () = tick => unreachable!(),
    };
    tokio::time::resume();
    result
}

/// Returns how many delays the reads of `history` took one after another, and
/// every sequence that was read.
fn show_round_trips(
    probe: &RoundTrips,
    phase: &str,
    history: std::ops::Range<u64>,
) -> (usize, Vec<u64>) {
    let calls = std::mem::take(&mut *probe.0.lock().unwrap());
    let mut counts = std::collections::BTreeMap::new();
    let mut reads = Vec::new();
    let mut waits = 0;
    let mut next = None;
    for (started, call, sequence) in calls {
        *counts.entry(call).or_insert(0) += 1;
        if call != "entry" {
            continue;
        }
        reads.push(sequence);
        if history.contains(&sequence) && next.is_none_or(|next| started >= next) {
            waits += 1;
            next = Some(started + RoundTrips::DELAY);
        }
    }
    eprintln!("{phase}: {waits} waits for the history, calls: {counts:?}");
    (waits, reads)
}

#[tokio::test]
async fn hub_join_slow_report_and_apply_log_round_trips() {
    let Some(mut preview) = Preview::new("slow-join").await else {
        return;
    };
    const HEAD: u64 = 100;
    for n in preview.head().await..HEAD {
        // Include unsealed membership entries throughout the history and at
        // the tip, where the installed tail must recover the last sealed epoch.
        if n % 9 == 0 || n == HEAD - 1 {
            preview.announce_key(n).await;
        } else {
            preview.rename(&format!("Studio {n}")).await;
        }
    }
    assert_eq!(preview.head().await, HEAD);
    confirm(&mut preview.local.a.handler);
    // Obtain the vault keys before timing the report. The initial peer exchange
    // has its own polling cadence and is not part of building the report.
    preview.warm().await;
    preview.forget_prefix();
    preview.requests();
    let vault_calls = || std::mem::take(&mut preview.keys.state.lock().unwrap().calls);
    eprintln!("key provisioning and warm-up: {:?}", vault_calls());
    let probe = Arc::new(RoundTrips::default());
    *preview.selected.join.round_trips.lock().unwrap() = Some(probe.clone());

    let report = Box::pin(drive_slow_hub(preview.report())).await;
    let (report_waits, _) = show_round_trips(&probe, "report", 2..HEAD);
    let report_reads = preview.requests();
    eprintln!("report vault calls: {:?}", vault_calls());
    let applied = Box::pin(drive_slow_hub(served(
        preview.handler(),
        hub_join::APPLY,
        json!({"report_digest":report["report_digest"]}),
    )))
    .await;
    let (_, apply_reads) = show_round_trips(&probe, "apply", 2..HEAD);
    eprintln!("apply vault calls: {:?}", vault_calls());
    result(applied);

    assert_eq!(report_reads, (1..=HEAD).collect::<Vec<_>>());
    // Polls for keys and the head go on while the scratch store and the sockets
    // work outside the paused clock, so their number depends on the machine's
    // load. Only the history's own reads show whether they go out in batches.
    assert!(
        report_waits <= (HEAD as usize).div_ceil(16),
        "the report waited {report_waits} times for its history"
    );
    assert!(
        !apply_reads
            .iter()
            .any(|&sequence| (2..HEAD).contains(&sequence)),
        "apply re-read reviewed history"
    );
}

#[tokio::test]
async fn hub_join_apply_refuses_a_replaced_reviewed_tip() {
    let Some(mut preview) = Preview::new("apply-replaced-tip").await else {
        return;
    };
    let prompt = confirm(&mut preview.local.a.handler);
    preview.warm().await;
    preview.forget_prefix();
    let reviewed = preview.report().await;
    let mut history = preview.history().await;
    let head = history.len() as u64;
    let (_, replacement) = signed(
        preview.fleet.keys.clone(),
        B,
        LOG_KEY,
        "member.set_name",
        json!({"op":"member.set_name","author":B,"display_name":"New branch"}),
    )
    .await;
    *history.last_mut().unwrap() = replacement;
    *preview.selected.join.history.lock().unwrap() = Some(history);
    preview.requests();

    let applied = served(
        preview.handler(),
        hub_join::APPLY,
        json!({"report_digest":reviewed["report_digest"]}),
    )
    .await;
    assert_eq!(code(applied), "join_report_changed");
    assert_eq!(
        preview.requests(),
        std::iter::once(head).chain(1..=head).collect::<Vec<_>>()
    );
    assert!(prompt.questions.lock().unwrap().is_empty());
    assert!(preview
        .handler()
        .with_store(|store| store.pending_hub_join())
        .unwrap()
        .is_none());
}
