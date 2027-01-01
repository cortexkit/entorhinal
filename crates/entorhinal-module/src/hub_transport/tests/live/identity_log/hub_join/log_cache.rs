use super::*;
use crate::fleet_record::LOG_KEY;

struct Preview {
    local: IdentityRig,
    fleet: IdentityRig,
    selected: Arc<Leaf>,
    server: Arc<Controller<Leaf, TestKeys>>,
}

impl Preview {
    async fn new(name: &str) -> Option<Self> {
        let local = IdentityRig::new().await?;
        let mut fleet = IdentityRig::new().await.unwrap();
        seed_registry(&fleet.b, B, "Studio").await;
        let server = Box::pin(super::super::epochs::join_server(&fleet)).await;
        start_on_old_hub(&local).await;
        seed_registry(&local.a, A, "Workshop").await;
        let (_, selected) = switch_to_fleet_with_leaf(&local, &mut fleet, name).await;
        Some(Self {
            local,
            fleet,
            selected,
            server,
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
    let original = preview.warm().await;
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
    assert_eq!(
        preview.requests(),
        std::iter::once(short_head)
            .chain(1..=short_head)
            .collect::<Vec<_>>()
    );
    preview.forget_prefix();
    assert_eq!(preview.report().await, replaced);
}

#[tokio::test]
async fn hub_join_report_does_not_check_the_old_tip_when_the_target_changes() {
    let Some(preview) = Preview::new("old-target").await else {
        return;
    };
    preview.warm().await;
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
    let server = Box::pin(super::super::epochs::join_server(&other)).await;
    let report = result(Box::pin(ready_report(preview.handler(), &server)).await);
    assert_eq!(report["fleet_computers"], json!(["Other studio"]));
    let head = other
        .b
        .log
        .log_head(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        *selected.join.reads.lock().unwrap(),
        (1..=head).collect::<Vec<_>>()
    );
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
