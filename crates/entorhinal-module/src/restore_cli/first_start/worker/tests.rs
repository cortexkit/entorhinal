use std::sync::atomic::{AtomicUsize, Ordering};

use cortexkit_restore::{folder::Handoff, run::Step};
use cortexkit_test_support::ScratchDir;

use super::*;
use crate::{restore_cli::fleet_fixtures::fleet_fixture, restore_ops::fixtures};

const RUN: &str = "rr_first_start";

struct FakeService {
    reply: RestoreRunReply,
    reads: AtomicUsize,
    marks: AtomicUsize,
    data: std::path::PathBuf,
}

impl FakeService {
    fn new(data: &Path) -> Self {
        Self {
            reply: fixtures::reply(
                RUN,
                Step {
                    module: MODULE_ID.into(),
                    phase: Phase::Start,
                    document_sha256: Some("1".repeat(64)),
                    ..Default::default()
                },
                None,
                true,
                vec![],
            ),
            reads: AtomicUsize::new(0),
            marks: AtomicUsize::new(0),
            data: data.to_owned(),
        }
    }

    fn work(&self, stage: Stage) -> Work {
        Work {
            run: RUN.into(),
            lost: "synthetic-lost".into(),
            fleet: "synthetic-fleet".into(),
            confirmed: Default::default(),
            projected: Vec::new(),
            retire_names: Default::default(),
            plan_digest: self.reply.plan_sha256.clone().unwrap(),
            document_digest: "1".repeat(64),
            stage,
        }
    }

    fn publish(&self) {
        Restored::write(&self.data, &Handoff::new(MODULE_ID, Vec::new()), 3).unwrap();
    }
}

#[async_trait::async_trait]
impl Service for FakeService {
    async fn restore_run(&self, run: &str) -> Result<RestoreRunReply, HandlerError> {
        assert_eq!(run, RUN);
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(self.reply.clone())
    }

    async fn mark_done(&self, run: &str) -> Result<(), String> {
        assert_eq!(run, RUN);
        assert!(
            !self.data.join(RESTORED_NAME).exists(),
            "marking done must not hold restore open"
        );
        if self.marks.fetch_add(1, Ordering::SeqCst) == 0 {
            Err("service offline".into())
        } else {
            Ok(())
        }
    }
}

#[tokio::test(start_paused = true)]
async fn restore_first_start_never_acts_before_marker_publication() {
    let scratch = ScratchDir::new("restore-start-before-marker");
    let data = scratch.path();
    let service = FakeService::new(data);
    service.work(Stage::Prepared).write(data).unwrap();
    drive(Weak::new(), data, &service, Instant::now())
        .await
        .unwrap();
    assert_eq!(service.reads.load(Ordering::SeqCst), 0);
    assert_eq!(service.marks.load(Ordering::SeqCst), 0);
    assert!(matches!(
        Work::read(data).unwrap().unwrap().stage,
        Stage::Prepared
    ));
}

#[tokio::test(start_paused = true)]
async fn restore_first_start_defers_unreachable_fleet_without_losing_authority() {
    let scratch = ScratchDir::new("restore-start-defers");
    let data = scratch.path();
    let handler = Arc::new(ProjectsHandler::with_runtime(
        "synthetic-replacement".into(),
        || 0,
    ));
    *handler.store.lock().unwrap() = Some(fleet_fixture(
        data,
        "synthetic-replacement",
        "synthetic-fleet",
        &[],
    ));
    let service = Arc::new(FakeService::new(data));
    service.work(Stage::Prepared).write(data).unwrap();
    service.publish();
    let weak = Arc::downgrade(&handler);
    let worker = tokio::spawn({
        let service = service.clone();
        let data = data.to_owned();
        async move { drive(weak, &data, service.as_ref(), Instant::now() - START_BUDGET).await }
    });
    for _ in 0..100 {
        if !data.join(RESTORED_NAME).exists() {
            break;
        }
        time::sleep(Duration::from_secs(1)).await;
    }
    assert!(!data.join(RESTORED_NAME).exists());
    let saved = Work::read(data).unwrap().unwrap();
    assert!(matches!(saved.stage, Stage::Authorized { deferred: true }));
    assert_eq!(
        saved.plan_digest,
        service.reply.plan_sha256.clone().unwrap()
    );
    assert_eq!(saved.lost, "synthetic-lost");
    worker.abort();
    let _ = worker.await;
    drive(Weak::new(), data, service.as_ref(), Instant::now())
        .await
        .unwrap();
    assert_eq!(
        service.reads.load(Ordering::SeqCst),
        1,
        "resume uses the durable authorization even after the service closes the run"
    );
}

#[tokio::test(start_paused = true)]
async fn restore_first_start_retries_mark_done_after_takeover_and_restart() {
    let scratch = ScratchDir::new("restore-start-after-take");
    let data = scratch.path();
    let service = FakeService::new(data);
    service
        .work(Stage::Complete {
            took: true,
            marked: false,
        })
        .write(data)
        .unwrap();
    service.publish(); // Power failed before the successful takeover deleted the marker.
    drive(Weak::new(), data, &service, Instant::now())
        .await
        .unwrap();
    assert_eq!(service.marks.load(Ordering::SeqCst), 2);
    assert_eq!(service.reads.load(Ordering::SeqCst), 0);
    assert!(matches!(
        Work::read(data).unwrap().unwrap().stage,
        Stage::Complete {
            took: true,
            marked: true
        }
    ));
    drive(Weak::new(), data, &service, Instant::now())
        .await
        .unwrap();
    assert_eq!(service.marks.load(Ordering::SeqCst), 2);
}
