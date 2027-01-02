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
            lived_there: None,
            project_folders: None,
            retire_names: Default::default(),
            plan_digest: self.reply.plan_sha256.clone().unwrap(),
            document_digest: "1".repeat(64),
            join_undo: None,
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

    async fn mark_done(&self, run: &str, code: &str) -> Result<bool, String> {
        assert_eq!(run, RUN);
        assert_eq!(code, super::super::TAKEOVER_TODO);
        assert!(
            !self.data.join(RESTORED_NAME).exists(),
            "marking done must not hold restore open"
        );
        if self.marks.fetch_add(1, Ordering::SeqCst) == 0 {
            Err("service offline".into())
        } else {
            Ok(true)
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

/// Serves like the module does, with a storage descriptor added to the
/// stand-in's HELLO_ACK, which has none.
struct Served {
    handler: crate::ServedHandler,
    storage: serde_json::Value,
}

#[async_trait::async_trait]
impl subc_client_rs::ModuleHandler for Served {
    async fn handle(
        &self,
        ctx: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        self.handler.handle(ctx, body).await
    }

    async fn on_hello_ack(&self, ack: &subc_protocol::ModuleHelloAckBody) {
        let ack = subc_protocol::ModuleHelloAckBody {
            storage: Some(self.storage.clone()),
            ..ack.clone()
        };
        self.handler.on_hello_ack(&ack).await;
    }
}

/// The SDK runs the HELLO_ACK hook before it returns the connection. A takeover
/// that needs the connection in the hook would silently never start.
#[tokio::test]
async fn restore_first_start_asks_the_service_when_the_module_starts() {
    let scratch = ScratchDir::new("restore-start-served");
    let data = scratch.path();
    drop(fleet_fixture(
        data,
        "synthetic-replacement",
        "synthetic-fleet",
        &[],
    ));
    let service = FakeService::new(data);
    service.work(Stage::Prepared).write(data).unwrap();
    service.publish();

    let served = ProjectsHandler::with_runtime("synthetic-replacement".into(), || 0).into_served();
    let (handler, takeover) = (served.0.clone(), served.1.clone());
    let storage = serde_json::to_value(crate::restore_cli::test_support::descriptor(data)).unwrap();
    let mut connection = None;
    let mut module = subc_client_rs::test_support::ModuleHarness::start(
        |handle| {
            connection = Some(handle);
            Served {
                handler: served,
                storage,
            }
        },
        [],
    )
    .await;
    takeover.start(connection.unwrap());

    let asked = time::timeout(Duration::from_secs(30), async {
        while let Some(frame) = module.next_frame().await {
            if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&frame.body) {
                if body["op"] == "restore.run" {
                    return Some(body);
                }
            }
        }
        None
    })
    .await
    .expect("the takeover must ask for its confirmed run");
    assert_eq!(asked.unwrap()["run"], RUN);
    module.shutdown().await;
    crate::tests::stop_store_tasks(&handler).await;
}
