//! The computer name Callosum reports, synced to this computer's member name
//! through a real signed log.

use super::*;
use crate::{
    hub_membership::peers::IdentityRead,
    log_client::TransportError,
    member::{SyncPass, SET_NAME},
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

type Answer = fn() -> Result<Value, TransportError>;

struct FakeCallosum {
    answer: Mutex<Answer>,
    reads: AtomicUsize,
}

impl FakeCallosum {
    fn answers(&self, answer: Answer) {
        *self.answer.lock().unwrap() = answer;
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Acquire)
    }
}

#[async_trait]
impl IdentityRead for FakeCallosum {
    async fn identity_read(&self) -> Result<Value, TransportError> {
        self.reads.fetch_add(1, Ordering::AcqRel);
        let answer = *self.answer.lock().unwrap();
        answer()
    }
}

fn macbook() -> Result<Value, TransportError> {
    Ok(json!({"account_name":" MacBook "}))
}

fn new_name() -> Result<Value, TransportError> {
    Ok(json!({"account_name":"New Name"}))
}

fn refused(code: &str) -> Result<Value, TransportError> {
    Err(TransportError::Refusal {
        code: code.into(),
        detail: None,
        message: None,
    })
}

struct Rig {
    world: World,
    a: ArchiveMachine,
    callosum: Arc<FakeCallosum>,
}

impl Rig {
    /// One computer whose shared log is installed but not yet offered to
    /// writers, as at startup.
    async fn new() -> Self {
        let world = World::new().await;
        world
            .peers
            .0
            .send_replace([A].map(|id| anchor(id, &world.keys)).to_vec());
        let mut a = world.machine(A, &[]);
        let store = a.machine.store();
        // Remove the archive fixture's unjournaled rows so replay matches.
        store
            .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                tx.execute("DELETE FROM member_name", [])?;
                tx.execute("DELETE FROM agent", [])?;
                Ok(())
            })
            .unwrap();
        store.learn_verified_self_author(A, 700).unwrap();
        let callosum = Arc::new(FakeCallosum {
            answer: Mutex::new(macbook),
            reads: AtomicUsize::new(0),
        });
        a.machine.hub_handler().callosum_identity = callosum.clone();
        a.wait_for_membership_ready().await;
        Self { world, a, callosum }
    }

    async fn ready() -> Self {
        let rig = Self::new().await;
        rig.a.enable_catalog_log();
        rig
    }

    async fn sync(&self) -> Result<SyncPass, HandlerError> {
        self.a.machine.handler.member_name_sync().sync().await
    }

    /// The member name, then the last name seen from Callosum.
    fn names(&self) -> [Option<String>; 2] {
        let state = self.a.machine.store().member_name_sync().unwrap();
        [state.display_name, state.last_seen_callosum_name]
    }

    /// Every name this computer published, in log order.
    fn published(&self) -> Vec<String> {
        // `query` sorts its rows, so collect the names in one ordered value.
        let rows = self.a.machine.query(
            "SELECT json_group_array(name) FROM (
                SELECT json_extract(CAST(entry AS TEXT),'$.display_name') AS name
                  FROM registry_journal WHERE op='member.set_name' ORDER BY seq)",
        );
        let Cell::Text(names) = &rows[0][0] else {
            panic!("unexpected names {rows:?}");
        };
        serde_json::from_str(names).unwrap()
    }

    async fn rename(&self, name: &str) {
        let outcome = self
            .a
            .call(DIRECT, SET_NAME, json!({"display_name":name}))
            .await;
        assert!(
            matches!(outcome, HandlerOutcome::Response(_)),
            "{outcome:?}"
        );
    }

    async fn close(self) {
        assert!(self.a.machine.store().verify().unwrap().ok);
        ArchiveMachine::close_all([self.a]).await;
    }
}

fn names(display: &str, seen: &str) -> [Option<String>; 2] {
    [display, seen].map(|name| Some(name.to_owned()))
}

#[tokio::test]
async fn member_name_sync_failed_publish_saves_nothing_and_the_next_pass_retries() {
    let rig = Rig::ready().await;
    *rig.world.broker.drop_log_sends.lock().unwrap() = true;
    rig.sync().await.unwrap_err();
    assert_eq!(rig.names(), [None, None]);
    assert!(rig.published().is_empty());

    *rig.world.broker.drop_log_sends.lock().unwrap() = false;
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Published);
    assert_eq!(rig.names(), names("MacBook", "MacBook"));
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Unchanged);
    assert_eq!(rig.published(), ["MacBook"]);
    // The retry settled the first attempt instead of leaving it open.
    assert!(rig
        .a
        .machine
        .store()
        .open_hub_attempts("local:member.set_name")
        .unwrap()
        .is_empty());
    rig.close().await;
}

#[tokio::test]
async fn member_name_sync_without_a_usable_name_changes_nothing() {
    let rig = Rig::ready().await;
    let answers: [Answer; 7] = [
        || refused("fed_not_ready"),
        || Err(TransportError::Unavailable),
        || Err(TransportError::NoReply),
        || Ok(json!({})),
        || Ok(json!({"account_name":null})),
        || Ok(json!({"account_name":" \n\t"})),
        || Ok(json!({"account_name":"x".repeat(65)})),
    ];
    for (index, answer) in answers.into_iter().enumerate() {
        rig.callosum.answers(answer);
        assert_eq!(rig.sync().await.unwrap(), SyncPass::Unchanged, "{index}");
        assert_eq!(rig.callosum.reads(), index + 1);
        assert_eq!(rig.names(), [None, None], "{index}");
    }
    assert!(rig.published().is_empty());
    rig.close().await;
}

#[tokio::test]
async fn member_name_sync_publishes_each_change_callosum_reports() {
    let rig = Rig::ready().await;
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Published);
    assert_eq!(rig.names(), names("MacBook", "MacBook"));
    rig.callosum.answers(new_name);
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Published);
    assert_eq!(rig.names(), names("New Name", "New Name"));
    // Returning to an earlier name is a change too.
    rig.callosum.answers(macbook);
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Published);
    assert_eq!(rig.names(), names("MacBook", "MacBook"));
    assert_eq!(rig.published(), ["MacBook", "New Name", "MacBook"]);
    rig.close().await;
}

#[tokio::test]
async fn member_name_sync_keeps_an_operators_name_until_callosum_changes() {
    let rig = Rig::ready().await;
    rig.rename("Studio").await;
    assert_eq!(rig.names(), names("Studio", "MacBook"));
    for _ in 0..2 {
        assert_eq!(rig.sync().await.unwrap(), SyncPass::Unchanged);
    }
    assert_eq!(rig.names(), names("Studio", "MacBook"));

    rig.callosum.answers(new_name);
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Published);
    assert_eq!(rig.names(), names("New Name", "New Name"));

    // A rename still works while Callosum has no name to compare with.
    rig.callosum.answers(|| refused("fed_not_ready"));
    rig.rename("Desk").await;
    assert_eq!(rig.names(), names("Desk", "New Name"));
    rig.callosum.answers(new_name);
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Unchanged);
    assert_eq!(rig.published(), ["Studio", "New Name", "Desk"]);
    rig.close().await;
}

#[tokio::test]
async fn member_name_sync_yields_to_a_rename_that_reaches_the_log_first() {
    let rig = Rig::ready().await;
    let (entered, resume) = rig.world.broker.before_log_send.hold(A);
    let (synced, ()) = tokio::join!(rig.sync(), async {
        entered.await.unwrap();
        rig.rename("Studio").await;
        resume.send(()).unwrap();
    });
    assert_eq!(synced.unwrap(), SyncPass::Unchanged);
    assert_eq!(rig.names(), names("Studio", "MacBook"));
    assert_eq!(rig.published(), ["Studio"]);
    rig.close().await;
}

#[tokio::test]
async fn member_name_sync_records_a_matching_name_without_publishing() {
    let rig = Rig::ready().await;
    rig.a
        .append_catalog_fixture(
            "already-named",
            json!({"op":"member.set_name","author":A,"display_name":"MacBook"}),
        )
        .await;
    let display = Some("MacBook".to_owned());
    assert_eq!(rig.names(), [display, None]);
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Recorded);
    assert_eq!(rig.names(), names("MacBook", "MacBook"));
    assert_eq!(rig.published(), ["MacBook"]);
    rig.close().await;
}

#[tokio::test]
async fn member_name_sync_waits_while_the_registry_cannot_take_a_name() {
    let rig = Rig::new().await;
    assert_eq!(rig.sync().await.unwrap(), SyncPass::NotReady);
    rig.a.enable_catalog_log();
    let movement = &rig.a.machine.handler.health.hub.movement;
    let connection = movement.connection();
    movement.observe_moving();
    assert_eq!(rig.sync().await.unwrap(), SyncPass::NotReady);
    movement.observe(connection);
    movement.join_applying.store(true, Ordering::Release);
    assert_eq!(rig.sync().await.unwrap(), SyncPass::NotReady);
    movement.join_applying.store(false, Ordering::Release);
    assert_eq!(
        rig.callosum.reads(),
        0,
        "Callosum is asked only when the name can be used"
    );
    assert_eq!(rig.sync().await.unwrap(), SyncPass::Published);
    rig.close().await;
}

/// Jump over whole periods until the task has done its pass. One jump isn't
/// enough on a slow machine: it can land before the task has gone to sleep, or
/// run out the deadline of a pass that is still working.
async fn after_periods(condition: impl Fn() -> bool) {
    for _ in 0..10 {
        let reached = async {
            while !condition() {
                tokio::task::yield_now().await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(3), reached)
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
    }
    panic!("the name wasn't published");
}

#[tokio::test]
async fn member_name_sync_task_waits_for_the_registry_polls_and_stops() {
    let rig = Rig::new().await;
    let handler = &rig.a.machine.handler;
    handler.start_member_name_sync();
    rig.a.enable_catalog_log();
    after_periods(|| rig.names() == names("MacBook", "MacBook")).await;

    let reads = rig.callosum.reads();
    rig.callosum.answers(new_name);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        rig.callosum.reads(),
        reads,
        "the next read is a period away"
    );
    after_periods(|| rig.names() == names("New Name", "New Name")).await;
    assert!(rig.callosum.reads() > reads);

    handler.stop_member_name_sync().await;
    assert!(handler.member_name_sync_task.lock().unwrap().is_none());
    rig.close().await;
}
