use std::{collections::BTreeSet, io, sync::atomic::AtomicU8};

use super::super::history as outbox;
use super::*;
use tracing::instrument::WithSubscriber;

#[derive(Default)]
struct Approvals {
    failure: AtomicU8,
    catalog: Mutex<Vec<&'static str>>,
    calls: Mutex<Vec<(&'static str, Value)>>,
    entries: Mutex<BTreeSet<(&'static str, String)>>,
}

impl Approvals {
    fn ready() -> Self {
        Self {
            catalog: Mutex::new(vec!["history-given/v1", "history-removals/v1"]),
            ..Self::default()
        }
    }
}

#[async_trait]
impl outbox::Approvals for Approvals {
    async fn support(&self) -> outbox::Support {
        let catalog = json!({"generation":1,"modules":[{
            "module_id":"cingulate","state":"running","roles":[],"control_ops":[],
            "capabilities":{"provides":self.catalog.lock().unwrap().clone()}
        }]});
        outbox::support(&crate::module_table::ModuleTable::from_catalog(
            serde_json::from_value(catalog).unwrap(),
        ))
    }

    async fn report(&self, method: &'static str, params: Value) -> outbox::Delivery {
        self.calls.lock().unwrap().push((method, params.clone()));
        let failure = self.failure.load(Ordering::Acquire);
        if failure != 1 {
            let id = params["id"].as_str().unwrap();
            assert!(!id.is_empty() && id.len() <= 64);
            self.entries.lock().unwrap().insert((method, id.into()));
        }
        if failure == 0 {
            outbox::Delivery::Recorded
        } else {
            outbox::Delivery::Retry
        }
    }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn mail_history_retries_in_background_once_even_after_lost_reply_and_restart() {
    let f = Fixture::new("history-retry");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    let args = commit(&review, "assign");
    let applied = f.ok(OPERATOR_APP, COMMIT, args.clone()).await;
    assert_eq!(f.ok(OPERATOR_APP, COMMIT, args).await, applied);
    let approvals = Approvals::ready();
    assert!(approvals.calls.lock().unwrap().is_empty());
    assert_eq!(f.store().pending_mail_history(700).unwrap().len(), 1);

    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    async {
        for failure in [1, 2] {
            approvals.failure.store(failure, Ordering::Release);
            outbox::drain(&f.handler.mail_sql(), &approvals, 700)
                .await
                .unwrap();
            assert_eq!(f.store().pending_mail_history(700).unwrap().len(), 1);
        }
        assert_eq!(approvals.entries.lock().unwrap().len(), 1);
        drop(f.handler.store.lock().unwrap().take());
        let descriptor = crate::StorageDescriptor {
            module_id: crate::MODULE_ID.into(),
            storage_namespace: crate::DEFAULT_STORAGE_NAMESPACE.into(),
            isolation: crate::Isolation::Module,
            backend: crate::StorageBackend::Sqlite {
                path: f.dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let store = RegistryStore::open(&descriptor).unwrap();
        let replacement = ProjectsHandler::with_runtime("mail-history-restarted".into(), || 700);
        replacement.health.origin.set_daemon(Some(BOX.into()));
        replacement.health.origin.check(&store).unwrap();
        *replacement.store.lock().unwrap() = Some(store);
        approvals.failure.store(0, Ordering::Release);
        outbox::drain(&replacement.mail_sql(), &approvals, 700)
            .await
            .unwrap();
        outbox::drain(&replacement.mail_sql(), &approvals, 700)
            .await
            .unwrap();
    }
    .with_subscriber(subscriber)
    .await;

    let calls = approvals.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|call| call == &calls[0]));
    let (method, body) = &calls[0];
    assert_eq!(*method, "permissions.report_given");
    assert_eq!(
        body,
        &json!({"id":body["id"],"given_at_ms":700,"scope":"all_computers","pressed":"ability_on",
        "by":{"place":"this_computer","verified":true},
        "rows":[{"id":applied["assignment_id"],"scope_label":"Mail: 1 address","holder":{"kind":"agent","agent_id":AGENT}}]})
    );
    assert_eq!(approvals.entries.lock().unwrap().len(), 1);
    assert!(!body.to_string().contains('@'));
    let bytes = log.0.lock().unwrap();
    let log = std::str::from_utf8(&bytes).unwrap();
    assert!(log.contains("mail history report deferred"), "{log}");
    assert!(!log.contains("billing@example.com"), "{log}");
}

#[tokio::test]
async fn mail_history_requires_both_words_and_reports_no_unverified_retirement() {
    let f = Fixture::new("history-words");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "assign")).await;
    let approvals = Approvals {
        catalog: Mutex::new(vec!["history-given/v1"]),
        ..Approvals::default()
    };
    outbox::drain(&f.handler.mail_sql(), &approvals, 700)
        .await
        .unwrap();
    assert!(approvals.calls.lock().unwrap().is_empty());
    assert!(f.store().pending_mail_history(700).unwrap().is_empty());

    f.ok(
        PREFRONTAL,
        "agent.dispose",
        json!({"agent_id":AGENT,"request_key":"retire-unverified"}),
    )
    .await;
    assert!(f
        .store()
        .mail_assignments_for_agent(AGENT)
        .unwrap()
        .assignments
        .is_empty());
    assert!(f.store().pending_mail_history(700).unwrap().is_empty());
}

#[tokio::test]
async fn mail_history_records_both_sides_of_move_wider_rule_unassign_and_confirmed_retirement() {
    let f = Fixture::new("history-changes");
    let mut stamp = phone_stamp(None);
    let device = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    stamp
        .attributes
        .federated
        .as_mut()
        .unwrap()
        .peer_fingerprint = device.into();
    f.bind(PHONE, reserved("callosum"), Some(&stamp));

    let review = f.prepare(PHONE, AGENT, assign()).await;
    let first = f.ok(PHONE, COMMIT, commit(&review, "assign")).await;
    let mut change = assign();
    change["kind"] = json!("move");
    change["assignment_id"] = first["assignment_id"].clone();
    change["expected_owner"] = json!(AGENT);
    change["expected_revision"] = json!("1");
    change["rule"] = json!({"subject_contains":"private filter"});
    let review = f.prepare(PHONE, OTHER, change).await;
    let moved = f.ok(PHONE, COMMIT, commit(&review, "move")).await;
    let assignment_id = &moved["assignment_id"];
    let review = f.prepare(PHONE, OTHER, json!({
        "kind":"edit", "assignment_id":assignment_id,"expected_revision":"1","rule":{"all_new":true}
    })).await;
    assert_eq!(review["rule_change"], "wider");
    f.ok(PHONE, COMMIT, commit(&review, "widen")).await;
    let review = f
        .prepare(
            PHONE,
            OTHER,
            json!({
                "kind":"unassign","assignment_id":assignment_id,"expected_revision":"2"
            }),
        )
        .await;
    f.ok(PHONE, COMMIT, commit(&review, "unassign")).await;
    let review = f.prepare(PHONE, OTHER, json!({"kind":"lift_limit"})).await;
    f.ok(PHONE, COMMIT, commit(&review, "lift")).await;

    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    let last = f
        .ok(OPERATOR_APP, COMMIT, commit(&review, "assign-again"))
        .await;
    f.ok(
        DIRECT,
        "agent.dispose",
        json!({"agent_id":AGENT,"request_key":"retire-confirmed"}),
    )
    .await;
    let approvals = Approvals::ready();
    outbox::drain(&f.handler.mail_sql(), &approvals, 700)
        .await
        .unwrap();
    let calls = approvals.calls.lock().unwrap();
    assert_eq!(calls.len(), 7);
    assert_eq!(calls[1].1["id"], calls[2].1["id"]);
    for (index, ((method, body), (expected_method, pressed, holder, id, verified))) in calls
        .iter()
        .zip([
            ("given", "ability_on", AGENT, &first["assignment_id"], true),
            (
                "removed",
                "ability_changed",
                AGENT,
                &first["assignment_id"],
                true,
            ),
            ("given", "ability_changed", OTHER, assignment_id, true),
            ("given", "ability_widened", OTHER, assignment_id, true),
            ("removed", "ability_off", OTHER, assignment_id, false),
            ("given", "ability_on", AGENT, &last["assignment_id"], true),
            (
                "removed",
                "ability_off",
                AGENT,
                &last["assignment_id"],
                true,
            ),
        ])
        .enumerate()
    {
        assert_eq!(*method, format!("permissions.report_{expected_method}"));
        assert_eq!(body["pressed"], pressed);
        assert_eq!(
            body["rows"],
            json!([{"id":id,"scope_label":"Mail: 1 address","holder":{"kind":"agent","agent_id":holder}}])
        );
        if index < 5 {
            assert_eq!(body["by"]["device"], device);
            assert_eq!(body["by"]["place"], "phone");
        } else {
            assert_eq!(body["by"]["place"], "this_computer");
            assert!(body["by"].get("device").is_none());
        }
        assert_eq!(
            body["by"].get("verified"),
            verified.then_some(Value::Bool(true)).as_ref()
        );
        assert!(!body.to_string().contains('@') && !body.to_string().contains("private filter"));
    }
}
