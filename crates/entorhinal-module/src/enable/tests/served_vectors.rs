use super::*;

use cortexkit_bus_client::HubUnavailableReason;
use std::sync::Mutex;

const QUESTION: &str =
    "Start syncing this computer's Fonsos and projects with your other computers?";

struct Prompt {
    answer: Result<(), OperatorConfirmError>,
    questions: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert_eq!(route, ROUTE);
        self.questions.lock().unwrap().push(summary.into());
        self.answer
    }
}

struct UnavailableHub(bool);

#[async_trait::async_trait]
impl Probe for UnavailableHub {
    fn activate(&self) {}

    async fn head(&self, _: Instant) -> Result<u64, HandlerError> {
        let reason = if self.0 {
            HubUnavailableReason::Unreachable
        } else {
            HubUnavailableReason::NotSetUp
        };
        Err(crate::hub_transport::fixture_hub_unavailable(reason))
    }

    async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
        panic!("a failed head read must not start a log")
    }
}

struct Fixture {
    machine: Machine,
    prompt: Arc<Prompt>,
    _file: StoreFile,
}

impl Fixture {
    fn new(case: &str, head: u64, answer: Result<(), OperatorConfirmError>) -> Self {
        let file = StoreFile::new(case);
        let store = file.open();
        mark_cutover(&store);
        add_project(&store);
        let mut machine = Machine::new(store, head);
        let prompt = Arc::new(Prompt {
            answer,
            questions: Mutex::default(),
        });
        machine.handler.operator_confirmer = prompt.clone();
        Self {
            machine,
            prompt,
            _file: file,
        }
    }

    async fn record(
        &self,
        case: &str,
        params: Value,
        outcome_code: Option<&str>,
        asks: bool,
    ) -> String {
        let body =
            serde_json::to_vec(&json!({"method":"identity_log.enable","params":params})).unwrap();
        let outcome = self
            .machine
            .handler
            .handle_served_request(&body, ROUTE)
            .await;
        let reply = match outcome {
            HandlerOutcome::Response(bytes) => {
                assert!(outcome_code.is_none(), "{case} unexpectedly succeeded");
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(value["result"]["state"], "enabled");
                String::from_utf8(bytes).unwrap()
            }
            other => {
                let refusal = crate::served_vectors::refusal(other);
                assert_eq!(refusal["code"].as_str(), outcome_code, "{case}: {refusal}");
                refusal.to_string()
            }
        };
        let questions = std::mem::take(&mut *self.prompt.questions.lock().unwrap());
        let expected = if asks { vec![QUESTION] } else { vec![] };
        assert_eq!(questions, expected, "{case}");
        format!("  {{\"case\":{},\"op\":\"identity_log.enable\",\"request\":{params},\"prompts\":{},\"reply\":{reply}}}", json!(case), json!(questions))
    }
}

#[tokio::test]
async fn identity_log_enable_served_vectors() {
    let active = Fixture::new("enable-vector-start", 0, Ok(()));
    let mut records = vec![
        active.record("started", json!({}), None, true).await,
        active
            .record("already-enabled", json!({}), None, false)
            .await,
    ];
    for (case, answer, code) in [
        (
            "declined",
            OperatorConfirmError::Declined,
            "operator_declined",
        ),
        (
            "presence-unavailable",
            OperatorConfirmError::PresenceUnavailable,
            "operator_presence_unavailable",
        ),
    ] {
        let fixture = Fixture::new(case, 0, Err(answer));
        records.push(fixture.record(case, json!({}), Some(code), true).await);
    }
    for (case, chosen) in [("no-hub-chosen", false), ("hub-unreachable", true)] {
        let mut fixture = Fixture::new(case, 0, Ok(()));
        fixture.machine.handler.hub_switch =
            Some(Switch::with_probe(Arc::new(UnavailableHub(chosen))));
        records.push(
            fixture
                .record(case, json!({}), Some("hub_unavailable"), false)
                .await,
        );
    }
    let occupied = Fixture::new("hub-with-existing-list", 2, Ok(()));
    records.push(
        occupied
            .record(
                "join-needs-empty-registry",
                json!({}),
                Some("join_requires_empty_registry"),
                false,
            )
            .await,
    );
    let unattended = Fixture::new("unattended-enable-nonempty", 0, Ok(()));
    records.push(
        unattended
            .record(
                "only-if-empty",
                json!({"only_if_empty":true}),
                Some("enable_needs_confirmation"),
                false,
            )
            .await,
    );
    crate::served_vectors::published_file("identity-log-enable-v1", "exchanges.json", records);
}
