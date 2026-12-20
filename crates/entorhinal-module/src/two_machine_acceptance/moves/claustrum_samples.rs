//! Replay Claustrum's recorded `agent-data/v1` moves through the participant client.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use cortexkit_role_agent_data::errors::{
    allowed_refusals, driver_action_for, DriverAction, RefusalCode,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::log_client::{service_call_error, LogTransport, TransportError};
use crate::move_admission::{move_busy, BusyProbe};
use crate::move_driver::{advertised_participant, participant_action, InvalidFormats};
use crate::participant_client::{AgentRef, ClientError, ParticipantClient, Request};
use crate::participant_discovery::Participant;

use super::basal_samples::SampleRequest;

pub(crate) const MODULE: &str = "claustrum";
pub(crate) const FORMAT: &str = "claustrum-agent/1";
pub(crate) const AGENT: &str = "agent_f1f2f3f4f5f6f7f8";
pub(crate) const SOURCE_CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(crate) const RESTORE_CUT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
pub(crate) const ARCHIVE_OR_BOX: &str = "cccccccccccccccccccccccccccccccc";
const SUMS: &[u8] = include_bytes!("../../../tests/fixtures/claustrum-agent-move-v1/SHA256SUMS");
const README: &[u8] = include_bytes!("../../../tests/fixtures/claustrum-agent-move-v1/README.md");
const SAMPLES: &[u8] =
    include_bytes!("../../../tests/fixtures/claustrum-agent-move-v1/samples.json");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Exchange {
    request: SampleRequest,
    pub(crate) reply: Value,
    side: String,
}

pub(crate) fn load() -> BTreeMap<String, Vec<Exchange>> {
    assert_eq!(
        format!("{:x}", Sha256::digest(SUMS)),
        "93b575189d857570329fac8b8e8ca83001d42a344ce86ffdcbafc89c6ed43ef0"
    );
    assert_eq!(
        SUMS,
        format!("{:x}  samples.json\n", Sha256::digest(SAMPLES)).as_bytes()
    );
    // The published checksum list covers only samples.json.
    assert_eq!(
        format!("{:x}", Sha256::digest(README)),
        "e99bffdfb6b750bfbe19b0bb96998893b82a4f611cca1cbf3d330f3b01ea97d5"
    );
    serde_json::from_slice(SAMPLES).expect("samples.json")
}

type Answer = Result<Vec<u8>, TransportError>;

pub(crate) struct Replay {
    at: String,
    calls: Mutex<VecDeque<(SampleRequest, Answer)>>,
}

impl Replay {
    pub(crate) fn for_driver(
        name: &str,
        samples: &[Exchange],
        side: &str,
        ops: &[&str],
    ) -> Arc<Self> {
        let calls = samples
            .iter()
            .filter(|s| s.side == side && ops.contains(&s.request.method.as_str()))
            .map(|s| {
                let mut expected = s.request.clone();
                if expected.params.get("holderBox").is_some() {
                    // A fresh move uses its destination box for both members.
                    // The vault's recording uses a label for holder instead.
                    assert_eq!(expected.params["holder"], "test-holder");
                    expected.params["holder"] = json!(ARCHIVE_OR_BOX);
                }
                (expected, Ok(serde_json::to_vec(&s.reply).unwrap()))
            })
            .collect::<VecDeque<_>>();
        assert_eq!(calls.len(), ops.len(), "{name}: {side} exchanges");
        Arc::new(Self {
            at: format!("samples.json[{name}] {side}"),
            calls: Mutex::new(calls),
        })
    }

    pub(crate) fn client(self: &Arc<Self>) -> ParticipantClient {
        ParticipantClient::new(&Participant {
            module_id: MODULE.into(),
            transport: self.clone(),
        })
    }

    pub(crate) fn assert_done(&self) {
        let calls = self.calls.lock().unwrap();
        assert!(
            calls.is_empty(),
            "{}: did not send {} expected request(s)",
            self.at,
            calls.len()
        );
    }
}

#[async_trait]
impl LogTransport for Replay {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        let (expected, answer) = self
            .calls
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| panic!("{}: unexpected request {method} {params}", self.at));
        assert_eq!(method, expected.method, "{}: request method", self.at);
        assert_eq!(
            params, expected.params,
            "{}: {method} request params",
            self.at
        );
        answer
    }
}

async fn replay(
    at: &str,
    recorded: &SampleRequest,
    answer: Result<Vec<u8>, TransportError>,
) -> Result<Value, ClientError> {
    let request = Request::decode(&recorded.method, &recorded.params)
        .unwrap_or_else(|e| panic!("{at}: request does not decode: {e:?}"));
    let transport = Arc::new(Replay {
        at: at.into(),
        calls: Mutex::new(VecDeque::from([(recorded.clone(), answer)])),
    });
    let client = transport.client();
    fn encode(reply: impl Serialize) -> Value {
        serde_json::to_value(reply).expect("decoded reply serializes")
    }
    let decoded = match request {
        Request::Describe(_) => client.describe().await.map(|reply| {
            let mut invalid = InvalidFormats::new();
            let advertised = advertised_participant(MODULE.into(), reply.clone(), &mut invalid);
            assert!(invalid.is_empty(), "{at}: rejected formats: {invalid:?}");
            assert!(reply.archive, "{at}: vault must support archiving");
            assert!(!advertised.optional, "{at}: vault must be required");
            assert_eq!(advertised.ref_kinds, ["agent"], "{at}: routed ref kind");
            assert_eq!(
                serde_json::to_value(advertised.formats).unwrap(),
                json!({"writes":{"agent":FORMAT},"reads":[FORMAT]}),
                "{at}: advertised formats"
            );
            encode(reply)
        }),
        Request::Busy(probe) => client.busy(probe.refs.as_slice()).await.map(encode),
        Request::Status(cut) => client.status(&cut).await.map(encode),
        Request::Prepare(cut) => client.prepare(&cut).await.map(encode),
        Request::Export(cut) => client.export(&cut).await.map(encode),
        Request::Diverged(cut) => client.diverged(&cut).await.map(encode),
        Request::Import(cut) => client.import(&cut).await.map(encode),
        Request::Activate(cut) => client.activate(&cut).await.map(encode),
        Request::Release(release) => client.release(&release).await.map(encode),
        Request::Abort(cut) => client.abort(&cut).await.map(encode),
    };
    transport.assert_done();
    decoded
}

const START: &[&str] = &["describe", "busy", "prepare"];
const MOVE: &[&str] = &[
    "export",
    "diverged",
    "import",
    "activate",
    "release",
    "source-status",
    "receiver-status",
];
const ARCHIVE_RESTORE: &[&str] = &[
    "export",
    "release",
    "diverged",
    "import",
    "activate",
    "source-status",
    "receiver-status",
];
const ABORT: &[&str] = &[
    "receiver-abort",
    "source-abort",
    "source-status",
    "receiver-status",
];

fn driver_request(step: &str, restore: bool) -> (String, Value, &'static str) {
    let (op, side) = match step {
        "receiver-abort" => ("abort", "receiver"),
        "source-abort" => ("abort", "source"),
        "receiver-status" => ("status", "receiver"),
        "source-status" => ("status", "source"),
        "diverged" | "import" | "activate" => (step, "receiver"),
        _ => (step, "source"),
    };
    let mut params = json!({});
    if op != "describe" {
        params["refs"] = json!([{"ref_kind":"agent","ref":AGENT}]);
    }
    if !matches!(op, "describe" | "busy") {
        params["cutId"] = json!(if restore && side == "receiver" {
            RESTORE_CUT
        } else {
            SOURCE_CUT
        });
    }
    if restore && matches!(op, "import" | "activate") {
        params["sourceCutId"] = json!(SOURCE_CUT);
    }
    if op == "release" {
        if restore {
            params["archive"] = json!(ARCHIVE_OR_BOX);
        } else {
            params["holder"] = json!("test-holder");
            params["holderBox"] = json!(ARCHIVE_OR_BOX);
        }
    }
    (format!("agent_data.{op}"), params, side)
}

async fn replay_scenario(name: &str, samples: &[Exchange], steps: &[&str]) {
    assert_eq!(samples.len(), steps.len(), "{name}: exchange count");
    let restore = matches!(name, "archive-and-restore" | "restore-without-epoch");
    let aborted = name.starts_with("abort-");
    let has_app = name != "move-without-app";
    let mut prepared = Vec::new();
    for (index, (sample, step)) in samples.iter().zip(steps).enumerate() {
        let at = format!("samples.json[{name}][{index}] {step}");
        let (method, params, side) = driver_request(step, restore);
        assert_eq!(sample.side, side, "{at}: side");
        assert_eq!(sample.request.method, method, "{at}: request.method");
        assert_eq!(sample.request.params, params, "{at}: request.params");
        let reply = replay(
            &at,
            &sample.request,
            Ok(serde_json::to_vec(&sample.reply).unwrap()),
        )
        .await
        .unwrap_or_else(|e| panic!("{at}: {e:?}\nrecorded reply: {}", sample.reply));
        assert_eq!(reply, sample.reply["result"], "{at}: decoded reply");
        match *step {
            // Idle lets admission proceed; at_cut lets the receiver import.
            "busy" => assert_eq!(reply, json!({"refs":[{"state":"idle"}]}), "{at}"),
            "diverged" => assert_eq!(reply, json!({"refs":[{"state":"at_cut"}]}), "{at}"),
            "prepare" => {
                assert_eq!(reply["external"], json!([]), "{at}: no external refs");
                prepared = reply["items"].as_array().expect("prepare items").clone();
                assert_eq!(prepared.len(), usize::from(has_app), "{at}: streamed items");
                for item in &prepared {
                    assert_eq!(item["format"], FORMAT, "{at}: matches archive declaration");
                    assert_eq!(item["ref_kind"], "agent", "{at}");
                    assert_eq!(item["ref"], AGENT, "{at}");
                    assert_eq!(item["stream"], "reserved:claustrum", "{at}");
                    assert_eq!(item["frozen"], true, "{at}");
                }
            }
            "export" | "import" => {
                let expected: Vec<_> = prepared
                    .iter()
                    .map(|item| {
                        let mut expected =
                            json!({"sessionRef":item["sessionRef"],"endOffset":item["endOffset"]});
                        if *step == "import" {
                            expected["digest"] = item["digest"].clone();
                            if name == "restore-without-epoch" {
                                expected["dropped"] = json!({"fleet_key_unavailable":1});
                            }
                        }
                        expected
                    })
                    .collect();
                assert_eq!(reply, json!({"items":expected}), "{at}: items from prepare");
            }
            "release" => assert_eq!(reply, json!({"enforced":true}), "{at}: source enforcement"),
            "activate" | "source-abort" | "receiver-abort" => assert_eq!(reply, json!({}), "{at}"),
            "source-status" | "receiver-status" => {
                let terminal = if aborted {
                    "aborted"
                } else if side == "source" {
                    "released"
                } else {
                    "activated"
                };
                assert_eq!(reply, json!({"step":terminal}), "{at}: terminal step");
            }
            "describe" => {} // The replay checks what the driver advertises.
            _ => panic!("{at}: no expected decision"),
        }
    }
}

#[tokio::test]
async fn claustrum_agent_data_samples_match_entorhinal_move_driver() {
    let samples = load();
    let scenarios: [(&str, &[&[&str]]); 6] = [
        ("move-with-app", &[START, MOVE]),
        ("move-without-app", &[START, MOVE]),
        ("abort-before-import", &[START, ABORT]),
        (
            "abort-after-import",
            &[START, &["export", "diverged", "import"], ABORT],
        ),
        ("archive-and-restore", &[START, ARCHIVE_RESTORE]),
        ("restore-without-epoch", &[START, ARCHIVE_RESTORE]),
    ];
    assert_eq!(
        samples.len(),
        scenarios.len(),
        "samples.json: scenario count"
    );
    for (name, steps) in scenarios {
        replay_scenario(name, &samples[name], &steps.concat()).await;
        let admission = Replay::for_driver(name, &samples[name], "source", &["agent_data.busy"]);
        assert!(
            move_busy(
                &[],
                Vec::new(),
                &[BusyProbe {
                    module: MODULE,
                    refs: &[AgentRef::new("agent", AGENT)],
                    client: Some(&admission.client()),
                }],
            )
            .await
            .is_empty(),
            "{name}: idle vault allows admission"
        );
        admission.assert_done();
        println!("{name}: passed ({} exchanges)", samples[name].len());
    }
}

#[tokio::test]
async fn claustrum_agent_data_samples_refusal_policy() {
    // samples.json contains only result envelopes. Check the policy with
    // contract errors on the same recorded requests, not invented recordings.
    let samples = load();
    let release = &samples["move-with-app"][7].request;
    let prepare = &samples["move-with-app"][2].request;
    let status = &samples["move-with-app"][8].request;
    for (request, code, expected) in [
        (prepare, "busy", Some(DriverAction::RetryLater)),
        (release, "invalid_state", Some(DriverAction::Abort)),
        (status, "busy", None),
    ] {
        let body = serde_json::from_value(json!({"code":code,"message":"contract test"})).unwrap();
        let answer = Err(service_call_error(subc_client_rs::CallError::Module(body)));
        let method = &request.method;
        let op = Request::decode(method, &request.params).unwrap().op();
        let contract_code = RefusalCode::from_code(code);
        assert_eq!(
            allowed_refusals(op).contains(&contract_code),
            expected.is_some(),
            "{method}: {code}"
        );
        let result = replay(method, request, answer).await;
        if let Some(expected) = expected {
            let Err(ClientError::Refused(refused)) = result else {
                panic!("{method}: expected refusal {code}, got {result:?}");
            };
            assert_eq!(refused.code, code);
            assert_eq!(driver_action_for(op, &contract_code), expected, "{method}");
            assert_eq!(
                participant_action(method, &refused.code),
                Some(expected),
                "{method}"
            );
        } else {
            assert!(
                matches!(&result, Err(ClientError::ContractViolation { op, code: received, .. }) if *op == method && received == code),
                "{method}: should reject {code}, got {result:?}"
            );
        }
    }
}
