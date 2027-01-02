use std::collections::VecDeque;

use serde_json::json;

use super::*;
use crate::fleet_record::SealedBody;

const CASES: &str = include_str!("../../tests/fixtures/fleet-scope-v1/cases.json");

/// A vault route that answers from a script and records every request.
#[derive(Default)]
struct Script {
    replies: Mutex<VecDeque<(&'static str, Result<Value, HandlerError>)>>,
    sent: Mutex<Vec<(String, String)>>,
}

impl Script {
    fn new(replies: Vec<(&'static str, Result<Value, HandlerError>)>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            sent: Mutex::default(),
        })
    }

    fn sent(&self) -> Vec<(String, String)> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait]
impl VaultCall for Script {
    async fn send(&self, method: &'static str, request: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
        self.sent
            .lock()
            .unwrap()
            .push((method.into(), String::from_utf8(request).unwrap()));
        let (expected, reply) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| panic!("unexpected vault call {method}"));
        assert_eq!(method, expected);
        reply.map(|result| serde_json::to_vec(&json!({ "result": result })).unwrap())
    }
}

/// The reply a case records: a result or refusal body, or a transport error
/// frame, which the route reports as a refusal with that frame's code.
fn reply(response: &Value) -> Result<Value, HandlerError> {
    match response.get("transport_error") {
        Some(frame) => Err(HandlerError::new(
            frame["code"].as_str().unwrap(),
            frame["message"].as_str().unwrap_or_default(),
        )),
        None => Ok(response.clone()),
    }
}

fn refusal(code: &str, class: &str) -> Result<Value, HandlerError> {
    Ok(json!({"error":{"code":code,"class":class}}))
}

fn frame(code: &str) -> Result<Value, HandlerError> {
    Err(HandlerError::new(code, "transport error frame"))
}

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn sealed_params(params: &Value) -> (Vec<u8>, SealedBody) {
    let aad = URL_SAFE_NO_PAD
        .decode(params["aad"].as_str().unwrap())
        .unwrap();
    let body = serde_json::from_value(json!({
        "epoch": params["epoch"],
        "nonce": params["nonce"],
        "ciphertext": params["ciphertext"],
    }))
    .unwrap();
    (aad, body)
}

/// Run the join key step that sends `method`, with the case's parameters.
async fn call(keys: &VaultJoinKeys, method: &str, params: &Value) -> Result<Value, HandlerError> {
    let fleet = params["fleet"].as_str().unwrap();
    match method {
        "fleet.name_current" => keys.name_current(fleet).await.map(|()| Value::Null),
        "fleet.epoch_status" => keys.status(fleet).await.map(|held| json!(held)),
        "fleet.epoch_open" => {
            let (aad, body) = sealed_params(params);
            let epoch = body.epoch();
            let plaintext = keys
                .open(
                    fleet,
                    epoch,
                    Sealed {
                        aad: &aad,
                        body: &body,
                    },
                )
                .await?;
            Ok(json!(String::from_utf8(plaintext).unwrap()))
        }
        "fleet.epoch_import" => keys
            .import(fleet, &params["wrap"])
            .await
            .map(|imported| json!({"epochs":imported.epochs,"already_held":imported.already_held})),
        "fleet.adopt" => keys.adopt(fleet).await.map(|()| Value::Null),
        "fleet.drop" => JoinKeys::drop(keys, fleet).await.map(|()| Value::Null),
        other => panic!("entorhinal's join does not send {other}"),
    }
}

fn method(name: &str) -> &'static str {
    [
        "fleet.name_current",
        "fleet.epoch_status",
        "fleet.epoch_open",
        "fleet.epoch_import",
        "fleet.adopt",
        "fleet.drop",
        "fleet.begin",
        "fleet.list",
    ]
    .into_iter()
    .find(|method| *method == name)
    .unwrap()
}

#[tokio::test]
async fn restore_vault_preserves_the_pending_refusal_and_discards_the_selected_mint() {
    use crate::{fleet_record::vault::SubcEpochVault, hub_restore::RestoreVault};

    let script = Script::new(vec![
        ("fleet.adopt", refusal("fleet_epoch_pending", "transient")),
        (
            "fleet.epoch_status",
            Ok(
                json!({"current":1,"held":[1],"pending":{"epoch":2,"mint_id":"mint-2"},
                "sealing_blocked_by":[]}),
            ),
        ),
        (
            "fleet.epoch_discard",
            Ok(json!({"epoch":2,"state":"discarded"})),
        ),
    ]);
    let vault = SubcEpochVault::with_call(script.clone());

    assert_eq!(
        vault.adopt(A).await.unwrap_err().code,
        "fleet_epoch_pending"
    );
    vault.discard_pending(B).await.unwrap();
    let sent: Vec<Value> = script
        .sent()
        .into_iter()
        .map(|(_, request)| serde_json::from_str(&request).unwrap())
        .collect();
    assert_eq!(
        sent,
        [
            json!({"method":"fleet.adopt","params":{"fleet":A}}),
            json!({"method":"fleet.epoch_status","params":{"fleet":B}}),
            json!({"method":"fleet.epoch_discard","params":{"epoch":2,"mint_id":"mint-2"}}),
        ]
    );
}

#[tokio::test]
async fn restore_vault_replays_begin_and_undo_producer_recordings() {
    use crate::{fleet_record::vault::SubcEpochVault, hub_restore::RestoreVault};

    let vectors: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/fleet-begin-v1/cases.json"
    ))
    .unwrap();
    assert_eq!(vectors["version"], "fleet-begin-v1");
    let mut seen = 0;
    for case in vectors["cases"].as_array().unwrap() {
        if case["caller"] != "reserved:entorhinal" {
            continue;
        }
        seen += 1;
        let name = case["name"].as_str().unwrap();
        let method = method(case["method"].as_str().unwrap());
        let params = &case["params"];
        let script = Script::new(vec![(method, reply(&case["response"]))]);
        let vault = SubcEpochVault::with_call(script.clone());
        let result = match method {
            "fleet.begin" => {
                vault
                    .begin(
                        params["expected_fleet"].as_str().unwrap(),
                        params["request_key"].as_str().unwrap(),
                    )
                    .await
            }
            "fleet.list" => vault.fleets().await.map(|scope| {
                let expected = match name {
                    "list_after_begin" => (None, Some(A)),
                    "list_after_naming" => (Some(B), Some(A)),
                    "list_after_undo" => (Some(A), None),
                    _ => panic!("unnamed scope sample {name}"),
                };
                assert_eq!(
                    (scope.current.as_deref(), scope.held.as_deref()),
                    expected,
                    "{name}"
                );
            }),
            "fleet.adopt" => vault.adopt(params["fleet"].as_str().unwrap()).await,
            "fleet.drop" => vault.drop_held(params["fleet"].as_str().unwrap()).await,
            "fleet.name_current" => {
                vault
                    .join_keys()
                    .name_current(params["fleet"].as_str().unwrap())
                    .await
            }
            _ => panic!("unexpected method {method}"),
        };
        match name {
            "begin_while_unnamed" => assert_eq!(result.unwrap_err().code, "fleet_unnamed"),
            "begin_with_another_fleet" => {
                assert_eq!(result.unwrap_err().code, "fleet_name_conflict")
            }
            "begin_while_pending" => assert_eq!(result.unwrap_err().code, "epoch_key_unavailable"),
            "begin_while_a_fleet_is_held" => {
                assert_eq!(result.unwrap_err().code, "fleet_epoch_capacity")
            }
            _ => assert!(result.is_ok(), "{name}: {result:?}"),
        }
        let sent = script.sent();
        assert_eq!(sent.len(), 1, "{name}");
        assert_eq!(
            serde_json::from_str::<Value>(&sent[0].1).unwrap(),
            json!({"method":method,"params":params}),
            "{name}"
        );
    }
    assert_eq!(seen, 17);
}

#[tokio::test]
async fn join_keys_send_the_vault_samples_bytes_and_map_every_answer() {
    let cases: Value = serde_json::from_str(CASES).unwrap();
    assert_eq!(cases["version"], "fleet-scope-v1");
    // Each sample entorhinal's join sends, with what the join sees.
    let expected: [(&str, Result<Value, &str>); 16] = [
        ("import_while_unnamed", Err("join_keys_pending")),
        ("name_current", Ok(Value::Null)),
        ("name_retry", Ok(Value::Null)),
        ("name_conflict", Err("fleet_name_conflict")),
        (
            "import_held",
            Ok(json!({"epochs":[1,2],"already_held":false})),
        ),
        ("status_held", Ok(json!([1, 2]))),
        ("status_unknown", Err("join_keys_pending")),
        ("open_held", Ok(json!("fleet A record at epoch 1"))),
        ("import_third_fleet", Err("fleet_epoch_capacity")),
        ("adopt_while_pending", Err("join_keys_pending")),
        ("adopt_nonmember", Err("fleet_members_mismatch")),
        ("adopt_held", Ok(Value::Null)),
        ("adopt_retry", Ok(Value::Null)),
        ("drop_current", Err("fleet_is_current")),
        ("drop_held", Ok(Value::Null)),
        ("drop_retry", Ok(Value::Null)),
    ];
    // Entorhinal sends these elsewhere or not at all: the join never lists
    // fleets or batch-opens, and sealing never carries a fleet selector.
    let not_join = [
        "list_unnamed",
        "list_current_and_held",
        "open_held_batch",
        "open_batch_unknown",
        "seal_rejects_selector",
    ];
    let mut seen = vec![];
    for case in cases["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        if case["caller"] != "reserved:entorhinal" || not_join.contains(&name) {
            continue;
        }
        let (_, outcome) = expected
            .iter()
            .find(|(sample, _)| *sample == name)
            .unwrap_or_else(|| panic!("sample {name} has no expected join outcome"));
        let method = method(case["method"].as_str().unwrap());
        let script = Script::new(vec![(method, reply(&case["response"]))]);
        let keys = VaultJoinKeys::new(script.clone());
        let result = call(&keys, method, &case["params"]).await;
        match outcome {
            Ok(value) => assert_eq!(result.as_ref().ok(), Some(value), "{name}: {result:?}"),
            Err(code) => assert_eq!(result.unwrap_err().code, *code, "{name}"),
        }
        let request = format!(
            r#"{{"method":"{method}","params":{}}}"#,
            serde_json::to_string(&case["params"]).unwrap()
        );
        assert_eq!(script.sent(), [(method.to_string(), request)], "{name}");
        seen.push(name);
    }
    assert_eq!(seen.len(), expected.len());
}

#[tokio::test]
async fn an_older_vault_leaves_every_join_step_waiting() {
    // A vault before fleet scopes does not know the new operations and cannot
    // decode the `fleet` selector on the operations it does know.
    let cases: Value = serde_json::from_str(CASES).unwrap();
    let case = |name: &str| {
        cases["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == name)
            .unwrap()["params"]
            .clone()
    };
    for (method, answer, sample) in [
        ("fleet.name_current", "unknown_method", "name_current"),
        ("fleet.adopt", "unknown_method", "adopt_held"),
        ("fleet.epoch_status", "invalid_params", "status_held"),
        ("fleet.epoch_open", "invalid_params", "open_held"),
        ("fleet.epoch_import", "invalid_params", "import_held"),
    ] {
        let method = self::method(method);
        let keys = VaultJoinKeys::new(Script::new(vec![(method, frame(answer))]));
        let error = call(&keys, method, &case(sample)).await.unwrap_err();
        assert_eq!(error.code, "join_keys_pending", "{method}");
    }
    let keys = VaultJoinKeys::new(Script::new(vec![("fleet.drop", frame("unknown_method"))]));
    assert!(JoinKeys::drop(&keys, B).await.is_ok(), "nothing to release");
}

#[tokio::test]
async fn transient_vault_failures_wait_and_permanent_ones_stop_the_join() {
    for answer in [
        refusal("store_error", "transient"),
        refusal("fleet_peer_keys_unavailable", "transient"),
        frame("vault_unavailable"),
        frame("module_warming"),
    ] {
        let keys = VaultJoinKeys::new(Script::new(vec![("fleet.adopt", answer)]));
        assert_eq!(keys.adopt(A).await.unwrap_err().code, "vault_unavailable");
    }
    for code in [
        "fleet_name_conflict",
        "fleet_members_mismatch",
        "fleet_is_current",
    ] {
        let keys = VaultJoinKeys::new(Script::new(vec![(
            "fleet.adopt",
            refusal(code, "permanent"),
        )]));
        let error = keys.adopt(A).await.unwrap_err();
        assert_eq!(error.code, code);
        assert!(hub_join::stops_join(&error), "{code}");
    }
    assert!(!hub_join::stops_join(&hub_join::keys_pending()));
    // Join causes that waiting cannot clear also stop the background resume.
    for code in [
        "join_report_changed",
        "invalid_params",
        "join_hub_replaced",
        "join_record_refused",
        "join_agent_held_in_fleet",
        "join_archived_agents_present",
        "join_agent_archived_in_fleet",
    ] {
        assert!(hub_join::stops_join(&HandlerError::new(code, "")), "{code}");
    }
    assert!(!hub_join::stops_join(&hub_join::unavailable()));
}

#[tokio::test]
async fn an_unnamed_fleet_is_named_again_once_before_giving_up() {
    let named = || Ok(json!({"fleet":B,"named":false}));
    let script = Script::new(vec![
        ("fleet.name_current", frame("vault_unavailable")),
        ("fleet.adopt", refusal("fleet_unnamed", "permanent")),
        ("fleet.name_current", named()),
        ("fleet.adopt", Ok(json!({"fleet":A,"adopted":true}))),
        ("fleet.adopt", refusal("fleet_unnamed", "permanent")),
        ("fleet.name_current", named()),
        ("fleet.adopt", refusal("fleet_unnamed", "permanent")),
    ]);
    let keys = VaultJoinKeys::new(script.clone());
    assert_eq!(
        keys.name_current(B).await.unwrap_err().code,
        "vault_unavailable"
    );
    keys.adopt(A).await.unwrap();
    assert_eq!(keys.adopt(A).await.unwrap_err().code, "join_keys_pending");
    assert_eq!(
        script.sent()[2].1,
        format!(r#"{{"method":"fleet.name_current","params":{{"fleet":"{B}"}}}}"#)
    );
}

#[tokio::test]
async fn a_resumed_join_names_the_remembered_fleet_before_adopting() {
    // After a restart nothing has named the vault's current fleet in this
    // process. The join remembers the old fleet from its saved plan, so an
    // unnamed vault is named with it before adoption is tried again.
    let script = Script::new(vec![
        ("fleet.adopt", refusal("fleet_unnamed", "permanent")),
        ("fleet.name_current", Ok(json!({"fleet":B,"named":true}))),
        ("fleet.adopt", Ok(json!({"fleet":A,"adopted":true}))),
    ]);
    let keys = VaultJoinKeys::new(script.clone());
    keys.remember_current(B);
    keys.adopt(A).await.unwrap();
    assert_eq!(script.sent().len(), 3);

    // A name the process already asked for is not replaced.
    let script = Script::new(vec![
        ("fleet.name_current", Ok(json!({"fleet":B,"named":true}))),
        ("fleet.adopt", refusal("fleet_unnamed", "permanent")),
        ("fleet.name_current", Ok(json!({"fleet":B,"named":true}))),
        ("fleet.adopt", Ok(json!({"fleet":A,"adopted":true}))),
    ]);
    let keys = VaultJoinKeys::new(script.clone());
    keys.name_current(B).await.unwrap();
    keys.remember_current(A);
    keys.adopt(A).await.unwrap();
    assert!(script.sent()[2].1.contains(B));
}

#[tokio::test]
async fn a_conflicting_name_blocks_a_new_join_review_until_naming_succeeds() {
    let script = Script::new(vec![
        (
            "fleet.name_current",
            refusal("fleet_name_conflict", "permanent"),
        ),
        ("fleet.name_current", Ok(json!({"fleet":B,"named":true}))),
        (
            "fleet.epoch_status",
            Ok(json!({"current":2,"held":[1,2],"pending":null,"sealing_blocked_by":[]})),
        ),
    ]);
    let keys = VaultJoinKeys::new(script.clone());
    assert_eq!(
        keys.name_current(B).await.unwrap_err().code,
        "fleet_name_conflict"
    );
    assert_eq!(
        keys.request(A, 1).await.unwrap_err().code,
        "fleet_name_conflict"
    );
    assert_eq!(
        script.sent().len(),
        1,
        "a blocked review asks the vault nothing"
    );
    keys.name_current(B).await.unwrap();
    keys.request(A, 1).await.unwrap();
}

#[tokio::test]
async fn a_join_request_waits_until_the_target_fleet_keys_are_held() {
    let script = Script::new(vec![
        ("fleet.epoch_status", refusal("fleet_not_held", "permanent")),
        (
            "fleet.epoch_status",
            Ok(json!({"current":null,"held":[],"pending":null,"sealing_blocked_by":[]})),
        ),
        (
            "fleet.epoch_status",
            Ok(json!({"current":2,"held":[2],"pending":null,"sealing_blocked_by":[]})),
        ),
        (
            "fleet.epoch_status",
            Ok(json!({"current":2,"held":[1,2],"pending":null,"sealing_blocked_by":[]})),
        ),
    ]);
    let keys = VaultJoinKeys::new(script);
    for _ in 0..3 {
        assert_eq!(
            keys.request(A, 2).await.unwrap_err().code,
            "join_keys_pending"
        );
    }
    keys.request(A, 2).await.unwrap();
}
