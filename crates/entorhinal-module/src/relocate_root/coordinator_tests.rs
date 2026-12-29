use super::*;
use sha2::{Digest, Sha256};

const SUMS: &str = include_str!("../../tests/fixtures/project-folder-follow-v1/SHA256SUMS");

macro_rules! recordings {
    ($($name:literal),+ $(,)?) => {
        [$(($name, include_bytes!(concat!("../../tests/fixtures/project-folder-follow-v1/", $name)).as_slice())),+]
    };
}

const RECORDINGS: [(&str, &[u8]); 8] = recordings![
    "caller-forbidden.json",
    "held.json",
    "ready.json",
    "repeat.json",
    "runner-too-old.json",
    "turn-running-fonso.json",
    "turn-running.json",
    "work-running.json",
];

fn recording(name: &str) -> Value {
    let (_, bytes) = RECORDINGS.iter().find(|(file, _)| *file == name).unwrap();
    serde_json::from_slice(bytes).unwrap()
}

pub(crate) fn recording_reply(name: &str) -> Vec<u8> {
    serde_json::to_vec(&recording(name)["reply"]).unwrap()
}

#[test]
fn folder_follow_replays_agent_coordination_recordings() {
    let sums: String = RECORDINGS
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    assert_eq!(sums, SUMS);
    assert!(matches!(
        decode_check(&recording_reply("ready.json")).unwrap(),
        CheckOutcome::Ready
    ));
    let CheckOutcome::Blocked(runners) =
        decode_check(&recording_reply("runner-too-old.json")).unwrap()
    else {
        panic!("the old runners did not block the check");
    };
    let runner_cause = json!({
        "code": "chat_program_too_old", "group": "update", "module": "prefrontal",
        "values": {"program": {"id": "broca"}},
    });
    let detail = blocked_error(&runners).detail.unwrap();
    assert_eq!(detail["causes"], json!([runner_cause]));
    assert_eq!(detail["blocked"].as_array().unwrap().len(), 2);
    for item in detail["blocked"].as_array().unwrap() {
        assert_eq!(item["causes"], json!([runner_cause]));
    }

    let CheckOutcome::Blocked(work) = decode_check(&recording_reply("work-running.json")).unwrap()
    else {
        panic!("running work did not block the check");
    };
    assert!(work[0].name.is_none());
    assert_eq!(work[0].count, Some(1));
    assert!(blocked_error(&work).detail.unwrap()["blocked"][0]
        .get("name")
        .is_none());

    let HoldOutcome::Blocked { blocked } =
        decode_hold(&recording_reply("turn-running.json")).unwrap()
    else {
        panic!("the running turn did not block the hold");
    };
    assert_eq!(blocked.len(), 2);
    assert_eq!(blocked[0].causes[0].code, "turn_running");

    let HoldOutcome::Blocked { blocked } =
        decode_hold(&recording_reply("turn-running-fonso.json")).unwrap()
    else {
        panic!("the Fonso's running turn did not block the hold");
    };
    assert_eq!(blocked.len(), 1);
    assert_eq!(blocked[0].causes[0].code, "turn_running");

    for name in ["held.json", "repeat.json"] {
        assert!(matches!(
            decode_hold(&recording_reply(name)).unwrap(),
            HoldOutcome::Held {
                held_until_ms: 1_700_000_060_000
            }
        ));
    }
    assert_eq!(
        recording("caller-forbidden.json")["reply"]["code"],
        "caller_forbidden"
    );
    assert!(decode_hold(&recording_reply("caller-forbidden.json")).is_err());
}

#[test]
fn folder_follow_rejects_malformed_check_and_hold_shapes() {
    let blocked = json!([{"kind": "work", "causes": [{"code": "work_running", "group": "wait"}]}]);
    for result in [
        json!({"ready":true,"chats":1,"blocked":blocked}),
        json!({"ready":false,"chats":1,"blocked":[]}),
        json!({"ready":true,"chats":-1,"blocked":[]}),
        json!({"ready":true,"blocked":[]}),
        json!({"ready":true,"chats":1}),
        json!({"ready":"true","chats":1,"blocked":[]}),
    ] {
        let body = json!({"result":result}).to_string();
        assert!(decode_check(body.as_bytes()).is_err(), "{body}");
        assert!(decode_hold(body.as_bytes()).is_err(), "{body}");
    }
    for result in [
        json!({"held":true,"chats":1,"held_until_ms":0}),
        json!({"held":true,"chats":1,"held_until_ms":-1}),
        json!({"held":false,"chats":1,"held_until_ms":60_000}),
        json!({"held":true,"chats":1}),
        json!({"held":true,"held_until_ms":60_000}),
        json!({"held":true,"chats":1,"held_until_ms":60_000,"ready":false,"blocked":blocked}),
        json!({"ready":true,"chats":1,"blocked":[]}),
    ] {
        let body = json!({"result":result}).to_string();
        assert!(decode_hold(body.as_bytes()).is_err(), "{body}");
    }

    for item in [
        json!({"kind":"","causes":[{"code":"work_running","group":"wait"}]}),
        json!({"causes":[{"code":"work_running","group":"wait"}]}),
        json!({"kind":"work","causes":[]}),
        json!({"kind":"work","causes":[{"code":"","group":"wait"}]}),
        json!({"kind":"work","count":-1,"causes":[{"code":"work_running","group":"wait"}]}),
        json!({"kind":"work","causes":[{"code":"work_running","group":"wait","values":{"count":-1}}]}),
    ] {
        let body = json!({"result":{"ready":false,"chats":1,"blocked":[item]}}).to_string();
        assert!(decode_check(body.as_bytes()).is_err(), "{body}");
        assert!(decode_hold(body.as_bytes()).is_err(), "{body}");
    }
}

#[test]
fn folder_follow_keeps_first_eight_distinct_causes_and_all_blockers() {
    let items: Vec<_> = (0..10)
        .map(|n| {
            json!({"kind":"work", "future_field":true, "agent_id":null, "causes":[{
                "code":format!("work_{n}"), "group":if n == 9 {"update"} else {"wait"},
                "module":"broca",
            }]})
        })
        .collect();
    let mut blocked = items.clone();
    blocked.insert(1, items[0].clone());
    let body = json!({"result":{"ready":false,"chats":1,"blocked":blocked}}).to_string();
    let CheckOutcome::Blocked(blocked) = decode_check(body.as_bytes()).unwrap() else {
        panic!("running work did not block the check");
    };
    let error = blocked_error(&blocked);
    assert_eq!(
        error.message,
        "Update chat programs before relocating this folder."
    );
    let detail = error.detail.unwrap();
    let causes = detail["causes"].as_array().unwrap();
    assert_eq!(causes.len(), 8);
    for (n, cause) in causes.iter().enumerate() {
        assert_eq!(cause["code"], format!("work_{n}"));
        assert_eq!(cause["module"], "broca");
    }
    let blocked = detail["blocked"].as_array().unwrap();
    assert_eq!(blocked.len(), 11);
    assert!(blocked[0].get("agent_id").is_none());
    assert_eq!(blocked[10]["causes"][0]["code"], "work_9");
}
