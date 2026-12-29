use super::*;
use crate::relocate_root::coordinator::FolderFollowTransport;
use futures_util::FutureExt;
use std::{cell::Cell, collections::VecDeque, time::Duration};

const CHECK: &str = "project.folder_check";
const HOLD: &str = "project.folder_hold";
const CALLER_KEY: &str = "relocate-hold:0123456789abcdef0123456789abcdef";

pub(super) fn capable_daemon() -> Arc<FakeDaemon> {
    Arc::new(FakeDaemon::new(DaemonSnapshot::new(
        1,
        vec![],
        vec![json!({
            "module_id": "prefrontal", "ready": true, "roles": [], "control_ops": [],
            "capabilities": {"provides": ["project-folder-follow/v1"], "requires": []},
        })],
    )))
}

pub(super) enum FollowReply {
    Recording(&'static str),
    WireError(TransportError),
    Held(i64),
    Malformed,
    Late(&'static str),
}

pub(super) struct FollowScript {
    replies: Mutex<VecDeque<FollowReply>>,
    calls: Mutex<Vec<(String, Value)>>,
    root: String,
    prompt: Arc<Prompt>,
}

impl FollowScript {
    pub(super) fn install(s: &mut Scenario, root: &str, replies: Vec<FollowReply>) -> Arc<Self> {
        let transport = Arc::new(Self {
            replies: Mutex::new(replies.into()),
            calls: Mutex::default(),
            root: root.into(),
            prompt: s.prompt.clone(),
        });
        s.f.handler.folder_follow = transport.clone();
        transport
    }

    pub(super) fn hold_keys(&self) -> Vec<String> {
        assert!(
            self.replies.lock().unwrap().is_empty(),
            "missing folder follow calls"
        );
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == HOLD)
            .map(|(_, params)| params["request_key"].as_str().unwrap().to_owned())
            .collect()
    }
}

#[async_trait::async_trait]
impl FolderFollowTransport for FollowScript {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        let mut expected = json!({"project_id":PROJECT,"root":self.root});
        {
            let mut calls = self.calls.lock().unwrap();
            let prompts = self.prompt.asked.lock().unwrap().len();
            if calls.is_empty() {
                assert_eq!(method, CHECK);
                assert_eq!(prompts, 0, "folder check must precede the operator prompt");
            } else {
                assert_eq!(method, HOLD);
                assert_eq!(prompts, 1, "folder hold must follow the operator prompt");
                let key = params["request_key"].as_str().unwrap();
                let hex = key.strip_prefix("relocate-hold:").unwrap();
                assert_eq!(crate::log_client::decode_hex(hex).unwrap().len(), 16);
                assert_ne!(key, CALLER_KEY);
                expected["request_key"] = json!(key);
            }
            assert_eq!(params, expected);
            calls.push((method.into(), params));
        }
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected folder follow call");
        match reply {
            FollowReply::Recording(file) => Ok(recording_reply(file)),
            FollowReply::WireError(error) => Err(error),
            FollowReply::Held(until) => Ok(json!({
                "result": {"held":true,"chats":2,"held_until_ms":until},
            })
            .to_string()
            .into_bytes()),
            FollowReply::Malformed => Ok(b"{\"result\":{}}".to_vec()),
            FollowReply::Late(file) => {
                // Pause after the real SQLite precheck so its deadline uses wall time.
                tokio::time::pause();
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(recording_reply(file))
            }
        }
    }
}

async fn moved() -> (Scenario, String, String) {
    let mut s = Scenario::new().await;
    let from = s.folder("orchard");
    let to = s.path("orchard-2027");
    s.register(&from, true);
    fs::rename(&from, &to).unwrap();
    s.f.handler.participant_discovery = capable_daemon();
    (s, from, to)
}

fn assert_refusal(reply: &Value, cause: &str) {
    assert_eq!(reply["code"], "chats_cannot_follow", "{reply}");
    let detail = if cause == "project_folder_changing" {
        assert_eq!(
            reply["message"],
            "Project chats changed while preparing the move. Try relocating this folder again."
        );
        json!({"causes":[{"code":cause,"group":"wait","module":"prefrontal"}]})
    } else {
        json!({"causes":[{"code":cause,"group":"wait"}]})
    };
    assert_eq!(reply["detail"], detail);
}

#[tokio::test]
async fn folder_follow_checks_then_prompts_then_holds_and_notifies_commit() {
    let (mut s, from, to) = moved().await;
    let transport = FollowScript::install(
        &mut s,
        &from,
        vec![
            FollowReply::Recording("ready.json"),
            FollowReply::Recording("held.json"),
        ],
    );
    let notify = s.f.handler.commits.notified();
    let mut req = request(&from, &to);
    req["requestKey"] = json!(CALLER_KEY);
    let (reply, _, prompts) = s.call(DIRECT, METHOD, req).await;
    assert_eq!(prompts.len(), 1);
    assert_eq!(transport.hold_keys().len(), 1);
    assert_eq!(reply["result"]["toRoot"], to, "{reply}");
    assert_eq!(s.registered_root(), to);
    assert!(
        notify.now_or_never().is_some(),
        "commit did not wake the changes feed"
    );
}

#[tokio::test]
async fn folder_follow_check_failures_never_prompt_or_hold() {
    let (mut s, from, to) = moved().await;
    for (response, timed_out) in [
        (FollowReply::WireError(TransportError::Unavailable), false),
        (FollowReply::WireError(TransportError::NoReply), false),
        (wire_error("busy", None), false),
        (wire_error("projects_unavailable", None), false),
        (wire_error("caller_forbidden", None), false),
        (wire_error("invalid_params", None), false),
        (FollowReply::Malformed, false),
        (FollowReply::Late("ready.json"), true),
    ] {
        let transport = FollowScript::install(&mut s, &from, vec![response]);
        let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &to)).await;
        if timed_out {
            tokio::time::resume();
        }
        assert_refusal(&reply, "agent_coordination_not_running");
        assert!(prompts.is_empty());
        assert!(transport.hold_keys().is_empty());
        assert_eq!(s.registered_root(), from);
    }
}

fn wire_error(code: &str, detail: Option<Value>) -> FollowReply {
    FollowReply::WireError(TransportError::Refusal {
        code: code.into(),
        detail,
        message: None,
    })
}

#[tokio::test]
async fn relocate_root_served_chats_cannot_follow_after_confirm() {
    let (mut s, from, to) = moved().await;
    let cause = json!({"code":"turn_running","group":"wait","module":"prefrontal"});
    for (case, response, detail) in [
        (
            "folder-hold-fonso-turn-running",
            FollowReply::Recording("turn-running-fonso.json"),
            json!({"causes":[cause],"blocked":[{
                "kind":"fonso", "agent_id":"agent_0123456789abcdef", "name":"pearl",
                "causes":[cause]
            }]}),
        ),
        (
            "folder-hold-chats-changed",
            wire_error(
                "busy",
                Some(json!({"reason":"chats_changed","retryable":true})),
            ),
            json!({"causes":[{"code":"project_folder_changing","group":"wait","module":"prefrontal"}]}),
        ),
    ] {
        let transport = FollowScript::install(
            &mut s,
            &from,
            vec![FollowReply::Recording("ready.json"), response],
        );
        let (reply, _, prompts) = s.record(case, DIRECT, METHOD, request(&from, &to)).await;
        assert_eq!(prompts.len(), 1, "{case}");
        assert_eq!(transport.hold_keys().len(), 1, "{case}");
        assert_eq!(reply["code"], "chats_cannot_follow", "{case}");
        assert_eq!(reply["detail"], detail, "{case}");
        assert_eq!(s.registered_root(), from, "{case}");
    }
    s.publish("chats-cannot-follow-after-confirm.json");
}

#[tokio::test]
async fn folder_follow_hold_busy_never_commits() {
    let (mut s, from, to) = moved().await;
    let mut keys = std::collections::BTreeSet::new();
    for (reason, retryable) in [
        ("chats_changed", true),
        ("rewrite_pending", true),
        ("hold_expired", false),
        ("hold_taken_back", false),
    ] {
        let mut detail = json!({"reason":reason});
        if retryable {
            detail["retryable"] = json!(true);
        }
        let transport = FollowScript::install(
            &mut s,
            &from,
            vec![
                FollowReply::Recording("ready.json"),
                wire_error("busy", Some(detail)),
            ],
        );
        let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &to)).await;
        assert_refusal(&reply, "project_folder_changing");
        assert_eq!(prompts.len(), 1, "{reason}");
        let hold_keys = transport.hold_keys();
        assert_eq!(hold_keys.len(), 1, "{reason}");
        assert!(
            keys.insert(hold_keys[0].clone()),
            "hold key was reused: {reason}"
        );
        assert_eq!(s.registered_root(), from, "{reason}");
    }
}

#[tokio::test]
async fn folder_follow_hold_failures_never_commit() {
    let (mut s, from, to) = moved().await;
    for (response, timed_out) in [
        (FollowReply::WireError(TransportError::Unavailable), false),
        (FollowReply::WireError(TransportError::NoReply), false),
        (wire_error("projects_unavailable", None), false),
        (wire_error("caller_forbidden", None), false),
        (wire_error("request_key_conflict", None), false),
        (wire_error("invalid_params", None), false),
        (FollowReply::Malformed, false),
        (FollowReply::Late("held.json"), true),
    ] {
        let transport = FollowScript::install(
            &mut s,
            &from,
            vec![FollowReply::Recording("ready.json"), response],
        );
        let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &to)).await;
        if timed_out {
            tokio::time::resume();
        }
        assert_refusal(&reply, "agent_coordination_not_running");
        assert_eq!(prompts.len(), 1);
        assert_eq!(transport.hold_keys().len(), 1);
        assert_eq!(s.registered_root(), from);
    }
}

#[tokio::test]
async fn folder_follow_retries_short_hold_once_with_a_fresh_key() {
    for (second_deadline, succeeds) in [(10_700, true), (10_699, false)] {
        let (mut s, from, to) = moved().await;
        s.f.handler.clock = || 700;
        let transport = FollowScript::install(
            &mut s,
            &from,
            vec![
                FollowReply::Recording("ready.json"),
                FollowReply::Held(10_699),
                FollowReply::Held(second_deadline),
            ],
        );
        let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &to)).await;
        assert_eq!(prompts.len(), 1);
        let keys = transport.hold_keys();
        assert_eq!(keys.len(), 2);
        assert_ne!(keys[0], keys[1]);
        if succeeds {
            assert_eq!(reply["result"]["toRoot"], to, "{reply}");
            assert_eq!(s.registered_root(), to);
        } else {
            assert_refusal(&reply, "project_folder_changing");
            assert_eq!(s.registered_root(), from);
        }
    }
}

#[tokio::test]
async fn folder_follow_refuses_at_hold_deadline_inside_commit_job() {
    const DEADLINE: i64 = 20_700;
    thread_local! {
        // Simulate time passing while the commit waits to run on the blocking pool.
        static NOW: Cell<i64> = const { Cell::new(DEADLINE) };
    }
    NOW.set(700);
    let (mut s, from, to) = moved().await;
    s.f.handler.clock = || NOW.get();
    let transport = FollowScript::install(
        &mut s,
        &from,
        vec![
            FollowReply::Recording("ready.json"),
            FollowReply::Held(DEADLINE),
        ],
    );
    let notify = s.f.handler.commits.notified();
    let (reply, _, prompts) = s.call(DIRECT, METHOD, request(&from, &to)).await;
    assert_refusal(&reply, "project_folder_changing");
    assert_eq!(prompts.len(), 1);
    assert_eq!(transport.hold_keys().len(), 1);
    assert_eq!(s.registered_root(), from);
    assert!(notify.now_or_never().is_none());
}
