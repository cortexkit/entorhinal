use super::*;
use crate::{
    fake_participant::Effect,
    move_ops::{ABORT, MOVES, STATUS},
    participant_client::Refusal,
};
use sha2::{Digest, Sha256};

mod admission;
mod advertisement;
mod broca_activation_preflight;
mod broca_incompatible_version;
mod participant_refused;
mod progress;

const MOVE: &str = "agent.move";
const WHERE: &str = "agent.where";
const RUNNER: &[&str] = &["runner"];

#[derive(Default)]
struct MoveRecords {
    entries: Vec<Value>,
    cuts: Vec<String>,
}

impl MoveRecords {
    async fn call(
        &mut self,
        case: &str,
        machine: &ArchiveMachine,
        op: &str,
        params: Value,
    ) -> Value {
        let request = body(op, params);
        machine.residence_caught_up().await;
        let outcome = Box::pin(
            machine
                .machine
                .handler
                .handle_served_request(&request, DIRECT),
        )
        .await;
        let (kind, reply) = match outcome {
            HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
            HandlerOutcome::Error { code, message } => {
                ("error", json!({"code":code,"message":message}).to_string())
            }
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => (
                "error",
                json!({"code":code,"message":message,"detail":detail}).to_string(),
            ),
            other => panic!("{case}: expected a unary outcome, got {other:?}"),
        };
        self.push(case, machine, request, kind, "reply_bytes", json!(reply));
        serde_json::from_str(&reply).unwrap()
    }

    fn push(
        &mut self,
        case: &str,
        machine: &ArchiveMachine,
        request: Vec<u8>,
        outcome: &str,
        field: &str,
        reply: Value,
    ) {
        let computer = match machine.box_id {
            A => "A",
            B => "B",
            _ => unreachable!(),
        };
        let route = &machine.machine.handler.route_admissions()[&DIRECT];
        self.entries.push(json!({
            "case":case, "computer":computer, "principal":route.principal,
            "request_bytes":String::from_utf8(request).unwrap(), "outcome":outcome,
            (field):reply,
        }));
    }

    fn cut(&mut self, reply: &Value) -> String {
        let cut = reply["result"]["cut_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{reply}"));
        assert_eq!(cut.len(), 32);
        assert!(!self.cuts.iter().any(|seen| seen == cut));
        assert_eq!(reply["result"]["step"], "preparing");
        self.cuts.push(cut.into());
        cut.into()
    }

    fn publish(self, file: &str) -> (String, Vec<u8>) {
        let mut batch = serde_json::to_string_pretty(&self.entries).unwrap();
        // Replace the same random cut ID in every captured byte string without
        // round-tripping any successful handler reply through a JSON encoder.
        for (index, cut) in self.cuts.into_iter().enumerate() {
            batch = batch.replace(&cut, &format!("{:032x}", index + 1));
        }
        batch.push('\n');
        let bytes = batch.into_bytes();
        (format!("{:x}  {file}\n", Sha256::digest(&bytes)), bytes)
    }
}

fn move_request(to: &str, key: &str) -> Value {
    json!({"agent_id":AGENT,"to":to,"request_key":key})
}

async fn ready(a: &ArchiveMachine, b: &ArchiveMachine) {
    for machine in [a, b] {
        machine
            .machine
            .store()
            .apply_entry("fixture.name", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO member_name(author,display_name) VALUES(?1,'Computer B')",
                    [B],
                )?;
                Ok(())
            })
            .unwrap();
    }
    // Both nodes must be in the signed watch cache before the first admission.
    a.publish_node().await;
    b.publish_node().await;
    assert!(a.watched_node(B).await.is_some());
    assert!(b.watched_node(A).await.is_some());
    claim_ready(a, "held_here").await;
    claim_ready(b, "held_elsewhere").await;
}

async fn start(records: &mut MoveRecords, machine: &ArchiveMachine, key: &str) -> String {
    let reply = records.call(key, machine, MOVE, move_request(B, key)).await;
    records.cut(&reply)
}

async fn abort(
    records: &mut MoveRecords,
    case: &str,
    machine: &ArchiveMachine,
    cut: &str,
) -> Value {
    records
        .call(
            case,
            machine,
            ABORT,
            json!({"cut_id":cut,"request_key":case}),
        )
        .await
}

async fn status(
    records: &mut MoveRecords,
    case: &str,
    machine: &ArchiveMachine,
    cut: &str,
    step: MoveStep,
) -> Value {
    let reply = records
        .call(case, machine, STATUS, json!({"cut_id":cut}))
        .await;
    assert_eq!(
        reply["result"]["step"],
        json!(step),
        "{case}: {reply}; checkpoint: {:?}",
        machine.row(cut)
    );
    reply["result"].clone()
}

async fn listed(records: &mut MoveRecords, case: &str, machine: &ArchiveMachine, status: &Value) {
    let reply = records.call(case, machine, MOVES, json!({})).await;
    let moves = reply["result"]["moves"]
        .as_array()
        .expect("expected move list");
    assert_eq!(
        moves.iter().find(|row| row["cut_id"] == status["cut_id"]),
        Some(status)
    );
}

fn script(machine: &ArchiveMachine, op: &str, code: &str, message: &str) {
    machine.participants["runner"].script(
        op,
        Effect::Refuse(Refusal {
            code: code.into(),
            message: Some(message.into()),
            detail: None,
        }),
    );
}

#[tokio::test]
async fn served_agent_move_v1_records_match_published_files() {
    let admission = Box::pin(admission::run()).await;
    let progress = Box::pin(progress::run()).await;
    let outcomes = Box::pin(progress::outcomes()).await;
    let participant_refused = Box::pin(participant_refused::run()).await;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-move-v1");
    let refresh = std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1");
    let check = |file, bytes: Vec<u8>| {
        let path = root.join(file);
        if refresh {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(&path, bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                String::from_utf8(bytes).unwrap(),
                "{}",
                path.display()
            );
        }
    };
    let mut sums = String::new();
    for (file, records) in [
        ("admission.json", admission),
        ("outcomes.json", outcomes),
        ("participant-refused.json", participant_refused),
        ("progress.json", progress),
    ] {
        let (sum, bytes) = records.publish(file);
        sums.push_str(&sum);
        check(file, bytes);
    }
    check("SHA256SUMS", sums.into_bytes());
}
