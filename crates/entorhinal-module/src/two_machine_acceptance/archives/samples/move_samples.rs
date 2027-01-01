use super::*;
use crate::{
    fake_participant::Effect,
    move_ops::{ABORT, MOVES, STATUS},
    participant_client::Refusal,
};
use sha2::{Digest, Sha256};

mod admission;
mod advertisement;
mod basal_carried;
mod broca_activation_preflight;
mod broca_incompatible_version;
mod data_refs;
mod diverged;
mod floor_unsupported;
mod keep_copy;
mod paired_phone;
mod participant_refused;
mod progress;
mod receiver_hold;
mod rootless;
mod seal_owner_tests;
mod waiting;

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
        self.call_on(case, machine, DIRECT, op, params).await
    }

    async fn call_on(
        &mut self,
        case: &str,
        machine: &ArchiveMachine,
        key: RouteKey,
        op: &str,
        params: Value,
    ) -> Value {
        let request = body(op, params);
        machine.residence_caught_up().await;
        let outcome = Box::pin(machine.machine.handler.handle_served_request(&request, key)).await;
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
        self.push(
            case,
            (machine, key),
            request,
            kind,
            "reply_bytes",
            json!(reply),
        );
        serde_json::from_str(&reply).unwrap()
    }

    fn push(
        &mut self,
        case: &str,
        (machine, key): (&ArchiveMachine, RouteKey),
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
        let route = &machine.machine.handler.route_admissions()[&key];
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

/// Rewrite `machine`'s signed node record without some of its modules and
/// `shared_ops`, as a computer without those modules, or an older build,
/// would publish it. Every other member keeps its published bytes.
async fn advertise_without(
    world: &World,
    machine: &ArchiveMachine,
    observer: &ArchiveMachine,
    modules: &[&str],
    ops: &[&str],
) {
    advertise_edited(world, machine, observer, |node| {
        node["participants"]
            .as_array_mut()
            .unwrap()
            .retain(|p| !modules.contains(&p["module"].as_str().unwrap()));
        node["shared_ops"]
            .as_array_mut()
            .unwrap()
            .retain(|op| !ops.contains(&op.as_str().unwrap()));
    })
    .await;
}

/// Rewrite `machine`'s signed node record with `edit` applied to its body.
async fn advertise_edited(
    world: &World,
    machine: &ArchiveMachine,
    observer: &ArchiveMachine,
    edit: impl FnOnce(&mut Value),
) {
    use crate::{
        fleet_record::{self, Header, UnverifiedRecord},
        hub_write::Transport,
    };
    let computer = machine.box_id;
    let key = hub_moves::node_key(computer);
    let transport = LinkTransport(
        world.broker.clone(),
        machine.machine.handler.health.clone(),
        computer,
    );
    let current = transport
        .kv_entry(&key, Instant::now() + std::time::Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();
    let record = UnverifiedRecord::parse(&key, &current.value.unwrap()).unwrap();
    // Node records are sealed; start from the body a peer decrypted.
    assert!(observer.watched_node(computer).await.is_some());
    let mut node = observer
        .machine
        .store()
        .hub_kv_cached(&key)
        .unwrap()
        .and_then(|row| row.body)
        .unwrap();
    edit(&mut node);
    let bytes = fleet_record::prepare(
        &signer(&world.keys),
        world.keys.as_ref(),
        &Header {
            kind: "node".into(),
            key: key.clone(),
            writer: computer.into(),
            writer_ep: record.header().writer_ep,
            entry_id: format!("{:032x}", current.revision + 1),
        },
        &node,
    )
    .await
    .unwrap();
    world
        .broker
        .write(&key, current.revision, bytes.into_bytes())
        .unwrap();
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
    let diverged_advanced_reason = Box::pin(diverged::run("advanced", true)).await;
    let diverged_advanced = Box::pin(diverged::run("advanced", false)).await;
    let diverged_unknown = Box::pin(diverged::run("unknown", false)).await;
    // A move advances the fixture clock as it runs. Keep new cases after the
    // published ones so existing timestamps stay fixed.
    let moves_list = Box::pin(paired_phone::moves_list()).await;
    let targets = Box::pin(paired_phone::targets()).await;
    let folder_missing = Box::pin(paired_phone::folder_missing()).await;
    let receiver_hold = Box::pin(receiver_hold::run()).await;
    let diverged_import_local_advanced = Box::pin(diverged::run_import_local_advanced(false)).await;
    let diverged_import_local_advanced_no_ref =
        Box::pin(diverged::run_import_local_advanced(true)).await;
    let import_participant_failed =
        Box::pin(participant_refused::run_import_participant_failed()).await;
    let import_participant_failed_causes =
        Box::pin(participant_refused::run_import_participant_failed_causes()).await;
    let import_participant_failed_truncated =
        Box::pin(participant_refused::run_import_participant_failed_truncated()).await;
    let keep_copy = Box::pin(keep_copy::record()).await;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-move-v1");
    let refresh = ["UPDATE_VECTORS", "ENTO_WRITE_SERVED_VECTORS"]
        .iter()
        .any(|var| std::env::var(var).as_deref() == Ok("1"));
    let check = |file, bytes: Vec<u8>| {
        let path = root.join(file);
        if refresh {
            if !std::fs::read(&path).is_ok_and(|current| current == bytes) {
                std::fs::create_dir_all(&root).unwrap();
                std::fs::write(&path, bytes)
                    .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            }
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
        ("diverged-advanced-reason.json", diverged_advanced_reason),
        ("diverged-advanced.json", diverged_advanced),
        (
            "diverged-import-local-advanced-no-ref.json",
            diverged_import_local_advanced_no_ref,
        ),
        (
            "diverged-import-local-advanced.json",
            diverged_import_local_advanced,
        ),
        ("diverged-unknown.json", diverged_unknown),
        ("folder-missing.json", folder_missing),
        (
            "import-participant-failed-causes.json",
            import_participant_failed_causes,
        ),
        (
            "import-participant-failed-truncated.json",
            import_participant_failed_truncated,
        ),
        ("import-participant-failed.json", import_participant_failed),
        ("kept-chat-copy.json", keep_copy),
        ("moves-list.json", moves_list),
        ("outcomes.json", outcomes),
        ("participant-refused.json", participant_refused),
        ("progress.json", progress),
        ("receiver-hold.json", receiver_hold),
        ("targets.json", targets),
    ] {
        let (sum, bytes) = records.publish(file);
        sums.push_str(&sum);
        check(file, bytes);
    }
    check("SHA256SUMS", sums.into_bytes());
}

/// The waiting-module samples: a move that leaves a module's data waiting,
/// its late import (unreadable, refused, resumed), the data carried on by a
/// second move, and the discard after a retire.
#[tokio::test]
async fn served_agent_move_waiting_v1_records_match_published_files() {
    let moves = Box::pin(waiting::run()).await;
    let late = Box::pin(waiting::late_import()).await;
    let carried = Box::pin(waiting::carried()).await;
    let retire = Box::pin(waiting::retire()).await;
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-move-waiting-v1");
    let refresh = std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1");
    let mut sums = String::new();
    for (file, records) in [
        ("carried.json", carried),
        ("late-import.json", late),
        ("retire.json", retire),
        ("waiting.json", moves),
    ] {
        let (sum, bytes) = records.publish(file);
        sums.push_str(&sum);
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
    }
    let sums_path = root.join("SHA256SUMS");
    if refresh {
        std::fs::write(&sums_path, sums).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(&sums_path).unwrap(), sums);
    }
}
