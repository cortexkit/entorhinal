//! `agent.archive_targets` must not offer a target that `agent.move` refuses
//! because of data waiting here for a module.

use super::*;

/// While some fleet computer doesn't list `agent.move.waiting`, `agent.move`
/// refuses a Fonso with data waiting here (`agent_data_waiting`), whatever the
/// destination runs. Desktop treats `can_take` as the only eligibility bit, so
/// a target that runs every module, the carried one included, must not read
/// `can_take: true` in that fleet.
#[test]
fn can_take_is_false_while_waiting_data_cannot_travel() {
    let mut source = vec![module("broca", false, &["session"], &[("session", "b/1")])];
    add_carried(
        &mut source,
        &[WaitingRow {
            agent_id: "agent".into(),
            module: "browser".into(),
            cut_id: "cut".into(),
            since_ms: 1,
            streams: vec![],
            refs: vec![entorhinal_core::move_record::MoveRef {
                ref_kind: "agent".into(),
                reference: "agent".into(),
            }],
            reason: entorhinal_core::agent_waiting::WaitingReason::NotInstalled,
            importing: false,
            retired: false,
        }],
    );
    let runs_everything = node(
        B,
        vec![
            participant("broca", &["session"], Some((&[], &["b/1"]))),
            participant("browser", &["agent"], None),
        ],
    );
    // `waits` is false: an older computer in the fleet can't read `waiting`.
    let found = reasons(&source, &runs_everything, false, true);
    assert_eq!(
        serde_json::to_value(&found).unwrap(),
        json!([{"kind":"waits_for_module","module":"browser"}])
    );
    assert!(
        !can_take(&source, &found, false),
        "archive_targets offers the target (reasons {found:?}) although agent.move \
         refuses agent_data_waiting until every computer reads `waiting`"
    );
}
