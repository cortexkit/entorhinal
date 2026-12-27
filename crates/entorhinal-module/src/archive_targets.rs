//! `agent.archive_targets`: which fleet computers could take an agent back
//! from an archive file.
//!
//! The answer comes only from records this computer has already cached: the
//! agent's residence, this computer's archive checkpoints, and each member's
//! signed `node.<box>` record, which lists the agent-data participants that
//! computer runs and the data formats each one writes and reads. Nothing here
//! calls the hub, engram or a participant, so the app can ask as often as it
//! redraws. A computer whose record isn't cached is reported as unknown rather
//! than left out or judged able.

use crate::{
    encode_result,
    hub_moves::{Formats, Node},
    session_move::{restore_plan::RestorePlan, DATA_REFS_FORMAT},
    HandlerError, ProjectsHandler,
};
use entorhinal_core::{
    agent_waiting::WaitingRow,
    move_store::{AgentMove, MoveKind},
    session_carry::{PACKAGE_CLOSURE_KIND, SESSION_BINDINGS_KIND},
    RegistryStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const METHOD: &str = "agent.archive_targets";

/// Agent-wide data that has no session binding, as move admission adds it.
const AGENT_KIND: &str = "agent";

/// One module whose data an archive of the agent holds.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SourceModule {
    module: String,
    optional: bool,
    /// The ref kinds the agent has data under in this module.
    kinds: BTreeSet<String>,
    /// The format the source writes each of those kinds in, for the kinds it
    /// declares one for.
    writes: BTreeMap<String, String>,
    /// The agent's data in this module is still waiting on the source, so a
    /// move carries the waiting streams instead of a fresh export: a target
    /// that runs the module imports them as carried data, or they wait again.
    carried: bool,
}

/// Why a computer may not be able to take the agent back. Serialized tagged
/// by `kind`; `writes` and `reads` stay `null` rather than omitted, because
/// the app tells "declares nothing" apart from "declares other formats".
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Reason {
    DifferentRunner {
        module: String,
    },
    /// The target doesn't run a module the agent's chats can do without; a
    /// move carries its data there and it waits until the module is installed.
    WaitsForModule {
        module: String,
    },
    MissingRefKind {
        module: String,
        ref_kind: String,
    },
    VersionPairUntested {
        module: String,
        ref_kind: String,
        writes: Option<String>,
        reads: Option<Vec<String>>,
    },
    Unknown,
}

impl Reason {
    fn sort_key(&self) -> (&str, &str, &str) {
        match self {
            Self::DifferentRunner { module } => (module, "different_runner", ""),
            Self::WaitsForModule { module } => (module, "waits_for_module", ""),
            Self::MissingRefKind { module, ref_kind } => (module, "missing_ref_kind", ref_kind),
            Self::VersionPairUntested {
                module, ref_kind, ..
            } => (module, "version_pair_untested", ref_kind),
            Self::Unknown => ("", "unknown", ""),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Target {
    #[serde(rename = "box")]
    box_id: String,
    name: Option<String>,
    can_take: bool,
    reasons: Vec<Reason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    record_written_at: Option<i64>,
}

/// A current fleet member and its cached participant record, if any.
struct Member {
    box_id: String,
    name: Option<String>,
    node: Option<Node>,
}

/// The reasons `node`'s computer may not read what `source` wrote.
///
/// For each source module the target must run the same module; then, for
/// each ref kind the agent has there, the target must support that kind and
/// declare that it reads the written format. Missing declarations are untested.
/// With `waits`, a missing module that a chat doesn't need to run is reported
/// as waiting for that module rather than as a different runner. Without it,
/// every module whose data still waits here reports waiting for that module
/// too: no move can carry that data until every computer reads `waiting`.
fn reasons(source: &[SourceModule], node: &Node, waits: bool, live: bool) -> Vec<Reason> {
    let mut reasons = Vec::new();
    for module in source {
        if module.carried && !waits {
            reasons.push(Reason::WaitsForModule {
                module: module.module.clone(),
            });
            continue;
        }
        let Some(target) = node.participants.iter().find(|p| p.module == module.module) else {
            reasons.push(
                if waits && (module.carried || live && crate::hub_moves::can_wait(&module.module)) {
                    Reason::WaitsForModule {
                        module: module.module.clone(),
                    }
                } else {
                    Reason::DifferentRunner {
                        module: module.module.clone(),
                    }
                },
            );
            continue;
        };
        if module.carried {
            continue;
        }
        for kind in &module.kinds {
            if !target.ref_kinds.contains(kind) {
                reasons.push(Reason::MissingRefKind {
                    module: module.module.clone(),
                    ref_kind: kind.clone(),
                });
                continue;
            }
            let written = module.writes.get(kind).map(String::as_str);
            if !Formats::can_read(target.formats.as_ref(), written) {
                reasons.push(Reason::VersionPairUntested {
                    module: module.module.clone(),
                    ref_kind: kind.clone(),
                    writes: module.writes.get(kind).cloned(),
                    reads: target.formats.as_ref().map(|f| f.reads.clone()),
                });
            }
        }
    }
    reasons.sort_by(|a, b| a.sort_key().cmp(&b.sort_key()));
    reasons
}

/// A computer can take the agent back unless something about it is unknown,
/// any format pair is untested, or it lacks a module the agent can't do
/// without. A missing optional module still shows as a reason, since that
/// module's data stays behind in the file. Waiting for a module clears it only
/// while some computer can't read `waiting` (`waits` false), since a move or
/// restore then refuses to carry waiting data.
fn can_take(source: &[SourceModule], reasons: &[Reason], waits: bool) -> bool {
    reasons.iter().all(|reason| match reason {
        Reason::Unknown | Reason::VersionPairUntested { .. } => false,
        Reason::WaitsForModule { .. } => waits,
        Reason::DifferentRunner { module } | Reason::MissingRefKind { module, .. } => source
            .iter()
            .any(|source| &source.module == module && source.optional),
    })
}

/// One target per member, sorted by box. `source` is `None` when what the
/// archive holds is unknown, which makes every target unknown.
fn targets(
    source: Option<&[SourceModule]>,
    mut members: Vec<Member>,
    waits: bool,
    live: bool,
) -> Vec<Target> {
    members.sort_by(|a, b| a.box_id.cmp(&b.box_id));
    members
        .into_iter()
        .map(|member| match (source, member.node) {
            (Some(source), Some(node)) => {
                let reasons = reasons(source, &node, waits, live);
                Target {
                    box_id: member.box_id,
                    name: member.name,
                    can_take: can_take(source, &reasons, waits),
                    reasons,
                    record_written_at: Some(node.written_at),
                }
            }
            _ => Target {
                box_id: member.box_id,
                name: member.name,
                can_take: false,
                reasons: vec![Reason::Unknown],
                record_written_at: None,
            },
        })
        .collect()
}

/// What a live agent held here would put in an archive: each module in this
/// computer's own record that carries a ref kind the agent has.
fn live_source(own: &Node, agent_kinds: &BTreeSet<String>) -> Vec<SourceModule> {
    own.participants
        .iter()
        .filter_map(|participant| {
            let kinds: BTreeSet<String> = participant
                .ref_kinds
                .iter()
                .filter(|kind| agent_kinds.contains(*kind))
                .cloned()
                .collect();
            if kinds.is_empty() {
                return None;
            }
            let writes = participant
                .formats
                .iter()
                .flat_map(|formats| &formats.writes)
                .filter(|(kind, _)| kinds.contains(*kind))
                .map(|(kind, format)| (kind.clone(), format.clone()))
                .collect();
            Some(SourceModule {
                module: participant.module.clone(),
                optional: participant.optional,
                kinds,
                writes,
                carried: false,
            })
        })
        .collect()
}

/// An archive of an agent with data references holds entorhinal's own stream
/// in a newer format than the one this computer's record says it writes.
fn write_data_refs(source: &mut [SourceModule]) {
    for module in source.iter_mut().filter(|m| m.module == "entorhinal") {
        if let Some(format) = module.writes.get_mut(SESSION_BINDINGS_KIND) {
            *format = DATA_REFS_FORMAT.into();
        }
    }
}

/// Each module whose data for the agent is still waiting here, as a move
/// would carry it. A module that runs here but hasn't imported yet replaces
/// its own entry: it takes no part in the move.
fn add_carried(source: &mut Vec<SourceModule>, waiting: &[WaitingRow]) {
    for row in waiting {
        source.retain(|module| module.module != row.module);
        source.push(SourceModule {
            module: row.module.clone(),
            optional: false,
            kinds: row.refs.iter().map(|r| r.ref_kind.clone()).collect(),
            writes: BTreeMap::new(),
            carried: true,
        });
    }
}

/// What an archive this computer wrote holds: the restore plan its checkpoint
/// seals into the file, built the same way here as at export. `None` when
/// the plan doesn't decode, so every target reads unknown.
fn archived_source(row: &AgentMove) -> Option<Vec<SourceModule>> {
    let plan = RestorePlan::from_archive(row).ok()?;
    Some(
        plan.participants
            .into_iter()
            .filter_map(|participant| {
                let kinds: BTreeSet<_> = participant
                    .refs
                    .into_iter()
                    .map(|r| r.ref_kind)
                    .filter(|kind| kind != PACKAGE_CLOSURE_KIND)
                    .collect();
                (!kinds.is_empty() || participant.carried).then_some(SourceModule {
                    kinds,
                    module: participant.module,
                    optional: participant.optional,
                    writes: participant.formats.unwrap_or_default(),
                    carried: participant.carried,
                })
            })
            .collect(),
    )
}

fn claim_unavailable() -> HandlerError {
    HandlerError::new("claim_unavailable", "the Fonso's claim is not current")
}

impl ProjectsHandler {
    pub(super) async fn served_archive_targets(
        &self,
        request: crate::WireRequest,
        key: crate::RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        let body = self.execute_off_runtime(request, key).await?;
        let Ok(Some(protection)) = self.read_archive_protection().await else {
            return Ok(body);
        };
        let mut reply: Value = serde_json::from_slice(&body).map_err(crate::invalid_params)?;
        reply["result"]["protection"] = json!(protection);
        serde_json::to_vec(&reply).map_err(crate::invalid_params)
    }

    pub(super) fn archive_targets(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
        }
        let request: Request = serde_json::from_value(params)
            .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?;
        let agent_id = request.agent_id;
        if !entorhinal_core::agent::valid_agent_id(&agent_id) {
            return Err(HandlerError::new("invalid_request", "invalid agent_id"));
        }
        let Some(residence) = self.residence() else {
            // With no residence watch there is no claim to judge; an unknown
            // or gone agent still answers as `agent.where` does.
            self.with_agent_store(|store| store.agent_where(&agent_id))?;
            return Err(claim_unavailable());
        };
        // The refusals come in the order the residence check for a new
        // session applies them, so the app sees the same reason everywhere.
        let location = self.with_agent_store(|store| {
            residence.with_context(|context| store.hub_agent_where(&agent_id, context))
        })?;
        if location.stale || location.epoch == 0 {
            return Err(claim_unavailable());
        }
        let store = self.with_store(|s| Ok(s.clone()))?;
        let archived = match &location.archive_id {
            Some(archive_id) => Some(
                store
                    .archive_checkpoint(archive_id)?
                    .filter(|row| row.agent_id == agent_id && row.kind == Some(MoveKind::Archive))
                    .ok_or_else(|| {
                        HandlerError::new(
                            "archive_label_unavailable",
                            "this computer did not write the Fonso's current archive",
                        )
                    })?,
            ),
            None if location.status != "held_here" => {
                return Err(HandlerError {
                    code: "held_elsewhere".into(),
                    message: "the Fonso is held by another computer".into(),
                    detail: Some(json!({
                        "holder":location.holder,"holder_name":location.holder_name,
                        "epoch":location.epoch
                    })),
                })
            }
            None => None,
        };
        let members = residence
            .cached_members(&store)
            .ok_or_else(claim_unavailable)?;
        let boxes: Vec<String> = members.iter().map(|(box_id, _)| box_id.clone()).collect();
        let names = store.member_names(&boxes)?;
        let own_box = residence.move_box();
        let mut own = None;
        let members: Vec<Member> = members
            .into_iter()
            .zip(names)
            .map(|((box_id, episode), name)| {
                let node = residence.cached_node(&store, &box_id, episode);
                if box_id == own_box {
                    own.clone_from(&node);
                }
                Member { box_id, name, node }
            })
            .collect();
        let live = archived.is_none();
        // Waiting data travels only where every computer reads `waiting`.
        let waits = members.iter().all(|member| {
            member
                .node
                .as_ref()
                .is_some_and(|node| node.advertises(crate::hub_moves::MOVE_WAITING_OP))
        });
        let waiting = if live {
            store
                .agent_waiting_rows(&agent_id)?
                .into_iter()
                .filter(|row| !row.retired)
                .collect()
        } else {
            Vec::new()
        };
        let source = match archived {
            Some(row) => archived_source(&row),
            None => match own {
                Some(own) => {
                    let mut source = live_source(&own, &agent_kinds(&store, &agent_id)?);
                    if store.agent_has_data_refs(&agent_id)? {
                        write_data_refs(&mut source);
                    }
                    add_carried(&mut source, &waiting);
                    Some(source)
                }
                None => None,
            },
        };
        let mut reply = json!({
            "agent_id":agent_id,
            "targets":targets(source.as_deref(), members, waits, live),
        });
        if let Some((row, kind)) = store
            .list_open_agent_moves()?
            .into_iter()
            .filter(|row| row.agent_id == agent_id)
            .find_map(|row| row.kind.map(|kind| (row, kind)))
        {
            let field = match kind {
                MoveKind::Archive => "open_archive",
                MoveKind::Restore => "open_restore",
            };
            reply[field] = json!({
                "cut_id": row.cut_id,
                "state": crate::archive_ops::cut_state(&row, kind),
                "created_at_ms": row.created_at_ms,
                "updated_at_ms": row.updated_at_ms,
            });
        }
        if !waiting.is_empty() && !waits {
            reply["archive_refused"] = json!({
                "code":"agent_data_waiting",
                "modules":waiting.iter().map(|row| &row.module).collect::<Vec<_>>(),
            });
        }
        encode_result(reply)
    }
}

/// The ref kinds a live agent has data under, as move admission builds its
/// refs: its bound sessions, its data references, entorhinal's own stream
/// when it has bindings or data references, and agent-wide data.
fn agent_kinds(store: &RegistryStore, agent_id: &str) -> Result<BTreeSet<String>, HandlerError> {
    let data_refs = store.agent_data_refs(agent_id)?;
    let carries_data_refs = !data_refs.is_empty();
    let mut kinds: BTreeSet<String> = store
        .agent_bound_refs(agent_id)?
        .into_iter()
        .chain(data_refs)
        .map(|r| r.ref_kind)
        .filter(|kind| kind != PACKAGE_CLOSURE_KIND)
        .collect();
    if carries_data_refs || store.agent_has_bindings(agent_id)? {
        kinds.insert(SESSION_BINDINGS_KIND.into());
    }
    kinds.insert(AGENT_KIND.into());
    Ok(kinds)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        hub_moves::Participant,
        hub_residence::{install_observed_archive, install_observed_claim, install_observed_node},
        session_move::archive_tests::row,
        tests::{reserved, scratch_descriptor},
        RouteAdmission, RouteKey,
    };
    use entorhinal_core::{
        move_store::{MoveSide, MoveStep},
        shared_entry::MemberName,
    };
    use std::sync::{atomic::Ordering, Arc};
    use subc_client_rs::HandlerOutcome;

    mod carried_waiting;

    /// The local computer of the residence the hub fixtures install, and a
    /// second current member.
    const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    /// The archive `install_observed_archive` names.
    fn archive_id() -> String {
        "de".repeat(16)
    }
    const HOST: RouteKey = (61, 1);
    const READER: RouteKey = (62, 1);

    fn module(name: &str, optional: bool, kinds: &[&str], writes: &[(&str, &str)]) -> SourceModule {
        SourceModule {
            module: name.into(),
            optional,
            kinds: kinds.iter().map(|k| (*k).to_owned()).collect(),
            writes: writes
                .iter()
                .map(|(k, f)| ((*k).to_owned(), (*f).to_owned()))
                .collect(),
            carried: false,
        }
    }

    /// A participant's declared `(writes, reads)` formats.
    type Declared<'a> = (&'a [(&'a str, &'a str)], &'a [&'a str]);

    fn participant(name: &str, kinds: &[&str], formats: Option<Declared<'_>>) -> Participant {
        Participant {
            module: name.into(),
            ref_kinds: kinds.iter().map(|k| (*k).to_owned()).collect(),
            optional: false,
            formats: formats.map(|(writes, reads)| Formats {
                writes: writes
                    .iter()
                    .map(|(k, f)| ((*k).to_owned(), (*f).to_owned()))
                    .collect(),
                reads: reads.iter().map(|f| (*f).to_owned()).collect(),
            }),
        }
    }

    fn node(box_id: &str, participants: Vec<Participant>) -> Node {
        Node {
            v: 1,
            box_id: box_id.into(),
            participants,
            engram_hub_cuts: true,
            shared_ops: None,
            install_pin_digest: None,
            install_incarnation_digest: None,
            install_trust_waiting: None,
            written_at: 77,
        }
    }

    fn member(box_id: &str, node: Option<Node>) -> Member {
        Member {
            box_id: box_id.into(),
            name: None,
            node,
        }
    }

    #[test]
    fn archive_targets_sorts_reasons_by_module_kind_and_ref_kind() {
        let source = [
            module(
                "runner",
                false,
                &["agent", "session"],
                &[("session", "s/2")],
            ),
            module("mc", true, &["agent"], &[]),
            module("prefrontal", false, &["agent"], &[("agent", "pf/2")]),
        ];
        let target = node(
            B,
            vec![
                // Declares reads without what the source writes for `session`,
                // and declares formats while the source writes none for `agent`.
                participant("runner", &["agent", "session"], Some((&[], &["s/1"]))),
                // Declares no formats while the source writes one.
                participant("prefrontal", &["agent"], None),
            ],
        );
        let reasons = reasons(&source, &target, false, false);
        assert_eq!(
            serde_json::to_value(&reasons).unwrap(),
            json!([
                {"kind":"different_runner","module":"mc"},
                {"kind":"version_pair_untested","module":"prefrontal","ref_kind":"agent",
                    "writes":"pf/2","reads":null},
                {"kind":"version_pair_untested","module":"runner","ref_kind":"agent",
                    "writes":null,"reads":["s/1"]},
                {"kind":"version_pair_untested","module":"runner","ref_kind":"session",
                    "writes":"s/2","reads":["s/1"]},
            ])
        );
        assert!(!can_take(&source, &reasons, false));
    }

    #[test]
    fn archive_targets_reports_waits_for_module_only_for_modules_that_can_wait() {
        let mut source = vec![
            module("occipital", true, &["agent"], &[("agent", "o/1")]),
            module("prefrontal", true, &["agent"], &[("agent", "p/1")]),
            module("broca", false, &["session"], &[("session", "b/1")]),
        ];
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
        let bare = node(B, vec![]);
        let waits = reasons(&source, &bare, true, true);
        assert_eq!(
            serde_json::to_value(&waits).unwrap(),
            json!([
                {"kind":"different_runner","module":"broca"},
                {"kind":"waits_for_module","module":"browser"},
                {"kind":"waits_for_module","module":"occipital"},
                {"kind":"different_runner","module":"prefrontal"},
            ])
        );
        assert!(!crate::hub_moves::can_wait("prefrontal"));
        assert!(!can_take(&source, &waits, true));
        // Until every computer reads `waiting`, a missing module is a different
        // runner, and data already waiting here can't travel at all.
        let older = reasons(&source, &bare, false, true);
        assert_eq!(
            serde_json::to_value(&older).unwrap(),
            json!([
                {"kind":"different_runner","module":"broca"},
                {"kind":"waits_for_module","module":"browser"},
                {"kind":"different_runner","module":"occipital"},
                {"kind":"different_runner","module":"prefrontal"},
            ])
        );
        assert!(!can_take(&source, &older, false));

        let runner = node(
            B,
            vec![
                participant("broca", &["session"], Some((&[], &["b/1"]))),
                participant("prefrontal", &["agent"], Some((&[], &["p/1"]))),
                // Runs the carried module: it imports the carried streams.
                participant("browser", &["agent"], None),
            ],
        );
        let reasons = reasons(&source, &runner, true, true);
        assert_eq!(
            reasons,
            [Reason::WaitsForModule {
                module: "occipital".into()
            }]
        );
        assert!(can_take(&source, &reasons, true));
    }

    #[test]
    fn archive_targets_can_take_without_an_optional_module_but_not_a_required_one() {
        let source = [
            module("mc", true, &["agent"], &[("agent", "mc/1")]),
            module("prefrontal", false, &["agent"], &[("agent", "pf/1")]),
            module("runner", false, &["session"], &[("session", "r/1")]),
        ];
        let able = node(
            A,
            vec![
                participant("prefrontal", &["agent"], Some((&[], &["pf/0", "pf/1"]))),
                participant("runner", &["session"], Some((&[], &["r/1"]))),
            ],
        );
        let reasons_able = reasons(&source, &able, false, false);
        assert_eq!(
            reasons_able,
            [Reason::DifferentRunner {
                module: "mc".into()
            }]
        );
        assert!(can_take(&source, &reasons_able, false));

        let without_required = node(
            A,
            vec![participant("mc", &["agent"], Some((&[], &["mc/1"])))],
        );
        let reasons_missing = reasons(&source, &without_required, false, false);
        assert_eq!(
            reasons_missing,
            [
                Reason::DifferentRunner {
                    module: "prefrontal".into()
                },
                Reason::DifferentRunner {
                    module: "runner".into()
                },
            ]
        );
        assert!(!can_take(&source, &reasons_missing, false));
    }

    #[test]
    fn archive_targets_distinguishes_undeclared_formats_from_unknown_records() {
        let source = [module("runner", false, &["agent"], &[])];
        let members = || {
            vec![
                member(B, None),
                member(
                    A,
                    Some(node(A, vec![participant("runner", &["agent"], None)])),
                ),
            ]
        };
        let known = serde_json::to_value(targets(Some(&source), members(), false, false)).unwrap();
        assert_eq!(
            known,
            json!([
                {"box":A,"name":null,"can_take":false,"record_written_at":77,"reasons":[
                    {"kind":"version_pair_untested","module":"runner","ref_kind":"agent",
                        "writes":null,"reads":null}
                ]},
                {"box":B,"name":null,"can_take":false,"reasons":[{"kind":"unknown"}]},
            ])
        );
        let unknown = serde_json::to_value(targets(None, members(), false, false)).unwrap();
        assert_eq!(
            unknown,
            json!([
                {"box":A,"name":null,"can_take":false,"reasons":[{"kind":"unknown"}]},
                {"box":B,"name":null,"can_take":false,"reasons":[{"kind":"unknown"}]},
            ])
        );
    }

    struct Fixture {
        handler: Arc<ProjectsHandler>,
        dir: std::path::PathBuf,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    impl Fixture {
        fn new(name: &str) -> Self {
            let (dir, descriptor) = scratch_descriptor(name);
            let handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
            let store = RegistryStore::open(&descriptor).unwrap();
            store
                .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
                .unwrap();
            *handler.store.lock().unwrap() = Some(store);
            handler.health.store_ready.store(true, Ordering::Relaxed);
            for (key, module) in [(HOST, "prefrontal"), (READER, "other")] {
                handler
                    .route_admissions()
                    .insert(key, RouteAdmission::from_bind(Some(reserved(module)), None));
            }
            Self {
                handler: Arc::new(handler),
                dir,
            }
        }

        fn store(&self) -> RegistryStore {
            self.handler.with_store(|s| Ok(s.clone())).unwrap()
        }

        async fn create(&self) -> String {
            let body = json!({"method":"agent.create","params":{"name":"Archived Agent",
                "role":"assistant","tag":"test","request_key":"create-1"}});
            match self
                .handler
                .handle_served_request(&serde_json::to_vec(&body).unwrap(), HOST)
                .await
            {
                HandlerOutcome::Response(bytes) => serde_json::from_slice::<Value>(&bytes).unwrap()
                    ["result"]["agent"]["agent_id"]
                    .as_str()
                    .unwrap()
                    .into(),
                other => panic!("agent.create: {other:?}"),
            }
        }

        fn targets(&self, agent: &str) -> Result<Value, (String, Option<Value>)> {
            let body = json!({"method":METHOD,"params":{"agent_id":agent}});
            match self
                .handler
                .handle_request(&serde_json::to_vec(&body).unwrap(), READER)
            {
                HandlerOutcome::Response(bytes) => {
                    Ok(serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone())
                }
                HandlerOutcome::Error { code, .. } => Err((code, None)),
                HandlerOutcome::ErrorWithDetail { code, detail, .. } => Err((code, Some(detail))),
                other => panic!("{METHOD}: {other:?}"),
            }
        }

        fn refusal(&self, agent: &str) -> String {
            self.targets(agent).unwrap_err().0
        }

        fn archive_row(&self, agent: &str, cut: &str, kind: MoveKind, archive: &str, plan: Value) {
            let side = match kind {
                MoveKind::Archive => MoveSide::Source,
                MoveKind::Restore => MoveSide::Receiver,
            };
            let mut row = row(cut, side, Some(kind), plan);
            row.agent_id = agent.into();
            row.archive_id = Some(archive.into());
            row.step = match kind {
                MoveKind::Archive => MoveStep::Done,
                MoveKind::Restore => MoveStep::Aborted,
            };
            self.store().insert_agent_move(&row).unwrap();
        }
    }

    #[tokio::test]
    async fn archive_targets_judges_a_live_agent_from_its_own_record() {
        let f = Fixture::new("archive-targets-live");
        let agent = f.create().await;
        install_observed_claim(&f.handler, &agent, A);
        f.store()
            .set_member_name(
                MemberName {
                    author: A.into(),
                    display_name: "Studio".into(),
                },
                "test",
            )
            .unwrap();
        // This computer has no record yet: nothing about the targets is known.
        assert_eq!(
            f.targets(&agent).unwrap(),
            json!({"agent_id":agent,"targets":[
                {"box":A,"name":"Studio","can_take":false,"reasons":[{"kind":"unknown"}]},
                {"box":B,"name":null,"can_take":false,"reasons":[{"kind":"unknown"}]},
            ]})
        );
        install_observed_node(
            &f.handler,
            A,
            json!({"v":1,"box":A,"engram_hub_cuts":true,"written_at":11,"participants":[
                {"module":"mc","optional":true,"ref_kinds":["agent"],
                    "formats":{"writes":{"agent":"mc/1"},"reads":["mc/1"]}},
                {"module":"prefrontal","optional":false,"ref_kinds":["agent"],
                    "formats":{"writes":{"agent":"pf/2"},"reads":["pf/2"]}},
                {"module":"runner","optional":false,"ref_kinds":["agent"],
                    "formats":{"writes":{"agent":"r/2"},"reads":["r/2"]}},
                // The agent has no session refs, so this module holds none of
                // its data and takes no part in the judgement.
                {"module":"sessions","optional":false,"ref_kinds":["session"]},
            ]}),
        )
        .await;
        install_observed_node(
            &f.handler,
            B,
            json!({"v":1,"box":B,"engram_hub_cuts":true,"written_at":22,"participants":[
                {"module":"prefrontal","optional":false,"ref_kinds":["agent"],
                    "formats":{"writes":{"agent":"pf/1"},"reads":["pf/1"]}},
                {"module":"runner","optional":false,"ref_kinds":["agent"],
                    "formats":{"writes":{},"reads":["r/1"]}},
            ]}),
        )
        .await;
        assert_eq!(
            f.targets(&agent).unwrap(),
            json!({"agent_id":agent,"targets":[
                {"box":A,"name":"Studio","can_take":true,"reasons":[],"record_written_at":11},
                {"box":B,"name":null,"can_take":false,"record_written_at":22,"reasons":[
                    {"kind":"different_runner","module":"mc"},
                    {"kind":"version_pair_untested","module":"prefrontal","ref_kind":"agent",
                        "writes":"pf/2","reads":["pf/1"]},
                    {"kind":"version_pair_untested","module":"runner","ref_kind":"agent",
                        "writes":"r/2","reads":["r/1"]},
                ]},
            ]})
        );
    }

    #[tokio::test]
    async fn archive_targets_judges_an_archived_agent_from_its_archive_checkpoint() {
        let f = Fixture::new("archive-targets-archived");
        let agent = f.create().await;
        install_observed_archive(&f.handler, &agent);
        let plan = json!({
            "agent_id":agent,"from":A,"to":A,"claim_version":1,
            "participants":[
                {"module_id":"entorhinal","refs":[{"ref_kind":"package-closure","ref":agent},{"ref_kind":"session-bindings","ref":agent}],
                    "external":[]},
                {"module_id":"prefrontal","refs":[{"ref_kind":"agent","ref":agent}],
                    "external":[],"optional":true},
            ],
            // Restoring this archive still requires bindings but no packages.
            "formats":{"entorhinal":{"session-bindings":"sb/1","package-closure":"package-closure/v1"},
                "prefrontal":{"agent":"pf/1"}},
        });
        f.archive_row(
            &agent,
            &"11".repeat(16),
            MoveKind::Archive,
            &archive_id(),
            plan,
        );
        install_observed_node(
            &f.handler,
            A,
            json!({"v":1,"box":A,"engram_hub_cuts":true,"written_at":11,"participants":[
                {"module":"entorhinal","optional":false,"ref_kinds":["session-bindings"],
                    "formats":{"writes":{"session-bindings":"sb/1"},"reads":["sb/1"]}},
                {"module":"prefrontal","optional":true,"ref_kinds":["agent"],
                    "formats":{"writes":{"agent":"pf/1"},"reads":["pf/1"]}},
            ]}),
        )
        .await;
        install_observed_node(
            &f.handler,
            B,
            json!({"v":1,"box":B,"engram_hub_cuts":true,"written_at":22,"participants":[
                {"module":"entorhinal","optional":false,"ref_kinds":["package-closure","session-bindings"]},
            ]}),
        )
        .await;
        assert_eq!(
            f.targets(&agent).unwrap(),
            json!({"agent_id":agent,"targets":[
                {"box":A,"name":null,"can_take":true,"reasons":[],"record_written_at":11},
                {"box":B,"name":null,"can_take":false,"record_written_at":22,"reasons":[
                    {"kind":"version_pair_untested","module":"entorhinal",
                        "ref_kind":"session-bindings","writes":"sb/1","reads":null},
                    {"kind":"different_runner","module":"prefrontal"},
                ]},
            ]})
        );
    }

    #[tokio::test]
    async fn archive_targets_only_reports_an_open_cut_for_the_requested_agent() {
        let f = Fixture::new("archive-targets-open");
        let agent = f.create().await;
        install_observed_claim(&f.handler, &agent, A);
        let mut archive = row(
            &"31".repeat(16),
            MoveSide::Source,
            Some(MoveKind::Archive),
            json!({"participants":[]}),
        );
        archive.agent_id = agent.clone();
        archive.created_at_ms = 31;
        archive.updated_at_ms = 45;

        let mut unrelated = archive.clone();
        unrelated.cut_id = "32".repeat(16);
        unrelated.agent_id = "agent_0000000000000021".into();
        f.store().insert_agent_move(&unrelated).unwrap();
        assert!(f.targets(&agent).unwrap().get("open_archive").is_none());

        f.store().insert_agent_move(&archive).unwrap();
        let live = f.targets(&agent).unwrap();
        assert_eq!(
            live["open_archive"],
            json!({"cut_id":archive.cut_id,
            "state":{"kind":"freezing"},"created_at_ms":31,"updated_at_ms":45})
        );
        assert!(live.get("open_restore").is_none());

        archive.archive_id = Some(archive_id());
        archive.step = MoveStep::Done;
        f.store().update_agent_move(&archive).unwrap();
        f.handler.stop_hub_residence().await;
        install_observed_archive(&f.handler, &agent);
        let archived = f.targets(&agent).unwrap();
        assert!(archived.get("open_archive").is_none());
        assert!(archived.get("open_restore").is_none());

        let mut restore = row(
            &"33".repeat(16),
            MoveSide::Receiver,
            Some(MoveKind::Restore),
            json!({}),
        );
        restore.agent_id = agent.clone();
        restore.archive_id = Some(archive_id());
        restore.created_at_ms = 46;
        restore.updated_at_ms = 52;
        f.store().insert_agent_move(&restore).unwrap();
        let restoring = f.targets(&agent).unwrap();
        assert_eq!(
            restoring["open_restore"],
            json!({"cut_id":restore.cut_id,
            "state":{"kind":"taking_over"},"created_at_ms":46,"updated_at_ms":52})
        );
        assert!(restoring.get("open_archive").is_none());
    }

    #[tokio::test]
    async fn archive_targets_refuses_an_archive_this_computer_did_not_write() {
        let f = Fixture::new("archive-targets-label");
        let agent = f.create().await;
        install_observed_archive(&f.handler, &agent);
        // A failed restore of the current archive, and an earlier archive
        // this computer wrote, say nothing about what the current file holds.
        f.archive_row(
            &agent,
            &"21".repeat(16),
            MoveKind::Restore,
            &archive_id(),
            json!({}),
        );
        f.archive_row(
            &agent,
            &"22".repeat(16),
            MoveKind::Archive,
            &"ef".repeat(16),
            json!({"participants":[]}),
        );
        assert_eq!(f.refusal(&agent), "archive_label_unavailable");
    }

    #[tokio::test]
    async fn archive_targets_refuses_in_residence_check_order() {
        let f = Fixture::new("archive-targets-refusals");
        assert_eq!(
            f.refusal("agent_ffffffffffffffff"),
            "unknown_agent",
            "an unknown Fonso, before any hub state"
        );
        let agent = f.create().await;
        assert_eq!(f.refusal(&agent), "claim_unavailable", "no residence watch");
        install_observed_claim(&f.handler, &agent, B);
        assert_eq!(
            f.targets(&agent).unwrap_err(),
            (
                "held_elsewhere".into(),
                Some(json!({"holder":B,"holder_name":null,"epoch":1}))
            )
        );
        assert_eq!(f.refusal("agent_ffffffffffffffff"), "unknown_agent");
        let store = f.store();
        let key = format!("residence.{agent}");
        // A newer cached revision the watch hasn't confirmed is stale.
        let body = json!({"v":1,"holder":A,"holder_ep":0,"gen":2,"writer":A,"forced":false});
        assert!(store
            .record_hub_kv(&key, 2, Some((b"observed claim", Some(&body))), 800)
            .unwrap());
        assert_eq!(f.refusal(&agent), "claim_unavailable");
        // A refused revision marks the claim, which outranks staleness.
        assert!(store.record_hub_kv(&key, 3, None, 900).unwrap());
        assert_eq!(f.refusal(&agent), "claim_integrity_failed");
        assert_eq!(
            f.refusal("not-an-agent"),
            "invalid_request",
            "an invalid Fonso id"
        );
    }
}
