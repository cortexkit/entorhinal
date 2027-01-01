//! Apply owner-minted genomes without deriving or transforming them here.
use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
    reads::decode,
    store::{load_row, require_cutover, write_row},
    validate_agent_avatar, AgentChangeEntry, AgentMutationError, AgentPrecheck, AgentRow,
    OperatorApproval, StoredAgentAvatar, OPERATOR_SUMMARY_LIMIT,
};
use crate::{mutations::Action, JournalWriter, RegistryStore};

pub(crate) const APPLY_METHOD: &str = "agent.apply_avatar_manifest";
const SET_AVATAR: &str = "agent.set_avatar";

fn journal_reply(
    conn: &Connection,
    op: &str,
    key: Option<&str>,
) -> Result<Option<Vec<u8>>, AgentMutationError> {
    let Some(key) = key else {
        return Ok(None);
    };
    let row = conn
        .query_row(
            "SELECT op,response_json FROM registry_journal WHERE request_key=?1",
            [key],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    match row {
        Some((stored_op, _)) if stored_op != op => Err(AgentMutationError::new(
            "request_key_reused_across_ops",
            format!("request_key is already bound to op '{stored_op}'"),
        )),
        Some((_, reply)) => Ok(reply.map(String::into_bytes)),
        None => Ok(None),
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestEntry {
    agent_id: String,
    avatar_genome: String,
    avatar_type: String,
    avatar_version: i64,
}

#[derive(Clone, Serialize)]
struct EntryRequest {
    key: String,
    digest: String,
}

impl EntryRequest {
    fn new(
        batch_key: &str,
        entry: &ManifestEntry,
        replace: bool,
        actor: &str,
    ) -> Result<Self, AgentMutationError> {
        // Bind the entry's arguments, not the plan's saved agent rows, which
        // can change when an operator reapproves the remaining work on a retry.
        let args = serde_json::to_vec(&(APPLY_METHOD, entry, replace, actor))
            .map_err(|e| AgentMutationError::new("encode_failed", e.to_string()))?;
        Ok(Self {
            key: format!("{batch_key}:{}", entry.agent_id),
            digest: blake3::hash(&args).to_hex().to_string(),
        })
    }
}

fn written_reply(
    conn: &Connection,
    request: Option<&EntryRequest>,
) -> Result<Option<Value>, AgentMutationError> {
    let Some(request) = request else {
        return Ok(None);
    };
    let decode_reply = |bytes: Vec<u8>| {
        serde_json::from_slice::<Value>(&bytes)
            .map_err(|e| AgentMutationError::new("decode_failed", e.to_string()))
    };
    // Applying a hub log entry journals the change without a request key.
    // The writing machine saves the reply with the key and digest separately.
    if let Some(bytes) = crate::hub_store::hub_local_reply(conn, &request.key, &request.digest)? {
        let reply = decode_reply(bytes)?;
        if reply["result"]["applied"] == true {
            return Ok(Some(reply));
        }
    }
    journal_reply(conn, SET_AVATAR, Some(&request.key))?
        .map(decode_reply)
        .transpose()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviewRequest {
    entries: Vec<ManifestEntry>,
    #[serde(default)]
    replace: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApplyRequest {
    entries: Vec<ManifestEntry>,
    #[serde(default)]
    replace: bool,
    request_key: Option<String>,
    actor: Option<String>,
}

impl ApplyRequest {
    fn decode(params: Value) -> Result<Self, AgentMutationError> {
        let request: Self = decode(params)?;
        if request.request_key.as_deref().is_none_or(str::is_empty) {
            return Err(AgentMutationError::new(
                "request_key_required",
                "request_key is required",
            ));
        }
        Ok(request)
    }
}

#[derive(Clone, Serialize)]
enum State {
    Pending,
    Skipped,
    Written(Value),
}

#[derive(Clone, Serialize)]
struct Planned {
    row: Option<AgentRow>,
    entry: ManifestEntry,
    request: Option<EntryRequest>,
    state: State,
}

impl Planned {
    fn description(&self) -> Value {
        if let State::Written(value) = &self.state {
            return value.clone();
        }
        let row = self.row.as_ref().expect("planned live row");
        json!({
            "agent_id": row.agent_id,
            "name": row.name,
            "from": row.avatar.as_ref().map(|a| json!({"type":a.avatar_type,"version":a.version})),
            "to": {"type":self.entry.avatar_type,"version":self.entry.avatar_version},
        })
    }
}

/// An immutable validated batch. Its before-images bind the operator's approval
/// and let each separately committed write detect changes to unfinished agents.
#[derive(Clone, Serialize)]
pub struct AvatarManifestPlan {
    rows: Vec<Planned>,
    replace: bool,
    actor: String,
    generation: i64,
}

impl AvatarManifestPlan {
    pub fn pending(&self) -> Vec<usize> {
        self.rows
            .iter()
            .enumerate()
            .filter(|(_, p)| matches!(p.state, State::Pending))
            .map(|(i, _)| i)
            .collect()
    }

    pub fn summary(&self) -> Result<String, AgentMutationError> {
        let pending: Vec<_> = self
            .rows
            .iter()
            .filter(|p| matches!(p.state, State::Pending))
            .collect();
        let Some(first) = pending.first() else {
            return Ok("No avatar changes".into());
        };
        let avatar_type =
            crate::prompt_text::escape_untrusted(&avatar_type_label(&first.entry.avatar_type));
        let version = first.entry.avatar_version;
        let target = if pending.iter().all(|p| p.entry.avatar_version == version) {
            format!("{avatar_type} version {version}")
        } else {
            format!("{avatar_type} (mixed versions)")
        };
        let fits = |text: &str| text.chars().count() <= OPERATOR_SUMMARY_LIMIT;
        let count = pending.len();
        let text = if count == 1 {
            let row = first.row.as_ref().expect("pending agent row");
            let text = format!(
                "Change the avatar of {} to {target}",
                prompt_name(&row.name)
            );
            if fits(&text) {
                text
            } else {
                // Escaping an unusual name can make it too long even on its own.
                format!(
                    "Change the avatar of {} to {target}",
                    crate::prompt_text::quote_debug(&row.agent_id)
                )
            }
        } else {
            let prefix = format!("Change the avatars of {count} Fonsos");
            let mut best = format!("{prefix} to {target}");
            let mut names = String::new();
            for (i, p) in pending.iter().enumerate() {
                let more = count - i - 1;
                if i > 0 {
                    names.push_str(if more == 0 { " and " } else { ", " });
                }
                names.push_str(&prompt_name(
                    &p.row.as_ref().expect("pending agent row").name,
                ));
                let without_omission = format!("{prefix} ({names}) to {target}");
                if !fits(&without_omission) {
                    break;
                }
                // Reserve room for the omission count unless all names fit.
                let candidate = if more == 0 {
                    without_omission
                } else {
                    format!("{prefix} ({names} and {more} more) to {target}")
                };
                if fits(&candidate) {
                    best = candidate;
                }
            }
            best
        };
        if !fits(&text) {
            return Err(AgentMutationError::new(
                "operator_summary_too_long",
                "avatar batch summary exceeds 200 characters",
            ));
        }
        Ok(text)
    }

    /// Bind the whole plan, including the saved agent rows and the new genomes.
    pub fn digest(&self) -> Result<blake3::Hash, AgentMutationError> {
        let bytes = serde_json::to_vec(self)
            .map_err(|e| AgentMutationError::new("encode_failed", e.to_string()))?;
        Ok(blake3::hash(&bytes))
    }

    pub fn report(&self) -> Value {
        let written: Vec<_> = self
            .rows
            .iter()
            .filter(|p| matches!(p.state, State::Written(_)))
            .map(Planned::description)
            .collect();
        json!({
            "applied":written.len(), "written":written,
            "remaining":self.rows.iter().filter(|p|matches!(p.state, State::Pending)).map(Planned::description).collect::<Vec<_>>(),
            "skipped":self.rows.iter().filter(|p|matches!(p.state, State::Skipped)).map(Planned::description).collect::<Vec<_>>(),
            "generation":self.generation,
        })
    }

    pub fn entry_key(&self, index: usize) -> Option<&str> {
        self.entry_hub_request(index).map(|(key, _)| key)
    }

    pub fn entry_hub_request(&self, index: usize) -> Option<(&str, &str)> {
        let request = self.rows.get(index)?.request.as_ref()?;
        Some((&request.key, &request.digest))
    }

    /// Replays are checked before live identity/identical-genome rules, because
    /// the previous attempt may already have installed this exact genome.
    pub fn probe_entry(
        &self,
        store: &RegistryStore,
        index: usize,
    ) -> Result<Option<Vec<u8>>, AgentMutationError> {
        Ok(store.shared_request_cache(SET_AVATAR, self.entry_key(index))?)
    }
}

// Exact display names mirror `cortexkit-avatar`'s `types()` table so presence
// prompts match the picker labels without adding a crate dependency here.
fn avatar_type_label(avatar_type: &str) -> String {
    match avatar_type {
        "creature.classic" => "Classic".into(),
        "creature.wild" => "Wild".into(),
        "creature.wild-plus" => "Wild++".into(),
        "creature.sprouts" => "Sprouts".into(),
        "creature.pixel-critters" => "Pixel critters".into(),
        "creature.knitted-toys" => "Knitted toys".into(),
        "creature.small-robots" => "Small robots".into(),
        "creature.drawn-heads" => "Drawn heads".into(),
        "creature.folded-paper" => "Folded paper".into(),
        "creature.abstract" => "Abstract".into(),
        _ => match avatar_type.strip_prefix("creature.") {
            Some(kind) => {
                let mut label = kind.replace('-', " ");
                if let Some(first) = label.get_mut(..1) {
                    first.make_ascii_uppercase();
                }
                label
            }
            None => avatar_type.into(),
        },
    }
}

fn prompt_name(name: &str) -> String {
    if name
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        name.into()
    } else {
        // Keep list separators and control characters in names out of the prompt's wording.
        crate::prompt_text::quote_debug(name)
    }
}

fn plan(
    conn: &Connection,
    request: PreviewRequest,
    batch_key: Option<&str>,
    actor: String,
    generation: i64,
) -> Result<AvatarManifestPlan, AgentMutationError> {
    require_cutover(conn)?;
    let mut problems = Vec::new();
    if request.entries.is_empty() {
        problems.push("manifest must not be empty".to_owned());
    }
    let mut ids = BTreeSet::new();
    let mut types = BTreeSet::new();
    let mut rows = Vec::new();
    let current_generation = generation;
    let mut generation = 0;
    for entry in request.entries {
        let id = &entry.agent_id;
        if !ids.insert(id.clone()) {
            problems.push(format!("{id}: duplicate agent_id"));
        }
        types.insert(entry.avatar_type.clone());
        if let Err(error) = validate_agent_avatar(
            &entry.avatar_genome,
            Some(&entry.avatar_type),
            Some(entry.avatar_version),
        ) {
            problems.push(format!("{id}: {error}"));
        }
        let entry_request = batch_key
            .map(|key| EntryRequest::new(key, &entry, request.replace, &actor))
            .transpose()?;
        if let Some(reply) = written_reply(conn, entry_request.as_ref())? {
            generation = generation.max(reply["result"]["generation"].as_i64().unwrap_or(0));
            rows.push(Planned {
                row: None,
                entry,
                request: entry_request,
                state: State::Written(reply["result"]["agent"].clone()),
            });
            continue;
        }
        match load_row(conn, id)? {
            Some(row) if row.status == "live" => {
                // A matching after-image may have arrived through log recovery
                // or another machine, without this machine's request-key cache.
                // Skip that row. A new version within the same type may reuse
                // the genome, but a different type must use a different genome.
                let already_applied = row.avatar.as_ref().is_some_and(|avatar| {
                    avatar.genome == entry.avatar_genome
                        && avatar.avatar_type == entry.avatar_type
                        && avatar.version == Some(entry.avatar_version)
                });
                if request.replace
                    && row.avatar.as_ref().is_some_and(|avatar| {
                        avatar.genome == entry.avatar_genome
                            && avatar.avatar_type != entry.avatar_type
                    })
                {
                    problems.push(format!(
                        "{id} ({}): replacement genome is identical to current genome",
                        row.name
                    ));
                }
                let state = if already_applied || (!request.replace && row.avatar.is_some()) {
                    State::Skipped
                } else {
                    State::Pending
                };
                if matches!(state, State::Pending) && row.agent_generation == i64::MAX {
                    problems.push(format!("{id}: Fonso generation overflow"));
                }
                rows.push(Planned {
                    row: Some(row),
                    entry,
                    request: entry_request,
                    state,
                });
            }
            _ => problems.push(format!("{id}: not a live Fonso")),
        }
    }
    if types.len() > 1 {
        problems.push(format!(
            "manifest entries disagree on avatar_type: {types:?}"
        ));
    }
    if !problems.is_empty() {
        return Err(
            AgentMutationError::new("invalid_avatar_manifest", problems.join("; "))
                .with_detail(json!({"problems":problems})),
        );
    }
    rows.sort_by(|a, b| a.entry.agent_id.cmp(&b.entry.agent_id));
    if generation == 0 || rows.iter().any(|p| matches!(p.state, State::Pending)) {
        generation = current_generation;
    }
    let plan = AvatarManifestPlan {
        rows,
        replace: request.replace,
        actor,
        generation,
    };
    plan.summary()?;
    Ok(plan)
}

pub(crate) fn preview(conn: &Connection, params: Value) -> Result<Value, AgentMutationError> {
    let request: PreviewRequest = decode(params)?;
    let plan = plan(conn, request, None, "module".into(), 0)?;
    let mut result = plan.report();
    result["changes"] = result["remaining"].take();
    result.as_object_mut().unwrap().remove("remaining");
    result.as_object_mut().unwrap().remove("applied");
    Ok(result)
}

impl RegistryStore {
    pub fn plan_avatar_manifest(
        &self,
        params: Value,
    ) -> Result<AvatarManifestPlan, AgentMutationError> {
        let request = ApplyRequest::decode(params)?;
        self.read_agent(|conn| {
            plan(
                conn,
                PreviewRequest {
                    entries: request.entries,
                    replace: request.replace,
                },
                request.request_key.as_deref(),
                request.actor.unwrap_or_else(|| "module".into()),
                self.generation_from_connection(conn)?,
            )
        })
    }

    pub(crate) fn probe_avatar_manifest(
        &self,
        params: Value,
    ) -> Result<Option<Vec<u8>>, AgentMutationError> {
        let plan = self.plan_avatar_manifest(params)?;
        if plan.pending().is_empty() {
            Ok(Some(crate::mutations::wire_value(plan.report())?))
        } else {
            Ok(None)
        }
    }

    pub(crate) fn precheck_avatar_manifest(
        &self,
        params: Value,
    ) -> Result<AgentPrecheck, AgentMutationError> {
        let plan = self.plan_avatar_manifest(params)?;
        if plan.pending().is_empty() {
            Ok(AgentPrecheck::Cached(crate::mutations::wire_value(
                plan.report(),
            )?))
        } else {
            Ok(AgentPrecheck::Ready(plan.summary()?))
        }
    }
}

impl JournalWriter<'_> {
    /// Apply one pending manifest entry as its own `agent.set_avatar` write. One
    /// store transaction sets that agent's avatar, bumps its agent generation,
    /// records the change in the identity journal and, when the shared log is
    /// enabled, adds the matching shared-log entry. Before writing, it checks the
    /// whole approved plan again: the operator approval must still match, and
    /// every entry must still find its agent unchanged and its genome valid.
    /// The only entries skipped in that check are ones already written, that
    /// is, whose request key has a reply in the journal or a successful
    /// hub-local reply (found when the plan was made, or since).
    pub fn apply_avatar_manifest_entry(
        &self,
        plan: &AvatarManifestPlan,
        index: usize,
        approval: &OperatorApproval,
        now: i64,
    ) -> Result<Vec<u8>, AgentMutationError> {
        let planned = plan
            .rows
            .get(index)
            .filter(|p| matches!(p.state, State::Pending))
            .ok_or_else(|| {
                AgentMutationError::new("invalid_request", "not a pending manifest entry")
            })?;
        let key = plan.entry_key(index);
        self.mutation_with_error(SET_AVATAR, key, |tx| {
            require_cutover(tx)?;
            if !approval.approves_avatar_manifest(&plan.summary()?, &plan.digest()?) {
                return Err(stale());
            }
            for expected in &plan.rows {
                if matches!(expected.state, State::Written(_))
                    || written_reply(tx, expected.request.as_ref())?.is_some()
                {
                    continue;
                }
                if load_row(tx, &expected.entry.agent_id)? != expected.row {
                    return Err(stale());
                }
                validate_agent_avatar(
                    &expected.entry.avatar_genome,
                    Some(&expected.entry.avatar_type),
                    Some(expected.entry.avatar_version),
                )?;
            }
            let mut row = planned.row.clone().ok_or_else(stale)?;
            row.avatar = Some(StoredAgentAvatar {
                genome: planned.entry.avatar_genome.clone(),
                avatar_type: planned.entry.avatar_type.clone(),
                version: Some(planned.entry.avatar_version),
            });
            row.agent_generation = row.agent_generation.checked_add(1).ok_or_else(|| {
                AgentMutationError::new("storage_error", "Fonso generation overflow")
            })?;
            row.updated_at_ms = now;
            write_row(tx, &row)?;
            let mut action: Action = super::journal::record(
                tx,
                AgentChangeEntry::new(SET_AVATAR, row, vec![]),
                json!({"agent":planned.description(),"applied":true}),
                &plan.actor,
                key,
                now,
                "direct",
            )?;
            action.payload["operator_confirmed"] = json!(true);
            Ok(action)
        })
    }
}

fn stale() -> AgentMutationError {
    AgentMutationError::new(
        "operator_approval_stale",
        "Fonso identities or avatars changed after operator approval",
    )
}

#[cfg(test)]
mod tests {
    use super::super::reads::tests::{call, create, fixture, read, Fixture};
    use super::*;

    fn entry(id: &str, ch: &str) -> Value {
        json!({"agent_id":id,"avatar_genome":ch.repeat(32_768),"avatar_type":"creature.wild","avatar_version":1})
    }

    fn request(entries: Value, replace: bool) -> Value {
        json!({"entries":entries,"replace":replace,"request_key":"avatars"})
    }

    fn apply(f: &Fixture, params: Value) -> Value {
        let plan = f.store.plan_avatar_manifest(params.clone()).unwrap();
        let approval = approval_for(&plan);
        for index in plan.pending() {
            f.store
                .with_principal("direct")
                .apply_avatar_manifest_entry(&plan, index, &approval, 200)
                .unwrap();
        }
        f.store.plan_avatar_manifest(params).unwrap().report()
    }

    fn approval_for(plan: &AvatarManifestPlan) -> OperatorApproval {
        OperatorApproval::for_avatar_manifest(plan.summary().unwrap(), plan.digest().unwrap())
    }

    fn classic(f: &Fixture, id: &str) {
        call(
            f,
            SET_AVATAR,
            json!({"agentId":id,"genome":"a".repeat(2048),"type":"creature.classic","version":2,"request_key":format!("classic-{id}")}),
        );
    }

    fn unchanged_refusal(f: &Fixture, params: Value, fragment: &str) {
        let before = serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap();
        let head = f.store.generation().unwrap();
        let precheck = f
            .store
            .precheck_agent_confirmation(APPLY_METHOD, params.clone(), 200)
            .err()
            .unwrap();
        assert!(precheck.message.contains(fragment), "{precheck:?}");
        let error = f.store.plan_avatar_manifest(params).err().unwrap();
        assert!(error.message.contains(fragment), "{error:?}");
        assert_eq!(f.store.generation().unwrap(), head);
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            before
        );
    }

    #[test]
    fn avatar_manifest_seed_only_previews_skips_and_seeds_new_agents() {
        let f = fixture(true);
        let a = create(&f, "Ada", "assistant", None, None);
        let b = create(&f, "Grace", "assistant", None, None);
        classic(&f, &a);
        let entries = json!([entry(&a, "b"), entry(&b, "c")]);
        let head = f.store.generation().unwrap();
        let preview = read(
            &f,
            "agent.preview_avatar_manifest",
            json!({"entries":entries}),
        );
        assert_eq!(
            f.store.generation().unwrap(),
            head,
            "preview writes nothing"
        );
        assert_eq!(preview["changes"].as_array().unwrap().len(), 1);
        assert_eq!(preview["changes"][0]["name"], "Grace");
        assert!(preview["changes"][0]["from"].is_null());
        assert_eq!(
            preview["changes"][0]["to"],
            json!({"type":"creature.wild","version":1})
        );
        assert_eq!(preview["skipped"][0]["name"], "Ada");
        let reply = apply(&f, request(entries, false));
        assert_eq!(reply["applied"], 1);
        assert_eq!(reply["skipped"].as_array().unwrap().len(), 1);
        assert_eq!(
            f.store
                .agent_row(&a)
                .unwrap()
                .unwrap()
                .avatar
                .unwrap()
                .avatar_type,
            "creature.classic"
        );
        assert_eq!(
            f.store
                .agent_row(&b)
                .unwrap()
                .unwrap()
                .avatar
                .unwrap()
                .genome,
            "c".repeat(32_768)
        );
        let entries = f.store.agent_changes(head, Some(100)).unwrap();
        assert_eq!(entries.entries.len(), 1);
        assert_eq!(entries.entries[0].op, SET_AVATAR);
        assert_eq!(entries.entries[0].agent_id, b);
    }

    #[test]
    fn avatar_manifest_replace_accepts_full_genome_with_classic_prefix() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        classic(&f, &id);
        let genome = format!("{}{}", "a".repeat(2048), "b".repeat(32_768 - 2048));
        let mut e = entry(&id, "b");
        e["avatar_genome"] = json!(genome);
        let preview = read(
            &f,
            "agent.preview_avatar_manifest",
            json!({"entries":[e],"replace":true}),
        );
        assert_eq!(
            preview["changes"][0]["from"],
            json!({"type":"creature.classic","version":2})
        );
        assert_eq!(apply(&f, request(json!([e]), true))["applied"], 1);
        let stored = f.store.agent_row(&id).unwrap().unwrap().avatar.unwrap();
        assert_eq!(stored.genome, genome);
        assert_eq!(stored.avatar_type, "creature.wild");
        assert_eq!(stored.version, Some(1));
        let before = serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap();
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            before
        );
    }

    #[test]
    fn avatar_manifest_replace_relabels_each_version_as_a_shared_write() {
        let f = fixture(true);
        let a = create(&f, "Ada", "assistant", None, None);
        let b = create(&f, "Grace", "assistant", None, None);
        apply(&f, request(json!([entry(&a, "a"), entry(&b, "b")]), false));
        f.store
            .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                Ok(())
            })
            .unwrap();
        let head = f.store.generation().unwrap();

        let mut params = request(json!([entry(&a, "a"), entry(&b, "b")]), true);
        params["request_key"] = json!("version-upgrade");
        for entry in params["entries"].as_array_mut().unwrap() {
            entry["avatar_version"] = json!(2);
        }
        assert_eq!(apply(&f, params)["applied"], 2);

        let shared: Vec<Vec<u8>> = f
            .store
            .read(|conn| {
                conn.prepare(
                    "SELECT entry FROM registry_journal WHERE seq>?1 AND stream='shared' ORDER BY seq",
                )?
                .query_map([head], |row| row.get(0))?
                .collect()
            })
            .unwrap();
        assert_eq!(shared.len(), 2);
        let mut expected = [(&a, "a"), (&b, "b")];
        expected.sort_unstable_by_key(|(id, _)| *id);
        for (bytes, (id, ch)) in shared.iter().zip(expected) {
            let change: AgentChangeEntry = serde_json::from_slice(bytes).unwrap();
            assert_eq!(change.op, SET_AVATAR);
            assert_eq!(&change.agent_id, id);
            let avatar = StoredAgentAvatar {
                genome: ch.repeat(32_768),
                avatar_type: "creature.wild".into(),
                version: Some(2),
            };
            assert_eq!(change.row.avatar.as_ref(), Some(&avatar));
            assert_eq!(f.store.agent_row(id).unwrap().unwrap().avatar, Some(avatar));
        }
    }

    #[test]
    fn avatar_manifest_same_genome_under_a_different_type_is_refused() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        apply(&f, request(json!([entry(&id, "b")]), false));
        let mut params = request(json!([entry(&id, "b")]), true);
        params["request_key"] = json!("different-run");
        params["entries"][0]["avatar_type"] = json!("creature.classic");
        unchanged_refusal(&f, params, "replacement genome is identical");
    }

    #[test]
    fn avatar_manifest_matching_after_image_is_skipped_without_a_request_cache() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        apply(&f, request(json!([entry(&id, "b")]), false));
        let before = f.store.generation().unwrap();
        let mut params = request(json!([entry(&id, "b")]), true);
        params["request_key"] = json!("another-machine");
        let result = apply(&f, params);
        assert_eq!(result["applied"], 0);
        assert_eq!(result["skipped"].as_array().unwrap().len(), 1);
        assert_eq!(f.store.generation().unwrap(), before);
    }

    #[test]
    fn avatar_manifest_wrong_length_is_refused_atomically() {
        let f = fixture(true);
        let a = create(&f, "Ada", "assistant", None, None);
        let b = create(&f, "Grace", "assistant", None, None);
        let mut bad = entry(&b, "b");
        bad["avatar_genome"] = json!("a".repeat(2048));
        unchanged_refusal(&f, request(json!([entry(&a, "c"), bad]), false), "32768");
    }

    #[test]
    fn avatar_manifest_unknown_and_retired_agents_are_refused_atomically() {
        let f = fixture(true);
        let a = create(&f, "Ada", "assistant", None, None);
        let b = create(&f, "Grace", "assistant", None, None);
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":b,"request_key":"retire"}),
        );
        for id in ["agent_ffffffffffffffff", b.as_str()] {
            unchanged_refusal(
                &f,
                request(json!([entry(&a, "c"), entry(id, "b")]), false),
                "not a live Fonso",
            );
        }
    }

    #[test]
    fn avatar_manifest_unknown_type_is_refused() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        let mut bad = entry(&id, "b");
        bad["avatar_type"] = json!("unknown.type");
        unchanged_refusal(&f, request(json!([bad]), false), "unknown avatar type");
    }

    #[test]
    fn avatar_manifest_mixed_types_are_refused() {
        let f = fixture(true);
        let a = create(&f, "Ada", "assistant", None, None);
        let b = create(&f, "Grace", "assistant", None, None);
        let bad = json!({"agent_id":b,"avatar_genome":"a".repeat(2048),"avatar_type":"creature.classic","avatar_version":2});
        unchanged_refusal(&f, request(json!([entry(&a, "b"), bad]), false), "disagree");
    }

    #[test]
    fn avatar_manifest_duplicate_ids_are_refused() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        unchanged_refusal(
            &f,
            request(json!([entry(&id, "b"), entry(&id, "c")]), false),
            "duplicate",
        );
    }

    #[test]
    fn avatar_manifest_empty_is_refused() {
        let f = fixture(true);
        unchanged_refusal(&f, request(json!([]), false), "empty");
    }

    #[test]
    fn avatar_manifest_strict_shape_and_aggregated_errors() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        let mut bad = entry(&id, "b");
        bad["unknown"] = json!(true);
        unchanged_refusal(&f, request(json!([bad]), false), "unknown field");
        for field in ["agent_id", "avatar_genome", "avatar_type", "avatar_version"] {
            let mut missing = entry(&id, "b");
            missing.as_object_mut().unwrap().remove(field);
            unchanged_refusal(&f, request(json!([missing]), false), "missing field");
        }
        let mut extra = request(json!([entry(&id, "b")]), false);
        extra["unknown"] = json!(true);
        unchanged_refusal(&f, extra, "unknown field");
        unchanged_refusal(&f, request(entry(&id, "b"), false), "invalid type");
        for malformed in [json!({}), json!(null), json!("bad")] {
            unchanged_refusal(&f, request(malformed, false), "invalid type");
        }
        let bad = json!({"agent_id":"missing","avatar_genome":"short","avatar_type":"creature.wild","avatar_version":1});
        let error = f
            .store
            .precheck_agent_confirmation(APPLY_METHOD, request(json!([bad]), false), 200)
            .err()
            .unwrap();
        assert_eq!(
            error.detail.unwrap()["problems"].as_array().unwrap().len(),
            2
        );
        assert!(error.message.contains("missing") && error.message.contains("32768"));
    }

    #[test]
    fn avatar_manifest_approval_rejects_changed_plan_with_same_summary() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        let params = request(json!([entry(&id, "b")]), false);
        let plan = f.store.plan_avatar_manifest(params.clone()).unwrap();
        let approval = approval_for(&plan);
        let mut changed_manifest = params;
        changed_manifest["entries"][0]["avatar_genome"] = json!("c".repeat(32_768));
        let changed = f.store.plan_avatar_manifest(changed_manifest).unwrap();
        assert_eq!(plan.summary().unwrap(), changed.summary().unwrap());
        let head = f.store.generation().unwrap();
        let mismatch = f
            .store
            .with_principal("direct")
            .apply_avatar_manifest_entry(&changed, 0, &approval, 200)
            .expect_err("a matching prompt must not approve a different genome");
        assert_eq!(mismatch.code, "operator_approval_stale");
        assert_eq!(f.store.generation().unwrap(), head);
        assert!(f.store.agent_row(&id).unwrap().unwrap().avatar.is_none());
    }

    #[test]
    fn avatar_manifest_approval_rechecks_before_images_under_write_lock() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        let other = create(&f, "Grace", "assistant", None, None);
        let params = request(json!([entry(&id, "b"), entry(&other, "c")]), false);
        let plan = f.store.plan_avatar_manifest(params.clone()).unwrap();
        let approval = approval_for(&plan);
        call(
            &f,
            "agent.update_tag",
            json!({"agent_id":other,"tag":"changed","request_key":"tag"}),
        );
        let head = f.store.generation().unwrap();
        let error = f
            .store
            .with_principal("direct")
            .apply_avatar_manifest_entry(&plan, 0, &approval, 200)
            .err()
            .unwrap();
        assert_eq!(error.code, "operator_approval_stale");
        assert_eq!(f.store.generation().unwrap(), head);
        assert!(f.store.agent_row(&id).unwrap().unwrap().avatar.is_none());
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":id,"request_key":"gone"}),
        );
        assert_eq!(
            f.store.plan_avatar_manifest(params).err().unwrap().code,
            "invalid_avatar_manifest"
        );
    }

    #[test]
    fn avatar_manifest_generation_overflow_refuses_before_first_write() {
        let f = fixture(true);
        let a = create(&f, "Ada", "assistant", None, None);
        let b = create(&f, "Grace", "assistant", None, None);
        f.store
            .apply_entry("fixture", "{}", "test", None, |tx| {
                let mut row = load_row(tx, &b).unwrap().unwrap();
                row.agent_generation = i64::MAX;
                write_row(tx, &row)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
            })
            .unwrap();
        let head = f.store.generation().unwrap();
        assert_eq!(
            f.store
                .plan_avatar_manifest(request(json!([entry(&a, "b"), entry(&b, "c")]), false))
                .err()
                .unwrap()
                .code,
            "invalid_avatar_manifest"
        );
        assert_eq!(f.store.generation().unwrap(), head);
        assert!(f.store.agent_row(&a).unwrap().unwrap().avatar.is_none());
        assert!(f.store.agent_row(&b).unwrap().unwrap().avatar.is_none());
    }

    #[test]
    fn prompt_text_avatar_manifest_escapes_stored_name() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        crate::prompt_text::fixtures::assert_prompt(
            r#"Change the avatar of "Sample Name" to Small robots version 2"#,
            |name| {
                let mut pending = entry(&id, "c");
                pending["avatar_type"] = json!("creature.small-robots");
                pending["avatar_version"] = json!(2);
                let mut plan = f
                    .store
                    .plan_avatar_manifest(request(json!([pending]), false))
                    .unwrap();
                plan.rows[0].row.as_mut().unwrap().name = name.into();
                plan.summary().unwrap()
            },
        );
    }

    #[test]
    fn avatar_manifest_summary_names_one_alfonso_and_ignores_skipped_rows() {
        let f = fixture(true);
        let skipped = create(&f, "Other", "assistant", None, None);
        classic(&f, &skipped);
        let id = create(&f, "CKCRED", "assistant", None, None);
        let mut unchanged = entry(&skipped, "b");
        unchanged["avatar_type"] = json!("creature.small-robots");
        let mut pending = entry(&id, "c");
        pending["avatar_type"] = json!("creature.small-robots");
        pending["avatar_version"] = json!(2);
        let plan = f
            .store
            .plan_avatar_manifest(request(json!([unchanged, pending]), false))
            .unwrap();
        assert_eq!(plan.pending().len(), 1);
        assert_eq!(
            plan.summary().unwrap(),
            "Change the avatar of CKCRED to Small robots version 2"
        );
    }

    #[test]
    fn avatar_type_labels_match_avatar_library_names() {
        for (avatar_type, expected) in [
            ("creature.classic", "Classic"),
            ("creature.wild", "Wild"),
            ("creature.wild-plus", "Wild++"),
            ("creature.sprouts", "Sprouts"),
            ("creature.pixel-critters", "Pixel critters"),
            ("creature.knitted-toys", "Knitted toys"),
            ("creature.small-robots", "Small robots"),
            ("creature.drawn-heads", "Drawn heads"),
            ("creature.folded-paper", "Folded paper"),
            ("creature.abstract", "Abstract"),
        ] {
            assert_eq!(avatar_type_label(avatar_type), expected);
        }
    }

    #[test]
    fn avatar_manifest_summary_lists_as_many_names_as_fit_in_plan_order() {
        let f = fixture(true);
        let mut agents: Vec<_> = (0..12)
            .map(|i| {
                let name = format!("ALF-{i:02}-Étoile-Commander");
                (create(&f, &name, "assistant", None, None), name)
            })
            .collect();
        agents.sort();
        let entries: Vec<_> = agents.iter().rev().map(|(id, _)| entry(id, "c")).collect();
        let plan = f
            .store
            .plan_avatar_manifest(request(json!(entries), false))
            .unwrap();
        let summary = plan.summary().unwrap();
        let first_five = agents[..5]
            .iter()
            .map(|(_, name)| format!("\"{name}\""))
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            summary,
            format!("Change the avatars of 12 Fonsos ({first_five} and 7 more) to Wild version 1")
        );
        assert!(summary.chars().count() < OPERATOR_SUMMARY_LIMIT);
    }

    #[test]
    fn avatar_manifest_summary_does_not_claim_one_version_for_mixed_versions() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        let other = create(&f, "Grace", "assistant", None, None);
        let mut second = entry(&other, "c");
        second["avatar_version"] = json!(2);
        let plan = f
            .store
            .plan_avatar_manifest(request(json!([entry(&id, "b"), second]), false))
            .unwrap();
        assert!(plan
            .summary()
            .unwrap()
            .ends_with("to Wild (mixed versions)"));
    }

    #[test]
    fn avatar_manifest_summary_refuses_overlong_type_without_truncation() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        let mut plan = f
            .store
            .plan_avatar_manifest(request(json!([entry(&id, "b")]), false))
            .unwrap();
        // Supported type names currently fit. Exercise the summary boundary
        // directly so a future layout name cannot turn refusal into truncation.
        plan.rows[0].entry.avatar_type = "future.layout".repeat(30);
        assert_eq!(
            plan.summary().err().unwrap().code,
            "operator_summary_too_long"
        );
    }

    #[test]
    fn avatar_manifest_owner_sample_parses_exact_per_entry_layout() {
        let entries: Vec<ManifestEntry> =
            serde_json::from_str(include_str!("wild-manifest-sample.json")).unwrap();
        assert_eq!(entries.len(), 2);
        for entry in entries {
            assert_eq!(entry.avatar_type, "creature.wild");
            assert_eq!(entry.avatar_version, 1);
            validate_agent_avatar(
                &entry.avatar_genome,
                Some(&entry.avatar_type),
                Some(entry.avatar_version),
            )
            .unwrap();
        }
    }
}
