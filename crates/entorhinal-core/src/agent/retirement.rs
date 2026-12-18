use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    claims::active_claim,
    reads::decode,
    store::{load_row, require_cutover},
    AgentMutationError, AgentNameClaim, AgentRow, OperatorApproval, OPERATOR_SUMMARY_LIMIT,
};
use crate::RegistryStore;

pub const DISPOSE_MANY: &str = "agent.dispose_many";
pub const DISPOSE: &str = "agent.dispose";
const MAX_AGENTS: usize = 50;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    request_key: Option<String>,
    agent_ids: Vec<String>,
    actor: Option<String>,
}

struct Before {
    row: AgentRow,
    claim: AgentNameClaim,
    project_name: Option<String>,
}

enum State {
    Pending(Box<Before>),
    Written(Value),
    AlreadyRetired(Option<Value>),
}

struct Entry {
    id: String,
    key: String,
    digest: String,
    label: String,
    state: State,
}

/// The live rows, claims and displayed project names the operator is approving.
/// Each ordinary retirement checks the unfinished part of this plan in its write transaction.
pub struct RetirementPlan {
    entries: Vec<Entry>,
    actor: Option<String>,
    generation: i64,
}

fn project_name(conn: &Connection, row: &AgentRow) -> Result<Option<String>, AgentMutationError> {
    row.project_id
        .as_ref()
        .map(|id| {
            conn.query_row("SELECT name FROM project WHERE project_id=?1", [id], |r| {
                r.get(0)
            })
            .optional()
        })
        .transpose()
        .map(Option::flatten)
        .map_err(Into::into)
}

fn entry_label(row: &AgentRow, project: Option<&str>) -> String {
    use crate::prompt_text::quote_untrusted as quote;
    let role = if row.role == "workspace_head" {
        "workspace head"
    } else {
        &row.role
    };
    let project = project
        .map(|name| format!(", project {}", quote(name)))
        .unwrap_or_default();
    let status = if row.status == "live" {
        ""
    } else {
        "; already retired"
    };
    format!("{} ({role}{project}{status})", quote(&row.name))
}

fn committed_reply(
    conn: &Connection,
    id: &str,
    key: &str,
    digest: &str,
) -> Result<Option<Vec<u8>>, AgentMutationError> {
    // The hub journal has no request key; the writer saves its keyed reply separately.
    if let Some(bytes) = crate::hub_store::hub_local_reply(conn, key, digest)? {
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|e| AgentMutationError::new("decode_failed", e.to_string()))?;
        if value["result"]["gone"]["reason"] == "deleted" {
            return Ok(Some(bytes));
        }
    }
    let row = conn
        .query_row(
            "SELECT op, json_extract(payload_json, '$.entry.agent_id'), response_json
             FROM registry_journal WHERE request_key=?1",
            [key],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?;
    match row {
        Some((op, _, _)) if op != DISPOSE => Err(AgentMutationError::new(
            "request_key_reused_across_ops",
            format!("request_key is already bound to op '{op}'"),
        )),
        Some((_, saved_id, _)) if saved_id.as_deref() != Some(id) => Err(AgentMutationError::new(
            "request_key_conflict",
            format!("request key names a different Fonso than {id}"),
        )),
        Some((_, _, reply)) => Ok(reply.map(String::into_bytes)),
        None => Ok(None),
    }
}

impl RetirementPlan {
    pub fn pending(&self) -> Vec<usize> {
        self.entries
            .iter()
            .enumerate()
            .filter_map(|(i, entry)| matches!(entry.state, State::Pending(_)).then_some(i))
            .collect()
    }

    pub fn summary(&self) -> String {
        let pending = self.pending().len();
        let labels: Vec<_> = self
            .entries
            .iter()
            .map(|entry| entry.label.as_str())
            .collect();
        let gone = labels.len() - pending;
        let noun = if pending == 1 { "Fonso" } else { "Fonsos" };
        let prefix = format!("Retire {pending} {noun}: ");
        let suffix = if gone > 0 {
            format!(". {gone} already retired. Their ids stay reserved.")
        } else {
            ". Their ids stay reserved.".into()
        };
        for shown in (0..=labels.len()).rev() {
            let omitted = labels.len() - shown;
            let split = shown.div_ceil(2);
            let omitted_label = format!("… {omitted} more …");
            let mut names = labels[..split].to_vec();
            if omitted > 0 {
                names.push(&omitted_label);
            }
            names.extend_from_slice(&labels[split + omitted..]);
            let summary = format!("{prefix}{}{suffix}", names.join(", "));
            if summary.chars().count() <= OPERATOR_SUMMARY_LIMIT {
                return summary;
            }
        }
        unreachable!("only the counts remain when no names fit")
    }

    pub fn report(&self) -> Value {
        let agents: Vec<_> = self
            .entries
            .iter()
            .map(|entry| match &entry.state {
                State::Pending(_) => json!({"agent_id":entry.id,"status":"pending"}),
                State::Written(reply) => {
                    json!({"agent_id":entry.id,"status":"retired","gone":reply["result"]["gone"]})
                }
                State::AlreadyRetired(gone) => {
                    json!({"agent_id":entry.id,"status":"already retired","gone":gone})
                }
            })
            .collect();
        json!({"agents":agents,"generation":self.generation})
    }

    pub fn entry_hub_request(&self, index: usize) -> Option<(&str, &str)> {
        let entry = self.entries.get(index)?;
        Some((&entry.key, &entry.digest))
    }

    pub fn probe_entry(
        &self,
        store: &RegistryStore,
        index: usize,
    ) -> Result<Option<Vec<u8>>, AgentMutationError> {
        let entry = self.entry(index)?;
        store.read_agent(|conn| committed_reply(conn, &entry.id, &entry.key, &entry.digest))
    }

    fn entry(&self, index: usize) -> Result<&Entry, AgentMutationError> {
        self.entries
            .get(index)
            .filter(|entry| matches!(entry.state, State::Pending(_)))
            .ok_or_else(|| AgentMutationError::new("invalid_request", "not a pending retirement"))
    }

    pub(super) fn entry_params(&self, index: usize) -> Result<Value, AgentMutationError> {
        let entry = self.entry(index)?;
        Ok(json!({"agent_id":entry.id,"request_key":entry.key,"actor":self.actor}))
    }

    pub(super) fn check(
        &self,
        conn: &Connection,
        approval: &OperatorApproval,
    ) -> Result<(), AgentMutationError> {
        if !approval.approves(&self.summary()) {
            return Err(AgentMutationError::new(
                "operator_approval_stale",
                "retirement plan does not match operator approval",
            ));
        }
        for entry in &self.entries {
            let State::Pending(before) = &entry.state else {
                continue;
            };
            if committed_reply(conn, &entry.id, &entry.key, &entry.digest)?.is_some() {
                continue;
            }
            if load_row(conn, &entry.id)?.as_ref() != Some(&before.row)
                || active_claim(conn, &entry.id).optional()?.as_ref() != Some(&before.claim)
                || project_name(conn, &before.row)? != before.project_name
            {
                return Err(AgentMutationError::new(
                    "operator_approval_stale",
                    format!("Fonso {} changed after operator approval", entry.id),
                ));
            }
        }
        Ok(())
    }
}

impl RegistryStore {
    pub fn plan_retirement(&self, params: Value) -> Result<RetirementPlan, AgentMutationError> {
        let request: Request = decode(params)?;
        let batch_key = request
            .request_key
            .as_deref()
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                AgentMutationError::new("request_key_required", "request_key is required")
            })?;
        if !(1..=MAX_AGENTS).contains(&request.agent_ids.len()) {
            return Err(AgentMutationError::new(
                "invalid_request",
                format!("agent_ids must contain 1 to {MAX_AGENTS} ids"),
            ));
        }
        self.read_agent(|conn| {
            require_cutover(conn)?;
            let mut seen = BTreeSet::new();
            let mut entries = Vec::with_capacity(request.agent_ids.len());
            let mut generation = None;
            for id in &request.agent_ids {
                if !seen.insert(id) {
                    return Err(AgentMutationError::new(
                        "invalid_request",
                        format!("duplicate Fonso id {id}"),
                    ));
                }
                let key = format!("{batch_key}:{id}");
                // Bind the entry's arguments, not the current row and claim, which can change on retry.
                let args = serde_json::to_vec(&(DISPOSE_MANY, id, &request.actor))
                    .map_err(|e| AgentMutationError::new("encode_failed", e.to_string()))?;
                let digest = blake3::hash(&args).to_hex().to_string();
                let row = load_row(conn, id)?.ok_or_else(|| {
                    AgentMutationError::new("unknown_agent", format!("unknown Fonso {id}"))
                })?;
                let project_name = project_name(conn, &row)?;
                let label = entry_label(&row, project_name.as_deref());
                let state = if let Some(reply) = committed_reply(conn, id, &key, &digest)? {
                    let reply: Value = serde_json::from_slice(&reply)
                        .map_err(|e| AgentMutationError::new("decode_failed", e.to_string()))?;
                    generation = generation.max(reply["result"]["generation"].as_i64());
                    State::Written(reply)
                } else if row.status == "live" {
                    State::Pending(Box::new(Before {
                        claim: active_claim(conn, id)?,
                        project_name,
                        row,
                    }))
                } else {
                    State::AlreadyRetired(row.gone())
                };
                entries.push(Entry {
                    id: id.clone(),
                    key,
                    digest,
                    label,
                    state,
                });
            }
            Ok(RetirementPlan {
                entries,
                actor: request.actor,
                generation: match generation {
                    Some(generation) => generation,
                    None => self.generation_from_connection(conn)?,
                },
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::reads::tests::{call, create, fixture, placed, Fixture};
    use super::*;

    fn request(ids: &[String], key: &str) -> Value {
        json!({"agent_ids":ids,"request_key":key,"actor":"ck-agents"})
    }

    fn apply(
        f: &Fixture,
        plan: &RetirementPlan,
        index: usize,
    ) -> Result<Vec<u8>, AgentMutationError> {
        f.store.with_principal("direct").apply_retirement_entry(
            plan,
            index,
            &OperatorApproval::new(plan.summary()),
            200,
        )
    }

    #[test]
    fn prompt_text_retirement_escapes_stored_name() {
        let f = fixture(true);
        let id = create(&f, "Ada", "assistant", None, None);
        crate::prompt_text::fixtures::assert_prompt(
            r#"Retire 1 Fonso: "Sample Name" (assistant). Their ids stay reserved."#,
            |name| {
                f.store
                    .apply_entry("fixture", "{}", "test", None, |tx| {
                        tx.execute("UPDATE agent SET name=?1 WHERE agent_id=?2", [name, &id])
                    })
                    .unwrap();
                f.store
                    .plan_retirement(request(std::slice::from_ref(&id), "retire"))
                    .unwrap()
                    .summary()
            },
        );
    }

    #[test]
    fn retirement_batch_journals_the_same_bytes_as_individual_disposals() {
        let batch = fixture(true);
        let single = fixture(true);
        let ids = ["Ada", "Grace"].map(|name| {
            let id = create(&batch, name, "assistant", None, None);
            assert_eq!(id, create(&single, name, "assistant", None, None));
            id
        });
        let params = request(&ids, "cleanup");
        let plan = batch.store.plan_retirement(params.clone()).unwrap();
        let first = batch.store.generation().unwrap();
        for (index, id) in ids.iter().enumerate() {
            let params =
                json!({"agent_id":id,"request_key":format!("cleanup:{id}"),"actor":"ck-agents"});
            let single_approval = OperatorApproval::new(format!(
                "retire Fonso {:?} ({id:?})",
                ["Ada", "Grace"][index]
            ));
            let single_reply = single
                .store
                .with_principal("direct")
                .agent_mutation_with_approval(DISPOSE, params, 200, None, Some(&single_approval))
                .unwrap();
            assert_eq!(apply(&batch, &plan, index).unwrap(), single_reply);
        }
        let journal = |f: &Fixture| {
            f.store.read(|conn| {
                let mut stmt = conn.prepare("SELECT json_array(op,payload_json,actor,request_key,created_at,response_json,principal) FROM registry_journal WHERE seq>?1 ORDER BY seq")?;
                let rows = stmt.query_map([first], |r| r.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            }).unwrap()
        };
        let rows = journal(&batch);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows, journal(&single));
        assert!(batch
            .store
            .plan_retirement(params)
            .unwrap()
            .pending()
            .is_empty());
    }

    #[test]
    fn retirement_batch_stops_on_unfinished_edit_and_resumes() {
        let f = fixture(true);
        let ids = ["Ada", "Grace", "Emmy"].map(|name| create(&f, name, "assistant", None, None));
        let params = request(&ids, "cleanup");
        let plan = f.store.plan_retirement(params.clone()).unwrap();
        apply(&f, &plan, 0).unwrap();
        call(
            &f,
            "agent.update_tag",
            json!({"agent_id":ids[2],"tag":"keep","request_key":"outside"}),
        );
        let before = f.store.generation().unwrap();
        let refused = apply(&f, &plan, 1).unwrap_err();
        assert_eq!(refused.code, "operator_approval_stale");
        assert!(refused.message.contains(&ids[2]), "{refused:?}");
        assert_eq!(f.store.generation().unwrap(), before);
        assert_eq!(f.store.agent_row(&ids[1]).unwrap().unwrap().status, "live");

        let resume = f.store.plan_retirement(params.clone()).unwrap();
        assert_eq!(resume.pending(), vec![1, 2]);
        assert_eq!(resume.report()["agents"][0]["status"], "retired");
        for index in resume.pending() {
            apply(&f, &resume, index).unwrap();
        }
        assert_eq!(f.store.generation().unwrap(), before + 2);
        assert!(f
            .store
            .plan_retirement(params)
            .unwrap()
            .pending()
            .is_empty());
    }

    #[test]
    fn retirement_batch_summary_escapes_and_counts_omitted_agents() {
        let f = fixture(true);
        placed(&f, "pj-oc2-test", "lab");
        let mut ids = vec![create(&f, "Ada \"A\"", "head", Some("pj-oc2-test"), None)];
        let one = f.store.plan_retirement(request(&ids, "summary")).unwrap();
        assert!(one
            .summary()
            .contains(r#""Ada \"A\"" (head, project "pj-oc2-test")"#));
        for i in 1..20 {
            ids.push(create(
                &f,
                &format!("Test Agent {i}"),
                "assistant",
                None,
                None,
            ));
        }
        let summary = f
            .store
            .plan_retirement(request(&ids, "summary"))
            .unwrap()
            .summary();
        assert!(summary.chars().count() <= OPERATOR_SUMMARY_LIMIT);
        assert!(summary.starts_with("Retire 20 Fonsos: "));
        assert!(summary.contains("… ") && summary.contains(" more …"));
        assert!(summary.contains("Test Agent 19"));
        assert!(summary.ends_with("Their ids stay reserved."));
    }
}
