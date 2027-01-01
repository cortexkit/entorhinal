use rusqlite::Connection;
use serde::Serialize;
use serde_json::json;

use crate::{prompt_text::escape_untrusted, RegistryError};

#[derive(Serialize)]
struct Agent {
    agent_id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'static str>,
}

pub(super) fn check(
    conn: &Connection,
    kind: &str,
    id: &str,
    predicate: &str,
) -> Result<(), RegistryError> {
    // Earlier archive records are retained after a restore. Only the current verified
    // residence record says whether a nonterminal Fonso is still archived.
    let rows = conn
        .prepare(&format!(
            "WITH blockers AS (
            SELECT a.agent_id, a.name, EXISTS(
                SELECT 1 FROM hub_kv_cache k WHERE k.key='residence.' || a.agent_id
                    AND json_extract(k.body,'$.holder.kind')='archive'
            ) AS archived FROM agent a WHERE a.terminal_reason IS NULL AND {predicate}
         ) SELECT agent_id, name, archived, COUNT(*) OVER (), SUM(archived) OVER ()
           FROM blockers ORDER BY agent_id LIMIT 20"
        ))?
        .query_map([id], |row| {
            Ok((
                Agent {
                    agent_id: row.get(0)?,
                    name: row.get(1)?,
                    state: row.get::<_, bool>(2)?.then_some("archived"),
                },
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let Some((_, total, archived)) = rows.first() else {
        return Ok(());
    };
    let total = *total;
    let archived = *archived;
    let agents: Vec<_> = rows.into_iter().map(|(agent, _, _)| agent).collect();
    let mut names = agents
        .iter()
        .take(3)
        .map(|agent| (escape_untrusted(&agent.name), agent.state.is_some()));
    let message = if total == 1 {
        let (name, archived) = names.next().expect("one blocker");
        if archived {
            format!("{name} is archived and still belongs to this {kind}. Bring it back or retire it first.")
        } else {
            format!("{name} still works on this {kind}. Move or retire {name} before removing the {kind}.")
        }
    } else {
        let more = total.saturating_sub(3);
        let (archived_names, living_names): (Vec<_>, Vec<_>) =
            names.partition(|(_, archived)| *archived);
        let joined = |names: Vec<(String, bool)>, more| {
            let mut names = names.into_iter().map(|(name, _)| name).collect::<Vec<_>>();
            if more > 0 {
                names.push(format!("{more} more"));
            }
            let last = names.pop().unwrap_or_default();
            if names.is_empty() {
                last
            } else {
                format!("{} and {last}", names.join(", "))
            }
        };
        if archived == 0 {
            format!(
                "{} still work on this {kind}. Move or retire them before removing the {kind}.",
                joined(living_names, more)
            )
        } else if archived == total {
            format!("{} are archived and still belong to this {kind}. Bring them back or retire them first.", joined(archived_names, more))
        } else {
            let mut lines = Vec::new();
            if !living_names.is_empty() {
                let work = if living_names.len() == 1 {
                    "works"
                } else {
                    "work"
                };
                lines.push(format!(
                    "{} still {work} on this {kind}",
                    joined(living_names, 0)
                ));
            }
            if !archived_names.is_empty() {
                let verb = if archived_names.len() == 1 {
                    "is archived and still belongs"
                } else {
                    "are archived and still belong"
                };
                lines.push(format!(
                    "{} {verb} to this {kind}",
                    joined(archived_names, 0)
                ));
            }
            if more > 0 {
                lines.push(format!("and {more} more"));
            }
            format!("{}. Move or retire working Fonsos, and bring back or retire archived Fonsos first.", lines.join("; "))
        }
    };
    let ids = agents
        .iter()
        .map(|agent| &agent.agent_id)
        .collect::<Vec<_>>();
    Err(RegistryError::Domain {
        code: "bound_by_live_agent".into(),
        message,
        detail: Some(json!({"agent_ids":ids,"agents":agents})),
    })
}

#[test]
fn project_removal_blockers_bound_mixed_names_and_keep_the_same_twenty_ids() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE agent(agent_id TEXT, name TEXT, terminal_reason TEXT, project_id TEXT);
        CREATE TABLE hub_kv_cache(key TEXT, body TEXT);
        INSERT INTO hub_kv_cache VALUES ('residence.02', '{\"holder\":{\"kind\":\"archive\"}}');",
    )
    .unwrap();
    for (number, name) in (1..=21).zip(
        ["Ada", "Bea", "Cleo"]
            .into_iter()
            .chain(std::iter::repeat("Not named")),
    ) {
        conn.execute(
            "INSERT INTO agent VALUES (?1,?2,NULL,'pj-only')",
            (format!("{number:02}"), name),
        )
        .unwrap();
    }
    let error = check(&conn, "project", "pj-only", "a.project_id=?1").unwrap_err();
    let RegistryError::Domain {
        message,
        detail: Some(detail),
        ..
    } = error
    else {
        panic!("expected the removal refusal");
    };
    assert!(
        message.contains("Ada and Cleo still work on this project"),
        "{message}"
    );
    assert!(
        message.contains("Bea is archived and still belongs to this project"),
        "{message}"
    );
    assert!(message.contains("and 18 more"), "{message}");
    assert!(!message.contains("Not named"), "{message}");
    let agents = detail["agents"].as_array().unwrap();
    let ids = detail["agent_ids"].as_array().unwrap();
    assert_eq!(agents.len(), 20);
    assert_eq!(
        agents
            .iter()
            .map(|agent| &agent["agent_id"])
            .collect::<Vec<_>>(),
        ids.iter().collect::<Vec<_>>()
    );
    assert!(agents[0].get("state").is_none());
    assert_eq!(agents[1]["state"], "archived");
}
