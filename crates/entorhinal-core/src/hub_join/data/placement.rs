use std::collections::BTreeMap;

use cortexkit_causes::{Cause, Group, Value as CauseValue};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use super::{CachedResidence, Residence};
use crate::{agent::AgentChangeEntry, RegistryError};

pub(super) enum Evidence {
    Received,
    Released(String),
    Maker(String),
    Chats,
}

impl Evidence {
    pub(super) fn place(&self, own_box: &str) -> (Residence, &'static str) {
        match self {
            Self::Received => (Residence::Here, "move"),
            Self::Released(peer) => (Residence::Away(Some(peer.clone())), "move"),
            Self::Maker(box_id) if box_id == own_box => (Residence::Here, "maker"),
            Self::Maker(box_id) => (Residence::Away(Some(box_id.clone())), "maker"),
            Self::Chats => (Residence::Here, "chats"),
        }
    }
}

pub(super) fn capture(
    conn: &Connection,
    agents: &[AgentChangeEntry],
    residence: &BTreeMap<String, CachedResidence>,
) -> rusqlite::Result<BTreeMap<String, Evidence>> {
    let through = conn.query_row(
        "SELECT last_applied_position FROM identity_log_state WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    let mut places = BTreeMap::new();
    for agent in agents.iter().filter(|agent| agent.row.status == "live") {
        let id = &agent.agent_id;
        if residence
            .get(id)
            .is_some_and(|record| !record.integrity_failed && record.body.is_some())
        {
            continue;
        }
        if let Some(place) = evidence(conn, id, through)? {
            places.insert(id.clone(), place);
        }
    }
    Ok(places)
}

fn evidence(conn: &Connection, id: &str, through: i64) -> rusqlite::Result<Option<Evidence>> {
    // A completed transfer can place a Fonso somewhere other than where it was
    // made. Ignore aborted moves and checkpoints for archives and restores.
    let moved = conn
        .query_row(
            "SELECT side,peer FROM agent_move
              WHERE agent_id=?1 AND kind IS NULL
                AND ((side='source' AND step IN ('released','taken_over'))
                  OR (side='receiver' AND step='done'))
              ORDER BY created_at_ms DESC,cut_id DESC LIMIT 1",
            [id],
            |r| {
                Ok(if r.get::<_, String>(0)? == "receiver" {
                    Evidence::Received
                } else {
                    Evidence::Released(r.get(1)?)
                })
            },
        )
        .optional()?;
    if moved.is_some() {
        return Ok(moved);
    }
    // The verified create names the maker even if this computer couldn't accept
    // the maker's separate residence record.
    if let Some((maker, _)) = crate::hub_store::agent_creator(conn, id, through)? {
        return Ok(Some(Evidence::Maker(maker)));
    }
    // The snapshot includes Fonsos but not their individual makers. Look for an
    // actual local registration before using the verified snapshot's writer;
    // merely importing a chat reference does not show that it ran here.
    let snapshot_writer = conn
        .query_row(
            "SELECT w.box FROM registry_journal j JOIN hub_log_writer w
                ON w.position=j.log_position AND w.entry_id=j.entry_id
              WHERE j.op='shared.snapshot' AND w.position<=?2
                AND EXISTS (SELECT 1 FROM json_each(CAST(j.entry AS TEXT),'$.agents') a
                             WHERE json_extract(a.value,'$.agent_id')=?1)
              ORDER BY w.position LIMIT 1",
            params![id, through],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    let Some(writer) = snapshot_writer else {
        return Ok(None);
    };
    let local_chat = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_binding
                       WHERE agent_id=?1 AND registered_here=1 AND held_on IS NULL)",
        [id],
        |r| r.get::<_, bool>(0),
    )?;
    Ok(Some(if local_chat {
        Evidence::Chats
    } else {
        Evidence::Maker(writer)
    }))
}

pub(crate) fn evidence_computer(
    conn: &Connection,
    id: &str,
    through: i64,
    own: &str,
) -> rusqlite::Result<Option<String>> {
    Ok(
        evidence(conn, id, through)?.and_then(|evidence| match evidence.place(own).0 {
            Residence::Here => Some(own.into()),
            Residence::Away(holder) => holder,
            Residence::Unknown | Residence::ArchivedHere => None,
        }),
    )
}

pub(super) fn explain(mut item: Value, source: Option<&str>) -> Value {
    if let Some(source) = source {
        item["place_from"] = source.into();
    }
    item
}

pub(super) fn refusal(mut agents: Vec<(&String, &String)>) -> RegistryError {
    const CODE: &str = "join_residence_unknown";
    const LIMIT: usize = 5;
    agents.sort();
    let verb = if agents.len() == 1 { "runs" } else { "run" };
    let mut shown: Vec<_> = agents
        .iter()
        .take(LIMIT)
        .map(|(name, _)| crate::prompt_text::quote_untrusted(name))
        .collect();
    if agents.len() > LIMIT {
        shown.push(format!("{} more", agents.len() - LIMIT));
    }
    let last = shown.pop().expect("at least one Fonso has no known place");
    let names = if shown.is_empty() {
        last
    } else {
        format!("{} and {last}", shown.join(", "))
    };
    let cause = Cause::new(CODE, Group::OTHER)
        .with_module("entorhinal")
        .with_value(
            "fonsos",
            CauseValue::names(
                agents
                    .iter()
                    .take(LIMIT)
                    .map(|(name, _)| crate::causes::fit_name(name)),
                agents.len() as u64,
            ),
        );
    RegistryError::Domain {
        code: CODE.into(),
        message: format!("Nobody can say any more where {names} {verb}: this computer's former main computer can't be reached."),
        detail: Some(json!({
            "fonsos": agents.into_iter().map(|(name, id)| json!({"agent_id":id,"name":name})).collect::<Vec<_>>(),
            "causes": [cause],
        })),
    }
}

#[test]
fn hub_join_refusal_quotes_names_and_keeps_all_names_in_detail() {
    let names = ["A\"", "B\u{202e}", "C", "D", "E", "F", "G", "H"].map(str::to_owned);
    let RegistryError::Domain {
        message,
        detail: Some(detail),
        ..
    } = refusal(names.iter().map(|name| (name, name)).collect())
    else {
        panic!("expected a refusal with details");
    };
    assert_eq!(message, "Nobody can say any more where \"A\\\"\", \"B\\u{202e}\", \"C\", \"D\", \"E\" and 3 more run: this computer's former main computer can't be reached.");
    assert_eq!(detail["fonsos"].as_array().unwrap().len(), 8);
}
