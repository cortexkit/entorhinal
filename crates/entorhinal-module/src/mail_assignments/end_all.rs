use entorhinal_core::{
    mail_assignments::{AssignmentRevision, EndAllLift, MailMutation},
    prompt_text::quote_untrusted,
};
use serde_json::{json, Value};

use crate::{
    phone_question::{PhoneQuestion, TRANSLATED_LIMIT},
    HandlerError,
};

use super::{
    commit::SUMMARY_LIMIT,
    prepare::{waiting, LiveReview, StoreReview},
    revision, sync,
};

pub(crate) fn computer_too_old(computer: &str, name: &str) -> HandlerError {
    let display = quote_untrusted(name);
    HandlerError {
        code: "too_old".into(),
        message: format!(
            "Update CortexKit on {display} first. Its version can't take this change yet."
        ),
        detail: Some(json!({"computer_id":computer,"computer_name":name})),
    }
}

pub(super) fn reviewed_assignments(rows: &StoreReview) -> Value {
    json!(rows
        .rows
        .assignments
        .iter()
        .map(|row| json!({
            "assignment_id":row.assignment_id,"revision":row.revision,"address":row.address,
            "source":row.source,"computer_id":row.computer_id
        }))
        .collect::<Vec<_>>())
}

pub(super) fn resulting_limit(
    rows: &StoreReview,
    live: &LiveReview,
    lift: bool,
) -> Result<Value, HandlerError> {
    let restricted = !lift && rows.restricted();
    let rev = if lift {
        rows.next_restriction_revision()?.to_string()
    } else {
        rows.restriction().to_owned()
    };
    let mut active = Vec::new();
    let mut pending = Vec::new();
    for (computer, episode) in &live.members {
        if !lift
            && sync::all_computers_confirmed(
                &[(computer.clone(), *episode)],
                &rows.rows.computer_acks,
                &rev,
            )
        {
            active.push(json!({"computer_id":computer}));
        } else {
            pending.push(waiting(computer, &rev, &rows.rows.computer_acks));
        }
    }
    Ok(
        json!({"restricted":restricted,"restriction_revision":rev,"active":active,"waiting":pending}),
    )
}

pub(super) fn plan(
    agent: &str,
    rows: &StoreReview,
    live: &LiveReview,
    lift: bool,
    now: i64,
) -> Result<(MailMutation, Value), HandlerError> {
    // The store orders all of a Fonso's rows by ID, which is also the wire order.
    let assignments = rows
        .rows
        .assignments
        .iter()
        .map(|row| {
            Ok(AssignmentRevision {
                assignment_id: row.assignment_id.clone(),
                revision: revision(&row.revision)?,
            })
        })
        .collect::<Result<Vec<_>, HandlerError>>()?;
    let ended = rows.rows.assignments.iter().map(|row| json!({
        "assignment_id":row.assignment_id,"revision":row.revision,"state":"removed","removed":true
    })).collect::<Vec<_>>();
    let limit = resulting_limit(rows, live, lift)?;
    let lift = if lift {
        Some(EndAllLift {
            expected_restriction_revision: revision(rows.restriction())?,
        })
    } else {
        None
    };
    Ok((
        MailMutation::EndAll {
            agent_id: agent.into(),
            assignments,
            lift,
            now_ms: now,
        },
        json!({"status":"done","agent_id":agent,"change_kind":"end_all","assignments":ended,"limit":limit}),
    ))
}

pub(super) fn addresses(snapshot: &Value) -> Vec<&str> {
    snapshot["store"]["agent"]["assignments"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row["address"].as_str())
        .collect()
}

fn address_list(addresses: &[&str], room: usize) -> String {
    let escaped_len = |s: &str| quote_untrusted(s).chars().count() - 2;
    let all = addresses.join(", ");
    if escaped_len(&all) <= room {
        return all;
    }
    // Reserve room for the total, so a displayed address never has to be cut.
    let total = format!("… ({})", addresses.len());
    let suffix_len = 2 + total.chars().count();
    let mut list = String::new();
    for address in addresses {
        let separator = if list.is_empty() { "" } else { ", " };
        if escaped_len(&list) + separator.len() + escaped_len(address) + suffix_len <= room {
            list.push_str(separator);
            list.push_str(address);
        }
    }
    if !list.is_empty() {
        list.push_str(", ");
    }
    list + &total
}

pub(super) fn question(fonso: &str, addresses: &[&str]) -> PhoneQuestion {
    let make = |list: &str| {
        PhoneQuestion::within(
            TRANSLATED_LIMIT,
            "ask_mail_end_all_and_lift",
            "Let {fonso} read all the mail it's allowed to again? It then stops looking after {addresses}.",
        &[("fonso", fonso), ("addresses", list)],
    )
    };
    let room = TRANSLATED_LIMIT - make("").summary().chars().count();
    let mut list = address_list(addresses, room);
    if let Some(first) = addresses.first().filter(|_| list.starts_with('…')) {
        // A bare count doesn't say what ends. Name the first one, and let the
        // question shorten whichever name is the longest.
        list = match addresses.len() {
            1 => (*first).to_owned(),
            count => format!("{first}, … ({count})"),
        };
    }
    make(&list)
}

pub(super) fn desktop(fonso: &str, addresses: &[&str], lift: bool) -> String {
    if lift {
        return question(fonso, addresses).summary();
    }
    let fonso = quote_untrusted(fonso);
    let text = |list: &str| {
        format!(
            "Should {fonso} stop looking after {}?",
            quote_untrusted(list)
        )
    };
    let room = SUMMARY_LIMIT - text("").chars().count();
    text(&address_list(addresses, room))
}
