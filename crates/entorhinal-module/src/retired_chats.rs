//! `agent.retired_chats`: the chats on this computer that belong to retired
//! agents, for Magic Context, which deletes a retired agent's chat data on
//! the strength of this answer. Core decides which bindings belong to a
//! retired agent; this file admits the caller, pages the list and says
//! whether this computer has caught up with its hub's identity log.

use std::sync::atomic::Ordering;

use entorhinal_core::retired_chats::RetiredChatCursor;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;

use super::sessions::{SESSIONS_LIMIT_DEFAULT, SESSIONS_LIMIT_MAX};
use super::{HandlerError, ProjectsHandler};

pub(super) const METHOD: &str = "agent.retired_chats";
/// The only module this read answers: it is the one that stores chat data
/// and deletes it for retired agents.
const READER_MODULE: &str = "magic-context";

/// Admit only Magic Context's own route. The principal recorded when the
/// route was bound decides; nothing in the request can change it, and the
/// operator's `Direct` route is refused like every other caller.
pub(super) fn admit(principal: Option<&Principal>) -> Result<(), HandlerError> {
    if matches!(principal, Some(Principal::Reserved { module_id }) if module_id == READER_MODULE) {
        return Ok(());
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "agent.retired_chats is available only to reserved:magic-context",
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<u64>,
}

/// The opaque cursor: base64url of the last listed chat's
/// `[retired_agent_id, ref_kind, ref]`, encoded the way `agent.sessions`
/// encodes its own.
fn encode_cursor(cursor: &RetiredChatCursor) -> String {
    use base64::Engine;
    let bytes = serde_json::to_vec(&json!([
        cursor.retired_agent_id,
        cursor.ref_kind,
        cursor.session_ref
    ]))
    .expect("a cursor encodes");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn decode_cursor(cursor: &str) -> Result<RetiredChatCursor, HandlerError> {
    use base64::Engine;
    let refused = || {
        HandlerError::new(
            "invalid_request",
            "cursor was not issued by agent.retired_chats",
        )
    };
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| refused())?;
    let (retired_agent_id, ref_kind, session_ref): (String, String, String) =
        serde_json::from_slice(&bytes).map_err(|_| refused())?;
    Ok(RetiredChatCursor {
        retired_agent_id,
        ref_kind,
        session_ref,
    })
}

impl ProjectsHandler {
    /// One page of retired chats. Served requests run on the blocking pool,
    /// so the store read below never holds a runtime worker or the store
    /// across an await.
    pub(super) fn agent_retired_chats(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: Request = serde_json::from_value(params)
            .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
        let limit = match request.limit {
            None => SESSIONS_LIMIT_DEFAULT,
            Some(limit) if (1..=SESSIONS_LIMIT_MAX as u64).contains(&limit) => limit as usize,
            Some(_) => {
                return Err(HandlerError::new(
                    "invalid_request",
                    format!("limit must be 1 to {SESSIONS_LIMIT_MAX}"),
                ))
            }
        };
        let cursor = request.cursor.as_deref().map(decode_cursor).transpose()?;
        // Read the hub tail's state before the store snapshot: if the tail
        // had applied everything up to the head it read at its last
        // connection, the snapshot taken afterwards holds all of it too.
        // Reading it afterwards could report a catch-up the snapshot missed.
        let tail_caught_up = self.health.hub_membership.load(Ordering::Acquire) == 2;
        let page = self.with_store(|store| store.agent_retired_chats(cursor.as_ref(), limit))?;
        // Without a hub log installed, this computer has no identity log to
        // catch up with, so the list is as complete as it can be. On a hub,
        // the hub tail reports caught up (membership state 2) only once it has
        // applied every entry up to the hub head it read at its last
        // connection; while it is loading, reconnecting or not yet started
        // after a restart, the answer is false.
        let caught_up = !page.on_hub || tail_caught_up;
        self.encode_read_result(json!({
            "chats": page.chats,
            "next_cursor": page.next.as_ref().map(encode_cursor),
            "caught_up": caught_up,
        }))
    }
}
