//! This computer's current chats and a coalesced invalidation stream.

use std::sync::{Arc, Mutex};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use entorhinal_core::{agent::AgentMutationError, current_sessions::CurrentSession};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::{hub_residence, sessions, watches::WatchTransport, HandlerError, ProjectsHandler};

pub(crate) const CAPABILITY: &str = "agent-current-sessions/v1";
pub(crate) const QUERY: &str = "agent.current_sessions";
pub(crate) const WATCH: &str = "agent.current_sessions_watch";
const LIMIT_MAX: u64 = 200;

#[derive(Default)]
pub(crate) struct State {
    snapshot: Mutex<Snapshot>,
    changed: Notify,
}

#[derive(Clone, Default)]
struct Snapshot {
    revision: u64,
    rows: Arc<[CurrentSession]>,
}

impl State {
    pub(crate) fn invalidate(&self) {
        self.changed.notify_waiters();
    }

    fn refresh(
        &self,
        read: impl FnOnce() -> Result<Vec<CurrentSession>, AgentMutationError>,
    ) -> Result<Snapshot, AgentMutationError> {
        // Take the lock before reading SQLite so an older concurrent read can
        // never publish over a newer one. Invalidation callbacks don't take it.
        let mut current = self.snapshot.lock().unwrap();
        let rows = read()?;
        if current.rows.as_ref() != rows.as_slice() {
            current.revision += 1;
            current.rows = rows.into();
        }
        Ok(current.clone())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    cursor: Option<String>,
    limit: Option<u64>,
}

fn invalid_cursor() -> HandlerError {
    HandlerError::new(
        "invalid_cursor",
        "The current chats cursor is invalid or expired; start again without a cursor.",
    )
}

fn decode_cursor(cursor: &str) -> Result<(String, u64, String), HandlerError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| invalid_cursor())?;
    let decoded: (String, u64, String) =
        serde_json::from_slice(&bytes).map_err(|_| invalid_cursor())?;
    if !entorhinal_core::agent::valid_agent_id(&decoded.2) {
        return Err(invalid_cursor());
    }
    Ok(decoded)
}

#[derive(Serialize)]
struct LiveRow<'a> {
    #[serde(flatten)]
    row: &'a CurrentSession,
    liveness: &'static str,
}

impl ProjectsHandler {
    pub(super) fn agent_current_sessions(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: Request = serde_json::from_value(params)
            .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
        let limit = request
            .limit
            .unwrap_or(sessions::SESSIONS_LIMIT_DEFAULT as u64);
        if !(1..=LIMIT_MAX).contains(&limit) {
            return Err(HandlerError::new(
                "invalid_request",
                format!("limit must be 1 to {LIMIT_MAX}"),
            ));
        }
        let cursor = request.cursor.as_deref().map(decode_cursor).transpose()?;
        let current = self.with_agent_store(|store| {
            self.watches
                .current_sessions
                .refresh(|| self.with_agent_where_source(|source| store.current_sessions(&source)))
        })?;
        let start = match cursor {
            None => 0,
            Some((incarnation, revision, agent_id))
                if incarnation == self.incarnation && revision == current.revision =>
            {
                current.rows.partition_point(|row| row.agent_id <= agent_id)
            }
            Some(_) => return Err(invalid_cursor()),
        };
        let end = (start + limit as usize).min(current.rows.len());
        let next_cursor = (end < current.rows.len()).then(|| {
            URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(&(
                    &self.incarnation,
                    current.revision,
                    &current.rows[end - 1].agent_id,
                ))
                .expect("a cursor encodes"),
            )
        });
        let sessions = {
            let liveness = self.liveness.lock().unwrap_or_else(|e| e.into_inner());
            current.rows[start..end]
                .iter()
                .map(|row| LiveRow {
                    row,
                    liveness: sessions::row_liveness(
                        &liveness,
                        Some(&row.harness),
                        Some(&row.session),
                        row.ended_at_ms.is_some(),
                    ),
                })
                .collect::<Vec<_>>()
        };
        self.encode_read_result(json!({
            "sessions": sessions, "next_cursor": next_cursor, "revision": current.revision,
        }))
    }

    pub(super) async fn current_sessions_watch(
        &self,
        transport: &impl WatchTransport,
    ) -> Result<(), HandlerError> {
        let watches = Arc::downgrade(&self.watches);
        self.with_agent_store(|store| {
            store.set_current_sessions_listener(Arc::new(move || {
                if let Some(watches) = watches.upgrade() {
                    watches.current_sessions.invalidate();
                }
            }));
            Ok(())
        })?;

        let sources = [
            &self.watches.current_sessions.changed,
            self.watches.where_changed(),
            &self.commits,
        ];
        let mut seq = 0u64;
        loop {
            let [store_change, where_change, commit] = sources.map(Notify::notified);
            tokio::pin!(store_change, where_change, commit);
            // Subscribe before the read and stay subscribed through emission;
            // a racing commit cannot disappear behind transport backpressure.
            store_change.as_mut().enable();
            where_change.as_mut().enable();
            commit.as_mut().enable();
            let (watches, slot, health) = (
                self.watches.clone(),
                self.hub_residence.clone(),
                self.health.clone(),
            );
            self.read_blocking(WATCH, move |store| {
                watches.current_sessions.refresh(|| {
                    hub_residence::with_agent_where_source(&slot, &health, |source| {
                        store.current_sessions(&source)
                    })
                })?;
                Ok(())
            })
            .await?;

            let resync =
                json!({"kind":"resync","cursor":{"incarnation":self.incarnation,"seq":seq}});
            self.notice(transport, resync.clone(), resync).await?;
            seq += 1;
            tokio::select! { _ = store_change => {}, _ = where_change => {}, _ = commit => {} }
            crate::watches::debounce_any(&sources).await;
        }
    }
}
