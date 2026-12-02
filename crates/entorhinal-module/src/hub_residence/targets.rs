//! Synchronous reads of the watched fleet for `agent.archive_targets`.
//!
//! That op answers from what this computer has already cached, with no hub
//! or participant call, so these reads copy state the residence watch and the
//! membership view already hold. Anything not loaded yet reads as unknown
//! (`None`), never as an empty fleet or a missing record.

use super::*;
use crate::hub_moves::{self as moves, Node};

impl Residence {
    /// Every current fleet member with its open episode, as of the
    /// identity-log position this store has applied. `None` until the watch
    /// and the membership roster are ready.
    pub(crate) fn cached_members(&self, store: &RegistryStore) -> Option<Vec<(String, u64)>> {
        if !self.ready() {
            return None;
        }
        let position = store.identity_log_status().ok()?.last_applied_position;
        // The same mapping from a store position to a log sequence the claim
        // view uses to judge a holder current.
        let sequence = position.checked_sub(self.base)?;
        self.backend.current_members(sequence as u64)
    }

    /// The cached `node.<box>` record of a member at `episode`. `None` when
    /// the record is absent, deleted, marked by an integrity failure, not yet
    /// caught up with the watch, written in an earlier episode, or does not
    /// decode: all of these leave the member's participants unknown.
    pub(crate) fn cached_node(
        &self,
        store: &RegistryStore,
        box_id: &str,
        episode: u64,
    ) -> Option<Node> {
        let key = moves::node_key(box_id);
        let row = store.hub_kv_cached(&key).ok()??;
        {
            let watched = self.watched.read().unwrap();
            if !watched.initial
                || watched.held.contains(&key)
                || watched.revisions.get(&key) != Some(&row.revision)
            {
                return None;
            }
        }
        if row.integrity_failed {
            return None;
        }
        let body = row.body?;
        let record =
            UnverifiedRecord::parse(&key, row.value.as_deref().unwrap_or_default()).ok()?;
        // A record from an earlier episode describes a computer that has
        // since rejoined; its participants may have changed.
        if record.header().writer_ep != episode {
            return None;
        }
        serde_json::from_value(body).ok()
    }
}
