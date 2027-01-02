use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
};

use serde_json::Value;

use super::{json_digest, JsonDigest};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct FleetVersion {
    pub(super) generation: i64,
    pub(super) rest_revision: u64,
}

impl FleetVersion {
    fn covers(self, other: Self) -> bool {
        (self.rest_revision, self.generation) >= (other.rest_revision, other.generation)
    }
}

pub(super) struct FleetIndex {
    pub(super) rows: BTreeMap<String, JsonDigest>,
}

pub(super) struct SharedFleet {
    pub(super) version: FleetVersion,
    pub(super) fleet: Value,
    pub(super) index: Arc<FleetIndex>,
    positions: Vec<usize>,
}

impl SharedFleet {
    pub(super) fn new(fleet: Value, rest_revision: u64) -> Self {
        let version = FleetVersion {
            generation: fleet["generation"].as_i64().expect("fleet generation"),
            rest_revision,
        };
        let by_id = fleet["agents"]
            .as_array()
            .expect("fleet rows")
            .iter()
            .enumerate()
            .map(|(i, row)| {
                let id = row["agentId"].as_str().expect("agent id").to_owned();
                (id, (json_digest(row), i))
            })
            .collect::<BTreeMap<_, _>>();
        let (rows, positions) = by_id
            .into_iter()
            .map(|(id, (digest, i))| ((id, digest), i))
            .unzip();
        Self {
            version,
            fleet,
            index: Arc::new(FleetIndex { rows }),
            positions,
        }
    }

    pub(super) fn rows(&self) -> impl Iterator<Item = (&String, &JsonDigest, &Value)> {
        self.index
            .rows
            .iter()
            .zip(&self.positions)
            .map(|((id, digest), &position)| (id, digest, &self.fleet["agents"][position]))
    }
}

#[derive(Default)]
pub(super) struct FleetSlot {
    next_watch: u64,
    active: BTreeMap<u64, Option<FleetVersion>>,
    index: Option<(FleetVersion, Arc<FleetIndex>)>,
    reply: Weak<SharedFleet>,
    cohort: Option<Cohort>,
}

struct Cohort {
    reply: Arc<SharedFleet>,
    pending: BTreeSet<u64>,
}

impl FleetSlot {
    pub(super) fn cached(&self, version: FleetVersion) -> Option<Arc<SharedFleet>> {
        self.reply
            .upgrade()
            .filter(|reply| reply.version == version)
            .or_else(|| {
                self.cohort
                    .as_ref()
                    .filter(|cohort| cohort.reply.version == version)
                    .map(|cohort| cohort.reply.clone())
            })
    }

    pub(super) fn publish(&mut self, mut reply: SharedFleet) -> Arc<SharedFleet> {
        // A freshly opened watch may need a new reply for a generation the
        // other watches have already compared. Reuse its compact index.
        if let Some((_, index)) = &self.index {
            if index.rows == reply.index.rows {
                reply.index = index.clone();
            }
        }
        self.index = Some((reply.version, reply.index.clone()));
        let reply = Arc::new(reply);
        self.reply = Arc::downgrade(&reply);
        reply
    }

    pub(super) fn pin(&mut self, reply: &Arc<SharedFleet>, woken: bool) {
        let pending = self
            .active
            .iter()
            .filter(|(_, seen)| woken || seen.is_none())
            .filter(|(_, seen)| !seen.is_some_and(|seen| seen.covers(reply.version)))
            .map(|(&id, _)| id)
            .collect::<BTreeSet<_>>();
        if let Some(cohort) = self.cohort.as_mut() {
            if Arc::ptr_eq(&cohort.reply, reply) {
                cohort.pending.extend(pending);
                return;
            }
        }
        // A slow watch may skip intermediate commits. The newest snapshot
        // covers them all; it is the only one that needs to stay available.
        self.cohort = (!pending.is_empty()).then(|| Cohort {
            reply: reply.clone(),
            pending,
        });
    }

    fn finished(&mut self, id: u64, seen: Option<FleetVersion>) {
        if let Some(cohort) = self.cohort.as_mut() {
            if seen.is_none_or(|seen| seen.covers(cohort.reply.version)) {
                cohort.pending.remove(&id);
            }
            if cohort.pending.is_empty() {
                self.cohort = None;
            }
        }
    }

    #[cfg(test)]
    pub(super) fn has_reply(&self) -> bool {
        self.reply.strong_count() > 0 || self.cohort.is_some()
    }
}

pub(super) struct FleetWatch<'a> {
    slot: &'a Mutex<FleetSlot>,
    id: u64,
}

impl<'a> FleetWatch<'a> {
    pub(super) fn new(slot: &'a Mutex<FleetSlot>) -> Self {
        let mut state = slot.lock().unwrap();
        let id = state.next_watch;
        state.next_watch += 1;
        state.active.insert(id, None);
        Self { slot, id }
    }

    pub(super) fn compared(&self, version: FleetVersion) {
        let mut slot = self.slot.lock().unwrap();
        slot.active.insert(self.id, Some(version));
        slot.finished(self.id, Some(version));
    }
}

impl Drop for FleetWatch<'_> {
    fn drop(&mut self) {
        let mut slot = self.slot.lock().unwrap();
        slot.active.remove(&self.id);
        slot.finished(self.id, None);
    }
}
