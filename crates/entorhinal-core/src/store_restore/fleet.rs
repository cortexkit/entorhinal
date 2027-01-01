use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Connection, OptionalExtension};

use crate::{hub_store, store_origin, RegistryError, RegistryStore, SCHEMA_VERSION};

use super::LiveFonso;

/// A fleet as seen by one store, including the origin's name even if it left.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestoreFleet {
    pub id: Option<String>,
    pub origin: Option<String>,
    pub origin_name: Option<String>,
    pub members: BTreeMap<String, Option<String>>,
}

impl RestoreFleet {
    pub(super) fn read(conn: &Connection, version: u32) -> rusqlite::Result<Self> {
        let origin = if version >= 14 {
            store_origin::recorded_origin(conn)?
        } else {
            None
        };
        let labels: BTreeMap<_, _> = if version >= 25 {
            RegistryStore::fleet_computer_labels_on(conn)?
                .into_iter()
                .collect()
        } else {
            BTreeMap::new()
        };
        let origin_name = origin
            .as_ref()
            .and_then(|id| labels.get(id))
            .cloned()
            .flatten();
        let id = if version >= 26 {
            hub_store::fleet_identity(conn).optional()?.flatten()
        } else {
            None
        };
        let members = if version >= 30 {
            hub_store::active_hub_members(conn)?
                .into_iter()
                .map(|id| {
                    let name = labels.get(&id).cloned().flatten();
                    (id, name)
                })
                .collect()
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            id,
            origin,
            origin_name,
            members,
        })
    }

    /// Fonsos that lived on this store's own computer, wherever they were made.
    pub(super) fn residents(
        &self,
        conn: &Connection,
        version: u32,
        fonsos: &[LiveFonso],
    ) -> rusqlite::Result<BTreeSet<String>> {
        let Some(own) = self.origin.as_deref().filter(|_| version >= 26) else {
            return Ok(BTreeSet::new());
        };
        let mut residents = BTreeSet::new();
        for fonso in fonsos {
            let holder = hub_store::kv_cached(conn, &format!("residence.{}", fonso.agent_id))?
                .and_then(|cached| cached.body)
                .and_then(|body| body["holder"].as_str().map(str::to_owned));
            if holder.as_deref() == Some(own) {
                residents.insert(fonso.agent_id.clone());
            }
        }
        Ok(residents)
    }

    /// Advisory only: unknown claims or creators must not hide a possible loss.
    pub(super) fn projected_here(
        &self,
        conn: &Connection,
        version: u32,
        fonsos: &[LiveFonso],
    ) -> rusqlite::Result<Vec<LiveFonso>> {
        let Some(own) = self.origin.as_deref().filter(|_| version >= 26) else {
            return Ok(fonsos.to_vec());
        };
        let mut projected = Vec::new();
        for fonso in fonsos {
            let cached = hub_store::kv_cached(conn, &format!("residence.{}", fonso.agent_id))?;
            let claim = cached
                .filter(|cached| cached.accepted_revision.is_some() && !cached.integrity_failed)
                .and_then(|cached| cached.body);
            let holder = claim.as_ref().map(|value| &value["holder"]);
            if holder.is_some_and(|holder| holder["kind"] == "archive") {
                continue;
            }
            if let Some(holder) = holder.and_then(|holder| holder.as_str()) {
                if holder != own
                    || hub_store::agent_creator(conn, &fonso.agent_id, i64::MAX)?
                        .is_some_and(|(creator, _)| creator != own)
                {
                    continue;
                }
            }
            projected.push(fonso.clone());
        }
        Ok(projected)
    }
}

impl RegistryStore {
    pub fn restore_fleet(&self) -> Result<RestoreFleet, RegistryError> {
        self.read(|conn| RestoreFleet::read(conn, SCHEMA_VERSION))
    }
}
