use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{OptionalExtension, Transaction};
use serde_json::Value;

use crate::{
    hub_join::{self, read_roots, replay_roots, Roots, LOCAL_ROOTS, ROOT_TABLES},
    mutations::append,
    shared_entry::{decode_error, SharedRow},
    RegistryError, RegistryStore,
};

impl RegistryStore {
    /// Only call after confirming the selected hub has a snapshot to install.
    pub fn prepare_kept_hub_rejoin(&self) -> Result<bool, RegistryError> {
        self.with_where_changes(|tx| {
            let eligible = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM computer_replacement
                      WHERE id=1 AND state='kept' AND same_key=0 AND kept_handled=1
                        AND rejoin_pending=1 AND rejoin_roots IS NULL
                        AND NOT EXISTS(SELECT 1 FROM registry_journal
                            WHERE seq > COALESCE(kept_journal_seq, 0) AND op IN (
                                'register', 'upgrade_implicit', 'seed_import',
                                'create_workspace', 'assign_workspace', 'agent.create', 'agent.import'
                            )))
                    AND NOT EXISTS(SELECT 1 FROM agent WHERE terminal_reason IS NULL)
                    AND (SELECT state FROM identity_log_state WHERE id=1)='disabled'",
                [],
                |row| row.get::<_, bool>(0),
            )?;
            if !eligible {
                return Ok(false);
            }
            let roots = ROOT_TABLES
                .iter()
                .copied()
                .chain(["project_root_key"])
                .map(|table| Ok((table.to_owned(), read_roots(tx, table)?)))
                .collect::<rusqlite::Result<Roots>>()?;
            // Save the paths and approvals in the same commit that removes
            // them, so even a failed or interrupted transfer can restore them.
            let payload = serde_json::to_string(&roots).map_err(decode_error)?;
            tx.execute("UPDATE computer_replacement SET rejoin_roots=?1 WHERE id=1", [&payload])?;
            hub_join::reset(tx)?;
            Ok(true)
        })
        .map_err(RegistryError::Store)
    }

    pub fn complete_kept_hub_rejoin(&self, now: i64) -> Result<bool, RegistryError> {
        self.with_where_changes(|tx| {
            let saved = tx
                .query_row(
                    "SELECT rejoin_roots FROM computer_replacement
                  WHERE id=1 AND state='kept' AND same_key=0 AND kept_handled=1
                    AND (rejoin_pending=1 OR rejoin_roots IS NOT NULL)
                    AND (SELECT state FROM identity_log_state WHERE id=1)='enabled'",
                    [],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?;
            let Some(saved) = saved else {
                return Ok(false);
            };
            if let Some(saved) = saved {
                let roots = serde_json::from_str(&saved).map_err(decode_error)?;
                let matched = matching_roots(tx, roots)?;
                if matched.values().any(|rows| !rows.is_empty()) {
                    let payload = serde_json::to_value(matched).map_err(decode_error)?;
                    let seq = append(
                        tx,
                        LOCAL_ROOTS,
                        &payload,
                        "replacement",
                        None,
                        now,
                        "entorhinal",
                    )?;
                    replay_roots(tx, payload, seq)?;
                }
            }
            tx.execute(
                "UPDATE computer_replacement SET rejoin_pending=0, kept_journal_seq=NULL,
                     rejoin_roots=NULL WHERE id=1",
                [],
            )?;
            Ok(true)
        })
        .map_err(RegistryError::Store)
    }
}

fn text<'a>(row: &'a SharedRow, key: &str) -> Option<&'a str> {
    row.get(key).and_then(Value::as_str)
}

fn project_mapping(
    tx: &Transaction<'_>,
    saved: &[SharedRow],
) -> rusqlite::Result<BTreeMap<String, String>> {
    let mut query = tx.prepare("SELECT project_id FROM project ORDER BY project_id")?;
    let projects = query
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    let keys = read_roots(tx, "project_root_key")?;
    let mut by_key = BTreeMap::<_, BTreeSet<_>>::new();
    for key in &keys {
        by_key
            .entry((text(key, "kind"), text(key, "root_key")))
            .or_default()
            .insert(text(key, "project_id"));
    }
    let mut matches = BTreeMap::<_, BTreeSet<_>>::new();
    for key in saved {
        if let (Some(id), Some(targets)) = (
            text(key, "project_id"),
            by_key.get(&(text(key, "kind"), text(key, "root_key"))),
        ) {
            matches
                .entry(id)
                .or_default()
                .extend(targets.iter().flatten().copied());
        }
    }
    let mut mapping = BTreeMap::new();
    for (old, targets) in matches {
        // A label can describe more than one project. Don't transfer folder
        // authority to an arbitrary project when the saved keys disagree.
        if targets.len() == 1 {
            mapping.insert(old.to_owned(), targets.first().unwrap().to_string());
        }
    }
    mapping.extend(projects.into_iter().map(|id| (id.clone(), id)));
    Ok(mapping)
}

fn matching_roots(tx: &Transaction<'_>, mut saved: Roots) -> rusqlite::Result<Roots> {
    let mapping = project_mapping(tx, &saved.remove("project_root_key").unwrap_or_default())?;
    let existing = |table, column| -> rusqlite::Result<BTreeSet<String>> {
        Ok(read_roots(tx, table)?
            .iter()
            .filter_map(|row| text(row, column).map(str::to_owned))
            .collect())
    };
    let mut paths = existing("project_root", "canonical_root")?;
    let mut binding_paths = existing("root_binding", "canonical_root")?;
    let mut active_epochs = existing("root_binding", "registration_epoch")?;
    let mut retired_epochs = existing("retired_binding", "registration_epoch")?;
    let mut approval_epochs = existing("root_approval", "registration_epoch")?;
    let mut parents = existing("derived_root_parent", "canonical_parent")?;
    let mut workspace_ids = existing("workspace_root", "workspace_id")?;
    let mut workspace_paths = existing("workspace_root", "root")?;
    let workspaces = existing("workspace", "workspace_id")?;
    let mut accepted_paths = BTreeMap::new();
    let mut accepted_epochs = BTreeSet::new();
    let mut accepted_workspaces = BTreeMap::new();
    for table in ROOT_TABLES {
        let Some(rows) = saved.get_mut(*table) else {
            continue;
        };
        rows.retain_mut(|row| {
            let project = text(row, "project_id").and_then(|id| mapping.get(id));
            let path = text(row, "canonical_root");
            let epoch = text(row, "registration_epoch");
            let accepted = match *table {
                "project_root" => match (path, project) {
                    (Some(path), Some(project)) if paths.insert(path.to_owned()) => {
                        accepted_paths.insert(path.to_owned(), project);
                        true
                    }
                    _ => false,
                },
                "derived_root_parent" => {
                    project.is_some()
                        && text(row, "source_root")
                            .is_none_or(|path| accepted_paths.get(path).copied() == project)
                        && text(row, "canonical_parent")
                            .is_some_and(|path| parents.insert(path.to_owned()))
                }
                "root_owned_remotes" => path.is_some_and(|path| accepted_paths.contains_key(path)),
                "root_binding" => path.is_some_and(|path| {
                    project.is_some()
                        && accepted_paths.get(path).copied() == project
                        && !binding_paths.contains(path)
                        && epoch.is_some_and(|epoch| {
                            !retired_epochs.contains(epoch)
                                && !approval_epochs.contains(epoch)
                                && active_epochs.insert(epoch.to_owned())
                                && accepted_epochs.insert(epoch.to_owned())
                        })
                        && binding_paths.insert(path.to_owned())
                }),
                "retired_binding" => {
                    project.is_some()
                        && path.is_some_and(|path| accepted_paths.contains_key(path))
                        && epoch.is_some_and(|epoch| {
                            !active_epochs.contains(epoch)
                                && retired_epochs.insert(epoch.to_owned())
                        })
                }
                "root_approval" => epoch.is_some_and(|epoch| {
                    accepted_epochs.contains(epoch) && approval_epochs.insert(epoch.to_owned())
                }),
                "workspace_root" => text(row, "workspace_id").is_some_and(|id| {
                    let path = text(row, "root");
                    if !workspaces.contains(id)
                        || workspace_ids.contains(id)
                        || path.is_some_and(|path| !workspace_paths.insert(path.to_owned()))
                    {
                        return false;
                    }
                    workspace_ids.insert(id.to_owned());
                    if let Some(path) = path {
                        accepted_workspaces.insert(id.to_owned(), path.to_owned());
                    }
                    true
                }),
                "workspace_root_approval" => text(row, "workspace_id").is_some_and(|id| {
                    accepted_workspaces.get(id).map(String::as_str) == text(row, "root")
                        && accepted_workspaces.contains_key(id)
                }),
                _ => unreachable!("unknown local root table"),
            };
            if accepted {
                if let Some(project) = project {
                    row.insert("project_id".into(), project.clone().into());
                }
            }
            accepted
        });
    }
    Ok(saved)
}
