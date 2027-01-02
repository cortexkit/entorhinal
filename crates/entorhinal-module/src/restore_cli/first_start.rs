use std::{io, path::Path};

use cortexkit_causes::{Cause, Group, Value};
use cortexkit_restore::{
    answer::{codes, Answer, AnswerResult, HereNow},
    folder::{Restored, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME},
    What,
};
use cortexkit_store_types::StorageDescriptor;
use entorhinal_core::{
    restored_joins,
    store_restore::{
        lock_offline_restore, missing_restore_project_folders, validate_undo_dir,
        OfflineHereInspection, OfflineStoreInspection,
    },
};
use serde_json::{json, Map};

use super::{
    fleet::PreparedBackup, folder_error, joined_refusal, offline_rows, refused, restore_error,
    Decision, OfflineCall,
};
use crate::restore_ops::{comes_back_fonsos, confirmed_retire_ids};

mod authority;
mod join_undo;
mod project_folders;
mod state;
mod worker;

use state::{remove, Stage, Work};
pub(crate) use worker::PendingTakeover;

const TAKEOVER_TODO: &str = "fonsos_waiting_for_fleet";

impl OfflineCall<'_> {
    pub(super) fn replacement_folders(
        &self,
        inspection: &OfflineStoreInspection,
        digest: &str,
        started: bool,
        answer: &mut Answer,
    ) {
        let saved = Work::read(&self.data_dir).ok().flatten();
        let matching = saved.as_ref().filter(|work| {
            matches!(work.stage, Stage::FoldersOnly)
                && Some(work.run.as_str()) == self.run
                && work.document_digest == digest
        });
        // The worker removes a finished watch. A retry after startup must not
        // recreate it: a Fonso may have moved away without ever adding a folder.
        if started && matching.is_none() {
            return;
        }
        // A crash before watch publication can leave the previous restore's file.
        if matching.is_none()
            && saved
                .as_ref()
                .is_some_and(|work| matches!(work.stage, Stage::FoldersOnly))
        {
            if let Err(error) = Work::remove(&self.data_dir) {
                tracing::warn!(%error, "could not discard the earlier restore folder watch");
            }
        }
        let mut candidates = inspection.resident_folder_projects.clone();
        if let Some(watched) = matching.and_then(|work| work.project_folders.as_ref()) {
            candidates.retain(|id, _| watched.contains(id));
        }
        let projects =
            match missing_restore_project_folders(&self.data_dir.join("store.db"), candidates) {
                Ok(projects) => projects,
                Err(error) => {
                    tracing::warn!(%error, "could not inspect the restored project folders");
                    return;
                }
            };
        let watched = projects.keys().cloned().collect();
        let Some((todo, sentence)) = project_folders::todo(projects) else {
            return;
        };
        answer.extra.insert(
            "todo_sentences".into(),
            json!({(todo.code.clone()): sentence}),
        );
        answer.todo.push(todo);
        if let Some(run) = self.run.filter(|_| matching.is_none()) {
            let work = Work::folders_only(run, digest, inspection.lived_there.clone(), watched);
            if let Err(error) = work.write(&self.data_dir) {
                tracing::warn!(%error, "could not watch the restored project folders");
            }
        }
    }

    pub(super) fn same_fleet(
        &self,
        backup: &PreparedBackup,
        here: OfflineHereInspection,
        check_only: bool,
    ) -> Decision<Answer> {
        let ((plan, step), run) = self
            .verified
            .zip(self.run)
            .ok_or_else(|| joined_refusal(codes::RUN_UNKNOWN, None))?;
        let lost = backup.lost(Some(plan)).ok_or_else(|| {
            refused(
                codes::FOLDER_UNREADABLE,
                "The backup does not say which computer made it.",
            )
        })?;
        if lost == plan.here.machine_id {
            return Err(joined_refusal(codes::PLAN_CHANGED, None));
        }
        let OfflineHereInspection::Joined { projected_here, .. } = &here else {
            return Err(joined_refusal(codes::PLAN_CHANGED, None));
        };
        let projected = projected_here.clone();
        let here_now = offline_rows(here, false)?;
        let retire_rows: Vec<HereNow> = here_now
            .iter()
            .filter(|row| row.what.as_str() == What::FONSOS)
            .cloned()
            .collect();
        let confirmed = confirmed_retire_ids(plan, &retire_rows, &projected)
            .map_err(|error| Box::new(error.refusal()))?;
        let source = plan
            .lost
            .as_ref()
            .map(|lost| lost.name.as_str())
            .filter(|name| !name.trim().is_empty())
            .or(backup.inspection.fleet.origin_name.as_deref());
        let subject = source.map_or_else(
            || "The Fonsos from the lost computer".to_owned(),
            |name| format!("The Fonsos from ‹{name}›"),
        );
        let mut answer = if check_only {
            Answer::new(
                AnswerResult::WouldPlace,
                format!("{subject} can be brought back from your other computers."),
            )
        } else {
            let _lease =
                lock_offline_restore(&self.data_dir, &self.descriptor).map_err(restore_error)?;
            let projects = missing_restore_project_folders(
                &self.data_dir.join("store.db"),
                backup.inspection.resident_folder_projects.clone(),
            )
            .map_err(state_error)?;
            let mut work = Work {
                run: run.into(),
                lost: lost.into(),
                fleet: backup
                    .inspection
                    .fleet
                    .id
                    .clone()
                    .expect("same fleet has an ID"),
                confirmed,
                projected: projected.into_iter().map(|fonso| fonso.agent_id).collect(),
                lived_there: Some(backup.inspection.lived_there.clone()),
                project_folders: (!projects.is_empty()).then(|| projects.keys().cloned().collect()),
                retire_names: authority::retire_names(plan, &retire_rows),
                plan_digest: plan
                    .canonical_digest()
                    .map_err(|_| joined_refusal(codes::RUN_UNKNOWN, None))?,
                document_digest: backup.digest.clone(),
                join_undo: None,
                stage: Stage::Prepared,
            };
            let mut todo = Cause::new(TAKEOVER_TODO, Group::WAIT);
            if let Some(name) = source {
                todo = todo.with_value("source", Value::String(name.into()));
            }
            let peer = backup
                .inspection
                .fleet
                .members
                .iter()
                .filter(|(id, _)| id.as_str() != lost && id.as_str() != plan.here.machine_id)
                .find_map(|(_, name)| name.as_deref().filter(|name| !name.trim().is_empty()));
            if let Some(name) = peer {
                todo = todo.with_value("computer", Value::String(name.into()));
            }
            let source = source.map_or_else(
                || "from the lost computer".to_owned(),
                |name| format!("of ‹{name}›"),
            );
            let destination = peer.map_or_else(
                || "the main computer".to_owned(),
                |name| format!("‹{name}›"),
            );
            let sentence =
                format!("Your Fonsos {source} come back when this computer reaches {destination}.");
            let mut sentences = Map::from_iter([(TAKEOVER_TODO.to_owned(), json!(sentence))]);
            let mut answer = Answer::new(AnswerResult::Placed, sentence)
                .with_todo(todo)
                .map_err(|_| joined_refusal(codes::RUN_UNKNOWN, None))?
                .with_pending_start();
            if let Some((todo, sentence)) = project_folders::todo(projects) {
                sentences.insert(todo.code.clone(), json!(sentence));
                answer = answer
                    .with_todo(todo)
                    .map_err(|_| joined_refusal(codes::RUN_UNKNOWN, None))?;
            }
            answer
                .extra
                .insert("todo_sentences".into(), sentences.into());
            publish(&self.data_dir, &mut work, backup, step.undo.as_deref())?;
            answer
        };
        answer.here_now = here_now;
        answer.comes_back = comes_back_fonsos(backup.inspection.projected_origin.len());
        Ok(answer)
    }
}

fn publish(
    data: &Path,
    work: &mut Work,
    backup: &PreparedBackup,
    undo: Option<&Path>,
) -> Decision<()> {
    let restored = Restored::take(data).map_err(folder_error)?;
    if let Some(mut previous) = Work::read(data).map_err(state_error)? {
        let same_run = previous.run == work.run
            && previous.plan_digest == work.plan_digest
            && previous.document_digest == work.document_digest;
        if same_run && (restored.is_some() || !matches!(previous.stage, Stage::Prepared)) {
            if matches!(previous.stage, Stage::Cancelled { .. } | Stage::Refused) {
                return Err(joined_refusal(codes::RUN_UNKNOWN, None));
            }
            return Ok(());
        }
        if restored.is_some()
            || matches!(
                previous.stage,
                Stage::Authorized { .. } | Stage::Complete { marked: false, .. }
            )
        {
            return Err(refused(
                codes::IN_USE,
                "An earlier Fonso restore is still waiting to finish.",
            ));
        }
        if matches!(previous.stage, Stage::Prepared) {
            // If publication stopped after writing the work file, reuse its
            // snapshot, not the live file which may already contain the new entry.
            if same_run {
                work.join_undo = previous.join_undo.take();
            } else if let Some(snapshot) = previous.join_undo {
                snapshot.restore(data).map_err(state_error)?;
            }
        }
    } else if restored.is_some() {
        return Err(refused(
            codes::IN_USE,
            "An earlier Fonso restore is still waiting to finish.",
        ));
    }
    if backup
        .handoff
        .restore_run
        .as_deref()
        .is_some_and(|run| run != work.run)
    {
        return Err(joined_refusal(codes::RUN_UNKNOWN, None));
    }
    let mut previous = None;
    let entries = if restored_joins::is_machine_id(&work.lost) {
        previous = if let Some(snapshot) = &work.join_undo {
            snapshot.previous().map_err(state_error)?
        } else {
            let previous = restored_joins::read_bytes(&data.join(restored_joins::FILE))
                .map_err(state_error)?;
            // A plan without an undo folder can't be undone, so it has no use
            // for a snapshot and must not be refused for the lack of one.
            if let Some(undo) = undo {
                let undo = validate_undo_dir(data, undo).map_err(restore_error)?;
                work.join_undo = Some(
                    join_undo::JoinUndo::save(undo, previous.as_deref()).map_err(state_error)?,
                );
            }
            previous
        };
        let mut entries = previous.as_deref().map_or_else(Vec::new, |bytes| {
            restored_joins::decode(bytes).unwrap_or_default()
        });
        let joins = restored_joins::read_backup(&backup.path).map_err(|error| {
            super::backup_error(
                entorhinal_core::store_restore::OfflineInspectError::Corrupt(error.to_string()),
            )
        })?;
        restored_joins::remember(&mut entries, &work.lost, joins);
        Some(entries)
    } else {
        None
    };
    remove(data, REFUSED_NAME).map_err(state_error)?;
    remove(data, PROGRESS_NAME).map_err(state_error)?;
    work.write(data).map_err(state_error)?;
    let wrote_entries = entries.is_some();
    let placed = (|| {
        if let Some(entries) = entries {
            restored_joins::write(&data.join(restored_joins::FILE), entries)
                .map_err(state_error)?;
        }
        Restored::write(data, &backup.handoff, crate::unix_millis() as u64).map_err(folder_error)
    })();
    if placed.is_err() {
        if wrote_entries {
            restored_joins::put_back(data, previous.as_deref()).map_err(state_error)?;
        }
        remove(data, RESTORED_NAME).map_err(state_error)?;
        if work.join_undo.take().is_some() {
            // The service can discard the undo folder after a failed placement.
            work.write(data).map_err(state_error)?;
        }
    }
    placed
}

pub(super) fn undo(
    data: &Path,
    descriptor: &StorageDescriptor,
    run: &str,
) -> Decision<Option<Answer>> {
    // The initial read lets whole-store undo handle runs without takeover work.
    if !Work::read(data)
        .map_err(state_error)?
        .is_some_and(|work| work.run == run && !matches!(work.stage, Stage::FoldersOnly))
    {
        return Ok(None);
    }
    let _lease = lock_offline_restore(data, descriptor).map_err(restore_error)?;
    let Some(mut work) = Work::read(data)
        .map_err(state_error)?
        .filter(|work| work.run == run && !matches!(work.stage, Stage::FoldersOnly))
    else {
        return Ok(None);
    };
    let took = match work.stage {
        Stage::Complete { took, .. } | Stage::Cancelled { took } => took,
        Stage::Prepared => false,
        _ => entorhinal_core::store_restore::restore_take_recorded(&data.join("store.db"), run)
            .map_err(state_error)?,
    };
    if !matches!(work.stage, Stage::Cancelled { .. }) {
        if let Some(snapshot) = &work.join_undo {
            snapshot.restore(data).map_err(state_error)?;
        }
    }
    work.stage = Stage::Cancelled { took };
    work.project_folders = None;
    work.confirmed.clear();
    work.projected.clear();
    work.retire_names.clear();
    work.write(data).map_err(state_error)?;
    for file in [RESTORED_NAME, REFUSED_NAME, PROGRESS_NAME] {
        remove(data, file).map_err(state_error)?;
    }
    let sentence = if took {
        "Any Fonsos already taken over stay on this computer because their old computer is gone."
    } else {
        "The pending Fonso takeover was cancelled."
    };
    Ok(Some(Answer::new(AnswerResult::Undone, sentence)))
}

pub(super) fn end_folder_watch(data: &Path) -> Decision<()> {
    if let Some(mut work) = Work::read(data).map_err(state_error)? {
        if matches!(work.stage, Stage::FoldersOnly) {
            Work::remove(data).map_err(state_error)?;
        } else if work.project_folders.take().is_some() {
            work.write(data).map_err(state_error)?;
        }
    }
    Ok(())
}

pub(super) fn undo_replacement_watch(data: &Path, run: Option<&str>) -> Decision<()> {
    if Work::read(data).map_err(state_error)?.is_some_and(|work| {
        matches!(work.stage, Stage::FoldersOnly) && run.is_none_or(|run| work.run == run)
    }) {
        Work::remove(data).map_err(state_error)?;
    }
    Ok(())
}

fn state_error(error: io::Error) -> Box<Answer> {
    tracing::warn!(%error, "could not use pending restore work");
    refused(
        codes::FOLDER_UNREADABLE,
        "The pending Fonso restore could not be read or saved.",
    )
}
