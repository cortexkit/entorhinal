use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io,
    path::Path,
    sync::Weak,
    time::Duration,
};

use cortexkit_causes::{Cause, Group, Value};
use entorhinal_core::causes::fit_name;
use tokio::time::{self, Instant};

use super::{
    state::{Stage, Work},
    worker::{Service, RETRY},
    TAKEOVER_TODO,
};
use crate::{restore_ops::JoinedRestoreTakeResult, HandlerError, ProjectsHandler};

const FOLDERS_TODO: &str = "projects_need_folder";

/// The to-do row, and the same in words for a terminal.
pub(super) fn todo(projects: BTreeMap<String, String>) -> Option<(Cause, String)> {
    let count = projects.len() as u64;
    if count == 0 {
        return None;
    }
    let mut names: Vec<_> = projects.into_values().collect();
    names.sort();
    names.truncate(10);
    let names: Vec<String> = names.iter().map(|name| fit_name(name)).collect();
    let sentence = sentence(&names, count as usize);
    Some((
        Cause::new(FOLDERS_TODO, Group::SETTINGS)
            .with_value("projects", Value::names(names, count))
            .with_value("count", Value::count(count)),
        sentence,
    ))
}

/// At most 600 characters, the contract's limit for a terminal sentence: as many
/// whole names as fit, then how many more there are.
fn sentence(names: &[String], total: usize) -> String {
    let mut listed = Vec::new();
    let mut room = 480;
    for name in names {
        let length = name.chars().count() + 4;
        if length > room {
            break;
        }
        room -= length;
        listed.push(format!("‹{name}›"));
    }
    let more = total - listed.len();
    if listed.is_empty() {
        return format!("Choose a folder on this computer for {more} of your projects.");
    }
    if more > 0 {
        listed.push(format!("{more} more"));
    }
    let last = listed.pop().expect("at least one name was listed");
    let projects = if listed.is_empty() {
        last
    } else {
        format!("{} and {last}", listed.join(", "))
    };
    let verb = if total == 1 { "needs" } else { "need" };
    format!("{projects} {verb} a folder on this computer: the old one was on the lost computer.")
}

pub(super) async fn after_take(
    handler: &ProjectsHandler,
    projects: &Option<BTreeSet<String>>,
    result: &JoinedRestoreTakeResult,
) -> Result<Option<BTreeSet<String>>, HandlerError> {
    let Some(projects) = projects.clone() else {
        return Ok(None);
    };
    let returned: BTreeSet<_> = result
        .taken
        .iter()
        .chain(&result.already_here)
        .cloned()
        .collect();
    if returned.is_empty() {
        return Ok(Some(BTreeSet::new()));
    }
    handler
        .served_hub_sql()
        .run(
            deadline(),
            "restore_projects_with_returned_fonsos",
            move |store| {
                Ok(Some(store.restore_projects_with_returned_fonsos(
                    &projects, &returned,
                )?))
            },
        )
        .await
}

pub(super) async fn wait_for_folders(
    handler: Weak<ProjectsHandler>,
    projects: Option<BTreeSet<String>>,
    replaced_agents: Option<&BTreeSet<String>>,
) -> bool {
    let Some(projects) = projects else {
        return false;
    };
    let Some(active) = handler.upgrade() else {
        return false;
    };
    let commits = active.commits.clone();
    // The residence feed also wakes the move driver once its verified view
    // catches up. The SQL commit can arrive before that view is ready to read.
    let mut residence_changes = active.move_wake.subscribe();
    drop(active);
    loop {
        let changed = commits.notified();
        let Some(active) = handler.upgrade() else {
            return false;
        };
        match pending(&active, &projects, replaced_agents).await {
            Ok(false) => return true,
            Ok(true) => (),
            Err(error) => {
                tracing::debug!(code = error.code, "could not check restore project folders")
            }
        }
        drop(active);
        tokio::select! {
            _ = changed => {},
            _ = residence_changes.notified() => {},
        }
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

async fn pending(
    handler: &ProjectsHandler,
    projects: &BTreeSet<String>,
    replaced_agents: Option<&BTreeSet<String>>,
) -> Result<bool, HandlerError> {
    let deadline = deadline();
    let projects = projects.clone();
    let found = handler
        .served_hub_sql()
        .run(deadline, "restore_project_folders", move |store| {
            Ok(store.restore_project_fonsos_and_folders(&projects)?)
        })
        .await?;
    let mut agents = tokio::task::spawn_blocking(move || {
        found
            .into_iter()
            .filter(|project| {
                !project
                    .folders
                    .iter()
                    .any(|folder| Path::new(folder).is_dir())
            })
            .flat_map(|project| project.agents)
            .collect::<Vec<_>>()
    })
    .await
    .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
    if let Some(replaced_agents) = replaced_agents {
        agents.retain(|agent| replaced_agents.contains(agent));
    }
    if agents.is_empty() {
        return Ok(false);
    }
    let residence = handler
        .residence()
        .filter(|residence| residence.ready())
        .ok_or_else(|| {
            HandlerError::new(
                "hub_not_ready",
                "Waiting to hear from your main computer where your Fonsos live.",
            )
        })?;
    for agent in agents {
        if replaced_agents.is_none() && residence.unmet_writer(&agent).is_some() {
            // A computer that never paired with this one can't place a Fonso here.
            continue;
        }
        let claim = residence.restore_claim(&agent, deadline).await?;
        // A replacement may not have seeded claims for its live Fonsos yet.
        // Only a verified placement elsewhere tells us one won't need a folder here.
        if claim.map_or(replaced_agents.is_some(), |(record, _)| {
            record.computer() == Some(residence.box_id())
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) async fn finish_replacement(
    data: &Path,
    service: &dyn Service,
    work: &Work,
    handler: Weak<ProjectsHandler>,
) -> io::Result<()> {
    if wait_for_folders(
        handler,
        work.project_folders.clone(),
        work.lived_there.as_ref(),
    )
    .await
    {
        mark(service, &work.run, FOLDERS_TODO).await;
        Work::remove(data)?;
    }
    Ok(())
}

pub(super) async fn finish(
    data: &Path,
    service: &dyn Service,
    work: &mut Work,
    watch: impl Future<Output = bool>,
) -> io::Result<()> {
    let Stage::Complete { took, mut marked } = work.stage else {
        return Ok(());
    };
    let run = work.run.clone();
    let mark_takeover = mark(service, &run, TAKEOVER_TODO);
    let mark_folders = mark(service, &run, FOLDERS_TODO);
    tokio::pin!(watch, mark_takeover, mark_folders);
    let mut watching = work
        .project_folders
        .as_ref()
        .is_some_and(|ids| !ids.is_empty());
    let mut folder_done = work
        .project_folders
        .as_ref()
        .is_some_and(BTreeSet::is_empty);
    // The two rows are independent: an outage while recording one completion
    // must not hold back the other or keep the restore-in-progress marker open.
    while watching || folder_done || !marked {
        tokio::select! {
            found = &mut mark_takeover, if !marked => {
                marked = true;
                work.stage = Stage::Complete { took, marked };
                work.confirmed.clear();
                work.projected.clear();
                work.retire_names.clear();
                if !found {
                    // The service no longer has the run's to-do list.
                    watching = false;
                    folder_done = false;
                    work.project_folders = None;
                }
            }
            ready = &mut watch, if watching => {
                watching = false;
                if !ready {
                    // The handler closed before we could check, not because the work is done.
                    continue;
                }
                folder_done = true;
                work.project_folders = Some(BTreeSet::new());
            }
            _ = &mut mark_folders, if folder_done => {
                folder_done = false;
                work.project_folders = None;
            }
        }
        work.write(data)?;
    }
    Ok(())
}

async fn mark(service: &dyn Service, run: &str, code: &str) -> bool {
    loop {
        match service.mark_done(run, code).await {
            Ok(found) => return found,
            Err(error) => {
                tracing::warn!(%error, code, "could not mark the restore to-do done; will retry");
                time::sleep(RETRY).await;
            }
        }
    }
}

#[cfg(test)]
mod tests;
