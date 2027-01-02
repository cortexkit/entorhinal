use std::path::{Path, PathBuf};

use cortexkit_causes::{Cause, Causes, Group, Value as CauseValue};
use cortexkit_restore::{
    answer::codes,
    folder::Handoff,
    plan::Plan,
    run::{HereReply, Step},
};
use entorhinal_core::store_restore::{
    inspect_store_path_readonly, OfflineStoreInspection, RestoreFleet,
};
use serde_json::json;

use super::{
    backup_error, backup_path, folder_error, joined_refusal, refused, require_same_folder,
    Decision, OfflineCall, MODULE_ID,
};
use crate::HandlerError;
use entorhinal_core::store_restore::OfflineHereInspection;

pub(super) struct PreparedBackup {
    pub handoff: Handoff,
    pub path: PathBuf,
    pub inspection: OfflineStoreInspection,
    pub digest: String,
}

impl PreparedBackup {
    pub(super) fn read(folder: &Path, verified: Option<(&Plan, &Step)>) -> Decision<Self> {
        if let Some((_, step)) = verified {
            require_same_folder(step.folder.as_deref(), folder)?;
            if step.document_sha256.is_none() {
                return Err(joined_refusal(codes::RUN_UNKNOWN, None));
            }
        }
        let handoff = Handoff::open(folder, MODULE_ID).map_err(folder_error)?;
        let digest = handoff.document_sha256().map_err(folder_error)?;
        if let Some((plan, step)) = verified {
            if step.document_sha256.as_deref() != Some(&digest) {
                return Err(refused(
                    codes::FOLDER_UNREADABLE,
                    "The backup document does not match the confirmed restore step.",
                ));
            }
            handoff.check_source(plan).map_err(|_| {
                refused(
                    codes::FOLDER_UNREADABLE,
                    "The backup source computer does not match the confirmed restore plan.",
                )
            })?;
        }
        handoff.verify().map_err(folder_error)?;
        let path = backup_path(&handoff)?;
        let inspection = inspect_store_path_readonly(&path).map_err(backup_error)?;
        Ok(Self {
            handoff,
            path,
            inspection,
            digest,
        })
    }

    pub(in crate::restore_cli) fn lost<'a>(&'a self, plan: Option<&'a Plan>) -> Option<&'a str> {
        plan.and_then(|plan| plan.lost.as_ref())
            .map(|lost| lost.machine_id.as_str())
            .or(self.inspection.fleet.origin.as_deref())
    }
}

const CONNECT_FIRST: &str = "connect_first";
const OTHER_GROUP: &str = "other_group";

#[derive(Debug)]
pub(crate) enum Placement {
    AlreadyCurrent,
    SameFleet,
    ReplaceStore,
    ConnectFirst(Vec<(String, Option<String>)>),
    OtherGroup,
}

pub(crate) const ALREADY_CURRENT: &str =
    "The Fonsos and projects on this computer are already up to date with your other computers.";

pub(crate) fn placement(
    backup: &RestoreFleet,
    here: Option<&RestoreFleet>,
    own: Option<&str>,
    lost: Option<&str>,
) -> Placement {
    let same_fleet = backup.id.is_some() && here.is_some_and(|here| here.id == backup.id);
    if own.is_some() && backup.origin.as_deref() == own {
        return if same_fleet {
            Placement::AlreadyCurrent
        } else if here.is_some_and(|here| has_peers(here, own.unwrap_or_default())) {
            Placement::OtherGroup
        } else {
            Placement::ReplaceStore
        };
    }
    if same_fleet {
        return Placement::SameFleet;
    }
    let peers: Vec<_> = backup
        .members
        .iter()
        .filter(|(id, _)| Some(id.as_str()) != backup.origin.as_deref().or(lost))
        .map(|(id, name)| (id.clone(), name.clone()))
        .collect();
    if !peers.is_empty() {
        Placement::ConnectFirst(peers)
    } else if here.is_some_and(|here| has_peers(here, own.unwrap_or_default())) {
        Placement::OtherGroup
    } else {
        Placement::ReplaceStore
    }
}

impl OfflineCall<'_> {
    pub(super) fn placement(
        &self,
        backup: &RestoreFleet,
        here: &OfflineHereInspection,
    ) -> Placement {
        offline_placement(backup, here, self.verified.map(|(plan, _)| plan))
    }
}

pub(super) fn offline_placement(
    backup: &RestoreFleet,
    here: &OfflineHereInspection,
    plan: Option<&Plan>,
) -> Placement {
    let here = match here {
        OfflineHereInspection::Joined { fleet, .. } => Some(fleet),
        _ => None,
    };
    let own = plan
        .map(|plan| plan.here.machine_id.as_str())
        .or_else(|| here.and_then(|fleet| fleet.origin.as_deref()));
    placement(
        backup,
        here,
        own,
        plan.and_then(|plan| plan.lost.as_ref().map(|lost| lost.machine_id.as_str())),
    )
}

pub(crate) fn has_peers(fleet: &RestoreFleet, own: &str) -> bool {
    fleet.members.keys().any(|id| id != own)
}

impl Placement {
    pub(crate) fn refusal(&self) -> Decision<()> {
        let (code, sentence) = match self {
            Self::ConnectFirst(peers) => (CONNECT_FIRST, connect_sentence(peers)),
            Self::OtherGroup => (OTHER_GROUP, "This computer shares with other computers, so this backup can't take its place here. Restore it on a computer that shares with no other.".to_owned()),
            _ => return Ok(()),
        };
        let mut cause = Cause::new(code, Group::OTHER);
        if let Self::ConnectFirst(peers) = self {
            // Readers build the sentence from the cause before they look at the
            // outer values, so the computer to connect with has to be named here.
            if let Some(name) = named(peers).next() {
                cause = cause.with_value("computer", CauseValue::String(name.into()));
            }
        }
        let causes = Causes::new(vec![cause]).expect("fixed restore cause");
        let mut answer = refused(code, &sentence).with_causes(&causes);
        if let Self::ConnectFirst(peers) = self {
            answer.extra.insert(
                "values".into(),
                json!({
                    "names": peers.iter().map(|(_, name)| name).collect::<Vec<_>>(),
                    "ids": peers.iter().map(|(id, _)| id).collect::<Vec<_>>(),
                }),
            );
        }
        Err(Box::new(answer))
    }

    fn admit_served(&self) -> Result<(), HandlerError> {
        if let Self::ReplaceStore = self {
            return Err(HandlerError::new(
                codes::IN_USE,
                "This backup has to be put in place while Fonsos and Projects is stopped.",
            ));
        }
        self.refusal().map_err(handler_refusal)
    }

    pub(crate) fn here_refusal(&self) -> Option<HereReply> {
        let mut answer = self.refusal().err()?;
        let values = match answer.extra.remove("values") {
            Some(serde_json::Value::Object(values)) => values.into_iter().collect(),
            _ => Default::default(),
        };
        let mut reply = HereReply::refused(answer.code, values);
        reply.extra = answer.extra;
        Some(reply)
    }
}

fn named(peers: &[(String, Option<String>)]) -> impl Iterator<Item = &str> {
    peers
        .iter()
        .filter_map(|(_, name)| name.as_deref().filter(|name| !name.trim().is_empty()))
}

fn connect_sentence(peers: &[(String, Option<String>)]) -> String {
    let names: Vec<_> = named(peers).collect();
    match names.as_slice() {
        [] => "First connect this computer with one that was in sync with the lost computer. Then start the restore again.".into(),
        [name] => format!("First connect this computer with ‹{name}›. Then start the restore again."),
        _ => {
            let mut list = names.iter().take(3).map(|name| format!("‹{name}›")).collect::<Vec<_>>().join(", ");
            if names.len() > 3 {
                list.push_str(&format!(" and {} more", names.len() - 3));
            }
            format!("First connect this computer with one of these: {list}. Then start the restore again.")
        }
    }
}

// Callers hold refusals boxed, as `Decision` does.
#[allow(clippy::boxed_local)]
fn handler_refusal(answer: Box<cortexkit_restore::answer::Answer>) -> HandlerError {
    let mut error = HandlerError::new(&answer.code, answer.sentence);
    if !answer.extra.is_empty() {
        error.detail = Some(json!(answer.extra));
    }
    error
}

impl crate::ProjectsHandler {
    pub(crate) async fn admit_restore_fleet(
        &self,
        plan: &Plan,
        step: &Step,
        deadline: tokio::time::Instant,
    ) -> Result<(OfflineStoreInspection, bool), HandlerError> {
        let folder = step.folder.clone().ok_or_else(|| {
            HandlerError::new(
                codes::RUN_UNKNOWN,
                "The confirmed restore step has no backup folder.",
            )
        })?;
        let (plan_for_read, step) = (plan.clone(), step.clone());
        let backup = tokio::time::timeout_at(
            deadline,
            tokio::task::spawn_blocking(move || {
                PreparedBackup::read(&folder, Some((&plan_for_read, &step)))
            }),
        )
        .await
        .map_err(|_| {
            HandlerError::new(
                codes::FOLDER_UNREADABLE,
                "The backup folder could not be read in time.",
            )
        })?
        .map_err(|_| {
            HandlerError::new(
                codes::FOLDER_UNREADABLE,
                "The backup folder could not be read.",
            )
        })?
        .map_err(handler_refusal)?;
        let here = self
            .served_hub_sql()
            .run(
                deadline,
                "restore_fleet",
                |store| Ok(store.restore_fleet()?),
            )
            .await?;
        let placement = placement(
            &backup.inspection.fleet,
            Some(&here),
            Some(&plan.here.machine_id),
            plan.lost.as_ref().map(|lost| lost.machine_id.as_str()),
        );
        placement.admit_served()?;
        Ok((
            backup.inspection,
            matches!(placement, Placement::AlreadyCurrent),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_cli_connect_first_caps_names_and_handles_missing_names() {
        let names = ["A", "B", "C", "D", "E"]
            .into_iter()
            .map(|name| (name.into(), Some(name.into())))
            .collect::<Vec<_>>();
        assert_eq!(connect_sentence(&names), "First connect this computer with one of these: ‹A›, ‹B›, ‹C› and 2 more. Then start the restore again.");
        assert_eq!(connect_sentence(&[("unknown".into(), None)]), "First connect this computer with one that was in sync with the lost computer. Then start the restore again.");
    }
}
