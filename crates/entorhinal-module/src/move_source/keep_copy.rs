//! Finish post-activation cleanup without handing off changed Engram chats.

use super::{AgentMove, DoorError, Failure, Plan, ReleaseOutcome, Source, Step};
use crate::{log_client::TransportError, participant_discovery::ParticipantDiscovery};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const CUT_OWNER: &str = "engram-cut-owner/v1";

pub(super) async fn supports_cut_owner(
    discovery: &dyn ParticipantDiscovery,
) -> Result<bool, TransportError> {
    Ok(discovery.catalog_list().await?.modules.iter().any(|entry| {
        entry.module_id == "engram"
            && entry.capabilities.as_ref().is_some_and(|capabilities| {
                capabilities.provides.iter().any(|name| name == CUT_OWNER)
            })
    }))
}

pub(super) fn changes_chats(code: &str) -> bool {
    matches!(
        code,
        "cut_end_mismatch" | "cut_digest_mismatch" | "cut_pending_handoff"
    )
}

pub(super) fn history_changed(error: &DoorError) -> bool {
    matches!(error, DoorError::Refused { code, .. } if changes_chats(code))
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    AbortMoveCut,
    ReleaseMoveCut,
    ReleaseArchiveCut,
    Released,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Recovery {
    phase: Phase,
    message: String,
}

pub(crate) fn show_fact(view: &mut Value, row: &AgentMove) {
    if matches!(row.step, Step::Released | Step::Done) {
        let recovery = &row.plan["_source"]["keep_copy"];
        if let Some(message) = recovery["message"]
            .as_str()
            .filter(|_| recovery["phase"] == "released")
        {
            view["kept_chat_copy"] = json!({"message": message});
        }
    }
}

impl Source {
    pub(super) async fn start_keep_copy(
        &self,
        row: &mut AgentMove,
        plan: &mut Plan,
        archive: bool,
    ) -> Result<(), Failure> {
        let agent_id = plan.agent_id.clone();
        let boxes = [plan.from.clone(), plan.to.clone()];
        let message = self
            .worker
            .sql(move |store| {
                let name = store
                    .agent_row(&agent_id)?
                    .map_or(agent_id, |agent| agent.name);
                let computers = store.member_names(&boxes)?;
                let source = computers[0].as_deref().unwrap_or("This computer");
                let location = if archive {
                    format!("{name} is archived.")
                } else {
                    let target = computers[1].as_deref().unwrap_or("the other computer");
                    format!("{name} lives on {target} now.")
                };
                Ok(format!(
                    "{location} {source} kept its own copy of the chats, because it had changed."
                ))
            })
            .await?;
        plan.source.keep_copy = Some(Recovery {
            phase: if archive {
                Phase::ReleaseArchiveCut
            } else {
                Phase::AbortMoveCut
            },
            message,
        });
        if !archive && plan.source.handoff_state.is_none() && plan.source.enforced.is_empty() {
            plan.source.release_holder_box = Some(plan.to.clone());
        }
        // Record the decision before touching the door again, including when
        // a reply is lost. No retry may switch back to destructive handoff.
        self.save(row, plan, false).await
    }

    pub(super) async fn finish_keep_copy(
        &self,
        row: &mut AgentMove,
        plan: &mut Plan,
    ) -> Result<(), Failure> {
        let phase = plan.source.keep_copy.as_ref().unwrap().phase;
        if phase == Phase::Released {
            return Ok(());
        }
        let archive = row.kind == Some(super::MoveKind::Archive);
        if archive != (phase == Phase::ReleaseArchiveCut) {
            return Err(Failure::new("cut.release", "plan_malformed"));
        }
        if phase == Phase::AbortMoveCut {
            self.abort_door_cut().await?;
            plan.source.keep_copy.as_mut().unwrap().phase = Phase::ReleaseMoveCut;
            self.save(row, plan, false).await?;
        }
        let reply = self
            .worker
            .door
            .release_with_copy(&self.door_cut(), archive)
            .await
            .map_err(|error| Failure::door("cut.release", error))?;
        let expected = if archive {
            ReleaseOutcome::Published
        } else {
            ReleaseOutcome::Aborted
        };
        if reply.outcome != expected {
            return Err(Failure::new("cut.release", "door_protocol"));
        }
        plan.source.keep_copy.as_mut().unwrap().phase = Phase::Released;
        self.save(row, plan, false).await
    }

    pub(super) async fn release_archive_door(
        &self,
        row: &mut AgentMove,
        plan: &mut Plan,
    ) -> Result<(), Failure> {
        if plan.source.keep_copy.is_some() {
            return self.finish_keep_copy(row, plan).await;
        }
        match self.worker.door.release(&self.door_cut()).await {
            Ok(reply) if reply.outcome == ReleaseOutcome::Published => Ok(()),
            Ok(_) => Err(Failure::new("cut.release", "door_protocol")),
            Err(error) => {
                if !history_changed(&error)
                    || !supports_cut_owner(self.worker.discovery.as_ref())
                        .await
                        .unwrap_or(false)
                {
                    return Err(Failure::door("cut.release", error));
                }
                // Abort on an archive would delete the only archive file.
                self.start_keep_copy(row, plan, true).await?;
                self.finish_keep_copy(row, plan).await
            }
        }
    }
}
