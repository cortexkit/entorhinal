use std::{sync::Mutex, time::Duration};

use async_trait::async_trait;
use entorhinal_core::mail_assignments::{
    history::{Press, Report},
    MailCommitReceipt, MailMutation, RuleChange,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::{CallError, CallOptions, CatalogList};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::{
    task::JoinHandle,
    time::{timeout, Instant},
};

use crate::{hub_write::HubSql, log_client::SubcConnector, HandlerError, ProjectsHandler};

use super::prepare::StoreReview;

const APPROVALS: &str = "cingulate";
const RETRY: Duration = Duration::from_secs(15);

pub(super) fn for_commit(
    receipt: &MailCommitReceipt,
    change: &MailMutation,
    rows: &StoreReview,
    rule_change: RuleChange,
    device: Option<&str>,
    verified: bool,
) -> Vec<Report> {
    let report = |press, agent_id: &str, assignment_id: &str| Report {
        id: receipt.request_id.clone(),
        at_ms: receipt.recorded_at_ms,
        press,
        agent_id: agent_id.into(),
        assignment_id: assignment_id.into(),
        address_count: 1,
        device: device.map(str::to_owned),
        verified,
    };
    let previous = |press| {
        rows.previous
            .as_ref()
            .map(|old| report(press, &old.agent_id, &old.assignment_id))
    };
    match change {
        MailMutation::Assign(row) => vec![report(Press::Assign, &row.agent_id, &row.assignment_id)],
        MailMutation::Move { assignment, .. } => previous(Press::MoveOut)
            .into_iter()
            .chain(std::iter::once(report(
                Press::MoveIn,
                &assignment.agent_id,
                &assignment.assignment_id,
            )))
            .collect(),
        MailMutation::Unassign { .. } => previous(Press::Remove).into_iter().collect(),
        MailMutation::EndAll {
            agent_id,
            assignments,
            ..
        } => assignments
            .iter()
            .map(|row| {
                let mut item = report(Press::Remove, agent_id, &row.assignment_id);
                // Approvals deduplicates removals by ID; each ended address must have its own.
                item.id = format!(
                    "{:x}",
                    Sha256::digest(json!([item.id, row.assignment_id]).to_string())
                );
                item
            })
            .collect(),
        MailMutation::Edit { .. } if rule_change == RuleChange::Wider => {
            previous(Press::Widen).into_iter().collect()
        }
        _ => Vec::new(),
    }
}

#[derive(Default)]
pub(super) struct History {
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ProjectsHandler {
    pub(super) fn start_mail_history(&self) {
        let mut task = self.mail.history.task.lock().unwrap();
        if task.is_some() {
            return;
        }
        let sql = self.mail_sql();
        let clock = self.clock;
        let client = SubcConnector::from_args(std::env::args_os());
        *task = Some(tokio::spawn(async move {
            while sql.available() {
                if drain(&sql, &client, clock()).await.is_err() {
                    tracing::debug!(target: "mail_history", "mail history outbox unavailable");
                }
                tokio::time::sleep(RETRY).await;
            }
        }));
    }

    pub(super) async fn stop_mail_history(&self) {
        let task = self.mail.history.task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Support {
    Ready,
    Unsupported,
    Unavailable,
}

pub(super) fn support(catalog: &CatalogList) -> Support {
    let Some(entry) = catalog
        .modules
        .iter()
        .find(|row| row.module_id == APPROVALS && row.is_running())
    else {
        return Support::Unavailable;
    };
    if entry.capabilities.as_ref().is_some_and(|caps| {
        ["history-given/v1", "history-removals/v1"]
            .into_iter()
            .all(|word| caps.provides.iter().any(|cap| cap == word))
    }) {
        Support::Ready
    } else {
        Support::Unsupported
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Delivery {
    Recorded,
    Invalid,
    Retry,
}

#[async_trait]
pub(super) trait Approvals: Send + Sync {
    async fn support(&self) -> Support;
    async fn report(&self, method: &'static str, params: Value) -> Delivery;
}

#[async_trait]
impl Approvals for SubcConnector {
    async fn support(&self) -> Support {
        #[cfg(test)]
        if crate::log_client::subc_connection_file(std::env::args_os()).is_none() {
            return Support::Unavailable;
        }
        let Ok(consumer) = self.consumer().await else {
            return Support::Unavailable;
        };
        consumer
            .catalog_list()
            .await
            .as_ref()
            .map_or(Support::Unavailable, support)
    }

    async fn report(&self, method: &'static str, params: Value) -> Delivery {
        let Ok(consumer) = self.consumer().await else {
            return Delivery::Retry;
        };
        let body = json!({"method":method,"params":params})
            .to_string()
            .into_bytes();
        let reply = consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: APPROVALS.into(),
                },
                BindIdentity::new("ck-entorhinal", "mail-history"),
                body,
                CallOptions::default(),
            )
            .await;
        match reply {
            Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
                Ok(reply) if reply["result"]["recorded"] == true => Delivery::Recorded,
                Ok(reply) if reply["error"]["code"] == "invalid_params" => Delivery::Invalid,
                _ => Delivery::Retry,
            },
            Err(CallError::Module(error)) if error.code == "invalid_params" => Delivery::Invalid,
            Err(_) => Delivery::Retry,
        }
    }
}

fn request(report: &Report) -> (&'static str, Value) {
    let mut by = match &report.device {
        Some(device) => json!({"place":"phone","device":device}),
        None => json!({"place":"this_computer"}),
    };
    if report.verified {
        by["verified"] = json!(true);
    }
    let pressed = match report.press {
        Press::Assign => "ability_on",
        Press::MoveIn | Press::MoveOut => "ability_changed",
        Press::Widen => "ability_widened",
        Press::Remove => "ability_off",
    };
    let label = match report.address_count {
        1 => "Mail: 1 address".to_owned(),
        count => format!("Mail: {count} addresses"),
    };
    let mut params = json!({
        "id":report.id, "scope":"all_computers", "pressed":pressed, "by":by,
        "rows":[{"id":report.assignment_id,"holder":{"kind":"agent","agent_id":report.agent_id},"scope_label":label}]
    });
    if report.press.given() {
        params["given_at_ms"] = json!(report.at_ms);
        ("permissions.report_given", params)
    } else {
        params["removed_at_ms"] = json!(report.at_ms);
        ("permissions.report_removed", params)
    }
}

pub(super) async fn drain(
    sql: &HubSql,
    approvals: &dyn Approvals,
    now: i64,
) -> Result<(), HandlerError> {
    let mut queued = sql
        .run(
            Instant::now() + super::BOUND,
            "mail_history_scan",
            move |store| Ok(store.pending_mail_history(now)?),
        )
        .await?;
    if queued.is_empty() {
        return Ok(());
    }
    let finished = match timeout(super::BOUND, approvals.support()).await {
        Ok(Support::Unsupported) => queued.len(),
        Ok(Support::Ready) => {
            let mut finished = 0;
            for report in &queued {
                let (method, params) = request(report);
                match timeout(super::BOUND, approvals.report(method, params)).await {
                    Ok(Delivery::Recorded) => (),
                    Ok(Delivery::Invalid) => {
                        tracing::warn!(target: "mail_history", module = APPROVALS, method, "mail history report refused")
                    }
                    Ok(Delivery::Retry) | Err(_) => {
                        tracing::debug!(target: "mail_history", module = APPROVALS, method, "mail history report deferred");
                        break;
                    }
                }
                finished += 1;
            }
            finished
        }
        Ok(Support::Unavailable) | Err(_) => 0,
    };
    if finished != 0 {
        queued.truncate(finished);
        sql.run(
            Instant::now() + super::BOUND,
            "mail_history_finish",
            move |store| Ok(store.finish_mail_history(&queued)?),
        )
        .await?;
    }
    Ok(())
}
