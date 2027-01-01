use std::sync::Mutex;

use serde::Serialize;

use crate::HandlerError;

mod request;
pub(super) use request::{Attempt, Operation};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Reason {
    step: &'static str,
    code: String,
}

impl Reason {
    fn error(error: &HandlerError, fallback: &'static str) -> Self {
        let step = match error.code.as_str() {
            "join_keys_pending" | "epoch_key_unavailable" => "keys",
            "hub_not_ready" | "hub_unavailable" | "pending_writes" => "hub_catch_up",
            "join_archived_agents_present" | "join_agent_archived_in_fleet" => "archived_fonso",
            "vault_unavailable" | "fleet_wrap_refused" | "fleet_name_conflict" => "vault",
            _ => fallback,
        };
        Self {
            step,
            code: error.code.clone(),
        }
    }

    fn review() -> Self {
        Self {
            step: "report",
            code: "join_pending".into(),
        }
    }
}

#[derive(Default)]
pub(crate) struct JoinWait(Mutex<State>);

#[derive(Default)]
struct State {
    fetch: Option<Reason>,
    report: Option<Reason>,
    last: Option<Reason>,
    refusals: request::Refusals,
}

impl JoinWait {
    pub(crate) fn reset(&self, waiting: bool) {
        let mut state = self.0.lock().unwrap();
        *state = State {
            report: waiting.then(Reason::review),
            ..State::default()
        };
        state.publish();
    }

    pub(crate) fn fetch_result(&self, result: &Result<(), HandlerError>) {
        let mut state = self.0.lock().unwrap();
        if result.is_ok()
            && state.fetch.is_some()
            && state
                .report
                .as_ref()
                .is_some_and(|reason| reason.step == "keys")
        {
            state.report = Some(Reason::review());
        }
        state.fetch = result
            .as_ref()
            .err()
            .map(|error| Reason::error(error, "keys"));
        state.publish();
    }

    pub(crate) fn report_result<T>(&self, result: &Result<T, HandlerError>) {
        let mut state = self.0.lock().unwrap();
        state.report = Some(match result {
            Ok(_) => Reason {
                step: "report",
                code: "awaiting_confirmation".into(),
            },
            Err(error) => Reason::error(error, "report"),
        });
        state.publish();
    }

    pub(crate) fn current(&self) -> Option<Reason> {
        self.0.try_lock().ok()?.last.clone()
    }
}

impl State {
    fn publish(&mut self) {
        // A report can only say keys are pending while the fetch worker knows
        // which key or vault step actually failed. Keep the more specific reason.
        let report = self.report.as_ref();
        let reason = match report {
            Some(reason) if reason.step != "keys" && reason.code != "join_pending" => report,
            _ => self.fetch.as_ref().or(report),
        };
        if self.last.as_ref() != reason {
            if let Some(reason) = reason {
                tracing::info!(target: "hub_join", step = reason.step, code = reason.code, "hub join is waiting");
            }
            self.last = reason.cloned();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_join_wait_reports_the_actual_blocking_step() {
        let wait = JoinWait::default();
        wait.reset(true);
        assert_eq!(wait.current().unwrap().step, "report");
        wait.fetch_result(&Err(HandlerError::new("fleet_wrap_refused", "try again")));
        wait.report_result::<()>(&Err(crate::hub_join::keys_pending()));
        let reason = wait.current().unwrap();
        assert_eq!(
            (reason.step, reason.code.as_str()),
            ("vault", "fleet_wrap_refused")
        );
        wait.fetch_result(&Ok(()));
        assert_eq!(wait.current().unwrap().step, "report");
        wait.report_result::<()>(&Err(HandlerError::new(
            "join_agent_archived_in_fleet",
            "restore it",
        )));
        assert_eq!(wait.current().unwrap().step, "archived_fonso");
        wait.fetch_result(&Ok(()));
        assert_eq!(wait.current().unwrap().step, "archived_fonso");
        wait.reset(false);
        assert_eq!(wait.current(), None);
    }
}
