use tokio::time::Instant;

use super::{JoinWait, Reason};
use crate::HandlerError;

#[derive(Clone, Copy)]
pub(in crate::hub_join) enum Operation {
    Report,
    Apply,
}

impl Operation {
    fn method(self) -> &'static str {
        match self {
            Self::Report => crate::hub_join::REPORT,
            Self::Apply => crate::hub_join::APPLY,
        }
    }
}

#[derive(Default)]
pub(super) struct Refusals([Option<String>; 2]);

impl Refusals {
    fn changed(&mut self, operation: Operation, code: Option<&str>) -> bool {
        let last = &mut self.0[operation as usize];
        if last.as_deref() == code {
            return false;
        }
        *last = code.map(str::to_owned);
        code.is_some()
    }
}

pub(in crate::hub_join) struct Attempt<'a> {
    wait: &'a JoinWait,
    operation: Operation,
    received: Instant,
    pub(in crate::hub_join) step: &'static str,
    finished: bool,
}

impl<'a> Attempt<'a> {
    pub(in crate::hub_join) fn new(
        wait: &'a JoinWait,
        operation: Operation,
        received: Instant,
    ) -> Self {
        Self {
            wait,
            operation,
            received,
            step: "admission",
            finished: false,
        }
    }

    pub(in crate::hub_join) fn finish<T>(mut self, result: &Result<T, HandlerError>) {
        self.finished = true;
        let Some(error) = result.as_ref().err() else {
            self.wait
                .0
                .lock()
                .unwrap()
                .refusals
                .changed(self.operation, None);
            return;
        };
        let reason = Reason::error(error, self.step);
        self.log(&reason.code, reason.step);
    }

    fn log(&self, code: &str, reason: &str) {
        let mut state = self.wait.0.lock().unwrap();
        if state.refusals.changed(self.operation, Some(code)) {
            tracing::info!(target: "hub_join", method = self.operation.method(), step = self.step, reason, code,
                elapsed_ms = self.received.elapsed().as_millis() as u64, "hub join request did not complete");
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        // The RPC can be cancelled by its caller before a handler returns an
        // error. The last stage identifies where the server spent its time.
        if !self.finished && !std::thread::panicking() {
            self.log("request_cancelled", self.step);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_join_wait_reports_each_operation_code_change_once() {
        let mut last = Refusals::default();
        assert!(last.changed(Operation::Report, Some("join_keys_pending")));
        assert!(!last.changed(Operation::Report, Some("join_keys_pending")));
        assert!(last.changed(Operation::Apply, Some("join_keys_pending")));
        assert!(last.changed(Operation::Report, Some("hub_unavailable")));
        assert!(!last.changed(Operation::Report, None));
        assert!(last.changed(Operation::Report, Some("hub_unavailable")));
    }

    #[test]
    fn hub_join_wait_records_a_request_dropped_before_reply() {
        let wait = JoinWait::default();
        let mut attempt = Attempt::new(&wait, Operation::Report, Instant::now());
        attempt.step = "replay_review";
        drop(attempt);
        assert_eq!(
            wait.0.lock().unwrap().refusals.0[0].as_deref(),
            Some("request_cancelled")
        );
    }
}
