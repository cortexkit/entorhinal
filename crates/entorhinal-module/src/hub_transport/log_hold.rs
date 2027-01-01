use serde_json::{json, Value};

use super::Gauges;
use crate::HandlerError;

pub(super) struct LogHold {
    pub(super) metric: Value,
    name: Option<String>,
}

impl Gauges {
    /// Report why the log tail is held, or clear it.
    pub(crate) fn set_log_hold(&self, error: Option<&HandlerError>) {
        self.set_named_log_hold(error, None);
    }

    pub(crate) fn set_named_log_hold(&self, error: Option<&HandlerError>, name: Option<String>) {
        let hold = error.and_then(|error| {
            let detail = error.detail.as_ref()?;
            let metric = match error.code.as_str() {
                "vouch_conflict" => json!({
                    "code": error.code,
                    "writer": detail["subject_box_id"],
                    "vouchers": detail["vouchers"],
                }),
                _ => json!({"code": error.code, "writer": detail["writer"]}),
            };
            Some(LogHold { metric, name })
        });
        *self.log_hold.write().unwrap() = hold;
    }

    pub(crate) fn writer_wait_summary(&self) -> Option<String> {
        let hold = self.log_hold.try_read().ok()?;
        let hold = hold
            .as_ref()
            .filter(|hold| hold.metric["code"] == "writer_unknown")?;
        Some(match &hold.name {
            Some(name) => format!("Waits for {name}: switch it on once, or remove it from your account."),
            None => "Waits for a computer that hasn't answered yet: switch on your other computers once.".into(),
        })
    }
}
