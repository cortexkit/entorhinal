//! Helpers for producing structured refusal and to-do causes.

use cortexkit_causes::{Cause, Group};
use serde_json::{json, Value};

/// Older records can hold names that cause values cannot carry as written.
/// Keep the record in the explanation without leaking controls into the UI.
pub fn fit_name(name: &str) -> String {
    name.chars()
        .take(cortexkit_causes::MAX_VALUE_TEXT_CHARS)
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect()
}

pub(crate) fn settings(code: &str) -> Cause {
    Cause::new(code, Group::SETTINGS).with_module("entorhinal")
}

/// A replacement refusal can keep the explanation but not the original code's fields.
pub(crate) fn causes_only(detail: Option<Value>) -> Option<Value> {
    let causes = detail?.as_object_mut()?.remove("causes")?;
    Some(json!({"causes": causes}))
}
