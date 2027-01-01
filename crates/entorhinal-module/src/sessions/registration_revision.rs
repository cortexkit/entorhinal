use super::{HandlerError, LivenessState, SessionKey};
use entorhinal_core::SessionBinding;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use std::sync::Mutex;

pub(crate) const CAPABILITY: &str = "agent-session-registration-revision/v1";

pub(super) fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<i64>, D::Error> {
    i64::deserialize(deserializer).map(Some)
}

pub(super) fn registration_reply(binding: SessionBinding) -> Result<Vec<u8>, HandlerError> {
    #[derive(Serialize)]
    struct Reply {
        #[serde(flatten)]
        binding: SessionBinding,
        registration_revision: i64,
    }
    crate::encode_result(Reply {
        registration_revision: binding.registration_revision,
        binding,
    })
}

// Core captures the committed row in the same transaction that detects a
// conflict. Only liveness comes from the module's current in-memory mirror.
pub(super) fn with_current_liveness(
    liveness: &Mutex<LivenessState>,
    mut error: HandlerError,
) -> HandlerError {
    if error.code == "registration_changed" {
        if let Some(current) = error
            .detail
            .as_mut()
            .and_then(|detail| detail.get_mut("current"))
            .filter(|row| row.is_object())
        {
            let state = liveness
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            current["liveness"] = json!(row_liveness(
                &state,
                current["harness"].as_str(),
                current["session"].as_str(),
                !current["ended_at_ms"].is_null(),
            ));
        }
    }
    error
}

pub(crate) fn row_liveness(
    state: &LivenessState,
    harness: Option<&str>,
    session: Option<&str>,
    ended: bool,
) -> &'static str {
    let mirrored = match (harness, session) {
        (Some(harness), Some(session)) => state.answer(&SessionKey::new(harness, session)).state,
        _ => "unknown",
    };
    if mirrored == "unknown" && ended {
        "gone"
    } else {
        mirrored
    }
}
