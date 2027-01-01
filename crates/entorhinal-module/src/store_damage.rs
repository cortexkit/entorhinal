use serde_json::json;

use crate::{HandlerError, MODULE_ID};

pub(super) use entorhinal_core::store_damage::CODE;
pub(super) const SUMMARY: &str = "Fonsos and Projects' store failed its integrity check. Leave the folder as it is and send a report with `ck doctor --issue`.";

pub(super) fn causes() -> serde_json::Value {
    json!([entorhinal_core::store_damage::cause(MODULE_ID)])
}

pub(super) fn refusal() -> HandlerError {
    HandlerError {
        code: CODE.into(),
        message: SUMMARY.into(),
        detail: Some(json!({"causes": causes(), "retryable": false})),
    }
}

pub(super) fn control_refusal() -> subc_protocol::ErrorBody {
    subc_protocol::ErrorBody::new(CODE, SUMMARY)
        .with_detail(json!({"causes": causes(), "retryable": false}))
}

pub(super) fn unreadable_here() -> Result<Vec<u8>, HandlerError> {
    use cortexkit_restore::{answer::HereNow, run::HereReply};
    crate::encode_result(HereReply::rows(vec![HereNow::unreadable_store()]))
}

pub(super) fn needs_store(method: &str) -> bool {
    !matches!(
        method,
        crate::restore_ops::HERE | "agent_data.describe" | crate::fleet_epoch_current::METHOD
    )
}
