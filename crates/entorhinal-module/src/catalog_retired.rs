use serde_json::{json, Value};

use crate::{
    catalog_agent, catalog_app_install, catalog_install_target, catalog_ops, HandlerError,
};

pub(super) fn refusal(method: &str, params: &Value) -> Option<HandlerError> {
    let replacement = match method {
        catalog_app_install::APP_INSTALL => Some(catalog_install_target::SET),
        catalog_agent::AGENT_GENERATION => Some(catalog_install_target::GENERATION),
        catalog_agent::ACK_ACTIVATION
            if params.get("agent_id").is_some() || params["target"] == "agent" =>
        {
            Some(catalog_agent::ACK_ACTIVATION)
        }
        catalog_agent::REMOVE_PREVIEW => Some(catalog_install_target::remove::PREVIEW),
        catalog_agent::REMOVE => Some(catalog_install_target::remove::REMOVE),
        catalog_app_install::TRUST_PUBLISHER | catalog_ops::PUBLISHER_TRUST => None,
        _ => return None,
    };
    Some(HandlerError {
        code: "operation_retired".into(),
        message: format!("{method} is retired"),
        detail: Some(json!({"replacement":replacement})),
    })
}
