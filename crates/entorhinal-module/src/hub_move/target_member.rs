use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;

use crate::{
    hub_membership::peers::Callosum, log_client::SubcConnector, HandlerError, ProjectsHandler,
};

#[async_trait]
pub(crate) trait ComputerLabels: Send + Sync {
    async fn computer_name(&self, machine_id: &str) -> Option<String>;
}

pub(crate) struct CallosumLabels(pub Arc<SubcConnector>);

#[async_trait]
impl ComputerLabels for CallosumLabels {
    async fn computer_name(&self, machine_id: &str) -> Option<String> {
        Callosum::computer_name(&self.0, machine_id).await
    }
}

pub(super) async fn refusal(
    handler: &ProjectsHandler,
    machine_id: Option<String>,
    registry_name: Option<String>,
    local: bool,
) -> HandlerError {
    let name = match (registry_name, machine_id.as_deref()) {
        (None, Some(id)) if !local => handler.hub_move_peer_labels.computer_name(id).await,
        (name, _) => name,
    };
    let computer = name.as_deref().map_or_else(
        || "That computer".to_owned(),
        |name| format!("‹{}›", entorhinal_core::prompt_text::escape_untrusted(name)),
    );
    HandlerError {
        code: "target_not_joined".into(),
        message: if local {
            "This computer isn't in sync with your main computer yet. Sync it first.".into()
        } else {
            format!(
                "{computer} isn't in sync with your main computer yet. Sync it from that computer first."
            )
        },
        detail: machine_id.map(|id| json!({"machine_id": id, "name": name})),
    }
}
