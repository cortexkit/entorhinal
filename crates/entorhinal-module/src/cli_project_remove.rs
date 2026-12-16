use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    placement_call_options, project_request_key, CallFailure, CliCaller, AGENT_WRITE_NOTICE,
    EXIT_TRANSPORT,
};
use crate::project_remove::{PROJECT, PROJECT_PREVIEW, WORKSPACE};

#[derive(Deserialize)]
struct Preview {
    project: Option<Card>,
    workspace: Option<Card>,
    shared: bool,
    computers: Vec<Computer>,
    effects: Vec<Effect>,
    plan_digest: String,
}

#[derive(Deserialize)]
struct Card {
    name: String,
}

#[derive(Deserialize)]
struct Computer {
    machine_id: String,
    name: Option<String>,
    folders: usize,
}

#[derive(Deserialize)]
struct Effect {
    code: String,
    count: Option<usize>,
}

impl Effect {
    fn words(&self) -> Result<String, (u8, String)> {
        let words = match (self.code.as_str(), self.count) {
            ("registration_removed", None) => "Remove the project registration.".into(),
            ("folders_kept", None) => "Keep all folders and files.".into(),
            ("workspace_kept", None) => "Keep the project's workspace.".into(),
            ("project_kind_cleared", None) => "Clear the project's kind.".into(),
            ("memory_pack_cleared", None) => "Clear the project's memory pack setting.".into(),
            ("catalog_uses_removed", Some(n)) => format!("Remove package usage records: {n}."),
            ("folder_approvals_removed", Some(n)) => {
                format!("Remove approvals for folders on this computer: {n}.")
            }
            ("project_expertise_cleared", None) => "Clear expertise saved for this project.".into(),
            ("retired_alfonsos_kept", Some(n)) => {
                format!("Keep records and history for retired Alfonsos: {n}.")
            }
            ("workspace_removed", None) => "Remove the workspace registration.".into(),
            ("projects_unplaced", Some(n)) => {
                format!("Keep these projects registered with no workspace: {n}.")
            }
            ("workspace_folder_kept", None) => "Keep the workspace folder and its files.".into(),
            ("workspace_folder_approval_removed", None) => {
                "Remove the workspace folder approval on this computer.".into()
            }
            ("workspace_expertise_cleared", None) => {
                "Clear expertise saved for this workspace.".into()
            }
            _ => {
                return Err((
                    EXIT_TRANSPORT,
                    format!("cannot describe removal effect {}", terminal(&self.code)),
                ))
            }
        };
        Ok(words)
    }
}

fn terminal(text: &str) -> String {
    text.chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect()
}

pub(super) async fn execute(
    caller: &impl CliCaller,
    method: &str,
    mut params: Value,
    output: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    let reply = caller
        .call(method, params.clone(), placement_call_options(method))
        .await
        .map_err(CallFailure::display)?;
    let preview: Preview = serde_json::from_value(reply)
        .map_err(|error| (EXIT_TRANSPORT, format!("decode removal preview: {error}")))?;
    let (kind, id, card, operation) = if method == PROJECT_PREVIEW {
        ("project", &params["project_id"], preview.project, PROJECT)
    } else {
        (
            "workspace",
            &params["workspace_id"],
            preview.workspace,
            WORKSPACE,
        )
    };
    let card = card.ok_or((
        EXIT_TRANSPORT,
        format!("removal preview omitted the {kind}"),
    ))?;
    let scope = if preview.shared {
        "every computer in the fleet"
    } else {
        "this computer only"
    };
    let mut lines = vec![format!(
        "Remove {kind} {} ({}): {scope}.",
        terminal(&card.name),
        terminal(id.as_str().unwrap_or(""))
    )];
    if preview.computers.is_empty() {
        lines.push("No computers report folders for this registration.".into());
    } else {
        lines.push("Computers:".into());
        for computer in preview.computers {
            let id = terminal(&computer.machine_id);
            let machine = computer
                .name
                .map_or(id.clone(), |name| format!("{} ({id})", terminal(&name)));
            let noun = if computer.folders == 1 {
                "folder"
            } else {
                "folders"
            };
            lines.push(format!("  {machine}: {} {noun}", computer.folders));
        }
    }
    for effect in preview.effects {
        lines.push(format!("  - {}", effect.words()?));
    }
    lines.push(AGENT_WRITE_NOTICE.into());
    writeln!(output, "{}", lines.join("\n"))
        .and_then(|()| output.flush())
        .map_err(|error| (EXIT_TRANSPORT, format!("write removal preview: {error}")))?;
    params["plan_digest"] = json!(preview.plan_digest);
    params["request_key"] = json!(project_request_key().map_err(|error| (EXIT_TRANSPORT, error))?);
    caller
        .call(operation, params, placement_call_options(operation))
        .await
        .map_err(CallFailure::display)
}
