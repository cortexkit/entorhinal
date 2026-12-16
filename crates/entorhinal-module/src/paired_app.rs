use crate::{archive_ops, move_admission, move_ops, HandlerError, RouteAdmission};
use subc_protocol::scope::{FederatedPeerClass, ScopeKind};

pub(super) const PROJECT_WRITES: &[&str] = &[
    "add_root",
    "remove_root",
    "register",
    "assign_workspace",
    "set_workspace_root",
    crate::project_folder::ADD,
    crate::project_folder::CANCEL,
];

pub(super) const FOLDER_APPROVALS: &[&str] = &[
    "attach_root",
    "approve_root",
    "approve_root_checked",
    "approve_project",
    "approve_projects",
    crate::workspace_approval::APPROVE,
    crate::workspace_approval::APPROVE_CHECKED,
];

pub(super) fn is_write(method: &str) -> bool {
    PROJECT_WRITES.contains(&method)
        || FOLDER_APPROVALS.contains(&method)
        || matches!(
            method,
            move_admission::MOVE
                | move_ops::ABORT
                | archive_ops::ARCHIVE
                | archive_ops::ARCHIVE_CANCEL
        )
}

pub(super) fn asking_device_suffix(device: &str) -> String {
    format!("; asked from ‹{device}›")
}

/// Shortest prefix of `machine_id` that no other box id shares, at least 8
/// hex chars. Falls back to the full id when no shorter prefix is unique.
pub(super) fn shortest_unique_prefix(machine_id: &str, others: &[String]) -> String {
    let machine_id = machine_id.to_ascii_lowercase();
    let lowered: Vec<String> = others.iter().map(|s| s.to_ascii_lowercase()).collect();
    let max = machine_id.chars().count();
    let mut len = 8.min(max);
    while len <= max {
        let prefix: String = machine_id.chars().take(len).collect();
        if lowered.iter().all(|other| !other.starts_with(&prefix)) {
            return prefix;
        }
        len += 1;
    }
    machine_id
}

/// Inner computer label for `‹...›`: plain display name when no other known
/// fleet member shares it, otherwise `name · shortest-unique-prefix`.
pub(super) fn computer_label(
    display_name: &str,
    machine_id: &str,
    members: &[(String, Option<String>)],
) -> String {
    let name = display_name.trim();
    let namesakes = members.iter().any(|(box_id, other_name)| {
        !box_id.eq_ignore_ascii_case(machine_id)
            && other_name
                .as_deref()
                .is_some_and(|other| other.trim() == name)
    });
    if !namesakes {
        return name.to_owned();
    }
    let others: Vec<String> = members
        .iter()
        .filter(|(box_id, _)| !box_id.eq_ignore_ascii_case(machine_id))
        .map(|(box_id, _)| box_id.clone())
        .collect();
    let prefix = shortest_unique_prefix(machine_id, &others);
    format!("{name} · {prefix}")
}

/// Paired prompt suffix naming this computer and the asking device. When no
/// display name is known for this computer, falls back to naming only the
/// asking device so prompts keep working on unnamed machines.
pub(super) fn paired_suffix(device: &str, self_name: Option<&str>) -> String {
    match self_name {
        Some(name) if !name.trim().is_empty() => {
            format!("; on ‹{name}›, asked from ‹{device}›")
        }
        _ => asking_device_suffix(device),
    }
}

/// Paired suffix with namesake disambiguation, using the same fleet member
/// list `hub.members` reads. `members` holds `(box_id, display_name)` rows;
/// the caller ensures this computer is included when its box id is known.
pub(super) fn paired_suffix_for_members(
    device: &str,
    display_name: Option<&str>,
    machine_id: Option<&str>,
    members: &[(String, Option<String>)],
) -> String {
    let (Some(name), Some(box_id)) = (display_name, machine_id) else {
        return paired_suffix(device, display_name);
    };
    let name = name.trim();
    if name.is_empty() || box_id.trim().is_empty() {
        return asking_device_suffix(device);
    }
    let label = computer_label(name, box_id, members);
    format!("; on ‹{label}›, asked from ‹{device}›")
}

impl crate::ProjectsHandler {
    /// This computer's display name from the same member-name lookup that
    /// supplies `agent.where` holder names and `node.self`, if any is recorded.
    pub(super) fn self_display_name(&self) -> Option<String> {
        self.with_store(|store| store.node_self().map(|node| node.display_name))
            .ok()
            .flatten()
    }

    /// Paired suffix for an asking device, naming this computer when known.
    /// An empty device means no paired suffix. When another fleet member
    /// shares this computer's display name, the suffix disambiguates it with
    /// the shortest unique machine-id prefix (at least 8 hex), the same rule
    /// Desktop and the phone use.
    pub(super) fn paired_prompt_suffix(&self, device: Option<&str>) -> String {
        let Some(device) = device else {
            return String::new();
        };
        let display_name = self.self_display_name();
        let machine_id = self.health.origin.daemon_id().map(str::to_owned);
        let mut members = self
            .with_store(|store| store.fleet_computer_labels())
            .unwrap_or_default();
        if let Some(box_id) = machine_id.clone() {
            if !members
                .iter()
                .any(|(known, _)| known.eq_ignore_ascii_case(&box_id))
            {
                members.push((box_id, display_name.clone()));
            }
        }
        paired_suffix_for_members(
            device,
            display_name.as_deref(),
            machine_id.as_deref(),
            &members,
        )
    }
}

impl RouteAdmission {
    pub(super) fn admit_unpaired_assignment(&self, method: &str) -> Result<(), HandlerError> {
        // The local Prefrontal relay is allowed to assign workspaces. A
        // federated module cannot use that allowance to bypass confirmation.
        if method == "assign_workspace"
            && self.scope.as_ref().is_some_and(|scope| {
                scope.kind == ScopeKind::Federated || scope.attributes.federated.is_some()
            })
        {
            return Err(HandlerError::new(
                "write_not_permitted",
                "federated assign_workspace requires a paired desktop",
            ));
        }
        Ok(())
    }

    pub(super) fn paired_app_device(&self) -> Option<&str> {
        self.paired_peer()
            .filter(|facts| facts.peer_class == FederatedPeerClass::App)
            .map(|facts| facts.peer_name.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paired_suffix_names_this_computer_when_known() {
        assert_eq!(
            paired_suffix("Asking desktop", Some("Studio")),
            "; on ‹Studio›, asked from ‹Asking desktop›"
        );
    }

    #[test]
    fn paired_suffix_falls_back_without_a_known_name() {
        assert_eq!(
            paired_suffix("Asking desktop", None),
            "; asked from ‹Asking desktop›"
        );
        assert_eq!(
            paired_suffix("Asking desktop", Some("")),
            "; asked from ‹Asking desktop›"
        );
        assert_eq!(
            paired_suffix("Asking desktop", Some("   ")),
            "; asked from ‹Asking desktop›"
        );
    }

    #[test]
    fn paired_suffix_uses_plain_name_without_namesakes() {
        let members = vec![
            (
                "a1b2c3d4e5f60718293a4b5c6d7e8f90".to_owned(),
                Some("Studio".to_owned()),
            ),
            (
                "b1b2c3d4e5f60718293a4b5c6d7e8f91".to_owned(),
                Some("Field".to_owned()),
            ),
        ];
        assert_eq!(
            paired_suffix_for_members(
                "Asking desktop",
                Some("Studio"),
                Some("a1b2c3d4e5f60718293a4b5c6d7e8f90"),
                &members,
            ),
            "; on ‹Studio›, asked from ‹Asking desktop›"
        );
    }

    #[test]
    fn paired_suffix_disambiguates_namesakes_with_shortest_unique_prefix() {
        let this = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
        let other = "a1b2c3d4f5f60718293a4b5c6d7e8f91";
        let members = vec![
            (this.to_owned(), Some("MacBook Pro".to_owned())),
            (other.to_owned(), Some("MacBook Pro".to_owned())),
        ];
        // First 8 hex `a1b2c3d4` collide; the 9th (`e` vs `f`) disambiguates.
        assert_eq!(
            paired_suffix_for_members("Asking desktop", Some("MacBook Pro"), Some(this), &members,),
            "; on ‹MacBook Pro · a1b2c3d4e›, asked from ‹Asking desktop›"
        );
    }
}
