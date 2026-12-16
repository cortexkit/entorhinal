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
    "approve_project",
    "approve_projects",
    crate::workspace_approval::APPROVE,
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

    pub(super) fn paired_app_suffix(&self) -> String {
        self.paired_app_device()
            .map_or_else(String::new, asking_device_suffix)
    }
}
