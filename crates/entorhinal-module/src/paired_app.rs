use crate::{archive_ops, move_admission, move_ops, RouteAdmission};
use subc_protocol::{scope::FederatedPeerClass, Principal};

pub(super) const FOLDER_WRITES: &[&str] = &["add_root", "remove_root"];

pub(super) fn is_write(method: &str) -> bool {
    FOLDER_WRITES.contains(&method)
        || matches!(
            method,
            move_admission::MOVE
                | move_ops::ABORT
                | archive_ops::ARCHIVE
                | archive_ops::ARCHIVE_CANCEL
        )
}

impl RouteAdmission {
    pub(super) fn paired_app_device(&self) -> Option<&str> {
        if !matches!(&self.principal, Some(Principal::Reserved { module_id }) if module_id == "callosum")
        {
            return None;
        }
        // The daemon attests the federated scope; the bind harness is not authority.
        let facts = self
            .scope
            .as_ref()
            .and_then(|scope| scope.attributes.federated.as_ref())
            .filter(|facts| facts.peer_class == FederatedPeerClass::App)?;
        Some(if facts.peer_name.is_empty() {
            &facts.peer_fingerprint
        } else {
            &facts.peer_name
        })
    }

    pub(super) fn paired_app_suffix(&self) -> String {
        self.paired_app_device()
            .map_or_else(String::new, |device| format!("; asked from ‹{device}›"))
    }
}
