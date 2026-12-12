use crate::{archive_ops, move_admission, move_ops, RouteAdmission};
use subc_protocol::scope::FederatedPeerClass;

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
        self.paired_peer()
            .filter(|facts| facts.peer_class == FederatedPeerClass::App)
            .map(|facts| facts.peer_name.as_str())
    }

    pub(super) fn paired_app_suffix(&self) -> String {
        self.paired_app_device()
            .map_or_else(String::new, |device| format!("; asked from ‹{device}›"))
    }
}
