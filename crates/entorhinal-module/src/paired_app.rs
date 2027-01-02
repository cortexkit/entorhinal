use crate::{archive_ops, move_admission, move_ops, HandlerError, RouteAdmission};
use subc_protocol::scope::{FederatedPeerClass, ScopeKind};

pub(super) const PROJECT_WRITES: &[&str] = &[
    "add_root",
    "remove_root",
    "register",
    crate::register_many::METHOD,
    crate::relocate_root::METHOD,
    "assign_workspace",
    "set_workspace_root",
    crate::project_folder::ADD,
    crate::project_folder::CANCEL,
];

pub(super) const FOLDER_APPROVALS: &[&str] = &[
    "attach_root",
    "approve_root",
    "approve_root_confirmed",
    "approve_project",
    "approve_projects",
    crate::workspace_approval::APPROVE,
    crate::workspace_approval::APPROVE_CONFIRMED,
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
fn trim_name(name: &str) -> &str {
    name.trim_matches(|ch: char| {
        ch.is_whitespace() && !entorhinal_core::prompt_text::is_invisible(ch)
    })
}

pub(super) fn computer_label(
    display_name: &str,
    machine_id: &str,
    members: &[(String, Option<String>)],
) -> String {
    let name = trim_name(display_name);
    let namesakes = members.iter().any(|(box_id, other_name)| {
        !box_id.eq_ignore_ascii_case(machine_id)
            && other_name
                .as_deref()
                .is_some_and(|other| trim_name(other) == name)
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

/// Build the paired prompt suffix from the target computer's name and the
/// known `(box_id, display_name)` rows.
pub(super) fn paired_suffix_for_members(
    device: &str,
    display_name: Option<&str>,
    machine_id: Option<&str>,
    members: &[(String, Option<String>)],
) -> String {
    let target = paired_target_label(display_name, machine_id, members);
    use entorhinal_core::prompt_text::escape_verbatim_label as escape;
    paired_suffix(&escape(&target), &escape(device))
}

fn paired_target_label(
    display_name: Option<&str>,
    machine_id: Option<&str>,
    members: &[(String, Option<String>)],
) -> String {
    let name = display_name.map(trim_name).filter(|name| !name.is_empty());
    let machine_id = machine_id.filter(|id| !id.is_empty());
    match (name, machine_id) {
        (Some(name), Some(id)) => computer_label(name, id, members),
        (Some(name), None) => name.to_owned(),
        (None, Some(id)) => {
            let prefix: String = id.chars().take(8).map(|c| c.to_ascii_lowercase()).collect();
            format!("computer {prefix}")
        }
        // Older daemons can omit the machine id from HELLO_ACK.
        (None, None) => "this computer".to_owned(),
    }
}

pub(super) fn paired_suffix(target: &str, device: &str) -> String {
    format!("; on ‹{target}›, asked from ‹{device}›")
}

#[test]
fn prompt_text_paired_suffix_escapes_both_device_labels() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        r"; on ‹Sample Name›, asked from ‹Sample Name\u{203a}\›",
        |name| paired_suffix_for_members(&format!("{name}›\\"), Some(name), None, &[]),
    );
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
    /// Without an asking device there is no paired suffix. When another fleet member
    /// shares this computer's display name, the suffix disambiguates it with
    /// the shortest unique machine-id prefix (at least eight hex digits).
    pub(super) fn paired_prompt_suffix(&self, device: Option<&str>) -> String {
        let Some(device) = device else {
            return String::new();
        };
        use entorhinal_core::prompt_text::escape_verbatim_label as escape;
        paired_suffix(&escape(&self.paired_prompt_target()), &escape(device))
    }

    pub(super) fn paired_prompt_target(&self) -> String {
        let display_name = self.self_display_name();
        let members = self
            .with_store(|store| store.fleet_computer_labels())
            .unwrap_or_default();
        paired_target_label(
            display_name.as_deref(),
            self.health.origin.daemon_id(),
            &members,
        )
    }
}

impl RouteAdmission {
    pub(super) fn admit_move_preview(&self) -> Result<(), HandlerError> {
        use super::record_creation::ASSIGN;
        super::refuse_flow_write(ASSIGN, self.flow_id.as_deref())?;
        if self.paired_app_device().is_some() {
            return Ok(());
        }
        if self
            .paired_peer()
            .is_some_and(|peer| peer.peer_class == FederatedPeerClass::Phone)
        {
            return if self.claim_scope().is_none() {
                Ok(())
            } else {
                Err(HandlerError::new(
                    "caller_forbidden",
                    "project settings are not available on a claimed phone route",
                ))
            };
        }
        super::authorize_write(ASSIGN, self.principal.as_ref())?;
        self.admit_unpaired_assignment(ASSIGN)
    }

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

    /// Moves and ordinary move aborts can be confirmed from either paired device class.
    pub(super) fn paired_move_device(&self) -> Option<&str> {
        self.paired_peer()
            .filter(|facts| {
                matches!(
                    facts.peer_class,
                    FederatedPeerClass::App | FederatedPeerClass::Phone
                )
            })
            .map(|facts| facts.peer_name.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paired_suffix_names_this_computer_when_known() {
        assert_eq!(
            paired_suffix_for_members("Asking desktop", Some("Studio"), None, &[]),
            "; on ‹Studio›, asked from ‹Asking desktop›"
        );
    }

    #[test]
    fn paired_suffix_names_unnamed_computer_by_machine_id() {
        for name in [None, Some(""), Some("   ")] {
            assert_eq!(
                paired_suffix_for_members(
                    "Asking desktop",
                    name,
                    Some("A1b2c3d4e5f60718293a4b5c6d7e8f90"),
                    &[],
                ),
                "; on ‹computer a1b2c3d4›, asked from ‹Asking desktop›"
            );
        }
    }

    #[test]
    fn paired_suffix_without_machine_identity_still_names_the_target() {
        assert_eq!(
            paired_suffix_for_members("Asking desktop", None, None, &[]),
            "; on ‹this computer›, asked from ‹Asking desktop›"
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

    #[test]
    fn paired_prompt_suffix_disambiguates_native_hub_namesakes_without_member_box() {
        let this = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
        let other = "a1b2c3d4f5f60718293a4b5c6d7e8f91";
        let (_dir, descriptor) = crate::tests::scratch_descriptor("paired-suffix-native-hub");
        let handler = crate::ProjectsHandler::with_runtime(this.into(), || 700);
        let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
        store.learn_verified_self_author(this, 700).unwrap();
        store
            .apply_entry("fixture.seed_names", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO member_name VALUES(?1,'MacBook Pro'),(?2,'MacBook Pro')",
                    [this, other],
                )?;
                Ok(())
            })
            .unwrap();
        handler.health.origin.set_daemon(Some(this.into()));
        handler.health.origin.check(&store).unwrap();
        *handler.store.lock().unwrap() = Some(store);
        handler
            .health
            .store_ready
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            handler.paired_prompt_suffix(Some("Asking desktop")),
            "; on ‹MacBook Pro · a1b2c3d4e›, asked from ‹Asking desktop›"
        );
    }
}
