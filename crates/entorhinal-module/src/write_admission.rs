use crate::{
    archive_ops, catalog_agent, catalog_install_target, catalog_use, claims, hub_leave, hub_move,
    hub_recovery, hub_residence, mail_assignments, member, move_admission, move_ops, permissions,
    role_leases, roles, sessions,
};

/// Writes that have their own route admission instead of the usual operator
/// or executive gate. For example, session operations check the daemon's
/// resolved provider, and use reports check the package owner's module id.
pub(super) const SELF_ADMITTED_METHODS: &[&str] = &[
    catalog_agent::ACK_ACTIVATION,
    catalog_install_target::SET,
    sessions::REGISTER_SESSION,
    sessions::END_SESSION,
    sessions::SET_SESSION_NETWORK,
    sessions::SET_DATA_REFS,
    claims::REFRESH,
    member::SET_NAME,
    roles::TAKE,
    role_leases::ACK,
    role_leases::RELEASE,
    role_leases::YIELD,
    hub_residence::TAKE,
    move_admission::MOVE,
    archive_ops::ARCHIVE,
    archive_ops::RESTORE,
    archive_ops::ARCHIVE_CANCEL,
    archive_ops::RESTORE_CANCEL,
    move_ops::ABORT,
    move_ops::SET_LID,
    permissions::REVOKE,
    catalog_use::SET,
    catalog_use::CLEAR,
    catalog_use::SYNC,
    hub_move::COMMITTED,
    hub_leave::PREPARE,
    hub_leave::FINALIZE,
    hub_leave::ABORT,
    hub_recovery::PUBLISH,
    mail_assignments::PREPARE,
    mail_assignments::COMMIT,
    mail_assignments::ACK,
];
