//! The operations a paired computer or phone may call, with the words Connected
//! Devices shows for them.

use crate::{
    archive_ops, archive_targets, catalog_auto_updates, catalog_install_target, catalog_installed,
    catalog_poll, catalog_publish, current_sessions, folder_presence, mail_assignments,
    move_admission, move_ops, project_folder, project_pack, project_remove, record_creation,
    register_many, relocate_root, watches, workspace_approval,
};

/// Audience and customer-facing labels for one entry in `PHONE_OPERATIONS`.
/// Stored as the second tuple element so each `PHONE_OPERATIONS` entry stays
/// a 2-tuple for callers that only read the operation name.
pub(super) struct PhoneOperationDetails {
    pub(super) audience: &'static [&'static str],
    pub(super) title: &'static str,
    pub(super) description: &'static str,
}

/// Management operations a paired phone (`phone`) or a desktop app paired to
/// another computer (`app`) may call. Each name must be an operation this
/// module serves. Titles and descriptions are customer-facing labels shown
/// where paired devices grant access to these operations.
pub(super) const PHONE_OPERATIONS: &[(&str, PhoneOperationDetails)] = &[
    (
        "add_root",
        PhoneOperationDetails {
            audience: &["app"],
            title: "Add a root folder",
            description: "Add and approve after Verify it's you.",
        },
    ),
    (
        record_creation::ASSIGN,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Assign a project to a workspace",
            description: "Move after Verify it's you.",
        },
    ),
    (
        record_creation::MOVE_PREVIEW,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Preview a project move",
            description: "See who moves and which reporting links end.",
        },
    ),
    (
        archive_ops::ARCHIVE,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Archive a Fonso",
            description: "Archive a Fonso here once its current turn finishes.",
        },
    ),
    (
        archive_ops::ARCHIVE_CANCEL,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Cancel a Fonso archive",
            description: "Cancel a local archive before its data move starts.",
        },
    ),
    (
        archive_ops::ARCHIVE_STATUS,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Check Fonso archive progress",
            description: "Read local archive status and progress.",
        },
    ),
    (
        archive_targets::METHOD,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List computers for an archived Fonso",
            description: "See where an archive made here can be restored.",
        },
    ),
    (
        watches::ARCHIVE,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Follow Fonso archive progress",
            description: "Follow a local archive live until it ends.",
        },
    ),
    (
        archive_ops::ARCHIVES,
        PhoneOperationDetails {
            audience: &["app"],
            title: "List Fonso archives and restores",
            description: "List open and the last 32 finished local archives and restores.",
        },
    ),
    (
        "agent.avatar_read",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "View Fonso avatars",
            description: "Read profile pictures for up to 64 Fonsos at once.",
        },
    ),
    (
        "agent.fleet_identity",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "List Fonsos and their placement",
            description: "List active Fonsos with project and workspace placement.",
        },
    ),
    (
        "agent.fleet_identity_watch",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Follow Fonso list changes",
            description: "Follow Fonso list and placement changes live.",
        },
    ),
    (
        "agent.for_session",
        PhoneOperationDetails {
            audience: &["app"],
            title: "Find the Fonso for a session",
            description: "Look up the Fonso and reference of a session id.",
        },
    ),
    (
        move_admission::MOVE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Move a Fonso to another computer",
            description: "Move an idle Fonso from this computer to another.",
        },
    ),
    (
        move_ops::ABORT,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Cancel a Fonso move",
            description: "Cancel a move before it is final and clear its temporary state.",
        },
    ),
    (
        move_ops::STATUS,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Check a Fonso move",
            description: "Read the progress, holds, and warnings of a move.",
        },
    ),
    (
        move_ops::MOVES,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List recent Fonso moves",
            description: "List open moves and the last 32 finished ones.",
        },
    ),
    (
        "agent.session_for_harness",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Find a Fonso by session id",
            description: "Find a session's Fonso, folder, and network access history.",
        },
    ),
    (
        "agent.sessions",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List a Fonso's sessions",
            description: "List recent sessions with activity and network access.",
        },
    ),
    (
        "agent.sessions_watch",
        PhoneOperationDetails {
            audience: &["app"],
            title: "Follow a Fonso's session changes",
            description: "Follow session binding changes and moves live.",
        },
    ),
    (
        current_sessions::QUERY,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List current Fonso chats",
            description: "List the current chats held on this computer.",
        },
    ),
    (
        current_sessions::WATCH,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Follow current Fonso chats",
            description: "Follow changes to this computer's list of current chats.",
        },
    ),
    (
        "agent.where",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Find where a Fonso is running",
            description: "See which computer holds a Fonso, if it is known.",
        },
    ),
    (
        "agent.where_many",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Find where several Fonsos are",
            description: "See which computers hold up to 64 Fonsos.",
        },
    ),
    (
        "agent.where_watch",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Follow Fonso locations",
            description: "Follow changes to which computers hold your Fonsos.",
        },
    ),
    (
        "approve_project",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Approve a project",
            description: "Approve all its folders after Verify it's you.",
        },
    ),
    (
        "approve_projects",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Approve several projects",
            description: "Up to 100 projects with one Verify it's you.",
        },
    ),
    (
        "approve_root",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Approve a project folder",
            description: "Verify it's you, then let Fonsos work on their own there.",
        },
    ),
    (
        "approve_root_confirmed",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Confirm and approve a project folder",
            description: "If unchanged, approve after Verify it's you.",
        },
    ),
    (
        workspace_approval::APPROVE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Approve a workspace folder",
            description: "Approve after Verify it's you.",
        },
    ),
    (
        workspace_approval::APPROVE_CONFIRMED,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Confirm and approve a workspace folder",
            description: "If unchanged, approve after Verify it's you.",
        },
    ),
    (
        "attach_root",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Attach a folder to a project",
            description: "Approve the folder after Verify it's you.",
        },
    ),
    (
        catalog_install_target::SET,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Add, remove, or update packages",
            description: "Change local packages after Verify it's you.",
        },
    ),
    (
        catalog_install_target::UPDATE_PREVIEW,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Preview package updates",
            description: "See verified file changes and affected package usage.",
        },
    ),
    (
        catalog_installed::METHOD,
        PhoneOperationDetails {
            audience: &["app", "phone", "simulator"],
            title: "List installed packages",
            description: "List local packages and the Fonsos that use them.",
        },
    ),
    (
        catalog_auto_updates::SET,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Turn automatic package updates on or off",
            description: "Change fleet-wide package auto-updates after Verify it's you.",
        },
    ),
    (
        catalog_poll::CHECK_UPDATES,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Check for package updates",
            description: "Start or join a local check for installable updates.",
        },
    ),
    (
        catalog_install_target::review_v2::APPLY,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Apply a reviewed package change",
            description: "Apply a reviewed package change after Verify it's you.",
        },
    ),
    (
        catalog_install_target::review_v2::APPLY_CHECKED,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Apply a reviewed install or update",
            description: "Apply a reviewed install or update after Verify it's you.",
        },
    ),
    (
        catalog_install_target::review_v2::COMPARE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Compare files in a package review",
            description: "Compare verified files across the two reviewed versions.",
        },
    ),
    (
        catalog_install_target::review_v2::GET,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Read a package review",
            description: "Read a saved install or update review by ID.",
        },
    ),
    (
        catalog_install_target::review_v2::PICKED_GRANTS,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Read the permissions to sign",
            description: "Read the selected permissions ready to sign.",
        },
    ),
    (
        catalog_install_target::review_v2::PREPARE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Prepare a package review",
            description: "Review a proposed package install, update, or removal.",
        },
    ),
    (
        catalog_install_target::review_v2::SOURCE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Read a script in a package review",
            description: "Inspect a reviewed script before applying it.",
        },
    ),
    (
        catalog_install_target::review_v2::STATUS,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Check a package review result",
            description: "Read the apply result by request key or review ID.",
        },
    ),
    (
        catalog_publish::PREVIEW_RELEASE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Preview a package release",
            description: "Pack and check package folders on this computer to preview a release.",
        },
    ),
    (
        catalog_publish::PUBLISH_RELEASE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Publish a package release",
            description: "Sign and upload a previewed release after Verify it's you.",
        },
    ),
    (
        catalog_publish::PUBLISHABLE_SCOPES,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List publisher scopes you can use",
            description: "List scopes you can publish to from this computer.",
        },
    ),
    (
        watches::CATALOG_INSTALLED,
        PhoneOperationDetails {
            audience: &["app", "phone", "simulator"],
            title: "Follow installed package changes",
            description: "Follow local package changes live.",
        },
    ),
    (
        "enumerate",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List projects and workspaces",
            description: "See placements and tags.",
        },
    ),
    (
        folder_presence::METHOD,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List computers with project folders",
            description: "Includes workspace folders.",
        },
    ),
    (
        watches::COMPUTER_STATE,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Follow this computer's status",
            description: "See when this computer goes out of sync or its Fonsos rest.",
        },
    ),
    (
        watches::PROJECT_COMPUTERS,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Follow project computer changes",
            description: "Live updates on workspace computers too.",
        },
    ),
    (
        mail_assignments::READ,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "See which mail a Fonso reads",
            description: "See assigned addresses and whether the mail limit is confirmed.",
        },
    ),
    (
        mail_assignments::WATCH,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Keep the Mail page up to date",
            description: "Follow changes to assigned addresses and mail limits.",
        },
    ),
    (
        mail_assignments::PREPARE,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Review a change to assigned mail",
            description: "See what a proposed mail change would do before saving it.",
        },
    ),
    (
        mail_assignments::COMMIT,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Change which mail a Fonso reads",
            description: "Save a reviewed mail change, with Verify it's you when needed.",
        },
    ),
    (
        mail_assignments::RESULT,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Check whether a mail change was saved",
            description: "See what happened to a mail change started by this phone.",
        },
    ),
    (
        project_folder::ADD,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Create or clone a project folder",
            description: "In an approved workspace, after Verify it's you.",
        },
    ),
    (
        project_folder::JOB,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Check a project folder task",
            description: "See the progress and result.",
        },
    ),
    (
        project_folder::WATCH,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Follow project folder tasks",
            description: "Live updates on this computer.",
        },
    ),
    (
        project_folder::CANCEL,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Cancel a project folder task",
            description: "Stop the task and clear temporary files.",
        },
    ),
    (
        project_pack::CLEAR,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Clear a project's memory pack",
            description: "Clear the record after Verify it's you.",
        },
    ),
    (
        "project.get_domain",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Read a project's kind",
            description: "See its kind, if set.",
        },
    ),
    (
        "project.get_pack",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Read a project's memory pack",
            description: "See if the pack is available here.",
        },
    ),
    (
        "project.kinds",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "List project kinds",
            description: "Includes default memory packs.",
        },
    ),
    (
        project_pack::PREVIEW,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Preview a memory pack change",
            description: "See how many memories upkeep would skip.",
        },
    ),
    (
        "project.set_domain",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Set a project's kind",
            description: "Set or clear it after Verify it's you.",
        },
    ),
    (
        project_pack::SET,
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Set a project's memory pack",
            description: "Set an installed pack after Verify it's you.",
        },
    ),
    (
        project_remove::PROJECT_PREVIEW,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Preview removing a project",
            description: "Review project removal and data choices without deleting files.",
        },
    ),
    (
        project_remove::WORKSPACE_PREVIEW,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Preview removing a workspace",
            description: "Review workspace removal while keeping projects and files.",
        },
    ),
    (
        project_remove::PROJECT,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Remove a project registration",
            description: "Unregister a project without deleting its files or folders.",
        },
    ),
    (
        project_remove::WORKSPACE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Remove a workspace",
            description: "Remove a reviewed workspace, keeping projects and files.",
        },
    ),
    (
        project_remove::MERGE_PREVIEW,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Preview merging two projects",
            description: "Review a project merge and folder changes without moving files.",
        },
    ),
    (
        project_remove::MERGE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Merge two projects",
            description: "Merge a previewed project into another; folders and files stay.",
        },
    ),
    (
        project_remove::REMOVED,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "List removed projects",
            description: "List removed projects with their last names and times.",
        },
    ),
    (
        project_remove::RECEIPT,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Read a project removal receipt",
            description: "Read a past removal's result and choices by ID.",
        },
    ),
    (
        project_remove::RECEIPTS,
        PhoneOperationDetails {
            audience: &["app"],
            title: "List project removal receipts",
            description: "List removal outcomes, optionally for one project.",
        },
    ),
    (
        "register",
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Register a project",
            description: "Create a project after Verify it's you, from a phone without folders.",
        },
    ),
    (
        record_creation::WORKSPACE,
        PhoneOperationDetails {
            audience: &["app", "phone"],
            title: "Create a workspace",
            description: "Create a named workspace after Verify it's you.",
        },
    ),
    (
        register_many::METHOD,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Register several projects",
            description: "Register up to 200 projects with one Verify it's you.",
        },
    ),
    (
        relocate_root::METHOD,
        PhoneOperationDetails {
            audience: &["app"],
            title: "Locate a moved project folder",
            description: "Replace and approve a project's folder after Verify it's you.",
        },
    ),
    (
        "remove_root",
        PhoneOperationDetails {
            audience: &["app"],
            title: "Remove a root folder",
            description: "Take a root folder out of a project. Its files stay.",
        },
    ),
    (
        "resolve",
        PhoneOperationDetails {
            audience: &["app"],
            title: "Find the project for a folder",
            description: "Find which project and root contain a folder.",
        },
    ),
    (
        "set_workspace_root",
        PhoneOperationDetails {
            audience: &["app"],
            title: "Set a workspace's root folder",
            description: "Set and approve a workspace's folder, or clear it.",
        },
    ),
    (
        "user.get",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Read your profile and preferences",
            description: "Read your shared profile and project or workspace expertise.",
        },
    ),
    (
        "user.set",
        PhoneOperationDetails {
            audience: &["phone"],
            title: "Update your profile",
            description: "Share your name, pronouns, time zone or expertise with your Fonsos.",
        },
    ),
];
