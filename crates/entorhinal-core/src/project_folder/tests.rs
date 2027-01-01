use super::*;
use crate::{
    mutations::tests::{seed_project_without_local_checkout, Fixture},
    workspace_approval::{WorkspaceRootPrecheck, WorkspaceRootWrite},
    CreateWorkspaceRequest, SetWorkspaceRootRequest,
};

#[test]
fn project_folder_destination_refuses_an_owned_root_key_before_clone() {
    let f = Fixture::new("folder-root-key");
    let store = &f.store;
    let writer = store.with_principal("direct");
    writer
        .create_workspace_at(
            CreateWorkspaceRequest {
                workspace_id: "studio".into(),
                name: "Studio".into(),
            },
            1,
        )
        .unwrap();
    let write = WorkspaceRootWrite::Set(SetWorkspaceRootRequest {
        workspace_id: "studio".into(),
        root: Some(f.dir("workspace")),
        ..Default::default()
    });
    let WorkspaceRootPrecheck::Ready(plan) = write.precheck(store).unwrap() else {
        panic!("a new workspace folder must be eligible for approval");
    };
    write.commit(&writer, &plan, 2).unwrap();
    let key = RootKey {
        kind: "remote".into(),
        root_key: "owner/repo".into(),
    };
    assert!(store
        .project_folder_destination(Some("studio"), None, &key)
        .is_ok());

    seed_project_without_local_checkout(store, "pj-owner", "Owner", None);
    store.db.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO project_root_key(project_id,kind,root_key,created_at) VALUES('pj-owner',?1,?2,3)", params![key.kind, key.root_key])
    }).unwrap();

    let error = store
        .project_folder_destination(Some("studio"), None, &key)
        .unwrap_err();
    assert!(
        matches!(error, RegistryError::Domain { ref code, ref message, detail: None }
        if code == "root_key_exists" && message == "Another project already uses this repository or folder name."),
        "{error:?}"
    );
}
