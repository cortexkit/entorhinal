use super::*;
use crate::mutations::tests::{code, register, result, Fixture};
use crate::{implicit_project_id, AddRootRequest, RegisterRequest, UpgradeImplicitRequest};
use std::{fs, sync::atomic::Ordering};

fn ensure(f: &Fixture, root: &str, opened: bool, now: i64) -> EnsureUnmanagedReply {
    f.store
        .ensure_unmanaged_with(root, opened, now, ExcludedPaths::default)
        .unwrap()
}

fn resolve(f: &Fixture, root: &str, include: bool) -> ResolveReply {
    f.store.resolve_with_options(root, None, include).unwrap()
}

fn times(f: &Fixture, id: &str) -> (i64, Option<i64>) {
    f.store
        .read(|conn| {
            conn.query_row(
                "SELECT created_at_ms, opened_at_ms FROM unmanaged_project WHERE project_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap()
}

#[test]
fn unmanaged_exclusions_precede_existing_managed_and_unmanaged_matches() {
    let f = Fixture::new("unmanaged-excluded");
    let home = f.dir("home");
    let home_child = f.dir("home/allowed");
    let temp = f.dir("temp");
    let temp_child = f.dir("temp/child");
    let fs_root = Path::new(&home)
        .ancestors()
        .last()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    register(&f, "pj-home", home.clone());
    ensure(&f, &temp_child, false, 1);
    let fixture_home = home.clone();
    let fixture_temp = temp.clone();
    let exclusions = move || ExcludedPaths {
        home: Some(fixture_home.into()),
        temp: vec![fixture_temp.into()],
    };
    for (path, reason) in [
        (fs_root, "filesystem_root"),
        (home, "home"),
        (temp_child, "temp"),
        (temp, "temp"),
    ] {
        let error = f
            .store
            .ensure_unmanaged_with(&path, true, 2, exclusions.clone())
            .unwrap_err();
        let RegistryError::Domain { code, detail, .. } = error else {
            panic!("{error:?}")
        };
        assert_eq!(code, "unmanaged_folder_excluded");
        assert_eq!(detail, Some(json!({"reason":reason})));
    }
    assert_eq!(
        f.store
            .ensure_unmanaged_with(&home_child, false, 2, exclusions)
            .unwrap()
            .project_id,
        "pj-home"
    );
}

#[test]
fn unmanaged_id_mint_skips_managed_alias_removed_and_unmanaged_ids() {
    let mut f = Fixture::new("unmanaged-id-collision");
    f.store.use_sequential_ids();
    register(&f, "pj-0000000000000001", f.dir("registered"));
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "
        INSERT INTO project_alias VALUES('pj-0000000000000002','pj-0000000000000001',1);
        INSERT INTO removed_project VALUES('pj-0000000000000003','old',1);
        INSERT INTO unmanaged_project VALUES('pj-0000000000000004','/old',1,NULL);
    ",
            )
        })
        .unwrap();
    let new = ensure(&f, &f.dir("new"), false, 1);
    assert_eq!(new.project_id, "pj-0000000000000005");
}

#[test]
fn unmanaged_promotion_adopts_the_id_without_inheriting_approval() {
    let f = Fixture::new("unmanaged-promote");
    let root = f.dir("repo");
    let child = f.dir("repo/subdir");
    let first = ensure(&f, &root, true, 1);
    let id = first.project_id;
    let request = RegisterRequest {
        roots: vec![root.clone()],
        name: "Promoted".into(),
        ..Default::default()
    };
    assert_eq!(result(&f.store.register(request).unwrap())["projectId"], id);
    assert!(f.store.unmanaged_root(&id).unwrap().root.is_none());
    let managed = resolve(&f, &child, true);
    assert_eq!(managed.project_id, id);
    assert!(managed.unmanaged.is_none());
    assert_eq!(
        managed.root_fields.unwrap().root_records[0].approval.state,
        "unapproved"
    );
    let reply = ensure(&f, &child, true, 2);
    assert_eq!(
        (reply.project_id, reply.path, reply.unmanaged, reply.created),
        (id.clone(), root.clone(), false, false)
    );
    assert!(f.store.verify().unwrap().ok);
    assert!(f.store.rebuild().unwrap().replay.ok);
    assert_eq!(resolve(&f, &root, true).project_id, id);
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn unmanaged_conflict_is_atomic_and_explicit_registration_supersedes_rows() {
    let f = Fixture::new("unmanaged-conflict");
    let left = f.dir("left");
    let right = f.dir("right");
    let l = ensure(&f, &left, false, 1).project_id;
    let r = ensure(&f, &right, false, 1).project_id;
    let request = RegisterRequest {
        roots: vec![left, right],
        name: "Both".into(),
        ..Default::default()
    };
    let generation = f.store.generation().unwrap();
    code(
        f.store.register(request.clone()).unwrap_err(),
        "project_conflict",
    );
    assert_eq!(f.store.generation().unwrap(), generation);
    assert!(f.store.unmanaged_root(&l).unwrap().unmanaged);
    assert!(f.store.unmanaged_root(&r).unwrap().unmanaged);
    f.store
        .register(RegisterRequest {
            project_id: Some("pj-explicit".into()),
            ..request
        })
        .unwrap();
    assert!(!f.store.unmanaged_root(&l).unwrap().unmanaged);
    assert!(!f.store.unmanaged_root(&r).unwrap().unmanaged);
}

#[test]
fn unmanaged_add_root_and_upgrade_supersede_exact_roots() {
    let f = Fixture::new("unmanaged-managed-writes");
    register(&f, "pj-managed", f.dir("registered"));
    let other = f.dir("other");
    let other_id = ensure(&f, &other, false, 1).project_id;
    f.store
        .add_root(AddRootRequest {
            project_id: "pj-managed".into(),
            root: other,
            ..Default::default()
        })
        .unwrap();
    assert!(!f.store.unmanaged_root(&other_id).unwrap().unmanaged);
    let upgrade = f.dir("upgrade");
    let upgrade_id = ensure(&f, &upgrade, false, 1).project_id;
    f.store
        .upgrade_implicit(UpgradeImplicitRequest {
            implicit_id: implicit_project_id(&upgrade),
            name: "Upgraded".into(),
            roots: vec![upgrade],
            ..Default::default()
        })
        .unwrap();
    assert!(!f.store.unmanaged_root(&upgrade_id).unwrap().unmanaged);
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn unmanaged_remove_deduplicates_before_mutating_and_keeps_opened_projects() {
    let f = Fixture::new("unmanaged-remove");
    let first = ensure(&f, &f.dir("first"), false, 1).project_id;
    let opened = ensure(&f, &f.dir("opened"), true, 1).project_id;
    let second = ensure(&f, &f.dir("second"), false, 1).project_id;
    register(&f, "pj-managed", f.dir("managed"));
    let generation = f.store.generation().unwrap();
    let reply = f
        .store
        .remove_unmanaged(&[
            first.clone(),
            "pj-absent".into(),
            opened.clone(),
            second.clone(),
            first.clone(),
            "pj-managed".into(),
            opened.clone(),
        ])
        .unwrap();
    assert_eq!(
        serde_json::to_value(reply).unwrap(),
        json!({
            "removed":[first,second],
            "kept":[{"project_id":"pj-absent","reason":"not_found"},{"project_id":opened,"reason":"opened"},{"project_id":"pj-managed","reason":"managed"}]
        })
    );
    assert_eq!(f.store.generation().unwrap(), generation);
    assert!(f.root.join("first").is_dir());
}

#[test]
fn unmanaged_ensure_defers_to_managed_worktrees_outside_registered_roots() {
    let f = Fixture::new("unmanaged-worktree");
    let main = f.dir("main");
    let worker = f.dir("worker");
    let git = Path::new(&main).join(".git");
    let admin = git.join("worktrees/task");
    fs::create_dir_all(&admin).unwrap();
    fs::write(git.join("config"), b"[core]\n\tbare = false\n").unwrap();
    fs::write(admin.join("commondir"), "../..\n").unwrap();
    fs::write(
        Path::new(&worker).join(".git"),
        format!("gitdir: {}\n", admin.display()),
    )
    .unwrap();
    let first = ensure(&f, &worker, false, 1);
    register(&f, "pj-main", main.clone());
    f.store.bind_root(&main, "test").unwrap();
    let managed = resolve(&f, &worker, true);
    assert_eq!(
        (
            managed.via.as_str(),
            managed.project_id.as_str(),
            managed.unmanaged
        ),
        ("worktree", "pj-main", None)
    );
    let ensured = ensure(&f, &worker, true, 2);
    assert_eq!(
        (
            ensured.project_id.as_str(),
            ensured.path,
            ensured.created,
            ensured.unmanaged
        ),
        ("pj-main", main, false, false)
    );
    assert_eq!(times(&f, &first.project_id), (1, None));
}

#[cfg(unix)]
#[test]
fn unmanaged_matching_canonicalizes_symlinks() {
    let f = Fixture::new("unmanaged-symlink");
    let root = f.dir("actual");
    let link = f.root.join("link");
    std::os::unix::fs::symlink(&root, &link).unwrap();
    let added = ensure(&f, link.to_str().unwrap(), false, 1);
    assert_eq!(added.path, root);
    assert_eq!(ensure(&f, &root, false, 2).project_id, added.project_id);
    assert_eq!(
        resolve(&f, link.to_str().unwrap(), true).project_id,
        added.project_id
    );
}

#[test]
fn unmanaged_folder_validation_and_foreign_write_refusal() {
    let f = Fixture::new("unmanaged-invalid");
    let root = f.dir("local");
    let file = Path::new(&root).join("file");
    fs::write(&file, "content").unwrap();
    for (path, expected) in [
        (file, "not_a_directory"),
        (Path::new(&root).join("missing"), "root_not_found"),
    ] {
        code(
            f.store
                .ensure_unmanaged(path.to_str().unwrap(), false, 1)
                .unwrap_err(),
            expected,
        );
    }
    code(f.store.remove_unmanaged(&[]).unwrap_err(), "invalid_params");
    code(
        f.store
            .remove_unmanaged(&vec!["pj-dupe".into(); 2049])
            .unwrap_err(),
        "invalid_params",
    );
    let id = ensure(&f, &root, false, 1).project_id;
    f.store.foreign.store(true, Ordering::Release);
    code(
        f.store.ensure_unmanaged(&root, true, 2).unwrap_err(),
        "store_from_another_machine",
    );
    code(
        f.store
            .remove_unmanaged(std::slice::from_ref(&id))
            .unwrap_err(),
        "store_from_another_machine",
    );
    assert!(f.store.unmanaged_root(&id).unwrap().unmanaged);
    assert_eq!(times(&f, &id), (1, None));
}

#[test]
fn unmanaged_resolve_is_opt_in_and_selects_the_longest_containing_root() {
    let f = Fixture::new("unmanaged-resolve");
    let outer = f.dir("repo");
    let inner = f.dir("repo/inner");
    let leaf = f.dir("repo/inner/leaf");
    let sibling = f.dir("repo-other");
    let git = Path::new(&inner).join(".git");
    fs::create_dir(&git).unwrap();
    fs::write(git.join("config"), b"[core]\n\tbare = false\n").unwrap();
    let generation = f.store.generation().unwrap();
    let before = serde_json::to_vec(&resolve(&f, &inner, false)).unwrap();
    let context_before = f.store.context_project(&inner, "test").unwrap();
    let first = ensure(&f, &format!("{inner}/"), false, 1);
    assert!(first.unmanaged && first.created);
    assert_eq!(first.path, inner);
    let outer_project = ensure(&f, &outer, false, 2);
    assert_ne!(outer_project.project_id, first.project_id);
    let reopened = ensure(&f, &leaf, true, 3);
    assert_eq!(reopened.project_id, first.project_id);
    assert_eq!(reopened.path, inner);
    assert!(!reopened.created);
    ensure(&f, &inner, true, 4);
    assert_eq!(times(&f, &first.project_id), (1, Some(3)));
    assert_eq!(
        fs::read(git.join("config")).unwrap(),
        b"[core]\n\tbare = false\n"
    );
    assert_eq!(fs::read_dir(git).unwrap().count(), 1);
    assert_eq!(f.store.generation().unwrap(), generation);
    assert!(f.store.enumerate(None).unwrap().projects.is_empty());
    assert_eq!(
        serde_json::to_vec(&resolve(&f, &inner, false)).unwrap(),
        before
    );
    assert_eq!(
        f.store.context_project(&inner, "test").unwrap(),
        context_before
    );
    let exact = resolve(&f, &inner, true);
    assert_eq!(exact.via, "exact");
    assert_eq!(exact.project_id, first.project_id);
    let nested = resolve(&f, &leaf, true);
    assert_eq!(nested.via, "containment");
    assert_eq!(nested.project_id, first.project_id);
    assert_eq!(nested.canonical_root.as_deref(), Some(inner.as_str()));
    assert_eq!(resolve(&f, &sibling, true).via, "implicit");
    let context = f
        .store
        .context_project_with_options(&leaf, "test", true)
        .unwrap();
    assert_eq!(
        context,
        json!({"project_id":first.project_id,"workspace_id":null,"domain":null,"via":"containment","members_digest":null,"unmanaged":true,"stamp":context_before["stamp"]})
    );
    assert!(f.store.verify().unwrap().ok);
    assert!(f.store.rebuild().unwrap().replay.ok);
    assert!(f.store.unmanaged_root(&first.project_id).unwrap().unmanaged);
}
