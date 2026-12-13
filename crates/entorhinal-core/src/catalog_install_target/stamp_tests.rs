use super::*;

#[test]
fn catalog_install_target_shared_preview_stamps_new_names_at_each_entry_id() {
    let f = Fixture::new("install-target-preview-stamp");
    let held = pin("@example/held");
    replace(&f.store, selection(vec![held.clone()]), "local-first");
    let first = f.store.catalog_install_selection().unwrap();
    let local_id = f.store.read(|conn| conn.query_row(
        "SELECT json_extract(payload_json,'$.op_id') FROM registry_journal WHERE request_key='local-first'",
        [], |row| row.get::<_, String>(0),
    )).unwrap();
    assert_eq!(first.incarnation(&held.name), local_id);
    f.store
        .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])
                .map(|_| ())
        })
        .unwrap();

    let mut updated = held.clone();
    updated.version = "2.0.0".into();
    let new = pin("@example/new");
    let target = selection(vec![updated, new.clone()]);
    let capture = |entry_id: &str| {
        let captured = std::rc::Rc::new(std::cell::RefCell::new(None));
        let got = captured.clone();
        let _ = f.store.preview_hub_write(
            entry_id.into(),
            move |body, _| {
                *got.borrow_mut() = Some(serde_json::from_slice::<Value>(&body).unwrap());
            },
            || {
                f.store
                    .with_principal("test")
                    .catalog_set_install_pins(request(&f.store, target.clone(), "preview"), 102)
            },
        );
        let body = captured
            .borrow_mut()
            .take()
            .expect("preview emitted the shared body");
        let closure = body["selection"]["closure"].as_array().unwrap();
        assert_eq!(closure[0]["incarnation"], local_id);
        assert_eq!(closure[0]["version"], "2.0.0");
        assert_eq!(closure[1]["incarnation"], entry_id);
        body
    };
    capture("first-plan");
    let body = capture("replanned");
    assert_eq!(f.store.catalog_install_selection().unwrap(), first);

    let peer = Fixture::new("install-target-stamped-peer");
    apply(&peer.store, 1, "replanned", &body, false);
    let selected = peer.store.catalog_install_selection().unwrap();
    assert_eq!(selected.incarnation(&new.name), "replanned");
    let snapshot = peer
        .store
        .read(|conn| Ok(SharedState::capture(conn)?.snapshot(vec![])))
        .unwrap();
    let join = Fixture::new("install-target-stamped-join");
    apply(&join.store, 1, "snapshot", &json!(snapshot), true);
    assert_eq!(join.store.catalog_install_selection().unwrap(), selected);
    assert!(join.store.verify().unwrap().ok);
}

#[test]
fn catalog_install_target_snapshot_tables_are_not_writable_via_project_shared() {
    let f = Fixture::new("install-target-protected-tables");
    for (table, row) in [
        (
            "catalog_use",
            json!({"package":"@example/plugin","user_kind":"computer","user_id":"test","owner":"plexus","detach":"auto","incarnation":"legacy"}),
        ),
        (
            "catalog_kind_default",
            json!({"domain":"project","package":"@example/pack"}),
        ),
        ("catalog_kind_default_statement", json!({"seq":3})),
    ] {
        let entry: crate::shared_entry::ProjectEntry = serde_json::from_value(json!({
            "op":"project.shared", "tables":{(table):{"upsert":[row],"delete":[]}}, "agents":[],
        }))
        .unwrap();
        let validation = f.store.read(|conn| Ok(entry.validate(conn))).unwrap();
        assert!(validation
            .unwrap_err()
            .to_string()
            .contains("install set tables require catalog operations"));
    }
}

#[test]
fn catalog_install_target_connect_ref_survives_snapshot_and_replacement() {
    let f = Fixture::new("install-target-connect-ref");
    let package = pin("@example/connected");
    let mut selected = selection(vec![package.clone()]);
    selected
        .connect_refs
        .insert(package.name.clone(), "1".repeat(32));
    replace(&f.store, selected.clone(), "first-review");

    let mut edited = selection(vec![package.clone(), pin("@example/unrelated")]);
    replace(&f.store, edited.clone(), "unrelated-edit");
    assert_eq!(
        f.store.catalog_install_selection().unwrap().connect_refs,
        selected.connect_refs
    );

    edited
        .connect_refs
        .insert(package.name.clone(), "2".repeat(32));
    replace(&f.store, edited.clone(), "new-review");
    let expected = f.store.catalog_install_selection().unwrap();
    assert_eq!(expected.connect_refs, edited.connect_refs);
    assert!(f.store.verify().unwrap().ok);

    let snapshot = f
        .store
        .read(|conn| Ok(SharedState::capture(conn)?.snapshot(vec![])))
        .unwrap();
    let join = Fixture::new("install-target-connect-ref-join");
    apply(&join.store, 1, "snapshot", &json!(snapshot), true);
    assert_eq!(join.store.catalog_install_selection().unwrap(), expected);
    assert!(join.store.verify().unwrap().ok);

    let mut upgraded = package;
    upgraded.version = "2.0.0".into();
    replace(&f.store, selection(vec![upgraded]), "update-without-needs");
    assert!(f
        .store
        .catalog_install_selection()
        .unwrap()
        .connect_refs
        .is_empty());
}
