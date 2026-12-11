use super::*;
use crate::{
    catalog_install_target::{InstallPin, InstallPinRequest, InstallSelection, InstalledBy},
    mutations::tests::Fixture,
    RegistryError, RegistryStore,
};
use entorhinal_catalog::Kind;
use serde_json::json;

const BOX: &str = "00000000000000000000000000000001";
const PACKAGE: &str = "@example/plugin";

fn select(store: &RegistryStore, pin: bool, key: &str) -> Option<String> {
    let before = store.catalog_install_selection().unwrap();
    let pin = pin.then(|| InstallPin {
        name: PACKAGE.into(),
        version: "1.0.0".into(),
        kind: Kind::Plugin,
        role: None,
        source: crate::catalog_pin_source::PinSource::Catalog(
            crate::catalog_pin_source::CatalogDigests {
                manifest_sha256: "12".repeat(32),
                archive_sha256: "34".repeat(32),
                publisher_fingerprint: "56".repeat(32),
            },
        ),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: 100,
    });
    let selection = InstallSelection {
        closure: pin.iter().map(InstallPin::exact_pin).collect(),
        pins: pin.into_iter().collect(),
        ..Default::default()
    };
    store
        .with_principal("test")
        .catalog_set_install_pins(
            InstallPinRequest {
                request_key: key.into(),
                request_digest: "fixture".into(),
                base_pin_digest: before.digest().unwrap(),
                base_incarnation_digest: before.incarnation_digest(),
                confirmation_stamp: store
                    .catalog_install_confirmation_stamp(&selection.closure)
                    .unwrap(),
                selection,
            },
            100,
        )
        .unwrap();
    store
        .catalog_install_selection()
        .unwrap()
        .incarnations
        .remove(PACKAGE)
}

fn report(store: &RegistryStore, request: Request, key: &str) -> Result<Value, RegistryError> {
    let digest = serde_json::to_string(&request).unwrap();
    let reply = store
        .with_principal("reserved:plexus")
        .catalog_report_uses(
            request,
            key,
            &digest,
            WriteContext {
                membership: Membership::Local(Some(BOX)),
                claim: None,
                incarnation: "fixture",
            },
            100,
        )?;
    Ok(serde_json::from_slice::<Value>(&reply).unwrap()["result"].clone())
}

fn computer() -> User {
    User {
        kind: UserKind::Computer,
        id: BOX.into(),
    }
}

fn set(incarnation: &str, user: User) -> Request {
    Request::Set {
        owner: "plexus".into(),
        package: PACKAGE.into(),
        incarnation: incarnation.into(),
        user,
    }
}

#[test]
fn catalog_use_reinstall_preserves_new_row_against_delayed_clear_and_sync() {
    let f = Fixture::new("catalog-use-reinstall");
    let old = select(&f.store, true, "install").unwrap();
    report(&f.store, set(&old, computer()), "set-old").unwrap();
    let different_roster = Membership::Shared(&|_| Default::default());
    assert_eq!(
        f.store.catalog_used_by(PACKAGE, different_roster).unwrap()["users"],
        json!([])
    );
    select(&f.store, false, "remove");
    let new = select(&f.store, true, "reinstall").unwrap();
    assert_ne!(old, new);
    let members = Membership::Local(Some(BOX));
    assert_eq!(
        f.store.catalog_used_by(PACKAGE, members).unwrap()["users"],
        json!([])
    );
    report(&f.store, set(&new, computer()), "set-new").unwrap();

    let clear = Request::Clear {
        owner: "plexus".into(),
        package: PACKAGE.into(),
        incarnation: old.clone(),
        user: computer(),
    };
    assert_eq!(
        report(&f.store, clear, "delayed-clear").unwrap()["noop"],
        true
    );
    let mut sync = Request::Sync {
        owner: "plexus".into(),
        users: vec![computer()],
        uses: Vec::new(),
        seen: vec![Stamp {
            package: PACKAGE.into(),
            incarnation: old.clone(),
        }],
    };
    assert_eq!(
        report(&f.store, sync.clone(), "delayed-omit").unwrap()["noop"],
        true
    );
    if let Request::Sync { uses, .. } = &mut sync {
        uses.push(ReportedUse {
            package: PACKAGE.into(),
            incarnation: old,
            user: computer(),
        });
    }
    assert!(
        matches!(report(&f.store, sync, "delayed-attach"), Err(RegistryError::Domain { code, detail: Some(detail), .. })
        if code == "use_stale" && detail == json!({"packages":[{"package":PACKAGE,"incarnation":new}]}))
    );
    assert_eq!(
        f.store.catalog_used_by(PACKAGE, members).unwrap()["users"],
        json!([
            {"user":computer(),"owner":"plexus","detach":"auto"}
        ])
    );
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn catalog_use_terminal_agents_and_removed_projects_are_pruned_on_replay() {
    let f = Fixture::new("catalog-use-terminal");
    f.store
        .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
        .unwrap();
    let agent_write = |op, params| {
        let body = f
            .store
            .with_principal("reserved:prefrontal-core")
            .agent_mutation(op, params, 100)
            .unwrap();
        serde_json::from_slice::<Value>(&body).unwrap()["result"].clone()
    };
    let create = |name| {
        agent_write(
            "agent.create",
            json!({"role":"assistant","name":name,"tag":"assistant","request_key":name}),
        )["agent"]["agent_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (a, b, c) = (create("To dispose"), create("To merge"), create("Target"));
    let project = f
        .store
        .register(crate::RegisterRequest {
            project_id: Some("pj-fixture-project".into()),
            name: "Fixture project".into(),
            label: Some("Fixture project".into()),
            ..Default::default()
        })
        .unwrap();
    let project: Value = serde_json::from_slice(&project).unwrap();
    let p = project["result"]["projectId"].as_str().unwrap();
    let stamp = select(&f.store, true, "install").unwrap();
    for (kind, id) in [
        (UserKind::Agent, &*a),
        (UserKind::Agent, &*b),
        (UserKind::Agent, &*c),
        (UserKind::Project, p),
    ] {
        let user = User {
            kind,
            id: id.into(),
        };
        assert_eq!(
            report(&f.store, set(&stamp, user), id).unwrap()["noop"],
            false
        );
    }
    agent_write(
        "agent.dispose",
        json!({"agent_id":a,"request_key":"dispose"}),
    );
    agent_write(
        "agent.merge",
        json!({"agent_id":b,"into_agent_id":c,"request_key":"merge"}),
    );
    f.store
        .remove(crate::RemoveRequest {
            project_id: Some(p.into()),
            ..Default::default()
        })
        .unwrap();
    let rows = f
        .store
        .catalog_used_by(PACKAGE, Membership::Local(None))
        .unwrap()["users"]
        .clone();
    assert_eq!(
        rows,
        json!([{"user":{"kind":"agent","id":c},"owner":"plexus","detach":"auto"}])
    );
    assert!(
        matches!(report(&f.store, set(&stamp, User{kind: UserKind::Agent,id:a}), "terminal"), Err(RegistryError::Domain {code, ..}) if code == "user_not_found")
    );
    assert!(f.store.verify().unwrap().ok);
    f.store.rebuild().unwrap();
    assert_eq!(
        f.store
            .catalog_used_by(PACKAGE, Membership::Local(None))
            .unwrap()["users"],
        rows
    );
}
