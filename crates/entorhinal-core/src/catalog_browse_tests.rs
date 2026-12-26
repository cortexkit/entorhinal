use crate::{
    catalog_browse::{BrowsePackage, BrowsePage, CatalogAvailable},
    mutations::tests::Fixture,
    RegistryStore,
};
use rusqlite::params;
use serde_json::json;

const REGISTRY: &str = "https://catalog.cortexkit.io";

fn pkg(name: &str, kind: &str, version: &str) -> BrowsePackage {
    BrowsePackage {
        name: name.to_owned(),
        kind: kind.to_owned(),
        version: version.to_owned(),
        title: Some(format!("Title for {name}")),
        summary: format!("Summary for {name}"),
        publisher: name
            .split_once('/')
            .map(|(s, _)| s)
            .unwrap_or("")
            .to_owned(),
        first_party: true,
        published_at: Some("2026-12-01T00:00:00Z".into()),
        memory_role: None,
        platforms_json: None,
    }
}

fn page(index: usize, raw: &str) -> BrowsePage {
    BrowsePage {
        cursor: if index == 0 {
            String::new()
        } else {
            format!("cursor-{index}")
        },
        etag: Some(format!("\"etag-{index}\"")),
        raw_json: raw.to_owned(),
    }
}

fn pin(store: &RegistryStore, name: &str, version: &str) {
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO catalog_install_pin(
                    name, version, kind, role, manifest_sha256, archive_sha256,
                    publisher_fingerprint, installed_by, set_at_ms
                 ) VALUES(?1, ?2, 'skill', NULL, 'm', 'a', 'p', 'person', 1)",
                params![name, version],
            )?;
            Ok(())
        })
        .unwrap();
}

fn unpin(store: &RegistryStore, name: &str) {
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("DELETE FROM catalog_install_pin WHERE name=?1", [name])?;
            Ok(())
        })
        .unwrap();
}

fn names(reply: &CatalogAvailable) -> Vec<&str> {
    reply.packages.iter().map(|p| p.name.as_str()).collect()
}

#[test]
fn catalog_browse_v75_creates_empty_machine_local_tables() {
    assert_eq!(
        crate::SCHEMA_VERSION,
        crate::MIGRATIONS.last().unwrap().version
    );
    assert!(crate::MIGRATIONS.iter().any(|m| m.version == 75));
    assert!(crate::MIGRATIONS.iter().any(|m| m.version == 74));
    let f = Fixture::new("catalog-browse-v75-empty");
    let s = &f.store;
    assert_eq!(s.browse_state_and_pages().unwrap(), None);
    let reply = s.query_catalog_available(None, None, 100, "linux").unwrap();
    assert_eq!(
        reply,
        CatalogAvailable {
            ready: false,
            revision: None,
            read_at_ms: None,
            packages: vec![],
            next: None,
        }
    );
    // Omitted optional fields never appear on the wire before readiness.
    assert_eq!(
        serde_json::to_value(&reply).unwrap(),
        json!({"ready": false, "packages": []})
    );
    // Browse reads run on the store's read-only WAL reader pool.
    s.read(|conn| {
        assert_eq!(
            conn.query_row("SELECT count(*) FROM catalog_browse_page", [], |r| {
                r.get::<_, i64>(0)
            })?,
            0
        );
        Ok(())
    })
    .unwrap();
}

#[test]
fn catalog_browse_replace_snapshot_swaps_all_rows_atomically() {
    let f = Fixture::new("catalog-browse-atomic-swap");
    let s = &f.store;
    let generation_before = s.generation().unwrap();
    let first = vec![
        pkg("@cortexkit/skill-a", "skill", "1.0.0"),
        pkg("@cortexkit/skill-b", "skill", "1.0.0"),
        pkg("@cortexkit/skill-c", "skill", "1.0.0"),
    ];
    let pages1 = vec![page(0, "{\"page\":0}"), page(1, "{\"page\":1}")];
    let digest1 = s
        .replace_browse_snapshot(REGISTRY, 1_000, &pages1, &first)
        .unwrap();
    assert!(entorhinal_catalog::is_hex(&digest1, 64));
    let generation_after = s.generation().unwrap();
    assert_eq!(
        generation_after, generation_before,
        "machine-local browse cache writes never journal"
    );
    assert_eq!(
        s.browse_state_and_pages().unwrap().unwrap(),
        (REGISTRY.to_owned(), 1_000, pages1.clone())
    );

    // Second write shrinks pages from 2 to 1 and removes vanished packages B and C.
    let second = vec![
        pkg("@cortexkit/skill-a", "skill", "1.1.0"),
        pkg("@cortexkit/skill-d", "skill", "0.1.0"),
    ];
    let pages2 = vec![BrowsePage {
        cursor: String::new(),
        etag: None,
        raw_json: "{\"page\":\"new\"}".into(),
    }];
    let digest2 = s
        .replace_browse_snapshot("https://other.example", 2_000, &pages2, &second)
        .unwrap();
    assert_ne!(digest1, digest2);
    assert_eq!(
        s.browse_state_and_pages().unwrap().unwrap(),
        ("https://other.example".to_owned(), 2_000, pages2)
    );
    let all = s.query_catalog_available(None, None, 100, "linux").unwrap();
    assert_eq!(
        names(&all),
        vec!["@cortexkit/skill-a", "@cortexkit/skill-d"]
    );
    assert_eq!(all.packages[0].version, "1.1.0");
    assert_eq!(all.read_at_ms, Some(2_000));

    // A failing batch (duplicate primary keys) leaves every table untouched.
    let mut bad = second.clone();
    bad.push(pkg("@cortexkit/skill-a", "skill", "9.9.9"));
    let before_state = s.browse_state_and_pages().unwrap();
    let before_reply = s.query_catalog_available(None, None, 100, "linux").unwrap();
    assert!(s
        .replace_browse_snapshot(REGISTRY, 3_000, &pages1, &bad)
        .is_err());
    assert_eq!(s.browse_state_and_pages().unwrap(), before_state);
    assert_eq!(
        s.query_catalog_available(None, None, 100, "linux").unwrap(),
        before_reply
    );
}

#[test]
fn catalog_available_filters_first_party_memory_role_and_ability_platform() {
    let f = Fixture::new("catalog-browse-filters");
    let s = &f.store;
    let mut third_party = pkg("@other/skill-x", "skill", "1.0.0");
    third_party.first_party = false;

    let mut wrong_flag = pkg("@cortexkit/skill-flag", "skill", "1.0.0");
    wrong_flag.first_party = false;

    let mut base = pkg("@cortexkit/memory-base", "memory-profile", "1.0.0");
    base.memory_role = Some("base".into());
    let mut agent = pkg("@cortexkit/memory-agent", "memory-profile", "1.0.0");
    agent.memory_role = Some("agent".into());
    let mut project = pkg("@cortexkit/memory-project", "memory-profile", "1.0.0");
    project.memory_role = Some("project".into());
    let no_role = pkg("@cortexkit/memory-none", "memory-profile", "1.0.0");
    // Role packages are never root-installable and stay excluded from discovery.
    let role_pkg = pkg("@cortexkit/role-reviewer", "role", "1.0.0");

    let mut ability_linux = pkg("@cortexkit/ability-linux", "ability", "1.0.0");
    ability_linux.platforms_json = Some(r#"["linux"]"#.into());
    let ability_any = pkg("@cortexkit/ability-any", "ability", "1.0.0");
    let mut ability_none = pkg("@cortexkit/ability-none", "ability", "1.0.0");
    ability_none.platforms_json = Some("[]".to_owned());

    // A scope/name mismatch never passes, because publisher comes from name's @scope.
    let mut spoofed = pkg("@other/skill-spoof", "skill", "1.0.0");
    spoofed.first_party = true;

    let packages = vec![
        pkg("@cortexkit/skill-ok", "skill", "1.0.0"),
        third_party,
        wrong_flag,
        base,
        agent,
        project,
        no_role,
        role_pkg,
        ability_linux,
        ability_any,
        ability_none,
        spoofed,
    ];
    s.replace_browse_snapshot(REGISTRY, 1_000, &[page(0, "{}")], &packages)
        .unwrap();

    let linux = s.query_catalog_available(None, None, 100, "linux").unwrap();
    assert!(linux.ready);
    assert_eq!(
        names(&linux),
        vec![
            "@cortexkit/ability-any",
            "@cortexkit/ability-linux",
            "@cortexkit/memory-project",
            "@cortexkit/skill-ok",
        ]
    );
    let macos = s.query_catalog_available(None, None, 100, "macos").unwrap();
    assert_eq!(
        names(&macos),
        vec![
            "@cortexkit/ability-any",
            "@cortexkit/memory-project",
            "@cortexkit/skill-ok",
        ]
    );

    let only_memory = ["memory-profile".to_owned()];
    let memory = s
        .query_catalog_available(Some(&only_memory), None, 100, "linux")
        .unwrap();
    assert_eq!(names(&memory), vec!["@cortexkit/memory-project"]);

    let only_skill = ["skill".to_owned(), "flow".to_owned()];
    let skills = s
        .query_catalog_available(Some(&only_skill), None, 100, "linux")
        .unwrap();
    assert_eq!(names(&skills), vec!["@cortexkit/skill-ok"]);

    // Even explicit kind selection never re-admits base/agent memory roles.
    let memory_skill = ["memory-profile".to_owned(), "skill".to_owned()];
    let mixed = s
        .query_catalog_available(Some(&memory_skill), None, 100, "linux")
        .unwrap();
    assert_eq!(
        names(&mixed),
        vec!["@cortexkit/memory-project", "@cortexkit/skill-ok"]
    );
}

#[test]
fn catalog_available_paginates_and_joins_installed_by_name() {
    let f = Fixture::new("catalog-browse-pagination");
    let s = &f.store;
    let packages: Vec<_> = (1..=5)
        .map(|i| pkg(&format!("@cortexkit/skill-{i}"), "skill", "2.0.0"))
        .collect();
    s.replace_browse_snapshot(REGISTRY, 5_000, &[page(0, "{}")], &packages)
        .unwrap();
    // Pinned version differs from browse version: `installed` still reports true.
    pin(s, "@cortexkit/skill-2", "1.0.0");
    pin(s, "@cortexkit/skill-4", "2.0.0");

    let p1 = s.query_catalog_available(None, None, 2, "linux").unwrap();
    assert_eq!(names(&p1), vec!["@cortexkit/skill-1", "@cortexkit/skill-2"]);
    assert_eq!(
        p1.packages.iter().map(|p| p.installed).collect::<Vec<_>>(),
        vec![false, true]
    );
    assert_eq!(p1.next.as_deref(), Some("@cortexkit/skill-2"));

    let p2 = s
        .query_catalog_available(None, p1.next.as_deref(), 2, "linux")
        .unwrap();
    assert_eq!(names(&p2), vec!["@cortexkit/skill-3", "@cortexkit/skill-4"]);
    assert_eq!(
        p2.packages.iter().map(|p| p.installed).collect::<Vec<_>>(),
        vec![false, true]
    );
    assert_eq!(p2.next.as_deref(), Some("@cortexkit/skill-4"));

    let p3 = s
        .query_catalog_available(None, p2.next.as_deref(), 2, "linux")
        .unwrap();
    assert_eq!(names(&p3), vec!["@cortexkit/skill-5"]);
    assert!(!p3.packages[0].installed);
    assert_eq!(p3.next, None);

    // Exact fit has no next page either.
    let exact = s.query_catalog_available(None, None, 5, "linux").unwrap();
    assert_eq!(exact.packages.len(), 5);
    assert_eq!(exact.next, None);

    // `title` is omitted when null and present otherwise.
    let mut bare = pkg("@cortexkit/flow-bare", "flow", "1.0.0");
    bare.title = None;
    s.replace_browse_snapshot(REGISTRY, 6_000, &[page(0, "{}")], &[bare])
        .unwrap();
    let titled = s.query_catalog_available(None, None, 10, "linux").unwrap();
    let value = serde_json::to_value(&titled).unwrap();
    assert!(value["packages"][0].get("title").is_none());
    assert_eq!(value["packages"][0]["name"], "@cortexkit/flow-bare");
}

#[test]
fn catalog_available_revision_tracks_content_and_pins_not_read_time() {
    let f = Fixture::new("catalog-browse-revision");
    let s = &f.store;
    let original = vec![
        pkg("@cortexkit/skill-a", "skill", "1.0.0"),
        pkg("@cortexkit/skill-b", "skill", "1.0.0"),
    ];
    let digest1 = s
        .replace_browse_snapshot(REGISTRY, 1_000, &[page(0, "{}")], &original)
        .unwrap();
    let rev0 = s
        .query_catalog_available(None, None, 10, "linux")
        .unwrap()
        .revision
        .unwrap();
    assert!(entorhinal_catalog::is_hex(&rev0, 64));

    // Same package content re-stamped at a later read time (like a 304 refresh)
    // keeps both content_digest and revision identical.
    let digest_again = s
        .replace_browse_snapshot(
            REGISTRY,
            3_601_000,
            &[BrowsePage {
                cursor: String::new(),
                etag: Some("\"new-etag\"".into()),
                raw_json: "{\"refreshed\":true}".into(),
            }],
            &original,
        )
        .unwrap();
    assert_eq!(digest_again, digest1);
    let same = s.query_catalog_available(None, None, 10, "linux").unwrap();
    assert_eq!(same.revision.as_deref(), Some(rev0.as_str()));
    assert_eq!(same.read_at_ms, Some(3_601_000));

    // Changing any stored package row changes revision.
    let mut edited = original.clone();
    edited[1].summary = "Changed summary".into();
    s.replace_browse_snapshot(REGISTRY, 4_000, &[page(0, "{}")], &edited)
        .unwrap();
    let rev_content = s
        .query_catalog_available(None, None, 10, "linux")
        .unwrap()
        .revision
        .unwrap();
    assert_ne!(rev_content, rev0);

    // Restoring content restores the revision, even though read_at_ms moved on.
    s.replace_browse_snapshot(REGISTRY, 5_000, &[page(0, "{}")], &original)
        .unwrap();
    assert_eq!(
        s.query_catalog_available(None, None, 10, "linux")
            .unwrap()
            .revision
            .as_deref(),
        Some(rev0.as_str())
    );

    // Adding or removing a pin changes revision (installed flags depend on pins).
    pin(s, "@cortexkit/skill-a", "1.0.0");
    let rev_pinned = s
        .query_catalog_available(None, None, 10, "linux")
        .unwrap()
        .revision
        .unwrap();
    assert_ne!(rev_pinned, rev0);
    unpin(s, "@cortexkit/skill-a");
    assert_eq!(
        s.query_catalog_available(None, None, 10, "linux")
            .unwrap()
            .revision
            .as_deref(),
        Some(rev0.as_str())
    );

    // Revision is invariant to the order packages arrive from the wire.
    let mut reversed = original.clone();
    reversed.reverse();
    s.replace_browse_snapshot(REGISTRY, 6_000, &[page(0, "{}")], &reversed)
        .unwrap();
    assert_eq!(
        s.query_catalog_available(None, None, 10, "linux")
            .unwrap()
            .revision
            .as_deref(),
        Some(rev0.as_str())
    );
}

#[test]
fn catalog_browse_adoption_clears_cache_and_keeps_it_non_shared() {
    for table in [
        "catalog_browse_state",
        "catalog_browse_page",
        "catalog_browse_package",
    ] {
        assert!(crate::store_origin::LOCAL_TABLES.contains(&table));
        assert!(!crate::shared_entry::PROJECT_SHARED_TABLES.contains(&table));
        assert!(!crate::derived_tables::DERIVED_TABLES.contains(&table));
    }
    let f = Fixture::new("catalog-browse-adopt");
    let s = &f.store;
    s.replace_browse_snapshot(
        REGISTRY,
        1_000,
        &[page(0, "{}")],
        &[pkg("@cortexkit/skill-a", "skill", "1.0.0")],
    )
    .unwrap();
    s.check_store_origin(Some("11111111111111111111111111111111"), 1)
        .unwrap();
    s.adopt_store("22222222222222222222222222222222", false, 2)
        .unwrap();
    assert_eq!(s.browse_state_and_pages().unwrap(), None);
    assert!(
        !s.query_catalog_available(None, None, 10, "linux")
            .unwrap()
            .ready
    );
}
