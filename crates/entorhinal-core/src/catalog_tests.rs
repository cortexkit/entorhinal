mod catalog_tests {
    use super::*;
    use entorhinal_catalog::registry::RegistryRoot;

    fn root(id: &str, byte: &str) -> RegistryRoot {
        RegistryRoot { root_id: id.into(), public_key: byte.repeat(32) }
    }

    #[test]
    fn catalog_registry_root_migration_preserves_held_status_at_its_original_slot() {
        use entorhinal_catalog::status::{apply_status, Apply, HeldStatus, Pin, StatusAuthority};
        use rusqlite::params;
        let scratch = TestStore::new("registry-root-migration");
        let descriptor = legacy_descriptor(&scratch, "before-roots.db");
        let prior = MIGRATIONS.iter().position(|migration| {
            migration.statements == crate::catalog_registry_keys::V56_CATALOG_REGISTRY_ROOTS
        }).unwrap();
        let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..prior]).unwrap();
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/status.json"
        )).unwrap();
        let sample = &vectors["records"][0];
        let doc = &sample["record"];
        let key_id = doc["registry_key_id"].as_str().unwrap();
        let public_key = vectors["registry_keys"][key_id]["public_key_hex"].as_str().unwrap();
        let text = sample["canonical"].as_str().unwrap();
        let signature = sample["signature"].as_str().unwrap();
        let url = "https://registry.example.invalid";
        old.db.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO catalog_registry VALUES(?1,1,0,'legacy')", [url])?;
            tx.execute("INSERT INTO catalog_scope_map VALUES('@example',?1)", [url])?;
            tx.execute("INSERT INTO catalog_registry_key VALUES(?1,0,?2,?3,'legacy statement','2026-10-14T09:00:00Z')", params![url,key_id,public_key])?;
            tx.execute("INSERT INTO catalog_status VALUES(?1,?2,?3,?4,?5,?6,0,?7,?8)", params![doc["name"].as_str(),doc["version"].as_str(),url,doc["sequence"].as_i64(),doc["changed_at"].as_str(),doc["published_at"].as_str(),text,signature])?;
            tx.execute("INSERT INTO catalog_defaults VALUES(?1,1,'legacy defaults','legacy signature',NULL)", [url])?;
            Ok(())
        }).unwrap();
        drop(old);

        let store = RegistryStore::open(&descriptor).unwrap();
        // Initialize the fresh store's write-ownership table, as the legacy
        // store already did when its fixture rows were inserted.
        scratch.store.db.with_conn_fenced(|_| Ok(())).unwrap();
        let schema = |store: &RegistryStore| {
            store.read(|conn| {
                conn.prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?
                    .collect::<rusqlite::Result<Vec<(String, String, String, Option<String>)>>>()
            }).unwrap()
        };
        assert_eq!(schema(&store), schema(&scratch.store), "migrated and fresh schemas differ");
        let registry = store.catalog_registries().unwrap().remove(0);
        assert!(registry.roots.is_empty());
        assert!(registry.keys[0].statements.is_empty());
        let keys = registry.status_keys();
        assert_eq!(keys[0].authority, StatusAuthority::HeldOnly);
        let persisted = store.catalog_statuses(url).unwrap().remove(0);
        assert_eq!(persisted.signer_index, 0);
        let held = HeldStatus::restore(&persisted.canonical, &persisted.signature, &keys, persisted.signer_index).unwrap();
        let pin: Pin = serde_json::from_value(doc.clone()).unwrap();
        assert_eq!(apply_status(Some(&held), text, signature, &keys, &pin).unwrap().result, Apply::Duplicate);
        assert_eq!(apply_status(None, text, signature, &keys, &pin).unwrap_err().code.as_str(), "key_unknown");
        assert!(store.read(|conn| crate::catalog_defaults::held(conn, url)).unwrap().is_none());

        let roots = [root("root-1", "ab")];
        assert!(!store.catalog_registry_bootstrap(url, "@example", &roots, 2).unwrap());
        let bootstrapped = store.catalog_registries().unwrap().remove(0);
        assert_eq!(bootstrapped.incarnation, registry.incarnation);
        assert_eq!(bootstrapped.roots, roots);
        assert_eq!(bootstrapped.keys[persisted.signer_index], registry.keys[persisted.signer_index]);
    }

    #[test]
    fn builtin_registry_migration_and_atomic_local_opt_out() {
        let scratch = TestStore::new("builtin-registry-migration");
        let descriptor = legacy_descriptor(&scratch, "prior.db");
        let prior = MIGRATIONS.iter()
            .position(|migration| migration.statements == crate::catalog::V19_CATALOG_REGISTRY_OPT_OUT)
            .unwrap();
        assert_eq!(MIGRATIONS[prior].version, MIGRATIONS[prior - 1].version + 1);
        let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..prior]).unwrap();
        assert_eq!(old.read(|c| c.query_row("SELECT COUNT(*) FROM sqlite_master WHERE name='catalog_registry_opt_out'", [], |r| r.get::<_, i64>(0))).unwrap(), 0);
        drop(old);
        let store = RegistryStore::open(&descriptor).unwrap();
        let url = "https://builtin.test";
        let scope = "@builtin";
        let roots = [root("root-1", "ab")];
        assert!(store.catalog_registry_bootstrap(url, scope, &roots, 1).unwrap());
        assert!(!store.catalog_registry_bootstrap(url, scope, &roots, 2).unwrap());
        let before = store.catalog_registries().unwrap();
        store.db.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER refuse_opt_out BEFORE INSERT ON catalog_registry_opt_out BEGIN SELECT RAISE(ABORT,'test opt-out refusal'); END;")).unwrap();
        assert!(store.catalog_registry_remove(url).is_err());
        assert_eq!(store.catalog_registries().unwrap(), before);
        store.db.with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER refuse_opt_out;")).unwrap();
        store.catalog_registry_remove(url).unwrap();
        store.rebuild().unwrap();
        assert!(!store.catalog_registry_bootstrap(url, scope, &roots, 3).unwrap());
        assert_eq!(store.generation().unwrap(), 0);
        assert!(store.catalog_audit().unwrap().is_empty());
        store.check_store_origin(Some("old"), 1).unwrap();
        store.check_store_origin(Some("new"), 2).unwrap();
        assert!(!store.catalog_registry_bootstrap(url, scope, &roots, 4).unwrap());
        store.adopt_store("new", false, 5).unwrap();
        assert!(store.catalog_registry_bootstrap(url, scope, &roots, 6).unwrap());
    }
    #[test]
    fn publisher_authority_never_enters_identity_journal_or_shared_snapshot() {
        use crate::catalog_grants::{Operation, PublisherGrant};
        let scratch = TestStore::new("publisher-local-only");
        let store = &scratch.store;
        store.apply_entry("agent.cutover", "{}", "test", None, |_| Ok(())).unwrap();
        let body = store.agent_mutation("agent.create", serde_json::json!({"name":"Agent","role":"assistant","tag":"test","request_key":"create"}), 100).unwrap();
        let agent = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["result"]["agent"]["agent_id"].as_str().unwrap().to_owned();
        let journal = || store.read(|conn| conn.prepare("SELECT payload_json,entry FROM registry_journal ORDER BY seq")?.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()).unwrap();
        let image = || serde_json::to_value(store.read(crate::shared_entry::SharedState::capture).unwrap().snapshot(vec![])).unwrap();
        let before_journal = journal();
        let before_image = image();
        let generation = store.generation().unwrap();
        let grant = PublisherGrant { id:"pg_local_only".into(),publisher_fingerprint:"ab".repeat(32),operation:Operation::Install,placement_agent_id:agent,ceiling:vec![],card_ref:None,granted_at_ms:100,revoked_at_ms:None };
        store.insert_publisher_grant(&grant, &serde_json::json!({"kind":"direct"})).unwrap();
        store.revoke_publisher_grant(&grant.id,101,&serde_json::json!({"kind":"direct"})).unwrap();
        assert_eq!(journal(),before_journal,"publisher authority must never enter the identity journal");
        assert_eq!(image(),before_image,"publisher authority must never enter a shared snapshot");
        assert_eq!(store.generation().unwrap(),generation);
        store.rebuild().unwrap();
        assert_eq!(store.publisher_grants().unwrap()[0].revoked_at_ms,Some(101));
        assert_eq!(store.catalog_audit().unwrap().len(),2);
    }
    #[test]
    fn catalog_v10_migration_and_local_rebuild() {
        let scratch = TestStore::new("catalog-migration");
        let descriptor = legacy_descriptor(&scratch, "v10.db");
        drop(RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..10]).unwrap());
        let store = RegistryStore::open(&descriptor).unwrap();
        let expected: &[(&str, &[&str])] = &[
            ("catalog_registry", &["url", "added_at_ms", "is_default", "incarnation"]),
            ("catalog_scope_map", &["scope", "registry_url"]),
            (
                "catalog_registry_key",
                &[
                    "registry_url",
                    "chain_index",
                    "key_id",
                    "public_key",
                    "statement",
                    "valid_from",
                    "root_state",
                ],
            ),
            (
                "catalog_feed",
                &["scope", "registry_url", "feed_seq", "etag"],
            ),
            (
                "catalog_status",
                &[
                    "name",
                    "version",
                    "registry_url",
                    "sequence",
                    "changed_at",
                    "published_at",
                    "signer_index",
                    "canonical",
                    "signature",
                ],
            ),
            (
                "catalog_publisher_grant",
                &[
                    "id",
                    "publisher_fingerprint",
                    "operation",
                    "placement_agent_id",
                    "ceiling_json",
                    "granted_at_ms",
                    "card_ref",
                    "revoked_at_ms",
                ],
            ),
            (
                "catalog_audit",
                &["id", "at_ms", "kind", "grant_id", "detail_json"],
            ),
        ];
        store
            .read(|conn| {
                for (table, columns) in expected {
                    let actual = conn
                        .prepare(&format!("PRAGMA table_info({table})"))?
                        .query_map([], |r| r.get::<_, String>(1))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert_eq!(actual, *columns, "{table}");
                }
                Ok(())
            })
            .unwrap();
        store
            .catalog_registry_add(
                "https://a.test",
                &["@a".into()],
                false,
                &[root("root-1", "ab")],
                1,
            )
            .unwrap();
        store.db.with_conn_fenced(|tx| {
            tx.execute_batch("INSERT INTO catalog_feed VALUES('@a','https://a.test',1,'etag');
                 INSERT INTO catalog_status VALUES('@a/p','1.0.0','https://a.test',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z',0,'{}','sig');
                INSERT INTO catalog_publisher_grant VALUES('g','fp','install','agent','[]',1,NULL,NULL);
                INSERT INTO catalog_audit VALUES(1,1,'grant_insert','g','{}');")?;
            assert!(tx.execute("INSERT INTO catalog_publisher_grant VALUES('h','fp','install','agent','[]',1,NULL,NULL)",[]).is_err());
            Ok(())
        }).unwrap();
        let before = store.catalog_registries().unwrap();
        assert_eq!(store.generation().unwrap(), 0);
        let verified = serde_json::to_value(store.verify().unwrap()).unwrap();
        assert!(
            verified["replay"]["tables"].as_array().unwrap().is_empty(),
            "{verified}"
        );
        store.rebuild().unwrap();
        assert_eq!(
            serde_json::to_value(store.catalog_registries().unwrap()).unwrap(),
            serde_json::to_value(before).unwrap()
        );
        store
            .read(|conn| {
                for (table, _) in expected {
                    assert_eq!(
                        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                            .get::<_, i64>(0))?,
                        1,
                        "{table}"
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(store.generation().unwrap(), 0);
    }
    #[test]
    fn catalog_scope_default_collision_and_remove() {
        let scratch = TestStore::new("catalog-lifecycle");
        let store = &scratch.store;
        store
            .catalog_registry_add(
                "https://a.test",
                &["@a".into()],
                false,
                &[root("root-1", "ab")],
                1,
            )
            .unwrap();
        store
            .catalog_registry_add("https://b.test", &[], true, &[root("root-1", "ab")], 1)
            .unwrap();
        assert_eq!(
            store.catalog_registry_for_scope("@a").unwrap().unwrap(),
            "https://a.test"
        );
        assert_eq!(
            store.catalog_registry_for_scope("@b").unwrap().unwrap(),
            "https://b.test"
        );
        assert_eq!(
            store
                .catalog_registry_add("https://c.test", &["@a".into()], false, &[root("root-1", "ab")], 1)
                .unwrap_err()
                .to_string(),
            "scope_already_mapped"
        );
        assert_eq!(
            store
                .catalog_registry_add("https://c.test", &[], true, &[root("root-1", "ab")], 1)
                .unwrap_err()
                .to_string(),
            "default_already_set"
        );
        store
            .catalog_registry_repin(
                "https://a.test",
                &[root("root-2", "cd")],
            )
            .unwrap();
        for (id, byte) in [("root-1", "ef"), ("root-new", "ab")] {
            assert_eq!(
                store
                    .catalog_registry_repin("https://a.test", &[root(id, byte)])
                    .unwrap_err()
                    .to_string(),
                "key_conflict"
            );
        }
        let keys = &store.catalog_registries().unwrap()[0].keys;
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].root_active, Some(false));
        assert_eq!(keys[1].root_active, Some(true));
        store.db.with_conn_fenced(|tx| tx.execute_batch("INSERT INTO catalog_feed VALUES('@a','https://a.test',99,NULL); INSERT INTO catalog_status VALUES('@a/p','1','https://a.test',99,'t','t',0,'{}','s');")).unwrap();
        assert!(matches!(
            store.catalog_registry_remove("https://a.test"),
            Err(crate::catalog::CatalogWriteError::Refused("registry_has_status"))
        ));
        store
            .read(|conn| {
                for table in ["catalog_feed", "catalog_status"] {
                    assert_eq!(
                        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                            .get::<_, i64>(0))?,
                        1
                    );
                }
                Ok(())
            })
            .unwrap();
        store.catalog_registry_remove("https://b.test").unwrap();
        assert_eq!(store.catalog_registry_for_scope("@a").unwrap().as_deref(), Some("https://a.test"));
        assert!(store.catalog_registry_for_scope("@b").unwrap().is_none());
        assert_eq!(store.catalog_registries().unwrap()[0].keys.len(), 2);
        store
            .catalog_registry_add(
                "https://b.test",
                &["@b".into()],
                false,
                &[root("root-replacement", "ef")],
                1,
            )
            .unwrap();
        assert_eq!(store.catalog_registries().unwrap()[1].keys.len(), 1);
        assert_eq!(store.generation().unwrap(), 0);
    }

}
