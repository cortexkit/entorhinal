mod catalog_tests {
    use super::*;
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
        assert!(store.catalog_registry_bootstrap(url, scope, "k", "pk", 1).unwrap());
        assert!(!store.catalog_registry_bootstrap(url, scope, "k", "pk", 2).unwrap());
        let before = store.catalog_registries().unwrap();
        store.db.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER refuse_opt_out BEFORE INSERT ON catalog_registry_opt_out BEGIN SELECT RAISE(ABORT,'test opt-out refusal'); END;")).unwrap();
        assert!(store.catalog_registry_remove(url).is_err());
        assert_eq!(store.catalog_registries().unwrap(), before);
        store.db.with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER refuse_opt_out;")).unwrap();
        store.catalog_registry_remove(url).unwrap();
        store.rebuild().unwrap();
        assert!(!store.catalog_registry_bootstrap(url, scope, "k", "pk", 3).unwrap());
        assert_eq!(store.generation().unwrap(), 0);
        assert!(store.catalog_audit().unwrap().is_empty());
        store.check_store_origin(Some("old"), 1).unwrap();
        store.check_store_origin(Some("new"), 2).unwrap();
        assert!(!store.catalog_registry_bootstrap(url, scope, "k", "pk", 4).unwrap());
        store.adopt_store("new", false, 5).unwrap();
        assert!(store.catalog_registry_bootstrap(url, scope, "k", "pk", 6).unwrap());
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
                "k",
                &"ab".repeat(32),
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
                "k",
                &"ab".repeat(32),
                1,
            )
            .unwrap();
        store
            .catalog_registry_add("https://b.test", &[], true, "k", &"ab".repeat(32), 1)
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
                .catalog_registry_add("https://c.test", &["@a".into()], false, "k", "pk", 1)
                .unwrap_err()
                .to_string(),
            "scope_already_mapped"
        );
        assert_eq!(
            store
                .catalog_registry_add("https://c.test", &[], true, "k", "pk", 1)
                .unwrap_err()
                .to_string(),
            "default_already_set"
        );
        store
            .catalog_registry_repin(
                "https://a.test",
                "k2",
                &"cd".repeat(32),
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        for (id, key) in [("k", "ef".repeat(32)), ("new", "ab".repeat(32))] {
            assert_eq!(
                store
                    .catalog_registry_repin("https://a.test", id, &key, "2026-01-01T00:00:00Z")
                    .unwrap_err()
                    .to_string(),
                "key_conflict"
            );
        }
        let keys = &store.catalog_registries().unwrap()[0].keys;
        assert_eq!(keys.len(), 2);
        assert!(keys[0].valid_from.is_none());
        assert_eq!(keys[1].valid_from.as_deref(), Some("2026-01-01T00:00:00Z"));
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
                "replacement",
                "newpk",
                1,
            )
            .unwrap();
        assert_eq!(store.catalog_registries().unwrap()[1].keys.len(), 1);
        assert_eq!(store.generation().unwrap(), 0);
    }

    #[test]
    fn catalog_install_rechecks_kind_slot_after_concurrent_install() {
        check_install_slot_after_concurrent_install(false);
    }

    #[test]
    fn catalog_install_counts_synced_persona_agent_part_without_manifest() {
        check_install_slot_after_concurrent_install(true);
    }

    fn check_install_slot_after_concurrent_install(synced_agent_part: bool) {
        use crate::agent::consent::{
            Authorization, ConsentCommit, ConsentRequest, RequestIdentity, RequestState,
        };
        use crate::catalog_agent::{
            pin_digest, CatalogPinSet, CatalogSpec, CatalogTarget, PinWriteRequest, PreparedPackage, PreparedPlan,
        };
        use crate::remote_apply::{RemoteEntry, ENVELOPE_VERSION};
        use entorhinal_catalog::{record::MemoryRole, Kind};

        let scratch = TestStore::new("catalog-kind-slot-race");
        let store = &scratch.store;
        let agent = crate::catalog_agent::tests::agent(store);
        let plan_id = "plan:requested-profile";
        let requested = crate::catalog_agent::tests::pin(
            "@example/requested-profile",
            "1.0.0",
            true,
        );
        store
            .catalog_create_plan(
                plan_id,
                &agent,
                CatalogTarget::Agent(agent.clone()),
                "install",
                CatalogSpec {
                    package: requested.name.clone(),
                    range: "^1.0.0".into(),
                },
                1,
            )
            .unwrap();
        store
            .catalog_save_prepared(
                plan_id,
                &agent,
                &PreparedPlan {
                    packages: vec![PreparedPackage {
                        pin: requested.clone(),
                        trust: "first_contact".into(),
                        capabilities: vec![],
                        has_scripts: false,
                        root_certified: false,
                    }],
                    moves: serde_json::json!({}),
                    connect_ref: None,
                    checks: vec![],
                },
            )
            .unwrap();
        store
            .catalog_plan_ready(plan_id, &agent, vec![requested.clone()], 2)
            .unwrap();

        let mut planned_profile = requested;
        planned_profile.kind = Kind::MemoryProfile;
        if synced_agent_part {
            planned_profile.role = Some(MemoryRole::Agent);
        }
        store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE catalog_plan SET closure=?1 WHERE plan_id=?2",
                    rusqlite::params![serde_json::to_string(&vec![planned_profile]).unwrap(), plan_id],
                )?;
                Ok(())
            })
            .unwrap();

        let mut held_profile = crate::catalog_agent::tests::pin(
            "@example/held-profile",
            "1.0.0",
            !synced_agent_part,
        );
        held_profile.kind = Kind::MemoryProfile;
        let mut held_pins = vec![held_profile.clone()];
        if synced_agent_part {
            let mut persona = crate::catalog_agent::tests::pin("@example/head", "1.0.0", true);
            persona.kind = Kind::Persona;
            held_pins.push(persona);
            let digest = pin_digest(&held_pins).unwrap();
            held_pins[0].role = Some(MemoryRole::Agent);
            assert_eq!(pin_digest(&held_pins).unwrap(), digest);
            let entry = CatalogPinSet { op: "catalog.pin".into(), agent_id: agent.clone(), pins: held_pins.clone(), pin_digest: digest };
            store.apply_remote_entry(&RemoteEntry {
                position: 1, entry_id: "sync-persona".into(), author: "01".repeat(16), signer: "test".into(),
                key_id: "key".into(), envelope_version: ENVELOPE_VERSION, kind: "change".into(), entry: serde_json::to_vec(&entry).unwrap(),
            }, None).unwrap();
            assert!(!crate::catalog_blob::blob_root(store.store_folder()).exists());
            held_pins.sort_by(|a, b| a.name.cmp(&b.name));
            assert!(store.verify().unwrap().ok);
            store.rebuild().unwrap();
        } else {
            store.with_principal("test").catalog_set_pins(PinWriteRequest {
                agent_id: agent.clone(), pins: held_pins.clone(), request_key: None,
            }, 3).unwrap();
        }

        let commit = ConsentCommit {
            request: ConsentRequest {
                identity: RequestIdentity {
                    agent_id: agent.clone(),
                    tool: "catalog_install".into(),
                    request_key: plan_id.into(),
                },
                args_digest: "digest".into(),
                scope_ref: "test".into(),
                scope_epoch: 1,
                created_at_ms: 3,
                elicitation_id: None,
                settlement: None,
                state: RequestState::Awaiting,
                outcome: None,
            },
            authorization: Authorization::PublisherGrants { ids: vec![] },
            action: "catalog_install".into(),
            target: serde_json::json!({}),
            granted: None,
            now_ms: 3,
        };
        let error = store
            .with_principal("agent")
            .with_consent_commit(commit)
            .catalog_install(plan_id, 3)
            .unwrap_err();
        let crate::RegistryError::Domain {
            code, message, detail, ..
        } = error
        else {
            panic!("expected kind-slot domain refusal")
        };
        assert_eq!(code, "kind_slot_taken");
        assert!(message.contains("swap isn't available yet"));
        assert_eq!(
            detail.unwrap(),
            serde_json::json!({
                "kind":"memory-profile",
                "held":"@example/held-profile",
                "requested":"@example/requested-profile"
            })
        );
        assert_eq!(store.catalog_pins(&agent).unwrap(), held_pins);
        assert!(store.catalog_agent_generations(&agent).unwrap().is_empty());
    }
}
