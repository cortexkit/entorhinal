use super::*;
use crate::catalog_install_target::remove::{PREVIEW, REMOVE};
use crate::fake_registry::{FakeRegistry, Reply};
use crate::project_pack::SET as PACK_SET;
use entorhinal_catalog::{record::MemoryRole, Kind};
use entorhinal_core::catalog_install_target::{InstallPin, InstallSelection, InstalledBy, SET_OP};
use std::collections::BTreeMap;

const PACKAGE: &str = "@cortexkit/memory-old";
const DEFAULT: &str = "@cortexkit/memory-swe";
const BASE: &str = "@cortexkit/memory-base";
const DOMAIN: &str = "@cortexkit/domain-software";
const STAMP: &str = "fixture-incarnation-2";

fn pin(pack: &Value) -> InstallPin {
    InstallPin {
        name: PACKAGE.into(),
        version: "1.0.0".into(),
        kind: Kind::MemoryProfile,
        role: Some(MemoryRole::Project),
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: pack["manifest_sha256"].as_str().unwrap().into(),
                archive_sha256: pack["archive_sha256"].as_str().unwrap().into(),
                publisher_fingerprint: pack["publisher_fingerprint"].as_str().unwrap().into(),
            },
        ),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: 700,
    }
}

async fn record(
    f: &Fixture,
    records: &mut Vec<String>,
    case: &str,
    op: &str,
    params: Value,
) -> Value {
    let response = f.outcome(DIRECT, op, params.clone()).await;
    let mut entry = json!({"case":case,"principal":Principal::Direct,"request_bytes":json!({"method":op,"params":params}).to_string()});
    let reply = match response {
        HandlerOutcome::Response(bytes) => {
            let reply = String::from_utf8(bytes).unwrap();
            entry["reply_bytes"] = json!(reply);
            entry["outcome"] = json!("response");
            serde_json::from_str::<Value>(&reply).unwrap()["result"].clone()
        }
        error => {
            let error = refusal(error);
            entry["error"] = error.clone();
            entry["outcome"] = json!("error");
            error
        }
    };
    records.push(format!("  {entry}"));
    reply
}

#[tokio::test]
async fn catalog_remove_from_all_uses_sorted_rows_and_resets_to_signed_default_or_unset() {
    use super::project_pack_defaults_tests as defaults;
    let mut records = Vec::new();
    for offline in [false, true] {
        let confirmer = Arc::new(Approve {
            summaries: Default::default(),
        });
        // The published plan digest covers the old project IDs.
        let mut f =
            Fixture::with_historical_project("catalog-remove-packs", confirmer.clone()).await;
        let fake = FakeRegistry::start().await;
        crate::catalog_agent::tests::configure_fleet_target(&mut f.handler, &fake);
        let db = defaults::trust_fixture(&mut f, &fake);
        defaults::vector_reply(&fake, "two_domains");
        defaults::poll(&f, &db).await.unwrap();
        let mut template = defaults::defaults_vectors()["cases"]["not_in_pack_default_for"]["pack"]
            ["ck_json"]
            .clone();
        let mut base = template.clone();
        base["name"] = json!(BASE);
        base["body"] = json!({"role":"base"});
        let base_pack = defaults::serve_cortexkit_pack(&fake, BASE, &base);
        template["requires"]["packages"] = json!({(BASE):"^1"});
        template["body"]["extends"] = json!(BASE);
        template["name"] = json!(PACKAGE);
        let old_pack = defaults::serve_cortexkit_pack(&fake, PACKAGE, &template);
        template["name"] = json!(DEFAULT);
        defaults::serve_cortexkit_pack(&fake, DEFAULT, &template);
        if offline {
            fake.serve(
                "/v1/packages/cortexkit/memory-swe",
                Reply {
                    status: 503,
                    ..Reply::bytes("registry unavailable")
                },
            );
        }
        let root = pin(&old_pack);
        let mut base_pin = pin(&base_pack).exact_pin();
        base_pin.name = BASE.into();
        base_pin.role = Some(MemoryRole::Base);
        base_pin.root = false;
        base_pin.range = None;
        let selection = InstallSelection {
            closure: vec![base_pin, root.exact_pin()],
            pins: vec![root],
            incarnations: BTreeMap::from([
                (PACKAGE.into(), STAMP.into()),
                (BASE.into(), "base-incarnation".into()),
            ]),
            ..Default::default()
        };
        let payload = json!({"entry":{"op":SET_OP,"selection":selection}}).to_string();
        // Start from a journaled lock so its opaque stamp is stable in the wire sample.
        db.apply_entry(SET_OP, &payload, "fixture", None, |_| Ok(()))
            .unwrap();
        db.rebuild().unwrap();
        if !offline {
            f.handler.catalog_agent.consumers =
                crate::catalog_agent::tests::fixture_consumer_for_kind(
                    &db,
                    crate::catalog_consumer::MEMORY_PROFILE,
                );
            let args = json!({"request_key":"project-pack-review","add":[{"name":DEFAULT,"version":"1.0.0"}]});
            let review = record(&f, &mut records, "project_profile_review", SET_OP, args).await;
            assert_eq!(review["state"], "review", "{review}");
            assert_eq!(review["subject"]["kind"], "memory-profile");
            let id = review["review_id"].as_str().unwrap();
            *records.last_mut().unwrap() = records
                .last()
                .unwrap()
                .replace(id, "review-<project-profile>");
            for role in ["base", "agent"] {
                let name = format!("@cortexkit/memory-denied-{role}");
                template["name"] = json!(name);
                template["body"] = json!({"role":role});
                template["requires"]["packages"] = json!({});
                defaults::serve_cortexkit_pack(&fake, &name, &template);
                let args = json!({"request_key":format!("reject-{role}"),"add":[{"name":name,"version":"1.0.0"}]});
                let refused = record(&f, &mut records, role, SET_OP, args).await;
                assert_eq!(refused["code"], "kind_not_allowed", "{refused}");
            }
        }
        f.seed_historical_project(json!({
            "projectId":"a-project","name":"Earlier project",
            "workspaceId":"served-workspace","rootless":true
        }));
        for project in ["served-project", "a-project"] {
            defaults::domain(&f, project, DOMAIN).await;
            f.success(DIRECT, PACK_SET, json!({"project_id":project,"name":PACKAGE,"version":"1.0.0","request_key":format!("pack:{project}")})).await;
        }
        let mut conn = Connection::open(f.dir.join("store.db")).unwrap();
        let uses = |conn: &mut Connection, projects: [&str; 2]| {
            let tx = conn.transaction().unwrap();
            tx.execute("DELETE FROM catalog_use", []).unwrap();
            for project in projects {
                tx.execute(
                    "INSERT INTO catalog_use VALUES (?1,'project',?2,'entorhinal','auto',?3)",
                    rusqlite::params![PACKAGE, project, STAMP],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        };
        // Record the pack uses directly so this fixture does not depend on
        // automatic default assignment to exercise the removal planner.
        uses(&mut conn, ["served-project", "a-project"]);
        let params = json!({"package":PACKAGE});
        let plan = record(
            &f,
            &mut records,
            if offline {
                "preview_null_reset"
            } else {
                "preview_default_reset"
            },
            PREVIEW,
            params.clone(),
        )
        .await;
        let package = (!offline).then_some(DEFAULT);
        let version = (!offline).then_some("1.0.0");
        assert_eq!(
            plan["project_resets"],
            json!([
                {"project":"a-project","package":package,"version":version},
                {"project":"served-project","package":package,"version":version}
            ]),
            "{plan}"
        );
        uses(&mut conn, ["a-project", "served-project"]);
        assert_eq!(f.success(DIRECT, PREVIEW, params.clone()).await, plan);

        if !offline {
            conn.execute(
                "INSERT INTO catalog_use VALUES (?1,'kind',?2,'entorhinal','refuse',?3)",
                rusqlite::params![PACKAGE, DOMAIN, STAMP],
            )
            .unwrap();
            let refused = record(
                &f,
                &mut records,
                "refusing_uses_only",
                PREVIEW,
                params.clone(),
            )
            .await;
            assert_eq!(refused["code"], "package_in_use");
            assert_eq!(
                refused["detail"]["users"],
                json!([{"package":PACKAGE,"user":{"kind":"kind","id":DOMAIN},"owner":"entorhinal","detach":"refuse"}])
            );
            let stale = json!({"package":PACKAGE,"plan_digest":plan["plan_digest"],"request_key":"stale-kind"});
            let stale = record(
                &f,
                &mut records,
                "kind_row_makes_approval_stale",
                REMOVE,
                stale,
            )
            .await;
            assert_eq!(stale["code"], "operator_approval_stale");
            conn.execute("DELETE FROM catalog_use WHERE user_kind='kind'", [])
                .unwrap();
        }

        let request = json!({"package":PACKAGE,"plan_digest":plan["plan_digest"],"request_key":"remove-pack"});
        let reply = record(
            &f,
            &mut records,
            if offline {
                "remove_with_null_reset"
            } else {
                "remove_with_default_reset"
            },
            REMOVE,
            request.clone(),
        )
        .await;
        assert_eq!(reply["noop"], false, "{reply}");
        assert_eq!(f.success(DIRECT, REMOVE, request).await, reply);
        let summaries = confirmer.summaries.lock().unwrap();
        let removal = summaries
            .iter()
            .find(|summary| summary.starts_with("Remove "))
            .unwrap();
        assert!(
            removal.contains(PACKAGE)
                && removal.contains("2 uses")
                && removal.chars().count() <= 200
        );
        let packs: Vec<(String, Option<String>)> = conn
            .prepare("SELECT name,legacy_version FROM project_pack ORDER BY project_id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let selection = db.catalog_install_selection().unwrap();
        if offline {
            assert!(packs.is_empty());
            assert!(selection.pins.is_empty());
        } else {
            assert_eq!(packs, vec![(DEFAULT.into(), None); 2]);
            assert_eq!(selection.pins[0].name, DEFAULT);
            assert_eq!(selection.pins[0].installed_by, InstalledBy::Default);
            assert_eq!(selection.incarnation(BASE), "base-incarnation");
            assert_eq!(
                selection
                    .closure
                    .iter()
                    .find(|pin| pin.name == BASE)
                    .unwrap()
                    .version,
                "1.0.0"
            );
            assert!(plan["leaving"]
                .as_array()
                .unwrap()
                .iter()
                .all(|pin| pin["name"] != BASE));
        }
        assert!(
            db.verify().unwrap().ok,
            "journal replay must reproduce the reset"
        );
    }
    published_file("catalog-remove-v1", "project-resets.json", records);
}
