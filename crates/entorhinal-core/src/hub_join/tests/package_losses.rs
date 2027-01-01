use super::{held_here, join_agent, residence, Fixture, JoinPlan};
use crate::catalog_agent::CatalogPin;
use serde_json::{json, Value};

const ASSISTANT: &str = "@example/assistant";
const FIRST: &str = "agent_0000000000000001";
const SECOND: &str = "agent_0000000000000002";

fn capture(local: &Fixture, fleet: &Fixture) -> JoinPlan {
    JoinPlan::build(
        "target-hub",
        local.store.capture_hub_join(true).unwrap(),
        fleet.store.capture_hub_join(false).unwrap(),
        "box-a",
        "Workshop",
        200,
    )
    .unwrap()
}

fn select(fixture: &Fixture, name: &str, version: &str, root: bool) {
    let mut fields = json!({
        "name": name, "version": version, "kind": "skill", "root": root,
        "range": format!("={version}"), "manifest_sha256": "11".repeat(32),
        "archive_sha256": "22".repeat(32), "publisher_fingerprint": "33".repeat(32),
    });
    if name.ends_with("-pack") {
        fields["kind"] = json!("memory-profile");
        fields["role"] = json!("project");
    }
    let pin: CatalogPin = serde_json::from_value(fields).unwrap();
    fixture
        .store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO catalog_install_lock(name,pin) VALUES(?1,?2)",
                [name, &serde_json::to_string(&pin).unwrap()],
            )
        })
        .unwrap();
}

fn use_package(fixture: &Fixture, agent: &str, package: &str, owner: &str) {
    fixture
        .store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO catalog_use VALUES(?1,'agent',?2,?3,'auto','legacy')",
                [package, agent, owner],
            )
        })
        .unwrap();
}

fn add_agent(fixture: &Fixture, id: &str, name: &str) {
    fixture
        .store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.create",
            json!({"name":name,"role":"workspace_head","workspace_id":"Work","tag":"fixture","request_key":id}),
            100,
            Some(id),
        )
        .unwrap();
}

fn summary_contains(report: &Value, line: &str) -> bool {
    report["summary"]
        .as_array()
        .unwrap()
        .iter()
        .any(|value| value == line)
}

#[test]
fn hub_join_package_losses_lists_two_users_in_name_order_and_pins_by_agent_then_package() {
    let local = Fixture::new("join-package-users");
    let fleet = Fixture::new("join-package-users-target");
    join_agent(&local, "Fonso Z", FIRST);
    add_agent(&local, SECOND, "Fonso A");
    for id in [FIRST, SECOND] {
        held_here(&local, id);
    }
    let notes = "@example/notes";
    select(&local, notes, "2.0.0", true);
    select(&local, ASSISTANT, "1.0.0", true);
    use_package(&local, FIRST, notes, "fixture");
    use_package(&local, FIRST, ASSISTANT, "fixture");
    use_package(&local, FIRST, ASSISTANT, "second-owner");
    use_package(&local, SECOND, ASSISTANT, "fixture");
    let plan = capture(&local, &fleet);
    assert_eq!(
        plan.report["dropped_pins"],
        json!([
            {"agent_id":FIRST,"packages":["@example/assistant@1.0.0","@example/notes@2.0.0"]},
            {"agent_id":SECOND,"packages":["@example/assistant@1.0.0"]}
        ])
    );
    assert_eq!(
        plan.report["dropped_packages"],
        json!([
            {"name":ASSISTANT,"version":"1.0.0","used_by":["Fonso A","Fonso Z"]},
            {"name":notes,"version":"2.0.0","used_by":["Fonso Z"]}
        ])
    );
    assert!(summary_contains(&plan.report, "@example/assistant isn't installed on the other computers and goes from this one. Fonso A and Fonso Z use it."));
}

#[test]
fn hub_join_package_losses_lists_an_unused_root_but_not_its_dependency() {
    let local = Fixture::new("join-package-unused");
    let fleet = Fixture::new("join-package-unused-target");
    select(&local, ASSISTANT, "1.0.0", true);
    select(&local, "@example/dependency", "1.0.0", false);
    let plan = capture(&local, &fleet);
    assert_eq!(plan.report["dropped_pins"], json!([]));
    assert_eq!(
        plan.report["dropped_packages"],
        json!([
            {"name":ASSISTANT,"version":"1.0.0","used_by":[]}
        ])
    );
    assert!(summary_contains(
        &plan.report,
        "@example/assistant isn't installed on the other computers and goes from this one."
    ));
}

#[test]
fn hub_join_package_losses_names_a_starter_package_only_if_a_fonso_uses_it() {
    let local = Fixture::new("join-package-starter");
    let fleet = Fixture::new("join-package-starter-target");
    join_agent(&local, "Fonso A", FIRST);
    held_here(&local, FIRST);
    for name in [ASSISTANT, "@example/starter"] {
        select(&local, name, "1.0.0", true);
        local
            .store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO catalog_install_pin(name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,set_at_ms)
                     VALUES(?1,'1.0.0','skill',?2,?3,?4,'default',1)",
                    [name, &"11".repeat(32), &"22".repeat(32), &"33".repeat(32)],
                )
            })
            .unwrap();
    }
    use_package(&local, FIRST, ASSISTANT, "fixture");
    let plan = capture(&local, &fleet);
    assert_eq!(
        plan.report["dropped_packages"],
        json!([{"name":ASSISTANT,"version":"1.0.0","used_by":["Fonso A"]}])
    );
}

#[test]
fn hub_join_package_losses_ignores_any_version_already_installed_there() {
    let local = Fixture::new("join-package-version");
    let fleet = Fixture::new("join-package-version-target");
    select(&local, ASSISTANT, "1.0.0", true);
    select(&local, "@example/writer", "1.0.0", true);
    select(&fleet, ASSISTANT, "2.0.0", true);
    let plan = capture(&local, &fleet);
    assert_eq!(
        plan.report["dropped_packages"],
        json!([
            {"name":"@example/writer","version":"1.0.0","used_by":[]}
        ])
    );
}

#[test]
fn hub_join_package_losses_omits_users_that_stay_or_are_retired() {
    let local = Fixture::new("join-package-staying");
    let fleet = Fixture::new("join-package-staying-target");
    join_agent(&local, "Fonso Away", FIRST);
    add_agent(&local, SECOND, "Fonso Retired");
    local
        .store
        .with_principal("test")
        .agent_mutation_with_id(
            "agent.dispose",
            json!({"agent_id":SECOND,"request_key":"retire"}),
            110,
            None,
        )
        .unwrap();
    residence(
        &local,
        FIRST,
        1,
        json!({"v":1,"gen":1,"holder":"box-b","holder_ep":1,"writer":"box-b","forced":false}),
    );
    select(&local, ASSISTANT, "1.0.0", true);
    use_package(&local, FIRST, ASSISTANT, "fixture");
    use_package(&local, SECOND, ASSISTANT, "fixture");
    let plan = capture(&local, &fleet);
    assert_eq!(plan.report["staying"][0]["agent_id"], FIRST);
    assert_eq!(plan.report["dropped_pins"], json!([]));
    assert_eq!(
        plan.report["dropped_packages"],
        json!([
            {"name":ASSISTANT,"version":"1.0.0","used_by":[]}
        ])
    );
}

#[test]
fn hub_join_package_losses_uses_the_carried_fonsos_new_name() {
    let local = Fixture::new("join-package-rename");
    let fleet = Fixture::new("join-package-rename-target");
    join_agent(&local, "Fonso A", FIRST);
    join_agent(&fleet, "Fonso A", SECOND);
    held_here(&local, FIRST);
    select(&local, ASSISTANT, "1.0.0", true);
    use_package(&local, FIRST, ASSISTANT, "fixture");
    let plan = capture(&local, &fleet);
    assert_eq!(plan.report["agents"][0]["renamed_to"], "Fonso A-Workshop");
    assert_eq!(
        plan.report["dropped_packages"][0]["used_by"],
        json!(["Fonso A-Workshop"])
    );
    assert!(summary_contains(&plan.report, "@example/assistant isn't installed on the other computers and goes from this one. Fonso A-Workshop uses it."));
}

#[test]
fn hub_join_package_losses_limits_the_summary_but_not_the_structured_data() {
    let local = Fixture::new("join-package-many");
    let fleet = Fixture::new("join-package-many-target");
    for i in (0..12).rev() {
        select(&local, &format!("@example/package-{i:02}"), "1.0.0", true);
    }
    join_agent(&local, "Fonso 1", FIRST);
    for i in 1..=5 {
        let id = format!("agent_{i:016x}");
        if i > 1 {
            add_agent(&local, &id, &format!("Fonso {i}"));
        }
        held_here(&local, &id);
        use_package(&local, &id, "@example/package-00", "fixture");
    }
    let plan = capture(&local, &fleet);
    let packages = plan.report["dropped_packages"].as_array().unwrap();
    assert_eq!(packages.len(), 12);
    assert_eq!(
        packages[0]["used_by"],
        json!(["Fonso 1", "Fonso 2", "Fonso 3", "Fonso 4", "Fonso 5"])
    );
    let summary = plan.report["summary"].as_array().unwrap();
    let losses: Vec<_> = summary
        .iter()
        .filter_map(Value::as_str)
        .filter(|line| line.contains("isn't installed"))
        .collect();
    let expected: Vec<_> = (0..10)
        .map(|i| {
            format!(
        "@example/package-{i:02} isn't installed on the other computers and goes from this one.{}",
        if i == 0 { " Fonso 1, Fonso 2, Fonso 3 and 2 more use it." } else { "" },
    )
        })
        .collect();
    assert_eq!(losses, expected);
    assert_eq!(
        summary.last().unwrap(),
        "2 more packages aren't installed on the other computers and go from this one."
    );
}

#[test]
fn hub_join_package_losses_reports_pack_on_new_and_matched_projects_only_if_lost() {
    let local = Fixture::new("join-package-projects");
    let fleet = Fixture::new("join-package-projects-target");
    let pack = "@example/project-pack";
    let replacement = "@example/other-pack";
    select(&local, pack, "1.0.0", true);
    select(&fleet, pack, "2.0.0", true);
    select(&fleet, replacement, "1.0.0", true);
    let project = |fixture: &Fixture, id: &str, name: &str, root: &str, pack: &str| {
        fixture.store.db.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO project(project_id,name,implicit,created_at,updated_at) VALUES(?1,?2,0,1,1)", [id, name])?;
            tx.execute("INSERT INTO project_root_key(project_id,kind,root_key,created_at) VALUES(?1,'remote',?2,1)", [id, root])?;
            crate::project_pack::apply_name(tx, id, Some(pack), true, 100, "direct")
        }).unwrap();
    };
    project(&local, "pj-new", "New project", "example/new", pack);
    project(
        &local,
        "pj-replaced",
        "Matched project",
        "example/replaced",
        pack,
    );
    project(
        &fleet,
        "pj-same-root",
        "Fleet project",
        "example/replaced",
        replacement,
    );
    project(
        &local,
        "pj-retained",
        "Retained choice",
        "example/retained",
        pack,
    );
    project(
        &fleet,
        "pj-retained",
        "Retained choice",
        "example/retained",
        pack,
    );
    let plan = capture(&local, &fleet);
    assert_eq!(plan.report["dropped_packages"], json!([]));
    assert_eq!(
        plan.report["projects"],
        json!([
            {"old_id":"pj-new","new_id":"pj-new","name":"New project","matched":false,"placement_changed":false,"pack_dropped":"@example/project-pack@1.0.0"},
            {"old_id":"pj-replaced","new_id":"pj-same-root","name":"Matched project","matched":true,"placement_changed":false,"pack_dropped":"@example/project-pack@1.0.0"},
            {"old_id":"pj-retained","new_id":"pj-retained","name":"Retained choice","matched":true,"placement_changed":false}
        ])
    );
    for name in ["New project", "Matched project"] {
        assert!(summary_contains(
            &plan.report,
            &format!("Project {name} loses its chosen memory pack @example/project-pack@1.0.0.")
        ));
    }
    assert!(!plan
        .writes
        .iter()
        .any(|write| write["op"] == "project_pack.set"
            || write["tables"].get("project_pack").is_some()));
}
