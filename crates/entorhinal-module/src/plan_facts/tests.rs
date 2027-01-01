use super::*;
use crate::restore_cli::fleet_fixtures::{descriptor, fleet_fixture};
use cortexkit_test_support::ScratchDir;
use serde_json::json;

const HERE: &str = "00000000000000000000000000000001";
const PEER: &str = "00000000000000000000000000000002";
const OTHER: &str = "00000000000000000000000000000003";
const GROUP: &str = "00000000000000000000000000000010";

fn document(data: &Path) -> PathBuf {
    data.join(FOLDER).join(FILE)
}

async fn wait_for(data: &Path, expected: Value) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fs::read(document(data))
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                == Some(expected.clone())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {expected}, found {:?}",
            fs::read_to_string(document(data))
        )
    });
}

#[tokio::test]
async fn plan_facts_startup_without_a_group() {
    use subc_client_rs::ModuleHandler;

    let data = ScratchDir::new("plan-facts-startup");
    let handler = crate::ProjectsHandler::new().unwrap();
    handler
        .on_hello_ack(&crate::tests::hello_ack(&descriptor(data.path())))
        .await;
    wait_for(data.path(), json!({"v":1})).await;
    handler.stop_store_tasks().await;
    assert_eq!(fs::read(document(data.path())).unwrap(), br#"{"v":1}"#);
    let contents: Vec<_> = fs::read_dir(data.path().join(FOLDER))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(contents, [FILE]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(document(data.path()))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(data.path().join(FOLDER))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
}

#[tokio::test]
async fn plan_facts_group_of_one_has_an_empty_computer_list() {
    let data = ScratchDir::new("plan-facts-solo");
    let store = fleet_fixture(
        data.path(),
        HERE,
        GROUP,
        &[(HERE, Some("Fixture self"), false)],
    );
    let slot = Arc::new(Mutex::new(Some(store)));
    let publisher = Publisher::default();
    publisher.start(&slot);
    publisher.stop().await;
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(document(data.path())).unwrap()).unwrap(),
        json!({"v": 1, "group": GROUP, "computers": []})
    );
}

#[tokio::test]
async fn plan_facts_three_members_exclude_self_and_put_names_first() {
    let data = ScratchDir::new("plan-facts-three");
    let store = fleet_fixture(
        data.path(),
        HERE,
        GROUP,
        &[
            (HERE, Some("Fixture self"), false),
            (PEER, None, false),
            (OTHER, Some("Fixture label"), false),
        ],
    );
    let slot = Arc::new(Mutex::new(Some(store)));
    let publisher = Publisher::default();
    publisher.start(&slot);
    publisher.stop().await;
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(document(data.path())).unwrap()).unwrap(),
        json!({
            "v":1,"group":GROUP,"computers":[{"id":OTHER,"name":"Fixture label"},{"id":PEER,"name":null}],
        })
    );
}

#[test]
fn plan_facts_seven_members_keep_at_most_five_and_drop_whole_long_labels() {
    let ids: Vec<_> = (1..=7).map(|id| format!("{id:032x}")).collect();
    let make_fleet = |name: &str| RestoreFleet {
        id: Some(GROUP.into()),
        origin: Some(HERE.into()),
        members: ids
            .iter()
            .map(|id| (id.clone(), Some(name.into())))
            .collect(),
        ..Default::default()
    };
    let short = from_bytes(&encode(make_fleet("Fixture label"), Some(HERE))).unwrap();
    assert_eq!(
        short.members.keys().collect::<Vec<_>>(),
        ids[1..6].iter().collect::<Vec<_>>()
    );

    let name = "界".repeat(85);
    let bytes = encode(make_fleet(&name), Some(HERE));
    assert!(bytes.len() <= 1024);
    let facts = from_bytes(&bytes).unwrap();
    assert_eq!(facts.id.as_deref(), Some(GROUP));
    assert_eq!(
        facts.members.keys().collect::<Vec<_>>(),
        ids[1..4].iter().collect::<Vec<_>>()
    );
    assert!(facts
        .members
        .values()
        .all(|label| label.as_ref() == Some(&name)));
}

#[tokio::test]
async fn plan_facts_republish_after_a_rename_and_after_a_removal() {
    let data = ScratchDir::new("plan-facts-edits");
    let store = fleet_fixture(
        data.path(),
        HERE,
        GROUP,
        &[
            (HERE, None, false),
            (PEER, Some("Fixture old label"), false),
        ],
    );
    let slot = Arc::new(Mutex::new(Some(store.clone())));
    let publisher = Publisher::default();
    publisher.start(&slot);
    let facts = |computers| json!({"v":1,"group":GROUP,"computers":computers});
    wait_for(
        data.path(),
        facts(json!([{"id":PEER,"name":"Fixture old label"}])),
    )
    .await;

    store
        .apply_entry("fixture.rename", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE member_name SET display_name='Fixture new label' WHERE author=?1",
                [PEER],
            )?;
            Ok(())
        })
        .unwrap();
    wait_for(
        data.path(),
        facts(json!([{"id":PEER,"name":"Fixture new label"}])),
    )
    .await;

    store
        .apply_entry("fixture.remove", "{}", "test", None, |tx| {
            tx.execute(
                "INSERT INTO hub_membership VALUES(5,'member.removed',?1)",
                [json!({"box_id":PEER}).to_string()],
            )?;
            tx.execute("UPDATE identity_log_state SET last_applied_position=5", [])?;
            Ok(())
        })
        .unwrap();
    wait_for(data.path(), facts(json!([]))).await;
    publisher.stop().await;
}

#[test]
fn plan_facts_unchanged_view_does_not_touch_the_file() {
    let data = ScratchDir::new("plan-facts-unchanged");
    let store = RegistryStore::open(&descriptor(data.path())).unwrap();
    let slot = Arc::new(Mutex::new(Some(store)));
    let weak = Arc::downgrade(&slot);
    let mut publication = Publication::default();
    publication.refresh(&weak);
    let path = document(data.path());
    assert!(path.exists());
    fs::remove_file(&path).unwrap();
    publication.refresh(&weak);
    assert!(!path.exists(), "a repeated view should not touch the disk");
}

#[tokio::test]
async fn plan_facts_foreign_store_writes_nothing() {
    let data = ScratchDir::new("plan-facts-foreign");
    let store = fleet_fixture(
        data.path(),
        HERE,
        GROUP,
        &[(HERE, None, false), (PEER, None, false)],
    );
    store.check_store_origin(Some(OTHER), 99).unwrap();
    assert!(store.is_foreign());
    let slot = Arc::new(Mutex::new(Some(store)));
    let publisher = Publisher::default();
    publisher.start(&slot);
    publisher.stop().await;
    assert!(!data.path().join(FOLDER).exists());
}
