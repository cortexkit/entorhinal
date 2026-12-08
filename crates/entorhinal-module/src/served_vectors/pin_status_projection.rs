use super::*;
use entorhinal_catalog::{record::MemoryRole, Kind};
use entorhinal_core::catalog_agent::{CatalogPin, PinWriteRequest};

async fn capture(fixture: &Fixture, records: &mut Vec<String>, case: &str) -> Value {
    let (record, reply) = fixture
        .record("context.session", json!({"agent_id":ASSISTANT}))
        .await;
    records.push(record.replacen("  {", &format!("  {{\"case\":{},", json!(case)), 1));
    reply
}

pub(super) async fn roundtrip() {
    let fixture = Fixture::new("agent-identity-pin-projection").await;
    let source = fixture.snapshot();
    seed_agent(&source, ASSISTANT, "Lin", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let store = fixture.handler.with_store(|s| Ok(s.clone())).unwrap();
    let mut memory = CatalogPin {
        name: "@example/memory".into(),
        version: "1.0.0".into(),
        kind: Kind::MemoryProfile,
        role: None,
        manifest_sha256: "a".repeat(64),
        archive_sha256: "b".repeat(64),
        publisher_fingerprint: "c".repeat(64),
        root: true,
        range: Some("^1.0.0".into()),
    };
    store
        .with_principal("reserved:prefrontal")
        .catalog_set_pins(
            PinWriteRequest {
                agent_id: ASSISTANT.into(),
                pins: vec![memory.clone()],
                request_key: Some("pin-projection".into()),
            },
            700,
        )
        .unwrap();

    let conn = Connection::open(fixture.dir.join("store.db")).unwrap();
    let mut records = Vec::new();
    // The old per-agent pin no longer contributes a status projection. The
    // active-generation cases in pin-status-projection.json replace that setup.
    let legacy = capture(&fixture, &mut records, "legacy-pin-ignored").await;
    assert_eq!(legacy["result"]["pins"], json!([]));
    let persona = CatalogPin {
        name: "@example/persona".into(),
        kind: Kind::Persona,
        ..memory.clone()
    };
    memory.root = false;
    memory.range = None;
    memory.role = Some(MemoryRole::Agent);
    let facts = json!({"pins":[],"dependency_of":{},"requires":{(&persona.name):[&memory.name]}});
    conn.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,install_pins) VALUES('pin-projection-fleet','install','active',?1,'',700,?2)", params![json!([memory, persona]).to_string(), facts.to_string()]).unwrap();
    conn.execute("INSERT INTO catalog_use(package,user_kind,user_id,owner,detach,incarnation) VALUES('@example/persona','agent',?1,'prefrontal','auto','legacy')", [ASSISTANT]).unwrap();

    for (case, state) in [
        ("available", json!("available")),
        ("withdrawn", json!("withdrawn")),
        ("tombstoned", json!("tombstoned")),
        ("revoked", json!("revoked")),
        ("future-state", json!("future-state")),
        ("null-state", Value::Null),
        ("boolean-state", json!(false)),
        ("number-state", json!(7)),
        ("array-state", json!([1, "two"])),
        ("object-state", json!({"future": [true, null]})),
    ] {
        conn.execute("INSERT OR REPLACE INTO catalog_status(name,version,sequence,changed_at,published_at,signer_index,canonical,signature) VALUES('@example/memory','1.0.0',2,'2026-10-02T00:00:00Z','2026-10-01T00:00:00Z',0,?1,'')", [json!({"state":state,"published_at":"2026-10-01T00:00:00Z"}).to_string()]).unwrap();
        let reply = capture(&fixture, &mut records, case).await;
        assert_eq!(reply["result"]["pins"][0]["name"], "@example/memory");
        assert_eq!(reply["result"]["pins"][0]["status"]["state"], state);
        let typed: aid::Outcome<aid::ContextSessionReply> = serde_json::from_value(reply).unwrap();
        let aid::Outcome::Success(success) = typed else {
            panic!("pin projection was refused")
        };
        let typed_state = &success.result.pins[0].status.as_ref().unwrap().state;
        if !state.is_string() {
            assert!(matches!(typed_state, aid::PinStatusState::Json(value) if value == &state));
        }
    }
    conn.execute("UPDATE catalog_status SET canonical='{}'", [])
        .unwrap();
    let reply = capture(&fixture, &mut records, "missing-state").await;
    assert_eq!(
        reply["result"]["pins"][0]["status"],
        json!({"state":null,"blocked":false})
    );
    conn.execute("UPDATE catalog_status SET canonical='not-json'", [])
        .unwrap();
    let reply = capture(&fixture, &mut records, "invalid-status-record").await;
    assert_eq!(reply["code"], "store_corrupt");
    assert_agent_identity_records(
        "served pin status projections",
        &records
            .iter()
            .map(|record| serde_json::from_str(record).unwrap())
            .collect::<Vec<_>>(),
    );
    published_file("context-v1", "pin-status-projection.json", records);
}
