use super::*;

#[tokio::test]
async fn catalog_retired_operations_refuse_without_writing() {
    let f = Fixture::new("catalog-retired").await;
    let before = f.handler.with_store(RegistryStore::generation).unwrap();
    let agent = json!({"agent_id":ASSISTANT});
    let removal = json!({"agent_id":ASSISTANT,"package":"@example/skill-test"});
    let mut records = Vec::new();
    for (op, params, replacement) in [
        (
            "catalog.app_install",
            removal.clone(),
            json!("catalog.install_target_set"),
        ),
        (
            "catalog.agent_generation",
            agent.clone(),
            json!("catalog.install_generation"),
        ),
        (
            "catalog.ack_activation",
            json!({"agent_id":ASSISTANT,"generation_id":"generation:legacy"}),
            json!("catalog.ack_activation"),
        ),
        (
            "catalog.agent_remove_preview",
            removal.clone(),
            json!("catalog.remove_from_all_preview"),
        ),
        (
            "catalog.agent_remove",
            removal,
            json!("catalog.remove_from_all"),
        ),
        ("catalog.trust_publisher", agent.clone(), Value::Null),
        ("catalog.publisher_trust", agent, Value::Null),
    ] {
        let (record, refusal) = f.record(op, params).await;
        assert_eq!(refusal["code"], "operation_retired");
        assert_eq!(refusal["detail"], json!({"replacement":replacement}));
        records.push(record);
    }
    assert_eq!(
        f.handler.with_store(RegistryStore::generation).unwrap(),
        before
    );
    let directory = "catalog-retired-v1";
    let file = "served.json";
    published_file(directory, file, records);
    if std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1") {
        let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(directory);
        let digest = entorhinal_catalog::sha256_hex(std::fs::read(folder.join(file)).unwrap());
        std::fs::write(folder.join("SHA256SUMS"), format!("{digest}  {file}\n")).unwrap();
    }
}
