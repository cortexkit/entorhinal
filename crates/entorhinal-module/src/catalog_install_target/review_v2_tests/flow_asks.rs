use super::*;

const NAME: &str = "@example/flow-watch";
const VERSION: &str = "2.0.0";
const SCRIPT: &[u8] = b"return 'unchanged-update-source';";
const REPLY: &[u8] =
    include_bytes!("../../../tests/fixtures/catalog-flow-asks-v1/update-empty.json");

#[tokio::test]
async fn catalog_flow_asks_compact_v2_update() {
    assert_eq!(
        sha256_hex(REPLY),
        "7d87b449afa7dd555f4cb1a06ed8e475715c01d987c50b315eeadc73253e9299"
    );
    let mut without: Value = serde_json::from_slice(REPLY).unwrap();
    let flow = &mut without["flows"][0];
    assert_eq!(
        flow.as_object_mut().unwrap().remove("asks"),
        Some(json!(false))
    );
    assert_eq!(flow["flow"]["source"]["sha256"], sha256_hex(SCRIPT));

    let V2 { f, modules, .. } = v2_fixture().await;
    let scripts = BTreeMap::from([(NAME.to_owned(), SCRIPT.to_vec())]);
    modules.answer("basal", move |params| {
        if params["review"] != "compact/v2" {
            return json!({"ok":true,"card_section":"Installs the flow-watch fixture."});
        }
        let mut flow = flow_view(&params["packages"][0], &scripts);
        flow["flow"]["source"]["member"] = json!("src/main.js");
        json!({"ok":true,"flows":[flow]})
    });
    let releases = ["1.0.0", VERSION]
        .map(|version| flow_release(&f.registry, NAME, version, "src/main.js", SCRIPT, None));
    list_section_versions(&f.registry, NAME, &releases);
    let prior = result(app(&f, PREPARE, section_change("add", NAME, "1.0.0")).await);
    assert_eq!(
        result(app(&f, APPLY, apply(&prior, "install-before-flow-asks")).await)["state"],
        "applied"
    );
    prepare_generation(&f, "before-flow-asks").await;
    let acked = result(
        f.op(
            crate::tests::reserved("basal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"before-flow-asks"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active");

    let route = bind(&f, 74, crate::tests::phone_stamp(None)).await;
    let mut params = section_change("update", NAME, VERSION);
    let change = serde_json::from_value(params["change"].clone()).unwrap();
    let mut samples = Vec::new();
    let mut stored_contents = Vec::new();
    let mut outer_replies = Vec::new();
    let with: Value = serde_json::from_slice(REPLY).unwrap();
    for (case, reply, has_asks) in [("with-asks", with, true), ("without-asks", without, false)] {
        let update = reply["flows"][0]["flow"]["update"].clone();
        modules.answer("basal", move |params| {
            assert_eq!(params["review"], "compact/v2");
            let packages = params["packages"].as_array().unwrap();
            assert_eq!(packages.len(), 1);
            assert_eq!(packages[0]["name"], NAME);
            assert_eq!(packages[0]["version"], VERSION);
            reply.clone()
        });

        let mut records = Vec::new();
        let prepare = routed(
            &f,
            route,
            &mut records,
            &format!("prepare-{case}"),
            PREPARE,
            params.clone(),
        )
        .await;
        let review = &prepare["result"];
        assert_eq!(review["complete"], true, "{prepare}");
        let fact = &review["sections"][0]["facts"][0];
        assert_eq!(fact["package"], NAME);
        assert_eq!(fact["flow"]["update"], update);
        assert!(fact.get("asks").is_none());
        let id = review["review_id"].as_str().unwrap();
        let get = routed(
            &f,
            route,
            &mut records,
            &format!("get-{case}"),
            GET,
            json!({"review_id":id}),
        )
        .await;
        assert_eq!(prepare, get);

        let stored = f.store().catalog_review_v2(id).unwrap().unwrap();
        let (built, no_new_asks) = f
            .tools
            .handler
            .install_work()
            .without_trust_writes()
            .build_automatic_review_for_test(
                &change,
                stored.internal["connect_ref"].as_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(built.digest, stored.digest);
        let expected = has_asks
            .then(|| (NAME.to_owned(), VERSION.to_owned()))
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(no_new_asks, expected);

        let content =
            serde_json::to_string(&(&stored.body, &stored.internal, &stored.digest)).unwrap();
        assert!(!content.contains("\"asks\""));
        let mut content = [content];
        normalize_review_handles(&mut content);
        stored_contents.extend(content);

        // A replacement holds the connection reference fixed. Separately
        // normalize each exchange's newly minted review and source handles.
        if let Some(previous_id) = params["replaces"].as_str() {
            for record in &mut records {
                *record = record.replace(previous_id, "<previous-review-id>");
            }
        }
        params["replaces"] = json!(id);
        normalize_review_handles(&mut records);
        for record in &records {
            let record: Value = serde_json::from_str(record).unwrap();
            outer_replies.push(record["reply_bytes"].as_str().unwrap().to_owned());
        }
        samples.extend(records);
    }
    assert_eq!(stored_contents[0], stored_contents[1]);
    for reply in &outer_replies[1..] {
        assert_eq!(reply, &outer_replies[0]);
    }
    // The test compares the actual digests above; the published bytes use a
    // placeholder because an installed release has a random incarnation.
    mask_review_digests(&mut samples);
    published_file("catalog-flow-asks-v1", "update-empty.json", samples);
}
