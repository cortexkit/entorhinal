use super::*;

const VERSION: &str = "1.0.0";
const PUBLISHED: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/published-linear-with-picks.json");
const REVIEWED_LINEAR: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/linear-with-picks.json");

fn assert_review(f: &Fixture, case: &str, review: &Value, check: &Value, oauth: &str) {
    assert_eq!(
        review["sections"],
        json!([{
            "module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"],
        }]),
        "{case}"
    );
    assert_eq!(check["facts"][0]["choices"], json!([]), "{case}");

    let connect_ref = assert_connect_ref(&review["needs"][0]["connect_ref"]);
    let mut need = json!({
        "provider":oauth,"consumer":"plexus","connect_ref":connect_ref,
        "package":LINEAR,"version":VERSION,
    });
    if oauth == "mcp" {
        need["resource"] = json!(LINEAR_URL);
    }
    assert_eq!(review["needs"], json!([need]), "{case}");

    let mut picks = check["card_picks"].clone();
    let sections = picks["sections"].as_array_mut().expect("pick sections");
    assert_eq!(sections.len(), 1, "{case}");
    assert_eq!(sections[0]["key"], "alfonsos", "{case}");
    sections[0]["package"] = json!(LINEAR);
    sections[0]["version"] = json!(VERSION);
    assert_eq!(review["picks"], picks, "{case}");

    let id = review["review_id"].as_str().unwrap();
    let stored = f.store().catalog_review_v2(id).unwrap().unwrap();
    assert_eq!(&stored.reply(), review, "{case}");
    assert_eq!(stored.internal["card_picks"], picks, "{case}");
}

#[tokio::test]
async fn catalog_review_v2_plugin_picks_vectors() {
    let mut records = Vec::new();
    for (case, recording, oauth, writes) in [
        ("published-linear-with-picks", PUBLISHED, "mcp", None),
        ("linear-with-picks", REVIEWED_LINEAR, "linear", Some(3)),
    ] {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        configure_first_party(&mut f);
        let registry = &f.registry;
        let release = plugin_version(registry, LINEAR, VERSION, LINEAR_URL, Some(oauth), writes);
        list_section_versions(registry, LINEAR, &[release]);

        let check = recorded_reply(recording);
        let canonical = entorhinal_catalog::jcs::to_string(&check["card_picks"]).unwrap();
        let digest = entorhinal_catalog::sha256_hex(canonical);
        assert_eq!(check["picks_digest"], digest, "{case}");
        let answer = check.clone();
        modules.answer("plexus", move |params| {
            assert_eq!(params["review"], "compact/v2", "{case}");
            assert_eq!(params["packages"][0]["name"], LINEAR, "{case}");
            assert_eq!(params["packages"][0]["version"], VERSION, "{case}");
            answer.clone()
        });

        let route = bind(&f, 75, crate::tests::app_stamp()).await;
        let mut recorder = SectionRecorder {
            f: &f,
            route,
            prefix: case,
            records: &mut records,
        };
        let review = recorder.prepare("prepare", add(LINEAR)).await;
        assert_review(&f, case, &review, &check, oauth);

        if case == "published-linear-with-picks" {
            let mut invalid = apply(&review, "published-linear-invalid-pick");
            invalid["selections"] = json!({"alfonsos":["agent_000000000000ffff"]});
            let refused = routed(
                &f,
                route,
                recorder.records,
                "published-linear-with-picks-apply-invalid",
                APPLY,
                invalid,
            )
            .await;
            assert_eq!(
                refused,
                json!({"code":"pick_invalid","message":"selection does not match the offered picks",
                    "detail":{"section":"alfonsos"}}),
                "{case}"
            );
        }

        let selections = if oauth == "mcp" {
            json!({"alfonsos":["agent_0000000000000001","agent_0000000000000002"]})
        } else {
            json!({"alfonsos":["agent_0000000000000001"]})
        };
        let mut args = apply(&review, case);
        args["selections"] = selections.clone();
        let applied = recorder.call("apply", APPLY, args).await;
        assert_eq!(applied["state"], "applied", "{case}");

        // The apply saves a separate approval proof for the consumer.
        let card = f.store().catalog_pending_install_card().unwrap().unwrap();
        let params = json!({"card_id":card});
        let method = crate::catalog_card_status::METHOD;
        let outcome = f
            .op(crate::tests::reserved("plexus"), method, params.clone())
            .await;
        let status = record(
            &format!("{case}-plexus-card-status"),
            method,
            &params,
            outcome,
            recorder.records,
        );
        assert_eq!(status["result"]["state"], "approved", "{case}: {status}");
        assert_eq!(
            status["result"]["subject"],
            json!({"name":LINEAR,"version":VERSION}),
            "{case}"
        );
        assert_eq!(
            status["result"]["facts"]["plexus"],
            json!({(LINEAR):check["facts"][0]}),
            "{case}"
        );
        assert_eq!(
            status["result"]["selections"],
            json!({"plexus":selections}),
            "{case}"
        );
        assert_eq!(status["result"]["picks_digest"], digest, "{case}");
    }
    publish("plugin-picks.json", records);
}
