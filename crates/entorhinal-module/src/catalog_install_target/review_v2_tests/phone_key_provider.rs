use super::*;

const PLUGIN: &str = "@cortexkit/plugin-api-key";
const PLUGIN_VERSION: &str = "1.0.0";
const PLEXUS_PLAIN: &str =
    include_str!("../../../tests/fixtures/catalog-phone-key-provider/plugin-check-api-key.json");
const PLEXUS_V2: &str = include_str!(
    "../../../tests/fixtures/catalog-phone-key-provider/plugin-review-v2-api-key.json"
);
const FLOW: &str = "@example/flow-watch";
const NOTE_FLOW: &str = "@example/flow-note";
const FLOW_VERSION: &str = "1.0.0";
const KEYED_PERSONA: &str = "@example/persona-keyed-flows";
const BASAL_PLAIN: &str =
    include_str!("../../../tests/fixtures/catalog-phone-key-provider/plain-check.json");
const BASAL_V2: &str =
    include_str!("../../../tests/fixtures/catalog-phone-key-provider/compact-v2-check.json");
const BASAL_TWO_FLOWS: &str =
    include_str!("../../../tests/fixtures/catalog-phone-key-provider/added-two-keyed-flows.json");

fn serve_api_key_plugin(f: &mut Fixture, modules: &Modules) {
    configure_first_party(f);
    let registry = &f.registry;
    let release = section_package(
        registry,
        PLUGIN,
        PLUGIN_VERSION,
        "plugin",
        "Exa service connection",
        json!({
            "skills":[],"flows":[],
            "connector":{"manifest":"connector.json","auth":{"method":"api_key","key_provider":"exa"},
                "actions":{"reads":2,"writes":0}},
            "capability":{"tag":"plugin:cortexkit.api_key/v1","title":"Exa",
                "summary":"Search the web with Exa","guide":"GUIDE.md"},
        }),
        &[
            (
                "connector.json",
                br#"{"name":"Exa","type":"mcp_remote","url":"https://mcp.exa.ai/mcp"}"#,
            ),
            ("GUIDE.md", b"Search the web with Exa.\n"),
        ],
    );
    list_section_versions(registry, PLUGIN, &[release]);
    modules.answer("plexus", |params| {
        assert_eq!(params["packages"][0]["name"], PLUGIN);
        assert_eq!(params["packages"][0]["version"], PLUGIN_VERSION);
        recorded_reply(match params.get("review") {
            Some(review) if review == "compact/v2" => PLEXUS_V2,
            None => PLEXUS_PLAIN,
            Some(other) => panic!("unexpected Plexus check review mode: {other}"),
        })
    });
}

fn serve_keyed_flow(f: &Fixture) {
    // The compact reply names the executable by digest; the plain reply has
    // the script bytes needed to serve a matching signed package.
    let plain: Value = serde_json::from_str(BASAL_PLAIN).unwrap();
    let script = plain["response"]["result"]["flows"][0]["flow"]["source"]["text"]
        .as_str()
        .unwrap();
    serve_flow_release(
        &f.registry,
        FLOW,
        FLOW_VERSION,
        "src/main.js",
        script.as_bytes(),
        None,
    );
}

fn serve_keyed_persona(f: &Fixture, modules: &Modules, reply: Value) {
    // The recorded compact reply identifies this script by digest and length.
    serve_flow_release(
        &f.registry,
        NOTE_FLOW,
        FLOW_VERSION,
        "src/main.js",
        b"return 2;",
        None,
    );
    serve_persona_with_flows(&f.registry, KEYED_PERSONA, &[FLOW, NOTE_FLOW]);

    modules.answer("basal", move |params| {
        assert_eq!(params["review"], "compact/v2");
        let mut names: Vec<_> = params["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|package| {
                assert_eq!(package["kind"], "flow");
                assert_eq!(package["version"], FLOW_VERSION);
                assert!(package.get("status").is_none());
                package["name"].as_str().unwrap()
            })
            .collect();
        names.sort_unstable();
        assert_eq!(names, [NOTE_FLOW, FLOW]);
        reply.clone()
    });
}

fn answer_single_keyed_flow(modules: &Modules) {
    modules.answer("basal", |params| {
        assert_eq!(params["packages"][0]["name"], FLOW);
        assert_eq!(params["packages"][0]["version"], FLOW_VERSION);
        assert_eq!(params["review"], "compact/v2");
        let mut reply: Value = serde_json::from_str(BASAL_V2).unwrap();
        // Older Automations single-flow replies named only the provider. Keep
        // exercising the fallback that infers the package and version.
        for need in reply["needs"].as_array_mut().unwrap() {
            let need = need.as_object_mut().unwrap();
            need.remove("package");
            need.remove("version");
        }
        reply
    });
}

fn assert_provider_need(
    review: &Value,
    provider: &str,
    consumer: &str,
    package: &str,
    version: &str,
) {
    let connect_ref = review["needs"][0]["connect_ref"].as_str().unwrap();
    assert!(entorhinal_catalog::is_hex(connect_ref, 32));
    assert_eq!(
        review["needs"],
        json!([{
            "provider":provider,"consumer":consumer,"connect_ref":connect_ref,
            "package":package,"version":version,
        }])
    );
}

async fn record_readback(recorder: &mut SectionRecorder<'_>, case: &str, review: &Value) {
    let read = recorder
        .call(case, GET, json!({"review_id":review["review_id"]}))
        .await;
    assert_eq!(&read, review);
}

#[tokio::test]
async fn catalog_review_v2_phone_key_provider_vectors() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    serve_api_key_plugin(&mut f, &modules);
    serve_keyed_flow(&f);
    answer_single_keyed_flow(&modules);
    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 74, crate::tests::phone_stamp(None)).await,
        prefix: "phone",
        records: &mut records,
    };

    let review = recorder
        .prepare(
            "prepare-plugin-api-key",
            section_change("add", PLUGIN, PLUGIN_VERSION),
        )
        .await;
    assert_provider_need(&review, "exa", "plexus", PLUGIN, PLUGIN_VERSION);
    assert_eq!(
        review["sections"],
        json!([{
            "module_id":"plexus","label":"Plugins (Service Connections)","facts":recorded_reply(PLEXUS_V2)["facts"],
        }])
    );
    record_readback(&mut recorder, "get-plugin-api-key", &review).await;

    let review = recorder
        .prepare(
            "prepare-flow-watch",
            section_change("add", FLOW, FLOW_VERSION),
        )
        .await;
    assert_provider_need(&review, "openai", "basal", FLOW, FLOW_VERSION);
    record_readback(&mut recorder, "get-flow-watch", &review).await;

    serve_keyed_persona(&f, &modules, serde_json::from_str(BASAL_TWO_FLOWS).unwrap());
    let review = recorder
        .prepare("prepare-persona-keyed-flows", add(KEYED_PERSONA))
        .await;
    let checks = modules.checks("basal");
    assert_eq!(checks.len(), 2);
    let connect_ref = checks[1]["connect_ref"].as_str().unwrap();
    assert!(entorhinal_catalog::is_hex(connect_ref, 32));
    assert_eq!(
        review["needs"],
        json!([
            {"provider":"github","consumer":"basal","connect_ref":connect_ref,
                "package":NOTE_FLOW,"version":FLOW_VERSION},
            {"provider":"openai","consumer":"basal","connect_ref":connect_ref,
                "package":NOTE_FLOW,"version":FLOW_VERSION},
            {"provider":"openai","consumer":"basal","connect_ref":connect_ref,
                "package":FLOW,"version":FLOW_VERSION},
        ])
    );
    record_readback(&mut recorder, "get-persona-keyed-flows", &review).await;

    publish("phone-key-provider.json", records);
}

#[tokio::test]
async fn catalog_review_v2_phone_key_provider_refuses_unbound_need_for_two_flows() {
    let V2 { f, modules, .. } = v2_fixture().await;
    serve_keyed_flow(&f);
    let mut reply: Value = serde_json::from_str(BASAL_TWO_FLOWS).unwrap();
    reply["needs"][0] = json!({"provider":"github"});
    serve_keyed_persona(&f, &modules, reply);

    let route = bind(&f, 74, crate::tests::phone_stamp(None)).await;
    let error = refusal(on_route(&f, route, PREPARE, &add(KEYED_PERSONA)).await);
    assert_eq!(error["code"], "consumer_contract_violation");
    assert_eq!(
        error["detail"],
        json!({"module_id":"basal","field":"needs"})
    );
}
