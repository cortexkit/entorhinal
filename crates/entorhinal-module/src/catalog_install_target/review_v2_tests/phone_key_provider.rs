use super::*;

const PLUGIN: &str = "@cortexkit/plugin-api-key";
const PLUGIN_VERSION: &str = "1.0.0";
const PLEXUS_PLAIN: &str =
    include_str!("../../../tests/fixtures/catalog-phone-key-provider/plugin-check-api-key.json");
const PLEXUS_V2: &str = include_str!(
    "../../../tests/fixtures/catalog-phone-key-provider/plugin-review-v2-api-key.json"
);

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

#[tokio::test]
async fn catalog_review_v2_phone_key_provider_vectors() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    serve_api_key_plugin(&mut f, &modules);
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
    let connect_ref = review["needs"][0]["connect_ref"].as_str().unwrap();
    assert!(entorhinal_catalog::is_hex(connect_ref, 32));
    assert_eq!(
        review["needs"],
        json!([{
            "provider":"exa","consumer":"plexus","connect_ref":connect_ref,
            "package":PLUGIN,"version":PLUGIN_VERSION,
        }])
    );
    assert_eq!(
        review["sections"],
        json!([{
            "module_id":"plexus","label":"Plugins (Service Connections)","facts":recorded_reply(PLEXUS_V2)["facts"],
        }])
    );
    let read = recorder
        .call(
            "get-plugin-api-key",
            GET,
            json!({"review_id":review["review_id"]}),
        )
        .await;
    assert_eq!(read, review);

    publish("phone-key-provider.json", records);
}
