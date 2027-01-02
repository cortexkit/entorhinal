use super::*;
use crate::consent::{render_filing, CardContext};
use entorhinal_catalog::Kind;
use entorhinal_core::{
    agent::consent::{CardPolicy, ConsentRequest, RequestIdentity, RequestState},
    catalog_agent::{CardPicks, ConsumerCheck, PreparedPackage},
};
use std::{collections::BTreeSet, path::PathBuf};

const FTL: &str = include_str!("../../../test-vectors/card-words-v1/en-phrases.ftl");
const CAUSES: &str = include_str!("../../../test-vectors/card-words-v1/causes.json");

fn exchanges() -> Vec<Value> {
    serde_json::from_str(include_str!(
        "../../../test-vectors/card-words-v1/plexus-install-checks.json"
    ))
    .unwrap()
}

fn row(tool: &str) -> ConsentRequest {
    ConsentRequest {
        identity: RequestIdentity {
            agent_id: "agent_0000000000000001".into(),
            tool: tool.into(),
            request_key: "example-1".into(),
        },
        args_digest: "11".repeat(32),
        scope_ref: "head:example".into(),
        scope_epoch: 1,
        created_at_ms: 0,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    }
}

fn project(tool: &str, approves_folder: bool, policy: CardPolicy, words: bool) -> Filing {
    let workspace = tool == "projects_create_workspace";
    let context = CardContext {
        caller_label: "Example Fonso".into(),
        target_kind: if workspace { "workspace" } else { "project" }.into(),
        target_label: if workspace {
            "Example workspace"
        } else {
            "Example project"
        }
        .into(),
        target_scope: if workspace {
            json!({"kind":"workspace","label":"Example workspace","workspace_id":"example-ws"})
        } else {
            json!({"kind":"project","label":"Example project","dir":"/example/project","workspace_id":"example-ws","workspace_label":"Example workspace","domain":"example"})
        },
        approves_folder,
        applies_to_every_computer: false,
        everyday: false,
        words,
        consumer_words: Consumers::new(),
        kind_title: (!workspace).then(|| "Software".into()),
        policy,
    };
    render_filing(&row(tool), &context).unwrap()
}

fn catalog(
    mut reply: Value,
    words: bool,
    kinds: Vec<Kind>,
    fleet: bool,
    policy: CardPolicy,
) -> Filing {
    let spoken = take_consumer_words(&mut reply, "plexus", words);
    let picks = reply
        .get("card_picks")
        .map(|picks| CardPicks::from_review_check(picks).unwrap());
    let check = ConsumerCheck {
        module_id: "plexus".into(),
        kinds,
        card_section: reply["card_section"].as_str().unwrap().into(),
        card_facts: None,
        picks,
        needs: vec![],
        review_flow: None,
        display_name: Some("Service Connections".into()),
    };
    let package = json!({"name":"@cortexkit/plugin-birch","version":"2.0.0","kind":"plugin",
        "manifest_sha256":"22".repeat(32),"archive_sha256":"33".repeat(32),"publisher_fingerprint":"44".repeat(32),
        "root":true,"range":null,"trust":"first_party","capabilities":[],"has_scripts":false,"root_certified":true});
    let mut packages = vec![package];
    if policy == CardPolicy::PublisherCheck {
        // The requested package can be CortexKit's and need one that isn't.
        packages.push(json!({"name":"@example/skill-fern","version":"1.2.0","kind":"skill",
            "manifest_sha256":"55".repeat(32),"archive_sha256":"66".repeat(32),"publisher_fingerprint":"77".repeat(32),
            "root":false,"range":"^1.2.0","trust":"first_contact","capabilities":[],"has_scripts":false,"root_certified":false}));
    }
    let context = CardContext {
        caller_label: "Example Fonso".into(),
        target_kind: "catalog_plan".into(),
        target_label: "@cortexkit/plugin-birch@2.0.0".into(),
        target_scope: json!({"operation":"install","fleet":fleet,"target":{
            "prepared":{"packages":packages,"checks":[check],"moves":null,"connect_ref":"example-connect"},
            "publisher":"44".repeat(32)}}),
        approves_folder: false,
        applies_to_every_computer: false,
        everyday: false,
        words,
        consumer_words: spoken
            .into_iter()
            .map(|words| ("plexus".into(), words))
            .collect(),
        kind_title: None,
        policy,
    };
    render_filing(&row("catalog_install"), &context).unwrap()
}

fn record(name: &str, card: &Value) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/card-words-v1/cards")
        .join(format!("{name}.json"));
    let body = format!(
        "{}\n",
        serde_json::to_string_pretty(&json!({"method":"consent.request","params":card})).unwrap()
    );
    if std::env::var_os("UPDATE_CARD_WORDS_VECTORS").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), body, "{name}");
    }
}

#[test]
fn consent_card_words_served_vectors_record_the_whole_filing() {
    let ws = "projects_create_workspace";
    let reg = "projects_register";
    for (name, tool, folder, policy) in [
        ("create-workspace", ws, false, CardPolicy::Standard),
        ("register-project", reg, false, CardPolicy::Standard),
        (
            "register-project-approve-folder",
            reg,
            true,
            CardPolicy::Standard,
        ),
        ("register-project-check", reg, false, CardPolicy::Checked),
        (
            "register-project-check-approve-folder",
            reg,
            true,
            CardPolicy::Checked,
        ),
    ] {
        let legacy = project(tool, folder, policy, false);
        assert!(legacy.localized().is_none());
        let filed = project(tool, folder, policy, true);
        let localized = filed.localized().unwrap();
        let mut english = localized.clone();
        english.as_object_mut().unwrap().remove("words");
        assert_eq!(english, legacy.english, "{name}");
        record(&format!("{name}-legacy"), &legacy.english);
        record(name, &localized);
        assert_eq!(localized, filed.localized().unwrap());
        assert_eq!(
            localized["words"]["options"]
                .get("approve_always_workspace")
                .is_some(),
            tool == reg && policy == CardPolicy::Standard
        );
        verify_card(&localized, &mut BTreeSet::new());
    }

    let exchanges = exchanges();
    let reply = &exchanges[2]["result"];
    let install = |reply, supported| {
        catalog(
            reply,
            supported,
            vec![Kind::Plugin],
            true,
            CardPolicy::PublisherCheck,
        )
    };
    let legacy = install(reply.clone(), false);
    assert!(legacy.localized().is_none());
    record("catalog-install-legacy", &legacy.english);
    let localized = install(reply.clone(), true).localized().unwrap();
    assert_eq!(localized["picks_digest"], legacy.english["picks_digest"]);
    let mut english = localized.clone();
    english.as_object_mut().unwrap().remove("words");
    assert_eq!(english, legacy.english);
    record("catalog-install-picks", &localized);
    verify_card(&localized, &mut BTreeSet::new());
    let mut missing = reply.clone();
    missing
        .as_object_mut()
        .unwrap()
        .remove("card_section_words");
    let missing = install(missing, true);
    assert!(missing.localized().is_none());
    assert_eq!(missing.english, legacy.english);
    record("catalog-install-consumer-words-missing", &missing.english);

    let multiple = catalog(
        exchanges[1]["result"].clone(),
        true,
        vec![Kind::Plugin, Kind::Skill],
        true,
        CardPolicy::Once,
    );
    let localized = multiple.localized().unwrap();
    assert_eq!(
        localized["facts"][0]["label"],
        "Service Connections · Plugins · Skills"
    );
    assert_eq!(
        multiple.english["facts"][0]["label"],
        "Service Connections · Plugins · Skills"
    );
    record("catalog-install-multiple-kinds", &localized);
    verify_card(&localized, &mut BTreeSet::new());
}

fn template(code: &str, values: &Value) -> String {
    let prefix = format!("{code} = ");
    let mut lines = FTL.lines().skip_while(|line| !line.starts_with(&prefix));
    let first = lines
        .next()
        .unwrap_or_else(|| panic!("missing phrase {code}"));
    let mut pattern = first.strip_prefix(&prefix).unwrap();
    // The catalog labels select one translated package kind, not a plural.
    let mut used = BTreeSet::new();
    if let Some(selector) = pattern
        .strip_prefix("{ $")
        .and_then(|p| p.strip_suffix(" ->"))
    {
        used.insert(selector);
        let variant = format!("[{}] ", values[selector].as_str().unwrap());
        pattern = lines
            .take_while(|line| line.starts_with(' '))
            .find_map(|line| {
                line.trim_start()
                    .trim_start_matches('*')
                    .strip_prefix(&variant)
            })
            .unwrap();
    }
    let mut rendered = String::new();
    while let Some((before, after)) = pattern.split_once("{ $") {
        let (name, rest) = after.split_once(" }").unwrap();
        used.insert(name.split('.').next().unwrap());
        let value = name
            .split('.')
            .fold(values, |value, segment| &value[segment]);
        rendered.push_str(before);
        rendered.push_str(value.as_str().unwrap());
        pattern = rest;
    }
    assert_eq!(
        used,
        values
            .as_object()
            .into_iter()
            .flat_map(Map::keys)
            .map(String::as_str)
            .collect()
    );
    rendered.push_str(pattern);
    rendered
}

fn plexus_english(code: &str, values: &Value) -> String {
    match code {
        "calls_service" => format!("Connects to {}", values["host"].as_str().unwrap()),
        "sign_in_with" => {
            assert_eq!(values, &json!({"how":"oauth"}));
            "You sign in on the service's own page".into()
        }
        "server_tools_ask_first" => "Its tools are listed after you connect. Each one asks you first, unless the service says that it only reads.".into(),
        "server_tools_with_exceptions" => format!("Its tools are listed after you connect. Tools that change data ask you first. If the service says that they don't delete or overwrite anything, these don't ask: {}.", values["tools"]["names"][0].as_str().unwrap()),
        "which_fonsos_after_update" => format!("Which Fonsos may use {} after this update? Access ends for anyone not picked.", values["plugins"]["names"][0].as_str().unwrap()),
        "which_fonsos_may_use" => format!("Which Fonsos may use {} and {}?", values["plugins"]["names"][0].as_str().unwrap(), values["plugins"]["names"][1].as_str().unwrap()),
        _ => panic!("unexpected example phrase {code}"),
    }
}

fn english(words: &Value, original: &str, seen: &mut BTreeSet<String>) -> String {
    if words == "as_written" {
        return original.into();
    }
    if let Some(written) = words["written"].as_str() {
        return written.into();
    }
    if let Some(parts) = words["of"].as_array() {
        let separator = match words["join"].as_str().unwrap() {
            "lines" => "\n",
            "paragraphs" => "\n\n",
            "sentences" => " ",
            "dots" => " · ",
            join => panic!("unexpected sample join {join}"),
        };
        return parts
            .iter()
            .map(|part| english(part, "", seen))
            .collect::<Vec<_>>()
            .join(separator);
    }
    let code = words["code"].as_str().unwrap();
    if let Some(module) = words["module"].as_str() {
        assert_eq!(module, "plexus");
        plexus_english(code, &words["values"])
    } else {
        seen.insert(code.into());
        template(code, &words["values"])
    }
}

fn verify_text(words: &Value, field: &Value, seen: &mut BTreeSet<String>) {
    Text::from_json(words).unwrap();
    let text = field.as_str().unwrap();
    assert_eq!(english(words, text, seen), text, "{words}");
}

fn verify_picks(picks: &Value, sections: &[Value], seen: &mut BTreeSet<String>) {
    assert_eq!(picks.as_object().unwrap().len(), sections.len());
    for section in sections {
        let section_words = &picks[section["key"].as_str().unwrap()];
        assert_eq!(section_words.as_object().unwrap().len(), 2);
        verify_text(&section_words["label"], &section["label"], seen);
        let rows = section["options"].as_array().unwrap();
        assert_eq!(section_words["rows"].as_object().unwrap().len(), rows.len());
        for row in rows {
            let row_words = &section_words["rows"][row["id"].as_str().unwrap()];
            assert_eq!(row_words.as_object().unwrap().len(), 1);
            verify_text(&row_words["label"], &row["label"], seen);
        }
    }
}

fn verify_card(card: &Value, seen: &mut BTreeSet<String>) {
    let words = &card["words"];
    for field in ["title", "prompt"] {
        verify_text(&words[field], &card[field], seen);
    }
    assert_eq!(words["target"], json!({"label":"as_written"}));
    let options = card["options"].as_array().unwrap();
    assert_eq!(words["options"].as_object().unwrap().len(), options.len());
    for option in options {
        let option_words = &words["options"][option["id"].as_str().unwrap()];
        assert_eq!(option_words.as_object().unwrap().len(), 1);
        verify_text(&option_words["label"], &option["label"], seen);
    }
    let mut fields = 4;
    if let Some(facts) = card["facts"].as_array().filter(|facts| !facts.is_empty()) {
        fields += 1;
        assert_eq!(words["facts"].as_array().unwrap().len(), facts.len());
        for (spoken, printed) in words["facts"].as_array().unwrap().iter().zip(facts) {
            assert_eq!(
                spoken.as_object().unwrap().len(),
                printed.as_object().unwrap().len()
            );
            for field in ["label", "value"] {
                verify_text(&spoken[field], &printed[field], seen);
            }
        }
    }
    if let Some(sections) = card["card_picks"]["sections"].as_array() {
        fields += 1;
        verify_picks(&words["picks"], sections, seen);
    }
    assert_eq!(words.as_object().unwrap().len(), fields);
}

#[test]
fn consent_card_words_english_matches_the_fluent_phrases() {
    let mut seen = BTreeSet::new();
    for tool in ["projects_create_workspace", "projects_register"] {
        verify_card(
            &project(
                tool,
                tool == "projects_register",
                CardPolicy::Standard,
                true,
            )
            .localized()
            .unwrap(),
            &mut seen,
        );
    }
    for fleet in [false, true] {
        let card = catalog(
            exchanges()[2]["result"].clone(),
            true,
            vec![Kind::Plugin, Kind::Skill],
            fleet,
            CardPolicy::PublisherCheck,
        );
        verify_card(&card.localized().unwrap(), &mut seen);
    }
    let github: PreparedPackage = serde_json::from_value(json!({
        "name":"github:sample-org/sample-repo/example","version":"a".repeat(40),"kind":"skill",
        "source":"github","repository":"sample-org/sample-repo","skill":"example","content_sha256":"b".repeat(32),
        "root":true,"range":null,"trust":"github","capabilities":[],"has_scripts":false,"root_certified":false
    })).unwrap();
    let packages = vec![github];
    for (label, value) in github_facts(&packages) {
        assert_eq!(english(&label.words, "", &mut seen), label.english);
        assert_eq!(english(&value.words, "", &mut seen), value.english);
    }
    let legacy = entorhinal_core::catalog_agent::github_card_facts(&packages, None);
    let paired: Vec<_> = github_facts(&packages)
        .map(|(label, value)| json!({"label":label.english,"value":value.english}))
        .collect();
    assert_eq!(paired, legacy);
    let single = catalog(
        exchanges()[2]["result"].clone(),
        true,
        vec![Kind::Plugin],
        true,
        CardPolicy::Once,
    );
    verify_card(&single.localized().unwrap(), &mut seen);
    let list: Value = serde_json::from_str(CAUSES).unwrap();
    let phrases = list["phrases"].as_array().unwrap();
    let named: BTreeSet<_> = phrases
        .iter()
        .map(|p| {
            assert!(!p["about"].as_str().unwrap().is_empty());
            p["code"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(phrases.len(), named.len());
    assert_eq!(named, seen);

    let published: Value =
        serde_json::from_str(include_str!("../../../causes-entorhinal.json")).unwrap();
    let of_cards: Vec<_> = published["phrases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|phrase| !phrase["code"].as_str().unwrap().starts_with("ask_"))
        .collect();
    assert_eq!(of_cards, phrases.iter().collect::<Vec<_>>());
}

#[test]
fn catalog_consumer_card_words_take_only_complete_valid_words() {
    let exchanges = exchanges();
    for exchange in &exchanges {
        let mut reply = exchange["result"].clone();
        let mut legacy = reply.clone();
        assert!(take_consumer_words(&mut legacy, "plexus", false).is_none());
        let expected = reply["card_section"].as_str().unwrap().to_owned();
        let words = take_consumer_words(&mut reply, "plexus", true).unwrap();
        assert_eq!(reply, legacy);
        assert_eq!(english(&words.section, "", &mut BTreeSet::new()), expected);
        if let Some(sections) = reply["card_picks"]["sections"].as_array() {
            verify_picks(&Value::Object(words.picks), sections, &mut BTreeSet::new());
        }
    }

    let base = &exchanges[2]["result"];
    let corrupt = [
        ("/card_section_words/join", json!("dots")),
        ("/card_section_words/of", json!([])),
        (
            "/card_section_words/of",
            json!(vec![json!({"written":"x"}); 33]),
        ),
        (
            "/card_section_words/of/0/of/0",
            json!({"join":"lines","of":[{"written":"nested"}]}),
        ),
        ("/card_section_words/of/0/of/0", json!("as_written")),
        ("/card_section_words/of/0/of/0/written", json!("bad\nline")),
        (
            "/card_section_words/of/0/of/0/written",
            json!("x".repeat(401)),
        ),
        ("/card_section_words/of/0/of/1/code", json!("Invalid_code")),
        ("/card_section_words/of/0/of/1/module", json!("Plexus")),
        (
            "/card_section_words/of/0/of/1/module",
            json!("other-module"),
        ),
        (
            "/card_section_words/of/0/of/1",
            json!({"code":"missing_name","values":{"plugin":{"id":"example"}}}),
        ),
        (
            "/card_section_words/of/0/of/1",
            json!({"code":"cause","group":"other"}),
        ),
        (
            "/card_section_words/of/0/of/1",
            json!({"code":"too_many","values":(0..17).map(|n| (format!("v{n}"), json!(n))).collect::<Map<_,_>>()}),
        ),
        (
            "/card_picks/sections/0/words",
            json!({"label":"as_written","item_noun":"as_written"}),
        ),
        (
            "/card_picks/sections/0/words",
            json!({"label":"as_written","rows":{}}),
        ),
        (
            "/card_picks/sections/0/words",
            json!({"label":"as_written","rows":{"unexpected":{"label":"as_written"}}}),
        ),
    ];
    for (path, bogus) in corrupt {
        let mut invalid = base.clone();
        invalid.pointer_mut(path).unwrap().clone_from(&bogus);
        let mut legacy = base.clone();
        take_consumer_words(&mut legacy, "plexus", false);
        assert!(
            take_consumer_words(&mut invalid, "plexus", true).is_none(),
            "{path}: {bogus}"
        );
        assert_eq!(invalid, legacy, "{path}");
    }
    let mut implicit_module = base.clone();
    implicit_module["card_picks"]["sections"][0]["words"]["label"]
        .as_object_mut()
        .unwrap()
        .remove("module");
    let words = take_consumer_words(&mut implicit_module, "plexus", true).unwrap();
    assert_eq!(words.picks["alfonsos"]["label"]["module"], "plexus");
    assert_eq!(
        words.picks["alfonsos"]["rows"]["agent_0123456789abcdef"]["label"],
        "as_written"
    );
}

#[test]
fn consent_card_words_limits_measure_json_and_the_request_envelope() {
    let mut card = project(
        "projects_create_workspace",
        false,
        CardPolicy::Standard,
        true,
    );
    let mut words = json!({"title":""});
    let target = MAX_WORDS - words.to_string().len();
    words["title"] = json!("x".repeat(target));
    card.words = Some(words.clone());
    assert!(card.localized().is_some());
    words["title"] = json!("x".repeat(target - 1) + "\n");
    card.words = Some(words);
    assert!(
        card.localized().is_none(),
        "the newline encodes as two bytes"
    );

    let mut card = project(
        "projects_create_workspace",
        false,
        CardPolicy::Standard,
        true,
    );
    card.english["test_padding"] = json!("");
    let localized = card.localized().unwrap();
    let baseline = crate::consent_client::request_bytes("consent.request", &localized)
        .unwrap()
        .len();
    let target = crate::consent::CATALOG_CARD_MAX_BYTES - baseline;
    card.english["test_padding"] = json!("x".repeat(target));
    assert!(card.localized().is_some());
    card.english["test_padding"] = json!("x".repeat(target + 1));
    assert!(crate::consent::check_catalog_card_size(&card.english).is_ok());
    assert!(card.localized().is_none());
}
