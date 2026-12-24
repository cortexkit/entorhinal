use super::*;

const SET: &str = "agent.set_github_identity";
const VAULT: &str = "claustrum";
const MERGED: &str = "agent_0000000000000601";
const PLEXUS: &str = "plexus";

fn app_identity(app_id: u64) -> Value {
    json!({
        "kind":"app",
        "app_id":app_id,
        "app_slug":"fern-bot",
        "credential_ref":"github_app:fern-bot",
        "coauthor_line":format!("Co-authored-by: fern-bot[bot] <{app_id}+fern-bot[bot]@users.noreply.github.com>")
    })
}

fn params(agent_id: &str, identity: Value, key: &str) -> Value {
    json!({"agent_id":agent_id,"github_identity":identity,"request_key":key})
}

fn guarded(agent_id: &str, identity: Value, field: &str, app_id: u64, key: &str) -> Value {
    let mut params = params(agent_id, identity, key);
    params[field] = json!(app_id);
    params
}

fn record(request: &Value, module_id: &str, reply: &str) -> String {
    format!(
        "  {{\"op\":{},\"request\":{},\"principal\":{},\"reply\":{reply}}}",
        json!(SET),
        request,
        json!({"kind":"reserved","moduleId":module_id}),
    )
}

async fn changes(fixture: &Fixture, cursor: i64) -> Value {
    fixture
        .success(
            READER,
            "agent.changes",
            json!({"incarnation":INCARNATION,"cursor":cursor,"wait":false}),
        )
        .await
}

#[tokio::test]
async fn github_identity_vault_writes_match_published_file() {
    let fixture = Fixture::new("served-github-identity-vault").await;
    fixture.handler.route_admissions().insert(
        READER,
        RouteAdmission::from_bind(Some(reserved(VAULT)), None),
    );
    fixture.handler.route_admissions().insert(
        ROLE_PLEXUS,
        RouteAdmission::from_bind(Some(reserved(PLEXUS)), None),
    );
    let source = fixture.snapshot();
    for (id, name) in [
        (ASSISTANT, "Neri"),
        (NO_AVATAR, "Tavi"),
        (RETIRED, "Ivo"),
        (MERGED, "Luma"),
    ] {
        seed_agent(&source, id, name, None, false, false);
    }
    drop(source);
    let imported = fixture.import().await;
    assert!(
        matches!(imported, HandlerOutcome::Response(_)),
        "{imported:?}"
    );
    let token = json!({"kind":"user_token","login":"fern-gardener","credential_ref":"github_user:fern-gardener","coauthor_line":null});
    let set_token = params(NO_AVATAR, token, "executive-set-token");
    let executive = fixture.success(CORE, SET, set_token.clone()).await;
    assert!(executive.get("changed").is_none());
    fixture
        .success(
            CORE,
            "agent.dispose",
            json!({"agent_id":RETIRED,"request_key":"retire"}),
        )
        .await;
    fixture
        .success(
            CORE,
            "agent.merge",
            json!({"agent_id":MERGED,"into_agent_id":ASSISTANT,"request_key":"merge"}),
        )
        .await;
    let head = || {
        fixture
            .handler
            .with_store(|store| store.generation())
            .unwrap()
    };
    let before = head();

    let app = app_identity(314159);
    let request = params(ASSISTANT, app.clone(), "vault-set");
    let written = fixture.outcome(READER, SET, request.clone()).await;
    let HandlerOutcome::Response(bytes) = written else {
        panic!("vault app write refused: {}", refusal(written));
    };
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply["result"]["github_identity"], app);
    assert_eq!(reply["result"]["changed"], true);
    let written_at = head();
    assert!(written_at > before);
    let feed = changes(&fixture, before).await;
    assert_eq!(feed["entries"].as_array().unwrap().len(), 1);
    assert_eq!(feed["entries"][0]["op"], SET);
    assert_eq!(feed["entries"][0]["agent_id"], ASSISTANT);
    assert_eq!(feed["entries"][0]["row"]["github_identity"], app);
    let mut records = vec![record(
        &request,
        VAULT,
        std::str::from_utf8(&bytes).unwrap(),
    )];

    let identical = params(ASSISTANT, app.clone(), "vault-noop");
    let outcome = fixture.outcome(READER, SET, identical.clone()).await;
    let HandlerOutcome::Response(noop) = outcome else {
        panic!("vault app repeat refused: {}", refusal(outcome));
    };
    let reply: Value = serde_json::from_slice(&noop).unwrap();
    assert_eq!(reply["result"]["github_identity"], app);
    assert_eq!(reply["result"]["changed"], false);
    assert_eq!(reply["result"]["generation"], written_at);
    assert_eq!(head(), written_at);
    assert_eq!(changes(&fixture, written_at).await["entries"], json!([]));
    let repeated = fixture.outcome(READER, SET, identical.clone()).await;
    assert!(matches!(repeated, HandlerOutcome::Response(replay) if replay == noop));
    records.push(record(
        &identical,
        VAULT,
        std::str::from_utf8(&noop).unwrap(),
    ));

    let mut updated = app.clone();
    updated["installation_id"] = json!(271828);
    updated["client_id"] = json!("Iv23syntheticFernBot");
    let update = params(ASSISTANT, updated.clone(), "vault-update");
    let outcome = fixture.outcome(READER, SET, update.clone()).await;
    let HandlerOutcome::Response(update_bytes) = outcome else {
        panic!("vault app update refused: {}", refusal(outcome));
    };
    let reply: Value = serde_json::from_slice(&update_bytes).unwrap();
    assert_eq!(reply["result"]["changed"], true);
    assert_eq!(reply["result"]["github_identity"], updated);
    let updated_at = head();
    assert!(updated_at > written_at);
    records.push(record(
        &update,
        VAULT,
        std::str::from_utf8(&update_bytes).unwrap(),
    ));

    let replayed = fixture.outcome(READER, SET, request.clone()).await;
    assert!(matches!(replayed, HandlerOutcome::Response(replay) if replay == bytes));
    assert_eq!(head(), updated_at);
    records.push(record(
        &request,
        VAULT,
        std::str::from_utf8(&bytes).unwrap(),
    ));

    for (route, module_id, request, code, detail) in [
        (
            READER,
            VAULT,
            params(ASSISTANT, app_identity(1234), "vault-conflict-app"),
            "github_identity_conflict",
            json!({"agent_id":ASSISTANT,"current_kind":"app","current_app_id":314159}),
        ),
        (
            READER,
            VAULT,
            params(NO_AVATAR, app.clone(), "vault-conflict-token"),
            "github_identity_conflict",
            json!({"agent_id":NO_AVATAR,"current_kind":"user_token"}),
        ),
        (READER, VAULT, set_token, "caller_forbidden", Value::Null),
        (
            READER,
            VAULT,
            params(ASSISTANT, Value::Null, "vault-clear"),
            "caller_forbidden",
            Value::Null,
        ),
        (
            READER,
            VAULT,
            params(RETIRED, app.clone(), "vault-retired"),
            "gone",
            json!({"reason":"deleted","at":700}),
        ),
        (
            READER,
            VAULT,
            params(MERGED, app.clone(), "vault-merged"),
            "gone",
            json!({"reason":"merged","at":700,"into_agent_id":ASSISTANT}),
        ),
        (
            ROLE_PLEXUS,
            PLEXUS,
            request,
            "write_not_permitted",
            Value::Null,
        ),
    ] {
        let reply = refusal(fixture.outcome(route, SET, request.clone()).await);
        assert_eq!(reply["code"], code, "{reply}");
        assert_eq!(reply["detail"], detail);
        assert_eq!(head(), updated_at);
        records.push(record(
            &request,
            module_id,
            &serde_json::to_string(&reply).unwrap(),
        ));
    }
    let identity = fixture
        .success(
            READER,
            "agent.github_identity",
            json!({"agent_id":ASSISTANT}),
        )
        .await;
    assert_eq!(identity["github_identity"], updated);
    record_app_changes(&fixture, &mut records).await;
    published_file("agent-github-identity-v1", "vault-writes.json", records);
}

/// Record the vault replacing the App bound to the assistant and then clearing
/// it. Each request names the App it expects to find.
async fn record_app_changes(fixture: &Fixture, records: &mut Vec<String>) {
    const REPLACE: &str = "replace_app_id";
    const EXPECT: &str = "expected_app_id";
    const OLD: u64 = 314159;
    const NEW: u64 = 161803;
    let head = || {
        fixture
            .handler
            .with_store(|store| store.generation())
            .unwrap()
    };
    let new_app = app_identity(NEW);
    let conflict = "github_identity_conflict";
    let new_app_detail = json!({"agent_id":ASSISTANT,"current_kind":"app","current_app_id":NEW});
    let token_detail = json!({"agent_id":NO_AVATAR,"current_kind":"user_token"});
    let writes = [
        (
            guarded(ASSISTANT, new_app.clone(), REPLACE, OLD, "vault-replace"),
            Ok((&new_app, true)),
        ),
        (
            guarded(
                ASSISTANT,
                new_app.clone(),
                REPLACE,
                OLD,
                "vault-replace-retry",
            ),
            Ok((&new_app, false)),
        ),
        (
            guarded(
                ASSISTANT,
                app_identity(1234),
                REPLACE,
                OLD,
                "vault-replace-other-app",
            ),
            Err((conflict, new_app_detail.clone())),
        ),
        (
            guarded(
                NO_AVATAR,
                new_app.clone(),
                REPLACE,
                OLD,
                "vault-replace-token",
            ),
            Err((conflict, token_detail.clone())),
        ),
        (
            guarded(ASSISTANT, Value::Null, EXPECT, OLD, "vault-clear-other-app"),
            Err((conflict, new_app_detail)),
        ),
        (
            guarded(NO_AVATAR, Value::Null, EXPECT, OLD, "vault-clear-token"),
            Err((conflict, token_detail)),
        ),
        (
            guarded(RETIRED, Value::Null, EXPECT, OLD, "vault-clear-retired"),
            Err(("gone", json!({"reason":"deleted","at":700}))),
        ),
        (
            guarded(ASSISTANT, Value::Null, EXPECT, NEW, "vault-clear-app"),
            Ok((&Value::Null, true)),
        ),
        (
            guarded(ASSISTANT, Value::Null, EXPECT, NEW, "vault-clear-app-retry"),
            Ok((&Value::Null, false)),
        ),
        (
            guarded(
                ASSISTANT,
                new_app.clone(),
                REPLACE,
                OLD,
                "vault-replace-unset",
            ),
            Err((
                conflict,
                json!({"agent_id":ASSISTANT,"current_kind":"none"}),
            )),
        ),
    ];
    for (request, expected) in writes {
        let before = head();
        let outcome = fixture.outcome(READER, SET, request.clone()).await;
        let reply = match expected {
            Ok((identity, changed)) => {
                let HandlerOutcome::Response(bytes) = outcome else {
                    panic!("{request} refused: {}", refusal(outcome));
                };
                let reply: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(&reply["result"]["github_identity"], identity, "{request}");
                assert_eq!(reply["result"]["changed"], changed, "{request}");
                let feed = changes(fixture, before).await;
                let entries = feed["entries"].as_array().unwrap();
                assert_eq!(entries.len(), usize::from(changed), "{request}");
                if changed {
                    assert_eq!(&entries[0]["row"]["github_identity"], identity);
                    let entry = entries[0].to_string();
                    assert!(!entry.contains(REPLACE) && !entry.contains(EXPECT));
                } else {
                    assert_eq!(head(), before);
                }
                String::from_utf8(bytes).unwrap()
            }
            Err((code, detail)) => {
                let reply = refusal(outcome);
                assert_eq!(reply["code"], code, "{request}");
                assert_eq!(reply["detail"], detail, "{request}");
                assert_eq!(head(), before);
                reply.to_string()
            }
        };
        records.push(record(&request, VAULT, &reply));
    }
}
