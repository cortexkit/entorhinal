use super::*;
use crate::catalog_install_target::review_v2::{APPLY, PREPARE};
use crate::cli::{self, CallFailure, CliCaller, Face, Invocation};
use std::io::{self, Write};

struct Served<'a> {
    fixture: &'a Fixture,
    calls: Mutex<Vec<(String, Value, Value)>>,
    before_approve: Option<&'a (dyn Fn() + Sync)>,
}

#[async_trait]
impl CliCaller for Served<'_> {
    async fn call(
        &self,
        method: &str,
        params: Value,
        _: subc_client_rs::CallOptions,
    ) -> Result<Value, CallFailure> {
        if method == APPLY || params.get("approve").is_some() {
            if let Some(before_approve) = self.before_approve {
                before_approve();
            }
        }
        let error = match self
            .fixture
            .op(Principal::Direct, method, params.clone())
            .await
        {
            HandlerOutcome::Response(body) => {
                let result = cli::unwrap_result(serde_json::from_slice(&body).unwrap()).unwrap();
                self.calls
                    .lock()
                    .unwrap()
                    .push((method.into(), params, result.clone()));
                return Ok(result);
            }
            HandlerOutcome::Error { code, message } => subc_protocol::ErrorBody::new(code, message),
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => subc_protocol::ErrorBody::new(code, message).with_detail(detail),
            _ => panic!("unexpected streamed reply"),
        };
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), params, json!({"error": error})));
        Err(cli::call_failure(subc_client_rs::CallError::Module(error)))
    }
}

impl<'a> Served<'a> {
    fn new(fixture: &'a Fixture) -> Self {
        Self {
            fixture,
            calls: Mutex::default(),
            before_approve: None,
        }
    }

    async fn execute(&self, args: &[&str], output: &mut impl Write) -> Result<Value, (u8, String)> {
        let command = command(args);
        let (method, params) = cli::build(&command).unwrap();
        cli::execute_computer_edit(self, &command, &method, params, output).await
    }
}

fn command(args: &[&str]) -> cli::Command {
    let args = args.iter().map(|arg| (*arg).into()).collect::<Vec<_>>();
    let Invocation::Command(command) = cli::parse(Face::Catalog, &args) else {
        panic!("expected a packages command");
    };
    command
}

struct Output<'a> {
    pending: Vec<u8>,
    flushed: &'a Mutex<Vec<u8>>,
}

impl Write for Output<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.pending.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushed.lock().unwrap().append(&mut self.pending);
        Ok(())
    }
}

fn facts_review(section: &str) -> Value {
    json!({"ok":true,"card_section":section,"card_facts":{"plugin":PLUGIN}})
}

#[tokio::test]
async fn catalog_install_target_cli_approves_review_with_same_edit_and_prompts() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    *plugin.check_reply.lock().unwrap() = facts_review("Review the bundled skill");
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let flushed = Mutex::new(Vec::new());
    let before_approve = || {
        assert!(
            confirm.0.lock().unwrap().is_empty(),
            "the review call must not prompt"
        );
        let output = flushed.lock().unwrap();
        assert!(std::str::from_utf8(&output)
            .unwrap()
            .contains("Review the bundled skill"));
    };
    let mut served = Served::new(&f);
    served.before_approve = Some(&before_approve);
    let mut output = Output {
        pending: Vec::new(),
        flushed: &flushed,
    };
    let subject = format!("{PLUGIN}@1.0.0");
    let result = served
        .execute(&["install", "--computer", &subject], &mut output)
        .await
        .unwrap();
    let calls = served.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        2,
        "expected a review call followed by approval"
    );
    let (method, edit, review) = &calls[0];
    assert_eq!(method, SET);
    assert_eq!(review["state"], "review");
    assert_eq!(edit["add"], json!([{"name":PLUGIN,"version":"1.0.0"}]));
    assert!(edit["request_key"]
        .as_str()
        .is_some_and(|key| !key.is_empty()));
    let mut approved_edit = edit.clone();
    approved_edit["approve"] = json!({"review_digest":review["review_digest"]});
    assert_eq!(calls[1], (SET.into(), approved_edit, result.clone()));
    assert!(result["generation"]
        .as_u64()
        .is_some_and(|generation| generation > 0));
    assert_eq!(result["noop"], false);
    assert_eq!(confirm.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_install_target_cli_choices_require_the_app_without_approval() {
    let mut f = Fixture::new().await;
    configure(&mut f);
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let served = Served::new(&f);
    let mut output = Vec::new();
    let (exit, message) = served
        .execute(&["install", "--computer", PLUGIN, "--json"], &mut output)
        .await
        .unwrap_err();
    assert_ne!(exit, 0);
    assert!(message.contains("needs choices") && message.contains("Alfonso app"));
    let calls = served.calls.lock().unwrap();
    let [(method, _, review)] = calls.as_slice() else {
        panic!("the review must be the only call");
    };
    assert_eq!(method, SET);
    assert!(review["picks"].is_object());
    let output = std::str::from_utf8(&output).unwrap();
    assert!(output.contains(&format!("{review:#}")));
    assert!(confirm.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_install_target_cli_prints_replacement_without_approving_again() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    *plugin.check_reply.lock().unwrap() = facts_review("Original review");
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let before_approve = || {
        *plugin.check_reply.lock().unwrap() = facts_review("Replacement review");
    };
    let mut served = Served::new(&f);
    served.before_approve = Some(&before_approve);
    let mut output = Vec::new();
    let (exit, message) = served
        .execute(&["install", "--computer", PLUGIN], &mut output)
        .await
        .unwrap_err();
    assert_ne!(exit, 0);
    assert!(message.starts_with("review_changed:") && message.contains("rerun the command"));
    let calls = served.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        2,
        "the replacement must not be approved automatically"
    );
    assert_ne!(
        calls[0].2["review_digest"],
        calls[1].2["error"]["detail"]["review_digest"]
    );
    let output = std::str::from_utf8(&output).unwrap();
    let original = output
        .find("Original review")
        .expect("original review printed");
    let replaced = output
        .find("Replacement review")
        .expect("replacement review printed");
    assert!(original < replaced);
    assert!(confirm.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_install_target_cli_keeps_final_replies_without_a_review() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    *plugin.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Plain install"});
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let served = Served::new(&f);
    for (index, verb) in ["install", "remove"].into_iter().enumerate() {
        let mut output = Vec::new();
        let result = served
            .execute(&[verb, "--computer", PLUGIN], &mut output)
            .await
            .unwrap();
        let calls = served.calls.lock().unwrap();
        assert_eq!(calls.len(), index + 1);
        assert_eq!(calls[index].0, SET);
        assert!(calls[index].1.get("approve").is_none());
        assert_eq!(result, calls[index].2);
        assert_eq!(result["noop"], false);
        assert!(!std::str::from_utf8(&output)
            .unwrap()
            .contains("Package review:"));
    }
    assert_eq!(confirm.0.lock().unwrap().len(), 2);
}

#[test]
fn catalog_install_target_cli_update_builds_an_exact_review_request() {
    let subject = format!("{PLUGIN}@2.0.0");
    let (method, params) = cli::build(&command(&["update", "--computer", &subject])).unwrap();
    assert_eq!(method, PREPARE);
    assert_eq!(
        params,
        json!({"review":"v2","change":{"update":{"name":PLUGIN,"version":"2.0.0"}}})
    );
    let Invocation::Report(help) = cli::parse(Face::Catalog, &["--help".into()]) else {
        panic!("expected packages help");
    };
    assert!(help.contains("ck packages update --computer <name>@<version>"));
}

#[test]
fn catalog_install_target_cli_update_requires_computer_and_exact_version() {
    assert!(cli::build(&command(&["update", "--computer", PLUGIN]))
        .unwrap_err()
        .contains("exact version"));
    for version in ["", "^2.0.0", "latest"] {
        let subject = format!("{PLUGIN}@{version}");
        assert!(cli::build(&command(&["update", "--computer", &subject])).is_err());
    }
    let subject = format!("{PLUGIN}@2.0.0");
    for args in [vec!["update", &subject], vec!["update", "--all", &subject]] {
        assert!(cli::build(&command(&args)).is_err());
    }
}

async fn installed_plugin() -> (Fixture, Arc<FakeConsumer>, Arc<Confirm>) {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    serve_versions(
        &f.registry,
        PLUGIN,
        &[("1.0.0", Some("^1.0.0"), 0), ("2.0.0", Some("^1.0.0"), 0)],
    );
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *plugin.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Install the plugin"});
    assert_eq!(
        result(f.op(Principal::Direct, SET, install("seed-plugin")).await)["noop"],
        false
    );
    confirm.0.lock().unwrap().clear();
    (f, plugin, confirm)
}

#[tokio::test]
async fn catalog_install_target_cli_update_approves_printed_review_and_returns_result() {
    let (f, plugin, confirm) = installed_plugin().await;
    *plugin.check_reply.lock().unwrap() = facts_review("Review the updated plugin");
    let flushed = Mutex::new(Vec::new());
    let before_approve = || {
        assert!(confirm.0.lock().unwrap().is_empty());
        let output = flushed.lock().unwrap();
        let text = std::str::from_utf8(&output).unwrap();
        for expected in [
            format!("Package review: {PLUGIN}@2.0.0 (plugin)"),
            "Publisher: @example (".into(),
            format!("updated {PLUGIN}: 1.0.0 → 2.0.0"),
            format!("present {NAME}: 1.0.0"),
            "Uses affected: 0".into(),
            "Review the updated plugin".into(),
            "Confirm the package change on this computer.".into(),
        ] {
            assert!(text.contains(&expected), "missing {expected:?} in {text}");
        }
    };
    let mut served = Served::new(&f);
    served.before_approve = Some(&before_approve);
    let result = served
        .execute(
            &["update", "--computer", &format!("{PLUGIN}@2.0.0")],
            &mut Output {
                pending: Vec::new(),
                flushed: &flushed,
            },
        )
        .await
        .unwrap();
    let calls = served.calls.lock().unwrap();
    let [(prepare, _, review), (apply, approval, applied)] = calls.as_slice() else {
        panic!("expected a prepare call followed by one apply");
    };
    assert_eq!((prepare.as_str(), apply.as_str()), (PREPARE, APPLY));
    let key = approval["request_key"].as_str().unwrap();
    assert!(entorhinal_catalog::is_hex(key, 32));
    assert_eq!(
        *approval,
        json!({"request_key":key,"review_id":review["review_id"],"review_digest":review["review_digest"]})
    );
    assert_eq!(*applied, result);
    assert_eq!(result["state"], "applied");
    assert_eq!(confirm.0.lock().unwrap().len(), 1);
    assert_eq!(
        f.store().catalog_install_selection().unwrap().pins[0].version,
        "2.0.0"
    );
}

#[tokio::test]
async fn catalog_install_target_cli_update_choices_require_the_app_without_applying() {
    let (f, plugin, confirm) = installed_plugin().await;
    *plugin.check_reply.lock().unwrap() = check("Pick which Alfonsos may use the update");
    let served = Served::new(&f);
    let mut output = Vec::new();
    let (exit, message) = served
        .execute(
            &["update", "--computer", &format!("{PLUGIN}@2.0.0"), "--json"],
            &mut output,
        )
        .await
        .unwrap_err();
    assert_eq!(exit, 3);
    assert_eq!(
        message,
        "this package needs choices and must be approved in the Alfonso app"
    );
    let calls = served.calls.lock().unwrap();
    let [(method, _, review)] = calls.as_slice() else {
        panic!("a review with choices must not be sent to apply");
    };
    assert_eq!(method, PREPARE);
    assert!(review["picks"].is_object());
    let output = std::str::from_utf8(&output).unwrap();
    assert!(output.contains(&format!("{review:#}")));
    assert!(!output.contains("Confirm the package change"));
    assert!(confirm.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_install_target_cli_update_prints_replacement_without_applying_again() {
    let (f, plugin, confirm) = installed_plugin().await;
    *plugin.check_reply.lock().unwrap() = facts_review("Original update review");
    let before_approve = || {
        *plugin.check_reply.lock().unwrap() = facts_review("Replacement update review");
    };
    let mut served = Served::new(&f);
    served.before_approve = Some(&before_approve);
    let mut output = Vec::new();
    let (exit, message) = served
        .execute(
            &["update", "--computer", &format!("{PLUGIN}@2.0.0")],
            &mut output,
        )
        .await
        .unwrap_err();
    assert_eq!(exit, 3);
    assert!(
        message.starts_with("review_changed:") && message.contains("rerun the command to continue")
    );
    let calls = served.calls.lock().unwrap();
    let [(prepare, _, original), (apply, _, refusal)] = calls.as_slice() else {
        panic!("the replacement must not be applied automatically");
    };
    assert_eq!((prepare.as_str(), apply.as_str()), (PREPARE, APPLY));
    assert_ne!(
        original["review_digest"],
        refusal["error"]["detail"]["review_digest"]
    );
    let output = std::str::from_utf8(&output).unwrap();
    assert!(
        output.find("Original update review").unwrap()
            < output.find("Replacement update review").unwrap()
    );
    assert!(confirm.0.lock().unwrap().is_empty());
}
