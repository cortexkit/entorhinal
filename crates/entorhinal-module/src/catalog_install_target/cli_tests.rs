use super::*;
use crate::cli::{self, CallFailure, CliCaller, Face, Invocation};
use std::io::{self, Write};

struct Served<'a> {
    fixture: &'a Fixture,
    calls: Mutex<Vec<(Value, Value)>>,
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
        assert_eq!(method, SET);
        if params.get("approve").is_some() {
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
                self.calls.lock().unwrap().push((params, result.clone()));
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
            .push((params, json!({"error": error})));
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
        let args = args.iter().map(|arg| (*arg).into()).collect::<Vec<_>>();
        let Invocation::Command(command) = cli::parse(Face::Catalog, &args) else {
            panic!("expected a packages command");
        };
        let (method, params) = cli::build(&command).unwrap();
        assert_eq!(method, SET);
        cli::execute_computer_edit(self, &command, params, output).await
    }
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
    let (edit, review) = &calls[0];
    assert_eq!(review["state"], "review");
    assert_eq!(edit["add"], json!([{"name":PLUGIN,"version":"1.0.0"}]));
    assert!(edit["request_key"]
        .as_str()
        .is_some_and(|key| !key.is_empty()));
    let mut approved_edit = edit.clone();
    approved_edit["approve"] = json!({"review_digest":review["review_digest"]});
    assert_eq!(calls[1].0, approved_edit);
    assert_eq!(calls[1].1, result);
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
    let [(_, review)] = calls.as_slice() else {
        panic!("the review must be the only call");
    };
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
        calls[0].1["review_digest"],
        calls[1].1["error"]["detail"]["review_digest"]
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
        assert!(calls[index].0.get("approve").is_none());
        assert_eq!(result, calls[index].1);
        assert_eq!(result["noop"], false);
        assert!(!std::str::from_utf8(&output)
            .unwrap()
            .contains("Package review:"));
    }
    assert_eq!(confirm.0.lock().unwrap().len(), 2);
}
