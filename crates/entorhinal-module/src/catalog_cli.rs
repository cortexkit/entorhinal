use super::{
    cli_path, cli_usage, CallFailure, CliCaller, Command, Value, AGENT_WRITE_NOTICE, EXIT_TRANSPORT,
};
use crate::catalog_agent::{REMOVE, REMOVE_PREVIEW};
use crate::catalog_install_target::remove::{PREVIEW as PREVIEW_ALL, REMOVE as REMOVE_ALL};
use crate::catalog_publish::{PREVIEW_RELEASE, PUBLISH, PUBLISH_RELEASE};
use serde_json::json;

pub(super) fn build_publish(command: &Command, cwd: &str) -> Result<(String, Value), String> {
    let (method, directory, field) = if command.verb == "publish-release" {
        (PUBLISH_RELEASE, "release-dir", "release_dir")
    } else {
        (PUBLISH, "package dir", "package_dir")
    };
    let verb = &command.verb;
    if command.args.len() != 5 {
        return Err(format!(
            "{verb} needs <{directory}> --registry <url> --scope <name>"
        ));
    }
    let mut registry = None;
    let mut scope = None;
    for pair in command.args[1..].as_chunks::<2>().0 {
        match pair[0].as_str() {
            "--registry" if registry.is_none() => registry = Some(&pair[1]),
            "--scope" if scope.is_none() => scope = Some(&pair[1]),
            _ => {
                return Err(format!(
                    "{verb} accepts only --registry and --scope, once each"
                ))
            }
        }
    }
    let registry = registry.ok_or_else(|| format!("{verb} needs --registry"))?;
    let scope = scope.ok_or_else(|| format!("{verb} needs --scope <name>"))?;
    let scope = if scope.starts_with('@') {
        scope.clone()
    } else {
        format!("@{scope}")
    };
    Ok((
        method.into(),
        json!({
            (field): cli_path(&command.args[0], cwd, true)?,
            "registry": registry,
            "scope": scope,
        }),
    ))
}

pub(super) async fn execute_release(
    caller: &impl CliCaller,
    mut params: Value,
    output: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    use crate::{
        catalog_network::Limits,
        catalog_publish::{APPROVAL_BUDGET, MAX_PACKAGES},
    };
    use std::time::Duration;
    let preview = caller
        .call(
            PREVIEW_RELEASE,
            json!({"release_dir": params["release_dir"], "scope": params["scope"]}),
            subc_client_rs::CallOptions {
                timeout: APPROVAL_BUDGET + Duration::from_secs(5),
                ..Default::default()
            },
        )
        .await
        .map_err(CallFailure::display)?;
    let invalid = || (EXIT_TRANSPORT, "invalid catalog release preview".into());
    let packages = preview["packages"].as_array().ok_or_else(invalid)?;
    let digest = preview["release_digest"]
        .as_str()
        .filter(|s| entorhinal_catalog::is_hex(s, 64))
        .ok_or_else(invalid)?;
    let print_error = |e| {
        (
            EXIT_TRANSPORT,
            format!("print catalog release preview: {e}"),
        )
    };
    for package in packages {
        let name = package["name"].as_str().ok_or_else(invalid)?;
        let version = package["version"].as_str().ok_or_else(invalid)?;
        let kind = package["kind"].as_str().ok_or_else(invalid)?;
        let sha = package["archive_sha256"].as_str().ok_or_else(invalid)?;
        writeln!(output, "{name} {version} ({kind}) SHA256 {sha}").map_err(print_error)?;
    }
    writeln!(output, "Release digest: {digest}\n{AGENT_WRITE_NOTICE}").map_err(print_error)?;
    output.flush().map_err(print_error)?;

    params["release_digest"] = json!(digest);
    // The command has no request-key flag. The same canonical directory and
    // preview can resume a partial release when the operator reruns the command.
    let bytes = serde_json::to_vec(&params).expect("CLI publish parameters serialize");
    params["request_key"] = json!(entorhinal_catalog::sha256_hex(&bytes));
    caller
        .call(
            PUBLISH_RELEASE,
            params,
            subc_client_rs::CallOptions {
                timeout: APPROVAL_BUDGET
                    + Limits::MODULE.archive_timeout * MAX_PACKAGES as u32
                    + Duration::from_secs(30),
                ..Default::default()
            },
        )
        .await
        .map_err(CallFailure::display)
}

pub(super) fn is_remove(method: &str) -> bool {
    matches!(method, REMOVE | REMOVE_ALL)
}

pub(super) async fn execute_remove(
    caller: &impl CliCaller,
    (method, mut params): (&str, Value),
    output: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    if method == REMOVE_ALL {
        return execute_remove_all(caller, params, output).await;
    }
    let target = params["agent_id"].as_str().expect("built agent target");
    let agent_id = super::resolve_agent(caller, target)
        .await
        .map_err(CallFailure::display)?;
    let preview = caller
        .call(
            REMOVE_PREVIEW,
            json!({"agent_id":agent_id,"package":params["package"]}),
            super::placement_call_options(REMOVE_PREVIEW),
        )
        .await
        .map_err(CallFailure::display)?;
    let invalid = || {
        (
            EXIT_TRANSPORT,
            "invalid agent package removal preview".into(),
        )
    };
    let digest = preview["digest"]
        .as_str()
        .filter(|s| entorhinal_catalog::is_hex(s, 64))
        .ok_or_else(invalid)?;
    let drops: Vec<entorhinal_core::catalog_agent::RemovedPackage> =
        serde_json::from_value(preview["drops"].clone()).map_err(|_| invalid())?;
    if drops
        .first()
        .is_none_or(|drop| params["package"] != drop.name)
    {
        return Err(invalid());
    }
    let print_error = |error| (EXIT_TRANSPORT, format!("print removal preview: {error}"));
    writeln!(output, "Packages to remove from {agent_id}:").map_err(print_error)?;
    for package in drops {
        writeln!(output, "  {}", package.label()).map_err(print_error)?;
    }
    writeln!(output, "{AGENT_WRITE_NOTICE}").map_err(print_error)?;
    output.flush().map_err(print_error)?;
    params["agent_id"] = json!(agent_id);
    params["digest"] = json!(digest);
    caller
        .call(REMOVE, params, super::placement_call_options(REMOVE))
        .await
        .map_err(CallFailure::display)
}

async fn execute_remove_all(
    caller: &impl CliCaller,
    mut params: Value,
    output: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    use std::time::Duration;
    let preview = caller
        .call(
            PREVIEW_ALL,
            json!({"package":params["package"]}),
            subc_client_rs::CallOptions {
                timeout: Duration::from_secs(65),
                ..Default::default()
            },
        )
        .await
        .map_err(CallFailure::display)?;
    let invalid = || (EXIT_TRANSPORT, "invalid fleet removal preview".into());
    let digest = preview["plan_digest"]
        .as_str()
        .filter(|value| entorhinal_catalog::is_hex(value, 64))
        .ok_or_else(invalid)?;
    let uses = preview["uses"].as_array().ok_or_else(invalid)?;
    let package = params["package"].as_str().expect("built package");
    let print_error = |error| {
        (
            EXIT_TRANSPORT,
            format!("print fleet removal preview: {error}"),
        )
    };
    writeln!(
        output,
        "Uses to detach when removing {package} from all computers ({}):",
        uses.len()
    )
    .map_err(print_error)?;
    for row in uses {
        let package = row["package"].as_str().ok_or_else(invalid)?;
        let kind = row["user"]["kind"].as_str().ok_or_else(invalid)?;
        let id = row["user"]["id"].as_str().ok_or_else(invalid)?;
        let owner = row["owner"].as_str().ok_or_else(invalid)?;
        writeln!(output, "  {package}: {kind} {id} ({owner})").map_err(print_error)?;
    }
    writeln!(output, "{AGENT_WRITE_NOTICE}").map_err(print_error)?;
    output.flush().map_err(print_error)?;
    params["plan_digest"] = json!(digest);
    caller
        .call(
            REMOVE_ALL,
            params,
            subc_client_rs::CallOptions {
                timeout: Duration::from_secs(335),
                ..Default::default()
            },
        )
        .await
        .map_err(CallFailure::display)
}

pub(super) fn build(command: &Command) -> Result<(String, Value), String> {
    let fail = || cli_usage::catalog_usage(false);
    if matches!(command.verb.as_str(), "install" | "remove") {
        let [flag, subject] = command.args.as_slice() else {
            return Err(fail());
        };
        if flag == "--all" {
            if command.verb != "remove"
                || !entorhinal_catalog::names::map_name(subject)
                    .is_ok_and(|n| n.canonical == *subject)
            {
                return Err(fail());
            }
            return Ok((
                REMOVE_ALL.into(),
                json!({"package":subject,"request_key":super::project_request_key()?}),
            ));
        }
        if flag != "--computer" {
            if command.verb != "remove"
                || flag.is_empty()
                || flag.starts_with('-')
                || !entorhinal_catalog::names::map_name(subject)
                    .is_ok_and(|n| n.canonical == *subject)
            {
                return Err(fail());
            }
            return Ok((
                REMOVE.into(),
                json!({"agent_id":flag,"package":subject,"request_key":super::project_request_key()?}),
            ));
        }
        let (name, version) = subject
            .strip_prefix('@')
            .and_then(|s| s.rsplit_once('@'))
            .map_or((subject.as_str(), None), |(name, version)| {
                (&subject[..name.len() + 1], Some(version))
            });
        let valid = entorhinal_catalog::names::map_name(name).is_ok_and(|n| n.canonical == name);
        if !valid
            || version.is_some_and(|v| {
                command.verb == "remove"
                    || v.parse::<entorhinal_catalog::semver::Version>().is_err()
            })
        {
            return Err(fail());
        }
        let (add, remove) = if command.verb == "install" {
            let mut add = json!({"name":name});
            if let Some(version) = version {
                add["version"] = json!(version);
            }
            (vec![add], vec![])
        } else {
            (vec![], vec![name])
        };
        return Ok((
            crate::catalog_install_target::SET.into(),
            json!({"request_key":super::project_request_key()?,"add":add,"remove":remove}),
        ));
    }
    if command.verb == "publisher" {
        if command.args.len() != 4 || command.args[0] != "trust" || command.args[2] != "--agent" {
            return Err(fail());
        }
        return Ok((
            crate::catalog_ops::PUBLISHER_TRUST.into(),
            json!({"publisher_fingerprint":command.args[1],"agent_id":command.args[3]}),
        ));
    }
    if command.verb != "registry" {
        return Err(fail());
    }
    let verb = command.args.first().ok_or_else(fail)?;
    if verb == "list" {
        if command.args.len() != 1 {
            return Err(fail());
        }
        return Ok((crate::catalog_ops::LIST.into(), json!({})));
    }
    let url = command
        .args
        .get(1)
        .filter(|s| !s.starts_with('-'))
        .ok_or_else(fail)?;
    let method = match verb.as_str() {
        "add" => crate::catalog_ops::ADD,
        "repin" => crate::catalog_ops::REPIN,
        "remove" => crate::catalog_ops::REMOVE,
        _ => return Err(fail()),
    };
    let mut params = json!({"url":url});
    let mut scopes = Vec::new();
    let mut flags = command.args[2..].iter();
    while let Some(flag) = flags.next() {
        let field = match flag.as_str() {
            "--default" if verb == "add" => "default",
            "--scope" if verb == "add" => "scopes",
            "--key-id" if verb != "remove" => "key_id",
            "--public-key" if verb != "remove" => "public_key",
            "--valid-from" if verb == "repin" => "valid_from",
            _ => return Err(fail()),
        };
        if field == "scopes" {
            scopes.push(flags.next().ok_or_else(fail)?.clone());
        } else {
            if params.get(field).is_some() {
                return Err(format!("duplicate {flag}"));
            }
            params[field] = if field == "default" {
                json!(true)
            } else {
                json!(flags.next().ok_or_else(fail)?)
            };
        }
    }
    if verb == "add" {
        if scopes.is_empty() != (params["default"] == true) {
            return Err(fail());
        }
        if !scopes.is_empty() {
            params["scopes"] = json!(scopes);
        }
    }
    if verb != "remove" && (params["key_id"].is_null() || params["public_key"].is_null()) {
        return Err(fail());
    }
    Ok((method.into(), params))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{face_from_argv0, parse, Face, Invocation};
    use std::{io::Write, sync::Mutex};
    fn command(args: &[&str]) -> Result<(String, Value), String> {
        match parse(
            Face::Catalog,
            &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        ) {
            Invocation::Command(c) => build(&c),
            _ => Err("not a command".into()),
        }
    }

    #[test]
    fn catalog_install_target_cli_walks_both_computer_verbs() {
        for verb in ["install", "remove"] {
            let help = parse(Face::Catalog, &[verb.into(), "--help".into()]);
            assert!(matches!(help, Invocation::Report(text) if text.contains("--computer")));
        }
        let (method, install) =
            command(&["install", "--computer", "@scope/plugin-tools@1.2.3"]).unwrap();
        assert_eq!(method, crate::catalog_install_target::SET);
        assert_eq!(
            install["add"],
            json!([{"name":"@scope/plugin-tools","version":"1.2.3"}])
        );
        assert_eq!(install["remove"], json!([]));
        let (method, remove) = command(&["remove", "--computer", "@scope/plugin-tools"]).unwrap();
        assert_eq!(method, crate::catalog_install_target::SET);
        assert_eq!(remove["remove"], json!(["@scope/plugin-tools"]));
        assert_eq!(remove["add"], json!([]));
        assert_ne!(install["request_key"], remove["request_key"]);
        assert!(command(&["remove", "--computer", "@scope/plugin-tools@1.2.3"]).is_err());
        assert!(command(&["install", "@scope/plugin-tools"]).is_err());
    }

    #[tokio::test]
    async fn catalog_remove_cli_prints_and_flushes_each_preview_before_confirming() {
        #[derive(Default)]
        struct Caller {
            output: Mutex<Vec<u8>>,
            flushed: std::sync::atomic::AtomicBool,
        }
        struct Output<'a>(&'a Caller);
        use std::sync::atomic::Ordering;
        impl Write for Output<'_> {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.0.output.lock().unwrap().write(data)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.0.flushed.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
        const AGENT: &str = "agent_0000000000000002";
        const PACKAGE: &str = "@example/root-skill";
        #[async_trait::async_trait]
        impl CliCaller for Caller {
            async fn call(
                &self,
                method: &str,
                params: Value,
                _: subc_client_rs::CallOptions,
            ) -> Result<Value, CallFailure> {
                match method {
                    "agent.resolve_name" => {
                        assert_eq!(params, json!({"name":"Example Alfonso"}));
                        Ok(json!({"agent_id":AGENT}))
                    }
                    REMOVE_PREVIEW => {
                        assert_eq!(params, json!({"agent_id":AGENT,"package":PACKAGE}));
                        Ok(json!({"digest":"ea".repeat(32),"drops":[
                            {"name":PACKAGE,"version":"1.0.0"},
                            {"name":"@example/unused-skill","version":"1.2.0"}
                        ]}))
                    }
                    REMOVE => {
                        assert!(self.flushed.load(Ordering::SeqCst));
                        let output = self.output.lock().unwrap();
                        let output = std::str::from_utf8(&output).unwrap();
                        assert!(output.contains("@example/root-skill 1.0.0"));
                        assert!(output.contains("@example/unused-skill 1.2.0"));
                        assert_eq!(params["agent_id"], AGENT);
                        assert_eq!(params["package"], PACKAGE);
                        assert_eq!(params["digest"], "ea".repeat(32));
                        assert!(params["request_key"]
                            .as_str()
                            .is_some_and(|s| !s.is_empty()));
                        Ok(json!({"generation_id":"generation:cli-remove"}))
                    }
                    PREVIEW_ALL => {
                        assert_eq!(params, json!({"package":PACKAGE}));
                        Ok(json!({"plan_digest":"fd".repeat(32),"uses":[
                            {"package":PACKAGE,"user":{"kind":"agent","id":AGENT},"owner":"prefrontal","detach":"auto"},
                            {"package":"@example/unused-skill","user":{"kind":"project","id":"example"},"owner":"entorhinal","detach":"auto"},
                        ]}))
                    }
                    REMOVE_ALL => {
                        assert!(self.flushed.load(Ordering::SeqCst));
                        let output = self.output.lock().unwrap();
                        let output = std::str::from_utf8(&output).unwrap();
                        assert!(output.contains(&format!("{PACKAGE}: agent {AGENT} (prefrontal)")));
                        assert!(
                            output.contains("@example/unused-skill: project example (entorhinal)")
                        );
                        assert_eq!(params["package"], PACKAGE);
                        assert_eq!(params["plan_digest"], "fd".repeat(32));
                        assert!(params["request_key"]
                            .as_str()
                            .is_some_and(|s| !s.is_empty()));
                        Ok(json!({"generation":42,"noop":false}))
                    }
                    other => panic!("unexpected call {other}"),
                }
            }
        }
        let (method, params) = command(&["remove", "Example Alfonso", PACKAGE]).unwrap();
        assert_eq!(method, REMOVE);
        assert!(command(&["remove", AGENT, "@example/root-skill@1.2.0"]).is_err());
        let caller = Caller::default();
        let result = execute_remove(&caller, (&method, params), &mut Output(&caller))
            .await
            .unwrap();
        assert_eq!(result["generation_id"], "generation:cli-remove");
        let (method, params) = command(&["remove", "--all", PACKAGE]).unwrap();
        assert_eq!(method, REMOVE_ALL);
        let caller = Caller::default();
        let removed = execute_remove(&caller, (&method, params), &mut Output(&caller))
            .await
            .unwrap();
        assert_eq!(removed["generation"], 42);
        assert!(command(&["remove", "--all", "@example/root-skill@1.2.0"]).is_err());
    }

    struct ReleaseCaller {
        output: Mutex<Vec<u8>>,
        calls: Mutex<Vec<(String, Value)>>,
        digest: String,
    }

    struct CapturedOutput<'a>(&'a ReleaseCaller);

    impl Write for CapturedOutput<'_> {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.output.lock().unwrap().write(data)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl CliCaller for ReleaseCaller {
        async fn call(
            &self,
            method: &str,
            params: Value,
            _: subc_client_rs::CallOptions,
        ) -> Result<Value, CallFailure> {
            self.calls.lock().unwrap().push((method.into(), params));
            match method {
                PREVIEW_RELEASE => Ok(json!({"release_digest": self.digest, "packages": [
                    {"name":"@example/skill-tool", "version":"1.0.0", "kind":"skill",
                     "archive_sha256":"01".repeat(32)}
                ]})),
                PUBLISH_RELEASE => {
                    let output = self.output.lock().unwrap();
                    let output = std::str::from_utf8(&output).unwrap();
                    assert!(output.contains("@example/skill-tool 1.0.0 (skill)"));
                    assert!(output.contains(&format!("Release digest: {}", self.digest)));
                    Ok(json!({"packages":[{"status":"published"}]}))
                }
                _ => panic!("unexpected method {method}"),
            }
        }
    }

    #[tokio::test]
    async fn publish_release_cli_previews_and_prints_before_calling_publish_with_stable_key() {
        let (root, _) = crate::tests::scratch_descriptor("publish-release-cli");
        let args = [
            "publish-release",
            ".",
            "--registry",
            "https://registry.example",
            "--scope",
            "@example",
        ]
        .map(str::to_owned);
        let Invocation::Command(command) = parse(Face::Catalog, &args) else {
            panic!("expected a release command");
        };
        let (method, params) = build_publish(&command, root.to_str().unwrap()).unwrap();
        assert_eq!(method, PUBLISH_RELEASE);
        assert_eq!(
            params["release_dir"],
            entorhinal_core::RegistryStore::canonical_mutation_root(root.to_str().unwrap())
                .unwrap()
        );
        let caller = ReleaseCaller {
            output: Mutex::default(),
            calls: Mutex::default(),
            digest: "ab".repeat(32),
        };
        for _ in 0..2 {
            let reply = execute_release(&caller, params.clone(), &mut CapturedOutput(&caller))
                .await
                .unwrap();
            assert_eq!(reply["packages"][0]["status"], "published");
            caller.output.lock().unwrap().clear();
        }
        let calls = caller.calls.lock().unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(
            calls[0],
            (
                PREVIEW_RELEASE.into(),
                json!({"release_dir": params["release_dir"], "scope": "@example"})
            )
        );
        assert_eq!(calls[1].0, PUBLISH_RELEASE);
        assert_eq!(calls[1].1["release_digest"], caller.digest);
        assert_eq!(calls[1].1["registry"], "https://registry.example");
        assert!(calls[1].1["request_key"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));
        assert_eq!(calls[0], calls[2]);
        assert_eq!(calls[1], calls[3]);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn catalog_publish_cli_normalizes_both_scope_spellings() {
        let (root, _) = crate::tests::scratch_descriptor("publish-cli-scope");
        let cwd = root.to_str().unwrap();
        for (verb, method) in [("publish", PUBLISH), ("publish-release", PUBLISH_RELEASE)] {
            let help = parse(Face::Catalog, &[verb.into(), "--help".into()]);
            assert!(matches!(help, Invocation::Report(text) if text.contains("--scope <name>")));
            let params = |scope| {
                let args = [
                    verb,
                    ".",
                    "--registry",
                    "https://registry.example",
                    "--scope",
                    scope,
                ]
                .map(str::to_owned);
                let Invocation::Command(command) = parse(Face::Catalog, &args) else {
                    panic!("expected a {verb} command");
                };
                build_publish(&command, cwd).unwrap()
            };
            let with_prefix = params("@acme");
            assert_eq!(with_prefix.0, method);
            assert_eq!(with_prefix.1["scope"], "@acme");
            assert_eq!(params("acme"), with_prefix);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn catalog_cli_faces_and_wire() {
        for argv0 in ["/bin/ck-packages", "CKDEV-PACKAGES.EXE"] {
            assert_eq!(face_from_argv0(Some(argv0)), Face::Catalog);
        }
        let key = "ab".repeat(32);
        assert_eq!(
            command(&["publisher", "trust", &key, "--agent", "ag_test"]).unwrap(),
            (
                crate::catalog_ops::PUBLISHER_TRUST.into(),
                json!({"publisher_fingerprint":key,"agent_id":"ag_test"})
            )
        );
        assert!(command(&["publisher", "trust", &key]).is_err());
        assert_eq!(
            command(&[
                "registry",
                "add",
                "https://registry.test",
                "--scope",
                "@a",
                "--scope",
                "@b",
                "--key-id",
                "k",
                "--public-key",
                &key
            ])
            .unwrap(),
            (
                crate::catalog_ops::ADD.into(),
                json!({"url":"https://registry.test","scopes":["@a","@b"],"key_id":"k","public_key":key})
            )
        );
        assert_eq!(
            command(&[
                "registry",
                "repin",
                "https://registry.test",
                "--key-id",
                "k",
                "--public-key",
                &key,
                "--valid-from",
                "2026-01-01T00:00:00Z"
            ])
            .unwrap()
            .1["valid_from"],
            "2026-01-01T00:00:00Z"
        );
        assert!(command(&[
            "registry",
            "add",
            "https://registry.test",
            "--default",
            "--key-id",
            "k",
            "--public-key",
            &key
        ])
        .is_ok());
        assert!(command(&["registry", "remove", "https://registry.test"]).is_ok());
        assert!(command(&["registry", "list"]).is_ok());
        for args in [
            vec!["registry", "list", "extra"],
            vec!["registry", "remove", "u", "extra"],
            vec!["registry", "add", "u"],
            vec![
                "registry",
                "add",
                "u",
                "--default",
                "--scope",
                "@a",
                "--key-id",
                "k",
                "--public-key",
                &key,
            ],
        ] {
            assert!(command(&args).is_err());
        }
    }
}
