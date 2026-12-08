use cortexkit_test_support::{ckdev_binary, ScratchDir};
use std::process::Command;

// Read the same command inventory as the binary, but assert on the process's
// stdout and exit status rather than calling the help renderer here.
#[allow(dead_code)]
#[path = "../src/cli_usage.rs"]
mod cli_usage;

fn child(scratch: &ScratchDir, face: &str) -> Command {
    // On Unix the face comes from argv[0], so run the shared ckdev copy under
    // that name. Copying the binary again here would let another test's fork
    // inherit the still-open write descriptor, and exec would then fail with
    // "Text file busy". Windows has no argv[0] override, so it gets a copy
    // named for the face; its exec has no such race.
    #[cfg(unix)]
    let mut child = {
        use std::os::unix::process::CommandExt;
        let _ = scratch;
        let mut child = Command::new(ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal")));
        child.arg0(format!("ckdev-{face}"));
        child
    };
    #[cfg(windows)]
    let mut child = {
        let binary = scratch.path().join(format!("ckdev-{face}.exe"));
        if !binary.exists() {
            std::fs::copy(ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal")), &binary).unwrap();
        }
        Command::new(binary)
    };
    child.env_clear();
    #[cfg(windows)]
    for name in ["SYSTEMROOT", "PATH"] {
        if let Some(value) = std::env::var_os(name) {
            child.env(name, value);
        }
    }
    child
}

#[tokio::test]
async fn explicit_connection_failure_matches_the_sdk_display() {
    let scratch = ScratchDir::new("entorhinal-cli-discovery");
    let path = scratch.path().join("absent.json");
    let error =
        subc_client_rs::SubcConsumer::connect(&path, subc_client_rs::ConsumerOptions::default())
            .await
            .err()
            .expect("absent connection must fail");
    let output = child(&scratch, "projects")
        .args(["list", "--subc"])
        .arg(&path)
        .output()
        .expect("spawn projects CLI");
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        format!("connect {}: {error}\n", path.display())
    );
}

#[test]
fn non_unicode_argument_exits_with_usage_error() {
    #[cfg(unix)]
    let invalid = {
        use std::os::unix::ffi::OsStringExt;
        std::ffi::OsString::from_vec(vec![0xff])
    };
    #[cfg(windows)]
    let invalid = {
        use std::os::windows::ffi::OsStringExt;
        std::ffi::OsString::from_wide(&[0xd800])
    };
    let scratch = ScratchDir::new("entorhinal-cli-argument");
    let output = child(&scratch, "projects")
        .arg(invalid)
        .output()
        .expect("spawn non-Unicode argument");
    assert_eq!(output.status.code(), Some(64));
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        "argument_not_unicode\n"
    );
}

#[test]
fn cli_help_walks_every_verb_and_subverb_without_a_daemon() {
    fn check(scratch: &ScratchDir, face: &str, path: &mut Vec<String>, verbs: &[cli_usage::Verb]) {
        for verb in verbs {
            for name in verb.spellings() {
                path.push(name.to_owned());
                for flag in ["--help", "-h"] {
                    let mut args = path.clone();
                    // Also cover a help flag before the subverb and invalid
                    // arguments the parser must not validate in help mode.
                    let index = if flag == "-h" { 1 } else { args.len() };
                    args.insert(index, flag.to_owned());
                    let output = child(scratch, face)
                        .args(["--subc"])
                        .arg(scratch.path().join("absent.json"))
                        .args(&args)
                        .arg("--not-a-real-flag")
                        .output()
                        .expect("spawn CLI help");
                    assert!(output.status.success(), "{face} {args:?}: {output:?}");
                    assert!(output.stderr.is_empty(), "{face} {args:?}: {output:?}");
                    let stdout = String::from_utf8(output.stdout).unwrap();
                    let synopsis = format!("usage: ck {face} {}", path.join(" "));
                    let first_line = stdout.lines().next().unwrap();
                    assert!(
                        first_line == synopsis || first_line.starts_with(&format!("{synopsis} ")),
                        "{face} {args:?}: expected synopsis for {synopsis:?}, got {stdout:?}"
                    );
                    assert!(stdout.contains("\n\n"), "{face} {args:?}: no description");
                    if face == "packages" && name == "remove" && path.len() == 1 {
                        assert!(!first_line.contains("<agent>"));
                        assert!(first_line.contains("--computer <name>"));
                        assert!(first_line.contains("--all <name>"));
                    }
                    assert!(
                        stdout.contains("--subc"),
                        "{face} {args:?}: no connection option"
                    );
                }
                check(scratch, face, path, verb.children);
                path.pop();
            }
        }
    }

    let scratch = ScratchDir::new("entorhinal-cli-help");
    for (face, verbs) in [
        ("projects", cli_usage::PROJECTS),
        ("workspaces", cli_usage::WORKSPACES),
        ("agents", cli_usage::AGENTS),
        ("roles", cli_usage::ROLES),
        ("packages", cli_usage::CATALOG.as_slice()),
    ] {
        check(&scratch, face, &mut Vec::new(), verbs);
    }
}

#[test]
fn cli_unknown_verbs_and_flags_point_to_face_help() {
    let scratch = ScratchDir::new("entorhinal-cli-refusal");
    for (face, args) in [
        ("projects", &["typo"][..]),
        ("projects", &["log", "typo"]),
        ("projects", &["pack", "typo"]),
        ("workspaces", &["list", "--typo"]),
        ("workspaces", &["document", "typo"]),
        ("agents", &["move", "--typo"]),
        ("agents", &["show", "ag_1", "--to", "machine"]),
        ("roles", &["typo"]),
        ("packages", &["registry", "typo"]),
        ("packages", &["remove", "agent_1", "@example/package"]),
        (
            "packages",
            &["publisher", "trust", "fingerprint", "--agent", "agent_1"],
        ),
    ] {
        let output = child(&scratch, face).args(args).output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(64),
            "{face} {args:?}: {output:?}"
        );
        assert!(output.stdout.is_empty(), "{face} {args:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(
            stderr.lines().last().unwrap(),
            format!("Try 'ck {face} --help' for usage.")
        );
    }
}

#[test]
fn cli_unsupported_json_is_refused_by_command_name() {
    let scratch = ScratchDir::new("entorhinal-cli-json");
    for (face, args, command) in [
        (
            "workspaces",
            &["document", "set", "W", "--json"][..],
            "document set",
        ),
        (
            "packages",
            &[
                "publish",
                ".",
                "--registry",
                "https://example.test",
                "--scope",
                "@example",
                "--json",
            ],
            "publish",
        ),
    ] {
        let output = child(&scratch, face).args(args).output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(64),
            "{face} {args:?}: {output:?}"
        );
        assert!(output.stdout.is_empty(), "{face} {args:?}");
        assert_eq!(
            String::from_utf8(output.stderr).unwrap().trim_end(),
            format!("--json isn't supported for {command}")
        );
    }
}
