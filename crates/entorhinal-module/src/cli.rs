//! Operator surface for the registry: `ck projects <verb>` and
//! `ck workspaces <verb>`, `ck agents <verb>`, `ck roles <verb>` and `ck packages <verb>`.
//!
//! One binary, six names. `ck` runs an unknown domain as `ck-<domain>`, looked
//! up in CortexKit's bin folder first, then on PATH. `ck-projects`,
//! `ck-workspaces`, `ck-agents`, `ck-roles` and `ck-packages` are links to this module binary in that
//! folder, and argv[0] selects the face. Operators type `ck projects`, never
//! `ck-projects`. The module id (entorhinal) is
//! infrastructure and never part of the operator vocabulary -- a user thinks
//! in projects, workspaces and agents, not in the anatomy of the module serving them.
//!
//! The verbs live in the module binary rather than a sibling `-admin` binary
//! because a second binary would leave this one receiving misdirected
//! arguments and — before this module existed — starting a daemon in response
//! to them.
//!
//! The module is the DEFAULT and empty argv is the only way to reach it, which
//! is how the supervisor spawns it. Anything else is parsed before it can act:
//! an unrecognised verb reports and exits rather than falling through to serve,
//! so a mistyped command can never claim the module's identity and sit there
//! looking healthy.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use cortexkit_cli_output::{errln, Report};
use entorhinal_core::{folder_approval::quote_folder, prompt_text::quote_verbatim};
use serde_json::{json, Value};

#[path = "catalog_cli.rs"]
mod catalog;
#[path = "cli_project_remove.rs"]
mod registration_remove;
#[cfg(test)]
pub(super) use catalog::execute_computer_edit;
#[path = "cli_usage.rs"]
mod cli_usage;
#[path = "retry_quote.rs"]
mod retry_quote;

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
enum PathClass {
    DriveRelative,
    RootedNoDrive,
    Ordinary,
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
fn path_class(value: &str) -> PathClass {
    let bytes = value.as_bytes();
    let separator = |byte: &u8| matches!(byte, b'/' | b'\\');
    if bytes.len() >= 2
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && bytes.get(2).is_none_or(|byte| !separator(byte))
    {
        PathClass::DriveRelative
    } else if bytes.first().is_some_and(separator)
        && bytes.get(1).is_none_or(|byte| !separator(byte))
    {
        PathClass::RootedNoDrive
    } else {
        PathClass::Ordinary
    }
}

fn absolute_cli_path(value: &str, cwd: &str) -> Result<PathBuf, String> {
    #[cfg(windows)]
    match path_class(value) {
        PathClass::DriveRelative => {
            return Err(format!("drive-relative path is ambiguous: {value}"))
        }
        PathClass::RootedNoDrive => {
            return Err(format!("rooted-no-drive path is ambiguous: {value}"))
        }
        PathClass::Ordinary => {}
    }
    let path = Path::new(value);
    Ok(if path.is_absolute() {
        path.to_path_buf()
    } else {
        Path::new(cwd).join(path)
    })
}

fn cli_path(value: &str, cwd: &str, mutation: bool) -> Result<String, String> {
    let joined = absolute_cli_path(value, cwd)?;
    let result = if mutation {
        let raw = joined
            .to_str()
            .ok_or_else(|| format!("path_refused: path_not_unicode: {value}"))?;
        entorhinal_core::RegistryStore::canonical_mutation_root(raw)
    } else {
        entorhinal_core::RegistryStore::canonical_query_path(&joined).map(|(path, _)| path)
    };
    result.map_err(|error| format!("path_refused: {value}: {error}"))
}

const EXIT_TRANSPORT: u8 = 2;
const EXIT_REFUSED: u8 = 3;
const EXIT_USAGE: u8 = 64;
const AGENT_WRITE_NOTICE: &str = "You may be asked to verify it's you; approve to continue";

/// Which name this binary was invoked under. The face decides the verb
/// vocabulary and the help text; the wire behind them is shared.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Face {
    /// `ck-projects`: the project registry verbs.
    Projects,
    /// `ck-workspaces`: workspace listing and project placement.
    Workspaces,
    /// `ck-agents`: reads agents, and creates, renames, retires, retags and
    /// relabels them; each write lands only after the operator approves it at
    /// a presence prompt.
    Agents,
    /// `ck-roles`: cached role claims and operator-confirmed takes.
    Roles,
    /// `ck-packages`: local registry configuration.
    Catalog,
    /// `ck-entorhinal`: the supervised module itself. Serves; its only
    /// operator surface is `--version`/`--help`, which point at the faces.
    Entorhinal,
}

/// Select a face by argv[0]'s final path component, ignoring ASCII case and
/// one `.exe` suffix. Production starts the faces through `ck-` links; tests
/// run copies named `ckdev-`, so a test process never looks like a placed
/// production binary in the process list. Any other name gets the module
/// face: the daemon spawns this binary by its real path, and a renamed binary
/// should serve, not turn into a CLI.
pub fn face_from_argv0(argv0: Option<&str>) -> Face {
    let name = argv0.unwrap_or("").rsplit(['/', '\\']).next().unwrap_or("");
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".exe").unwrap_or(&lower);
    match stem {
        "ck-projects" | "ckdev-projects" => Face::Projects,
        "ck-workspaces" | "ckdev-workspaces" => Face::Workspaces,
        "ck-agents" | "ckdev-agents" => Face::Agents,
        "ck-roles" | "ckdev-roles" => Face::Roles,
        "ck-packages" | "ckdev-packages" => Face::Catalog,
        _ => Face::Entorhinal,
    }
}

/// What the operator asked for, resolved before anything is opened or dialled.
pub enum Invocation {
    /// No arguments: run as the supervised module. The only path that serves.
    Module,
    /// Answer an informational request and exit 0: `--help`, `--version`, or
    /// flags with no verb. Never serves; empty argv is `Module` instead.
    Report(String),
    /// Refuse a malformed invocation and exit nonzero.
    ///
    /// Distinct from `Report` because ASKING FOR HELP AND BEING REFUSED ARE NOT
    /// THE SAME OUTCOME, and folding them loses the only signal a script has: a
    /// mistyped flag that exits 0 is a wrapper reporting success for a command
    /// that never ran.
    Refuse(String),
    /// A verb to run against the daemon.
    Command(Command),
    /// Print the module manifest as JSON and exit, for offline fleet
    /// inspection (`ck fleet lint`). Module face only; it connects to nothing.
    Manifest,
}

pub struct Command {
    face: Face,
    verb: String,
    connection: Option<PathBuf>,
    args: Vec<String>,
    json: bool,
    show_source: bool,
}

/// Parse argv WITHOUT acting on it.
///
/// Separating this from execution is what lets `--help` and a bad flag be
/// answered without connecting to anything, and it is the same parse-then-act
/// split the daemon binary uses.
pub fn parse(face: Face, arguments: &[String]) -> Invocation {
    // A supervised spawn is NOT empty argv. subc launches module-mode children as
    // `<program> [configured args] --subc <connection-file-path>` (supervise.rs
    // SUBC_ARG), so the shape that reaches the module is a bare `--subc <path>`
    // with no verb. Treating empty argv as the only serving path sent every
    // supervised spawn into the usage branch, which printed help and EXITED 0 --
    // and the daemon logged "supervised module exited cleanly", because from its
    // side that is exactly what happened.
    //
    // The discriminator is therefore "no verb, and a connection file was given":
    // the daemon always supplies one, and an operator invoking a verb always has
    // one. Empty argv is kept as Module too so a hand-run child behaves the same,
    // but it is no longer the condition being relied on.
    if arguments.is_empty() {
        // Bare `ck projects` / `ck workspaces` is a question about the domain,
        // answered with its help (the ck convention: verbless domains explain).
        // Only the module face serves from empty argv.
        return match face {
            Face::Entorhinal => Invocation::Module,
            _ => Invocation::Report(usage(face)),
        };
    }
    // `ck` hands `ck projects ...` to this binary only after `ck-projects
    // --ck-domain` exits 0 with exactly one headline line within 2 seconds;
    // without that handshake the dispatcher refuses the command. The answer is
    // the first line of the face's own help, so the headline cannot drift from
    // what `ck projects` explains. The module face is not an operator domain,
    // so it keeps refusing the flag.
    if arguments.len() == 1 && arguments[0] == "--ck-domain" {
        return match face {
            Face::Entorhinal => Invocation::Refuse(
                "ck-entorhinal is a module, not a ck domain; the domains are ck projects, ck workspaces, ck agents and ck roles"
                    .to_string(),
            ),
            _ => Invocation::Report(usage(face).lines().next().unwrap_or_default().to_string()),
        };
    }
    // `ck fleet lint` reads every module's manifest offline through
    // `--manifest`, which is how it checks that a capability another module
    // requires has a provider. Without it, lint cannot see what entorhinal
    // provides. Module face only: the operator faces are not modules.
    if arguments.len() == 1 && arguments[0] == "--manifest" && face == Face::Entorhinal {
        return Invocation::Manifest;
    }
    let help = arguments.iter().any(|a| a == "--help" || a == "-h");
    if help {
        if let Some(text) = verb_usage(face, arguments) {
            return Invocation::Report(text);
        }
    }
    if arguments.iter().any(|a| a == "--version") {
        return Invocation::Report(format!(
            "{} {}",
            binary_name(face),
            env!("CARGO_PKG_VERSION")
        ));
    }
    if help {
        return Invocation::Report(usage(face));
    }
    // Everything past this point is either a well-formed command or a refusal.

    let mut verb = None;
    let mut connection = None;
    let mut args = Vec::new();
    let mut json = false;
    let mut show_source = false;
    let mut rest = arguments.iter();
    while let Some(argument) = rest.next() {
        match argument.as_str() {
            "--subc" => match rest.next() {
                Some(path) => connection = Some(PathBuf::from(path)),
                None => return Invocation::Refuse("--subc needs a path".to_string()),
            },
            "--json" => json = true,
            "--role" | "--tag" | "--project" | "--workspace" | "--supervisor" | "--request-key"
            | "--to" | "--manifest"
                if face == Face::Agents =>
            {
                let Some(value) = rest.next().filter(|value| !value.is_empty()) else {
                    return Invocation::Refuse(format!("{argument} needs a value"));
                };
                args.push(argument.clone());
                args.push(value.clone());
            }
            "--scope" | "--root" | "--registry" if face == Face::Catalog => {
                let Some(value) = rest.next().filter(|v| !v.is_empty() && !v.starts_with('-'))
                else {
                    return Invocation::Refuse(format!("{argument} needs a value"));
                };
                args.push(argument.clone());
                args.push(value.clone());
            }
            "--default" | "--computer" | "--all" if face == Face::Catalog => {
                args.push(argument.clone())
            }
            "--show-source" if face == Face::Catalog => show_source = true,
            "--reason"
                if face == Face::Roles
                    || (face == Face::Catalog
                        && matches!(verb.as_deref(), Some("withdraw" | "unwithdraw"))) =>
            {
                let Some(value) = rest.next() else {
                    return Invocation::Refuse("--reason needs a value".into());
                };
                args.push(argument.clone());
                args.push(value.clone());
            }
            "--none" | "--refresh" if face == Face::Agents => args.push(argument.clone()),
            "--replace" if face == Face::Agents && verb.as_deref() == Some("avatars") => {
                args.push(argument.clone())
            }
            "--yes"
                if face == Face::Agents
                    && matches!(verb.as_deref(), Some("repair-workspaces" | "avatars")) =>
            {
                args.push(argument.clone())
            }
            "--project" | "--label"
                if face == Face::Projects && verb.as_deref() == Some("attach") =>
            {
                let Some(value) = rest
                    .next()
                    .filter(|value| !value.starts_with('-') && !value.is_empty())
                else {
                    return Invocation::Refuse(format!("{argument} needs a value"));
                };
                args.push(argument.clone());
                args.push(value.clone());
            }
            "--to-new-project"
                if face == Face::Projects && verb.as_deref() == Some("move-root") =>
            {
                let Some(value) = rest
                    .next()
                    .filter(|value| !value.starts_with('-') && !value.is_empty())
                else {
                    return Invocation::Refuse(format!("{argument} needs a value"));
                };
                args.push(argument.clone());
                args.push(value.clone());
            }
            "--confirm-token" | "--expected-revision" | "--request-key"
                if face == Face::Projects && verb.as_deref() == Some("relocate") =>
            {
                let Some(value) = rest
                    .next()
                    .filter(|v| !v.is_empty() && !v.starts_with("--"))
                else {
                    return Invocation::Refuse(format!("{argument} needs a value"));
                };
                args.push(argument.clone());
                args.push(value.clone());
            }
            "--yes" if face == Face::Projects && verb.as_deref() == Some("attach") => {
                args.push(argument.clone());
            }
            "--no-folder" if face == Face::Projects && verb.as_deref() == Some("register") => {
                args.push(argument.clone());
            }
            "--workspace" if face == Face::Projects && verb.as_deref() == Some("register") => {
                let Some(value) = rest.next().filter(|v| !v.starts_with('-') && !v.is_empty())
                else {
                    return Invocation::Refuse("--workspace needs a workspace id".into());
                };
                args.push(argument.clone());
                args.push(value.clone());
            }
            "--without-agents"
                if face == Face::Projects
                    && verb.as_deref() == Some("log")
                    && args.first().map(String::as_str) == Some("enable") =>
            {
                args.push(argument.clone());
            }
            "--same-machine"
                if face == Face::Projects && verb.as_deref() == Some("adopt-store") =>
            {
                args.push(argument.clone());
            }
            "--default" | "--none"
                if face == Face::Projects && verb.as_deref() == Some("owned-remotes") =>
            {
                args.push(argument.clone());
            }
            "--clear" if face == Face::Projects && verb.as_deref() == Some("domain") => {
                args.push(argument.clone())
            }
            other if other.starts_with('-') => {
                return Invocation::Refuse(with_help_hint(
                    face,
                    &format!("unknown flag '{other}'\n\n{}", usage(face)),
                ));
            }
            other if verb.is_none() => verb = Some(other.to_string()),
            other
                if face == Face::Projects
                    && verb.as_deref() == Some("log")
                    && args.is_empty()
                    && cli_usage::lookup(cli_usage::PROJECTS, "log")
                        .and_then(|log| cli_usage::lookup(log.children, other))
                        .is_none() =>
            {
                return Invocation::Refuse(with_help_hint(
                    face,
                    &format!("unknown log subcommand '{other}'"),
                ));
            }
            other => args.push(other.to_string()),
        }
    }

    match verb {
        // No verb WITH a connection file is the supervisor's spawn shape:
        // serve -- but only under the module's own name. On a CLI face the
        // same shape is an operator handing a connection file to a verbless
        // command, which is a question.
        None if connection.is_some() && face == Face::Entorhinal => Invocation::Module,
        // No verb otherwise is a question, not a mistake.
        None => Invocation::Report(usage(face)),
        Some(verb) => {
            if json {
                if let Some(spec) = cli_usage::lookup(verbs(face), &verb) {
                    if spec.children.is_empty() && !spec.json {
                        return Invocation::Refuse(format!("--json isn't supported for {verb}"));
                    }
                    if let Some(subverb) = args.first() {
                        if cli_usage::lookup(spec.children, subverb)
                            .is_some_and(|child| !child.json)
                        {
                            return Invocation::Refuse(format!(
                                "--json isn't supported for {verb} {subverb}"
                            ));
                        }
                    }
                }
            }
            Invocation::Command(Command {
                face,
                verb,
                connection,
                args,
                json,
                show_source,
            })
        }
    }
}

fn binary_name(face: Face) -> &'static str {
    match face {
        Face::Projects => "ck-projects",
        Face::Workspaces => "ck-workspaces",
        Face::Agents => "ck-agents",
        Face::Catalog => "ck-packages",
        Face::Roles => "ck-roles",
        Face::Entorhinal => "ck-entorhinal",
    }
}

fn verbs(face: Face) -> &'static [cli_usage::Verb] {
    match face {
        Face::Projects => cli_usage::PROJECTS,
        Face::Workspaces => cli_usage::WORKSPACES,
        Face::Agents => cli_usage::AGENTS,
        Face::Catalog => cli_usage::CATALOG,
        Face::Roles => cli_usage::ROLES,
        Face::Entorhinal => &[],
    }
}

fn with_help_hint(face: Face, message: &str) -> String {
    match binary_name(face).strip_prefix("ck-") {
        Some(domain) if face != Face::Entorhinal => {
            format!("{message}\nTry 'ck {domain} --help' for usage.")
        }
        _ => message.to_owned(),
    }
}

fn verb_usage(face: Face, arguments: &[String]) -> Option<String> {
    // Locate the command without validating it. Missing values and unknown
    // flags must not prevent help, but a value that happens to be a verb is
    // not part of the command path.
    let mut args = arguments.iter().map(String::as_str).peekable();
    let mut positional = std::iter::from_fn(|| {
        while let Some(arg) = args.next() {
            let takes_value = arg == "--subc"
                || match face {
                    Face::Projects => matches!(arg, "--project" | "--label" | "--to-new-project"),
                    Face::Agents => matches!(
                        arg,
                        "--role"
                            | "--tag"
                            | "--project"
                            | "--workspace"
                            | "--supervisor"
                            | "--request-key"
                            | "--to"
                            | "--manifest"
                    ),
                    Face::Roles => arg == "--reason",
                    Face::Catalog => {
                        matches!(arg, "--scope" | "--root" | "--registry" | "--reason")
                    }
                    Face::Entorhinal | Face::Workspaces => false,
                };
            if takes_value {
                args.next_if(|value| !value.starts_with('-'));
            } else if !arg.starts_with('-') {
                return Some(arg);
            }
        }
        None
    });
    let name = positional.next()?;
    let verb = cli_usage::lookup(verbs(face), name)?;
    let domain = binary_name(face).strip_prefix("ck-")?;
    let prefix = format!("ck {domain}");
    if !verb.children.is_empty() {
        if let Some(subname) = positional.next() {
            if let Some(child) = cli_usage::lookup(verb.children, subname) {
                return Some(child.usage(&format!("{prefix} {name}"), subname, None));
            }
        }
    }
    let request_key = (face == Face::Agents && agent_accepts_request_key(name)).then_some(
        if matches!(name, "avatars" | "repair-workspaces") {
            " (requires --yes)"
        } else {
            ""
        },
    );
    Some(verb.usage(&prefix, name, request_key))
}

pub fn usage(face: Face) -> String {
    match face {
        Face::Catalog => cli_usage::catalog_usage(true),
        Face::Projects => format!(
            "\
ck projects — the project registry

usage: ck projects <verb> [args] [--subc <connection file>] [--json]

{}
  --subc <path>   daemon connection file; defaults to the usual discovery path
  --json          raw response instead of the rendered form

workspace placement lives under 'ck workspaces'",
            cli_usage::face_rows(cli_usage::PROJECTS)
        ),
        Face::Workspaces => format!(
            "\
ck workspaces — group projects into workspaces

usage: ck workspaces <verb> [args] [--subc <connection file>] [--json]

{}
  --subc <path>   daemon connection file; defaults to the usual discovery path
  --json          raw response instead of the rendered form

projects themselves live under 'ck projects'",
            cli_usage::face_rows(cli_usage::WORKSPACES)
        ),
        Face::Agents => format!(
            "\
ck agents — operator-confirmed Fonso identities

usage: ck agents <verb> [args] [--subc <connection file>] [--json]

{}
  <Fonso> is an id or a live name, optionally workspace/name
  --request-key <key>        reuse a write's key for a safe retry
  --subc <path>              daemon connection file; defaults to discovery
  --json                     raw response instead of the rendered form",
            cli_usage::face_rows(cli_usage::AGENTS)
        ),
        Face::Roles => format!(
            "\
ck roles — cached role claims and operator-confirmed takes

usage: ck roles <verb> [args] [--subc <connection file>] [--json]

{}
Role names are 1 to {} ASCII bytes. Nonempty parts separated by dots may
contain lowercase letters, digits, underscores and hyphens (e.g. dreamer.global).
Takes ask you to verify it's you.",
            cli_usage::face_rows(cli_usage::ROLES),
            crate::role_leases::MAX_ROLE_BYTES
        ),
        Face::Entorhinal => "\
ck-entorhinal — the registry module (supervised by the subc daemon)

This binary is the module itself; it is not an operator command. The operator
surface is:

   ck projects      list, register, resolve, remove, add-root, remove-root, move-root, relocate,
                   refresh-key, attach, owned-remotes, approve, unapprove, trust, verify, log
   ck workspaces    list, assign, remove, root, clear-root, approve, unapprove
   ck agents        create, rename, retire, tag, labels, list, show
   ck roles         read, take

With no arguments it runs as the supervised module, which is how the daemon
spawns it."
            .to_string(),
    }
}

pub fn run(command: Command) -> ExitCode {
    // A standalone operator client, never a supervised module. Run from a shell
    // inside the fleet, the parent module's spawn attestation leaks in through
    // the environment; the client would present it as a consumer identity and
    // the daemon would refuse the mismatched launch nonce. Scrubbing makes this
    // a plain Direct consumer.
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    // SUBC_LAUNCH_NONCE_FD names the file descriptor on which the daemon hands a
    // supervised module its launch nonce. A shell started under a module
    // inherits the variable but not the descriptor behind it. Removing
    // SUBC_MODULE_ID above already stops this client presenting an identity;
    // removing this too means nothing in the process tries to read that
    // missing descriptor and fails.
    std::env::remove_var("SUBC_LAUNCH_NONCE_FD");

    run_with_directory(command, std::env::current_dir, &mut std::io::stderr())
}

fn run_with_directory(
    command: Command,
    read: super::current_directory::CwdReader,
    stderr: &mut impl std::io::Write,
) -> ExitCode {
    run_command(command, read, io::stdout(), stderr, call)
}

fn run_command(
    command: Command,
    read: super::current_directory::CwdReader,
    stdout: impl Write,
    stderr: &mut impl std::io::Write,
    call: impl Fn(Option<&Path>, &Command, &str, Value) -> Result<Value, (u8, String)>,
) -> ExitCode {
    let cwd = match super::current_directory::read_current_directory(read) {
        Ok(cwd) => cwd,
        Err(error) => {
            let _ = writeln!(stderr, "{}: {}", error.code, error.message);
            return ExitCode::from(EXIT_REFUSED);
        }
    };
    let (method, params) = match build_at(&command, &cwd) {
        Ok(request) => request,
        Err(message) => {
            let exit = build_failure_exit(&message);
            let message = if exit == EXIT_USAGE {
                with_help_hint(command.face, &message)
            } else {
                message
            };
            let _ = writeln!(stderr, "{message}");
            return ExitCode::from(exit);
        }
    };

    match call(command.connection.as_deref(), &command, &method, params) {
        Ok(mut value) => {
            // Attach and approval replies carry the project's id but not its
            // name. For text output, look the name up afterwards with the same
            // listing `ck projects list` uses. The write has already happened,
            // so a failed lookup only leaves the name out; it never fails or
            // blocks the command. JSON output stays the untouched module reply.
            if !command.json
                && command.face == Face::Projects
                && matches!(command.verb.as_str(), "attach" | "approve" | "unapprove")
                && method != "approve_projects"
            {
                if let Ok(projects) = call(
                    command.connection.as_deref(),
                    &command,
                    "enumerate",
                    json!({}),
                ) {
                    if let Some(name) = project_name_from_list(&projects, &value["projectId"]) {
                        value["projectName"] = Value::String(name);
                    }
                }
            }
            crate::output_status(render(&command, &value, stdout))
        }
        Err(failure) => {
            let _ = writeln!(stderr, "{}", failure.1);
            ExitCode::from(failure.0)
        }
    }
}

/// Translate a verb into the module's own wire vocabulary.
///
/// The method names and the camelCase parameter spellings are the module's,
/// read from its dispatcher and request types rather than assumed: an operator
/// command that guesses a field name fails as a refusal from the module, which
/// reads like the registry rejecting the request rather than the CLI addressing
/// it wrongly.
#[cfg(test)]
pub(super) fn build(command: &Command) -> Result<(String, Value), String> {
    let cwd = super::current_directory::read_current_directory(std::env::current_dir)
        .map_err(|error| format!("{}: {}", error.code, error.message))?;
    build_at(command, &cwd)
}

fn build_failure_exit(message: &str) -> u8 {
    if message.starts_with("path_refused:") {
        EXIT_REFUSED
    } else {
        EXIT_USAGE
    }
}

fn build_at(command: &Command, cwd: &str) -> Result<(String, Value), String> {
    if command.face == Face::Projects && command.verb == "relocate" {
        return build_relocate(&command.args, cwd);
    }
    if command.face == Face::Projects && command.verb == "domain" {
        let [project, value] = command.args.as_slice() else {
            return Err("domain needs <project-id> <@scope/name> or <project-id> --clear".into());
        };
        return build_set_project_domain(project, (value != "--clear").then_some(value.as_str()));
    }
    if command.face == Face::Projects && command.verb == "kind" {
        return build_project_kind(&command.args);
    }
    if command.face == Face::Projects && command.verb == "pack" {
        return build_project_pack(&command.args);
    }
    if command.face == Face::Catalog {
        if command.verb == "seed" {
            if command.args.len() != 1 {
                return Err("seed needs <bundle file>".into());
            }
            return Ok((
                super::catalog_seed::SEED.into(),
                json!({"bundle_file": cli_path(&command.args[0], cwd, true)?}),
            ));
        }
        if matches!(command.verb.as_str(), "publish" | "publish-release") {
            return catalog::build_publish(command, cwd);
        }
        if matches!(command.verb.as_str(), "withdraw" | "unwithdraw") {
            return catalog::build_status_change(command);
        }
        return catalog::build(command);
    }
    if command.face == Face::Roles {
        return build_roles(command);
    }
    if command.face == Face::Agents {
        return build_agents(command);
    }
    // Refuse before reading any argument. Dropping the extra ones would act on
    // part of what was asked for and still exit 0.
    if let Some(most) = most_arguments(command) {
        if let Some(extra) = command.args.get(most) {
            return Err(format!(
                "{} takes at most {most} argument{}; unexpected '{extra}', nothing was changed\n\n{}",
                command.verb,
                if most == 1 { "" } else { "s" },
                usage(command.face)
            ));
        }
    }
    let need = |index: usize, what: &str| -> Result<String, String> {
        command
            .args
            .get(index)
            .cloned()
            .ok_or_else(|| format!("{} needs {what}\n\n{}", command.verb, usage(command.face)))
    };
    // Directories are resolved here, against the operator's shell, for two
    // reasons. A relative path must be joined to the operator's directory,
    // because the registry would resolve it against the daemon's. And the
    // registry refuses any root that isn't already in its canonical form
    // (`not_canonical`), so the CLI sends exactly what core's own path
    // function produces: on macOS `/tmp` is a symlink to `/private/tmp`, and
    // on Windows the canonical form drops the `\\?\` prefix that
    // `std::fs::canonicalize` adds. Mutations need an existing directory;
    // lookups accept one that has since gone, keeping the missing tail's
    // spelling.
    let mutation = |value: &str| cli_path(value, cwd, true);
    let query = |value: &str| cli_path(value, cwd, false);

    // The actor recorded in the registry journal is the FACE the operator
    // used, so journal forensics read the command that ran, not the module
    // that served it.
    let actor = binary_name(command.face);

    Ok(match (command.face, command.verb.as_str()) {
        (Face::Projects, "list") => (
            "enumerate".to_string(),
            match command.args.first() {
                Some(workspace) => json!({ "workspaceId": workspace }),
                None => json!({}),
            },
        ),
        (Face::Projects, "resolve") => (
            "resolve".to_string(),
            json!({ "canonicalRoot": query(&need(0, "a directory")?)? }),
        ),
        (Face::Projects, "register") => {
            let args = &command.args;
            let params = if args
                .iter()
                .any(|arg| arg == "--no-folder" || arg == "--workspace")
            {
                let (name, workspace) = match args.as_slice() {
                    [name, flag] if flag == "--no-folder" => (name, None),
                    [name, flag, option, workspace]
                        if flag == "--no-folder" && option == "--workspace" =>
                    {
                        (name, Some(workspace))
                    }
                    _ => return Err(
                        "register needs <name> --no-folder [--workspace <id>] without a directory"
                            .into(),
                    ),
                };
                let mut params = json!({"name": name, "roots": [], "actor": actor});
                if let Some(workspace) = workspace {
                    params["workspaceId"] = json!(workspace);
                }
                params
            } else {
                json!({
                    "name": need(0, "a name")?,
                    "roots": [mutation(&need(1, "a directory")?)?],
                    "actor": actor,
                })
            };
            ("register".into(), params)
        }
        (Face::Projects, "attach") => {
            let mut path = None;
            let mut project = None;
            let mut label = None;
            let mut yes = false;
            let mut args = command.args.iter();
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "--project" | "--label" => {
                        let target = if arg == "--project" {
                            &mut project
                        } else {
                            &mut label
                        };
                        if target.is_some() {
                            return Err(format!("{arg} may only be given once"));
                        }
                        let value = args
                            .next()
                            .filter(|value| !value.starts_with('-') && !value.is_empty())
                            .ok_or_else(|| format!("{arg} needs a value"))?;
                        *target = Some(value.clone());
                    }
                    "--yes" if !yes => yes = true,
                    "--yes" => return Err("--yes may only be given once".into()),
                    other if other.starts_with('-') => {
                        return Err(format!("unknown attach flag '{other}'"))
                    }
                    _ if path.is_none() => path = Some(mutation(arg)?),
                    _ => return Err("attach needs exactly one checkout path".into()),
                }
            }
            let path = path.ok_or_else(|| "attach needs a checkout path".to_string())?;
            let mut params = json!({"path": path, "actor": actor});
            if let Some(project) = project {
                params["projectId"] = json!(project);
            }
            if let Some(label) = label {
                params["label"] = json!(label);
            }
            (
                if yes {
                    "attach_root"
                } else {
                    "preview_attach_root"
                }
                .into(),
                params,
            )
        }
        (Face::Projects, "placement-backfill") => {
            if !command.args.is_empty() {
                return Err("placement-backfill accepts no arguments".into());
            }
            ("placement.backfill".into(), json!({}))
        }
        (Face::Projects, "adopt-store") => {
            let same_machine = match command
                .args
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .as_slice()
            {
                [] => false,
                ["--same-machine"] => true,
                _ => return Err("adopt-store accepts only --same-machine".into()),
            };
            (
                super::store_origin::ADOPT.into(),
                json!({"same_machine":same_machine}),
            )
        }
        (Face::Projects, "log") => {
            match command
                .args
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .as_slice()
            {
                ["status"] => ("identity_log.status".into(), json!({})),
                ["name", display_name] => (
                    "member.set_name".into(),
                    json!({"display_name":display_name}),
                ),
                ["enable"] => ("identity_log.enable".into(), json!({})),
                ["enable", "--without-agents"] => {
                    ("identity_log.enable".into(), json!({"without_agents":true}))
                }
                _ => return Err("log needs status, enable, or name <display name>".into()),
            }
        }
        (Face::Projects, "remove") => (
            super::project_remove::PROJECT_PREVIEW.into(),
            json!({ "project_id": need(0, "a project id")? }),
        ),
        (Face::Projects, "verify") => ("verify".to_string(), json!({})),
        (Face::Projects, "owned-remotes") => {
            if command
                .args
                .first()
                .is_some_and(|arg| arg == "--default" || arg == "--none")
            {
                return Err("owned-remotes needs a root directory before its flag".into());
            }
            let root = query(&need(0, "a root directory")?)?;
            let names = &command.args[1..];
            let flag = names.iter().find(|name| name.starts_with("--"));
            // Owning nothing makes Plexus stop watching the root's repo, so it
            // must be asked for by name: a bare `owned-remotes <root>`, easy to
            // type while checking what a root owns, is refused, not read as an
            // empty set.
            let remotes = match flag.map(String::as_str) {
                Some(flag) if names.len() != 1 => {
                    return Err(format!("{flag} cannot be combined with remote names"))
                }
                Some("--default") => Value::Null,
                Some(_) => json!([]),
                None if names.is_empty() => {
                    return Err(
                        "name the remotes this root owns, or pass --default (origin) or --none"
                            .into(),
                    )
                }
                None => json!(names),
            };
            (
                "set_owned_remotes".to_string(),
                json!({"root":root, "remotes":remotes, "actor":actor}),
            )
        }
        (Face::Projects, "add-root") => (
            "add_root".to_string(),
            json!({
                "projectId": need(0, "a project id")?,
                "root": mutation(&need(1, "a directory")?)?,
                "actor": actor,
            }),
        ),
        (Face::Projects, "refresh-key") => (
            "refresh_root_key".to_string(),
            json!({"root": mutation(&need(0, "a directory")?)?}),
        ),
        (Face::Projects, "rebind") => (
            "rebind_root".to_string(),
            json!({"root": query(&need(0, "a directory")?)?}),
        ),
        (Face::Projects, "remove-root") => (
            "remove_root".to_string(),
            json!({
                "projectId": need(0, "a project id")?,
                "root": query(&need(1, "a directory")?)?,
                "actor": actor,
            }),
        ),
        (Face::Projects, "move-root") => {
            let args = command.args.iter().map(String::as_str).collect::<Vec<_>>();
            let [root, "--to-new-project", name] = args.as_slice() else {
                return Err("move-root needs <dir> --to-new-project <name>".into());
            };
            if root.starts_with('-') || name.is_empty() || name.starts_with('-') {
                return Err("move-root needs <dir> --to-new-project <name>".into());
            }
            (
                "move_root_to_new_project".into(),
                json!({"root":query(root)?,"name":name,"actor":actor}),
            )
        }
        (Face::Projects, "approve") if command.args.len() > 1 => (
            "approve_projects".to_string(),
            json!({"canonicalRoots":command.args.iter().map(|dir| query(dir)).collect::<Result<Vec<_>, _>>()?, "actor":actor}),
        ),
        (Face::Projects, "approve") => (
            "approve_project".to_string(),
            json!({ "canonicalRoot": query(&need(0, "a directory")?)?, "actor": actor }),
        ),
        (Face::Projects, "unapprove") => (
            "unapprove_project".to_string(),
            json!({ "canonicalRoot": query(&need(0, "a directory")?)?, "actor": actor }),
        ),
        (Face::Projects, "trust") => (
            "trust".to_string(),
            json!({ "canonicalRoot": query(&need(0, "a directory")?)? }),
        ),
        // `list` on the workspaces face is the same enumerate op; the renderer
        // shows the workspace column of the reply instead of the projects.
        (Face::Workspaces, "list") => ("enumerate".to_string(), json!({})),
        (Face::Workspaces, "remove") => (
            super::project_remove::WORKSPACE_PREVIEW.into(),
            json!({ "workspace_id": need(0, "a workspace id")? }),
        ),
        (Face::Workspaces, "assign") => (
            "assign_workspace".to_string(),
            json!({
                "projectId": need(0, "a project id")?,
                "workspaceId": need(1, "a workspace id")?,
                "actor": actor,
            }),
        ),
        (Face::Workspaces, "root" | "set-root") => (
            "set_workspace_root".to_string(),
            json!({
                "workspaceId": need(0, "a workspace id")?,
                "root": mutation(&need(1, "a directory")?)?,
                "actor": actor,
            }),
        ),
        (Face::Workspaces, "clear-root") => (
            "set_workspace_root".to_string(),
            json!({
                "workspaceId": need(0, "a workspace id")?,
                "root": null,
                "actor": actor,
            }),
        ),
        (Face::Workspaces, verb @ ("approve" | "unapprove")) => (
            if verb == "approve" {
                entorhinal_core::workspace_approval::APPROVE
            } else {
                entorhinal_core::workspace_approval::UNAPPROVE
            }
            .into(),
            json!({"workspaceId": need(0, "a workspace id")?}),
        ),
        // The old spelling teaches its replacement instead of guessing at it:
        // `workspace` as a projects-verb was the pre-rename surface.
        (Face::Projects, "workspace") => {
            return Err(format!(
                "'workspace' moved: use 'ck workspaces assign <project-id> <workspace-id>'\n\n{}",
                usage(Face::Workspaces)
            ))
        }
        (_, other) => return Err(format!("unknown verb '{other}'\n\n{}", usage(command.face))),
        // NOTE: an unknown verb is refused here rather than at parse time
        // because `run` maps a build error to EXIT_USAGE, so it already exits
        // nonzero. Both routes refuse; only the exit code has to agree.
    })
}

/// The most arguments a projects or workspaces verb reads by position. `None`
/// for a verb that takes a list, or that checks its own arguments and flags.
fn most_arguments(command: &Command) -> Option<usize> {
    let flagged = command.args.iter().any(|arg| arg.starts_with("--"));
    match (command.face, command.verb.as_str()) {
        (Face::Projects, "verify") | (Face::Workspaces, "list") => Some(0),
        (
            Face::Projects,
            "list" | "resolve" | "remove" | "refresh-key" | "rebind" | "unapprove" | "trust",
        )
        | (Face::Workspaces, "remove" | "clear-root" | "approve" | "unapprove") => Some(1),
        (Face::Projects, "register") if !flagged => Some(2),
        (Face::Projects, "add-root" | "remove-root")
        | (Face::Workspaces, "assign" | "root" | "set-root") => Some(2),
        _ => None,
    }
}

fn build_relocate(args: &[String], cwd: &str) -> Result<(String, Value), String> {
    let [project, from, to, options @ ..] = args else {
        return Err("relocate needs <project-id> <from-root> <to-root>".into());
    };
    // Keep the argument spelling. In particular, a link at the old location
    // must not redirect the registration lookup, and retries may name gone paths.
    let path = |value: &str| {
        absolute_cli_path(value, cwd)?
            .into_os_string()
            .into_string()
            .map_err(|_| format!("path_not_unicode: {value}"))
    };
    let mut params = json!({"projectId":project, "fromRoot":path(from)?, "toRoot":path(to)?});
    let (pairs, extra) = options.as_chunks::<2>();
    for [flag, value] in pairs {
        let field = match flag.as_str() {
            "--confirm-token" => "confirmToken",
            "--expected-revision" => "expectedRegistrationRevision",
            "--request-key" => "requestKey",
            other => return Err(format!("unexpected relocate argument '{other}'")),
        };
        if !params[field].is_null() {
            return Err(format!("{flag} may only be given once"));
        }
        params[field] = json!(value);
    }
    if let Some(extra) = extra.first() {
        return Err(format!("unexpected relocate argument '{extra}'"));
    }
    Ok((super::relocate_root::METHOD.into(), params))
}

fn build_project_kind(args: &[String]) -> Result<(String, Value), String> {
    use super::project_kind::{GET, LIST, SEED};
    match args {
        [verb] if verb == "list" => Ok((LIST.into(), json!({}))),
        [verb, project] if verb == "show" => Ok((GET.into(), json!({"project_id":project}))),
        [verb, project, domain] if verb == "set" => build_set_project_domain(project, Some(domain)),
        [verb, project] if verb == "clear" => build_set_project_domain(project, None),
        [verb, domain] if verb == "seed" => {
            entorhinal_core::project_kind::validate_domain(domain)
                .map_err(|error| error.to_string())?;
            Ok((
                SEED.into(),
                json!({"request_key":project_request_key()?,"domain":domain}),
            ))
        }
        _ => Err(
            "kind needs show|clear <project-id>, set <project-id> <domain>, list, or seed <domain>"
                .into(),
        ),
    }
}

fn build_set_project_domain(
    project: &str,
    domain: Option<&str>,
) -> Result<(String, Value), String> {
    Ok((
        "project.set_domain".into(),
        json!({"project_id":project,"domain":domain,"request_key":project_request_key()?}),
    ))
}

fn build_project_pack(args: &[String]) -> Result<(String, Value), String> {
    match args {
        [verb] if verb == "seed" => Ok((
            super::project_pack::SEED.into(),
            json!({"request_key":project_request_key()?}),
        )),
        [verb, project_id] if verb == "show" => {
            Ok(("project.get_pack".into(), json!({"project_id": project_id})))
        }
        [verb, project_id, package] if verb == "set" => {
            let mut params = project_pack_write_params(project_id)?;
            // The leading @ starts the scope; only a later @ separates a version.
            if let Some((name, version)) = package
                .rsplit_once('@')
                .filter(|(name, _)| !name.is_empty())
            {
                if version.is_empty() || name.strip_prefix('@').unwrap_or(name).contains('@') {
                    return Err(
                        "pack set needs a package name and an optional nonempty version".into(),
                    );
                }
                params["name"] = json!(name);
                params["version"] = json!(version);
            } else {
                params["name"] = json!(package);
            }
            Ok(("project.set_pack".into(), params))
        }
        [verb, project_id] if verb == "clear" => Ok((
            "project.clear_pack".into(),
            project_pack_write_params(project_id)?,
        )),
        _ => Err(
            "pack needs show|clear <project-id>, set <project-id> <name[@version]>, or seed".into(),
        ),
    }
}

fn project_pack_write_params(project_id: &str) -> Result<Value, String> {
    Ok(json!({"project_id": project_id, "request_key": project_request_key()?}))
}

fn project_request_key() -> Result<String, String> {
    let mut bytes = [0; 16];
    getrandom::getrandom(&mut bytes).map_err(|error| error.to_string())?;
    Ok(super::log_client::encode_hex(&bytes))
}

fn agent_write(method: &str) -> bool {
    matches!(
        method,
        "agent.create"
            | "agent.rename"
            | "agent.dispose"
            | "agent.dispose_many"
            | "agent.update_tag"
            | "agent.set_labels"
            | "agent.repair_workspaces"
            | "agent.apply_avatar_manifest"
            | "agent.move"
            | "agent.take"
            | "agent.move_abort"
            | "agent.archive_cancel"
            | "agent.restore_cancel"
            | "agent.set_lid_close_moves"
            | crate::rest_ops::END
    )
}

fn agent_method(verb: &str) -> Option<&'static str> {
    Some(match verb {
        "repair-workspaces" => "agent.repair_workspaces",
        "avatars" => "agent.apply_avatar_manifest",
        "create" => "agent.create",
        "rename" => "agent.rename",
        "retire" => "agent.dispose",
        "tag" => "agent.update_tag",
        "labels" => "agent.set_labels",
        "list" => "agent.list",
        "show" => "agent.resolve",
        "where" => "agent.where",
        "end-rest" => crate::rest_ops::END,
        "take" => "agent.take",
        "move" => "agent.move",
        "moves" => "agent.moves",
        "move-abort" => "agent.move_abort",
        "archives" => "agent.archives",
        "archive-cancel" => "agent.archive_cancel",
        "restore-cancel" => "agent.restore_cancel",
        "lid-close-moves" => "agent.set_lid_close_moves",
        _ => return None,
    })
}

fn agent_accepts_request_key(verb: &str) -> bool {
    agent_method(verb).is_some_and(agent_write)
}

fn build_agents(command: &Command) -> Result<(String, Value), String> {
    let mut method = agent_method(&command.verb)
        .ok_or_else(|| format!("unknown verb '{}'\n\n{}", command.verb, usage(Face::Agents)))?;
    let mut flags = std::collections::BTreeMap::new();
    let mut positional = Vec::new();
    let mut rest = command.args.iter();
    while let Some(arg) = rest.next() {
        if !arg.starts_with("--") {
            positional.push(arg.clone());
            continue;
        }
        let allowed = match arg.as_str() {
            "--request-key" => agent_accepts_request_key(&command.verb),
            "--role" | "--tag" | "--supervisor" => command.verb == "create",
            "--project" | "--workspace" => matches!(command.verb.as_str(), "create" | "list"),
            "--none" => command.verb == "labels",
            "--yes" => matches!(command.verb.as_str(), "repair-workspaces" | "avatars"),
            "--manifest" | "--replace" => command.verb == "avatars",
            "--refresh" => command.verb == "where",
            "--to" => command.verb == "move",
            _ => false,
        };
        if !allowed {
            return Err(format!("{} does not accept {arg}", command.verb));
        }
        let value = if matches!(arg.as_str(), "--none" | "--yes" | "--refresh" | "--replace") {
            String::new()
        } else {
            rest.next()
                .filter(|value| !value.is_empty())
                .cloned()
                .ok_or_else(|| format!("{arg} needs a value"))?
        };
        if flags.insert(arg.as_str(), value).is_some() {
            return Err(format!("{arg} may only be given once"));
        }
    }
    let count_ok = match command.verb.as_str() {
        "list" | "moves" | "archives" | "repair-workspaces" | "avatars" | "end-rest" => {
            positional.is_empty()
        }
        "rename" | "tag" => positional.len() == 2,
        "retire" => !positional.is_empty(),
        "labels" if flags.contains_key("--none") => positional.len() == 1,
        "labels" => positional.len() >= 2,
        _ => positional.len() == 1,
    };
    if !count_ok {
        return Err(format!(
            "{} needs the arguments shown below (labels --none cannot include labels)\n\n{}",
            command.verb,
            usage(Face::Agents)
        ));
    }
    let mut params = json!({});
    for (flag, field) in [
        ("--project", "project_id"),
        ("--workspace", "workspace_id"),
        ("--supervisor", "supervisor_agent_id"),
    ] {
        if let Some(value) = flags.get(flag) {
            params[field] = json!(value);
        }
    }
    match command.verb.as_str() {
        "create" => {
            let role = flags.get("--role").ok_or("create requires --role")?;
            if !matches!(
                role.as_str(),
                "assistant" | "workspace-head" | "head" | "hiree"
            ) {
                return Err("--role must be assistant, workspace-head, head or hiree".into());
            }
            let tag = flags.get("--tag").ok_or("create requires --tag")?;
            params["name"] = json!(positional[0]);
            params["role"] = json!(role.replace('-', "_"));
            params["tag"] = json!(tag);
        }
        "list" | "moves" | "archives" | "end-rest" => (),
        "retire" if positional.len() > 1 => {
            method = "agent.dispose_many";
            params["agent_ids"] = json!(positional);
        }
        "move-abort" | "archive-cancel" | "restore-cancel" => {
            params["cut_id"] = json!(positional[0]);
        }
        "lid-close-moves" => {
            params["enabled"] = json!(match positional[0].as_str() {
                "on" => true,
                "off" => false,
                _ => return Err("lid-close-moves requires on or off".into()),
            });
        }
        "avatars" => {
            let path = flags
                .get("--manifest")
                .ok_or("avatars requires --manifest <file>")?;
            let bytes =
                std::fs::read(path).map_err(|error| format!("read manifest {path}: {error}"))?;
            // Preserve each manifest entry's agent id, genome, type and version;
            // the module, not this file reader, validates those fields.
            params["entries"] = serde_json::from_slice::<Value>(&bytes)
                .map_err(|error| format!("parse manifest {path}: {error}"))?;
            params["replace"] = json!(flags.contains_key("--replace"));
            if !flags.contains_key("--yes") {
                if flags.contains_key("--request-key") {
                    return Err("--request-key requires avatars --yes".into());
                }
                method = "agent.preview_avatar_manifest";
            }
        }
        "repair-workspaces" => {
            if !flags.contains_key("--yes") {
                if flags.contains_key("--request-key") {
                    return Err("--request-key requires repair-workspaces --yes".into());
                }
                method = "agent.preview_repair_workspaces";
            }
        }
        verb => {
            params["agent_id"] = json!(positional[0]);
            match verb {
                "rename" => params["name"] = json!(positional[1]),
                "tag" => params["tag"] = json!(positional[1]),
                "labels" => params["labels"] = json!(&positional[1..]),
                "move" => params["to"] = json!(flags.get("--to").ok_or("move requires --to")?),
                _ => (),
            }
        }
    }
    if agent_write(method) {
        let key = match flags.get("--request-key") {
            Some(key) => key.clone(),
            None => {
                let mut bytes = [0u8; 16];
                getrandom::getrandom(&mut bytes)
                    .map_err(|error| format!("draw request key: {error}"))?;
                bytes.iter().map(|byte| format!("{byte:02x}")).collect()
            }
        };
        params["request_key"] = json!(key);
        if !matches!(
            method,
            "agent.move"
                | "agent.take"
                | "agent.move_abort"
                | "agent.archive_cancel"
                | "agent.restore_cancel"
                | "agent.set_lid_close_moves"
                | crate::rest_ops::END
        ) {
            params["actor"] = json!("ck-agents");
        }
    }
    Ok((method.into(), params))
}

fn build_roles(command: &Command) -> Result<(String, Value), String> {
    use crate::role_leases::valid_role;

    match (command.verb.as_str(), command.args.as_slice()) {
        ("read", [role]) if valid_role(role) => Ok(("role.read".into(), json!({"role":role}))),
        ("take", [role]) if valid_role(role) => {
            let mut bytes = [0; 16];
            getrandom::getrandom(&mut bytes).map_err(|e| format!("draw request id: {e}"))?;
            Ok((
                "role.take".into(),
                json!({"role":role,"reason":"","request_id":super::log_client::encode_hex(&bytes)}),
            ))
        }
        ("take", [role, flag, reason]) if flag == "--reason" && valid_role(role) => {
            let mut bytes = [0; 16];
            getrandom::getrandom(&mut bytes).map_err(|e| format!("draw request id: {e}"))?;
            Ok((
                "role.take".into(),
                json!({"role":role,"reason":reason,"request_id":super::log_client::encode_hex(&bytes)}),
            ))
        }
        _ => Err(usage(Face::Roles)),
    }
}

async fn execute_roles(
    caller: &impl CliCaller,
    method: &str,
    mut params: Value,
) -> Result<Value, (u8, String)> {
    if method == "role.take" {
        let read = caller
            .call(
                "role.read",
                json!({"role":params["role"]}),
                subc_client_rs::CallOptions::default(),
            )
            .await
            .map_err(CallFailure::display)?;
        let epoch = read["epoch"]
            .as_i64()
            .ok_or_else(|| (EXIT_TRANSPORT, "role.read reply has no epoch".into()))?;
        params["expected_epoch"] = json!(epoch);
        errln!("{AGENT_WRITE_NOTICE}");
    }
    let options = subc_client_rs::CallOptions {
        timeout: Duration::from_secs(if method == "role.take" { 300 } else { 30 }),
        ..subc_client_rs::CallOptions::default()
    };
    caller
        .call(method, params, options)
        .await
        .map_err(CallFailure::display)
}

fn is_agent_id(token: &str) -> bool {
    token.strip_prefix("agent_").is_some_and(|hex| {
        matches!(hex.len(), 8 | 16)
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

#[derive(Debug)]
pub(super) enum CallFailure {
    Refused {
        code: String,
        message: String,
    },
    /// Text output omits machine detail when the message gives enough guidance;
    /// `--json` keeps the detail for callers that need it.
    MissingTargetFolder {
        code: String,
        message: String,
        detail: Value,
    },
    ReviewChanged {
        message: String,
        review: Value,
    },
    Transport(String),
    Unknown(String),
}

impl CallFailure {
    fn display(self) -> (u8, String) {
        self.display_refusal(true)
    }

    fn display_refusal(self, plain: bool) -> (u8, String) {
        match self {
            Self::Refused { code, message } => {
                if plain {
                    match code.as_str() {
                        "hub_sql_timeout" => {
                            return (
                                EXIT_REFUSED,
                                "Agents and Projects is temporarily busy; try again in a moment."
                                    .into(),
                            )
                        }
                        "folder_access_pending" => return (EXIT_REFUSED, message),
                        _ => {}
                    }
                }
                let explanation = match code.as_str() {
                    "operator_declined" => crate::agent_ops::OPERATOR_DECLINED_MESSAGE,
                    "operator_presence_unavailable" => {
                        crate::agent_ops::CONFIRMATION_UNAVAILABLE_MESSAGE
                    }
                    "operator_confirmation_busy" => {
                        "Verify it's you is already open for another change; wait for it to finish"
                    }
                    "operator_approval_stale" => {
                        "the identity changed after approval; review it and try again"
                    }
                    "operator_summary_too_long" => "shorten the tag, name or label set",
                    "authority_not_cut_over" => {
                        "Fonsos and Projects doesn't manage the Fonsos on this computer yet"
                    }
                    _ => "",
                };
                let message = if matches!(
                    code.as_str(),
                    "operator_presence_unavailable" | "operator_declined"
                ) {
                    match message.split_once("\n  detail:") {
                        Some((head, _)) => head,
                        None if message.starts_with("detail:") => "",
                        None => message.as_str(),
                    }
                } else {
                    message.as_str()
                };
                let message = if message.is_empty() {
                    explanation
                } else {
                    message
                };
                let hint = match code.as_str() {
                    "store_from_another_machine" => {
                        "\nTo use it here, run: ck projects adopt-store"
                    }
                    "computer_removed" => "\nTo let them work here, run: ck agents end-rest",
                    _ => "",
                };
                (EXIT_REFUSED, format!("{code}: {message}{hint}"))
            }
            Self::MissingTargetFolder { code, message, .. } => {
                (EXIT_REFUSED, format!("{code}: {message}"))
            }
            Self::ReviewChanged { message, review } => (
                EXIT_REFUSED,
                format!("review_changed: {message}\n  detail: {review}"),
            ),
            Self::Transport(message) | Self::Unknown(message) => (EXIT_TRANSPORT, message),
        }
    }

    /// What a `--json` command prints: always with the refusal's detail.
    fn display_json(self) -> (u8, String) {
        match self {
            Self::MissingTargetFolder {
                code,
                message,
                detail,
            } => (
                EXIT_REFUSED,
                format!("{code}: {message}\n  detail: {detail}"),
            ),
            other => other.display_refusal(false),
        }
    }
}

pub(super) fn call_failure(error: subc_client_rs::CallError) -> CallFailure {
    if error.outcome_cause() == Some(subc_client_rs::OutcomeUnknownCause::Deadline) {
        return CallFailure::Unknown("transport timeout: the write outcome is unknown".into());
    }
    if let Some(reason) = error.close_reason() {
        return CallFailure::Transport(format!(
            "daemon reported route closure: {reason:?}; {error}"
        ));
    }
    match error {
        subc_client_rs::CallError::Module(body) => {
            // A refusal's detail names what failed (for a move, the participant
            // module and its route or reply). Print it with the message so the
            // operator doesn't have to dig through logs.
            let detail = body.detail.filter(|d| !d.is_null());
            if body.code == "operator_presence_unavailable" {
                // Presence refusals carry a machine `{reason}` object in detail.
                // Show the shared human sentence for that reason, or the
                // daemon's message / default, and never the raw detail JSON.
                let message = subc_control::operator_prompt::refusal_sentence_in(detail.as_ref())
                    .map(str::to_owned)
                    .unwrap_or_else(|| {
                        if body.message.is_empty() {
                            crate::agent_ops::CONFIRMATION_UNAVAILABLE_MESSAGE.to_owned()
                        } else {
                            body.message
                        }
                    });
                return CallFailure::Refused {
                    code: body.code,
                    message,
                };
            }
            let message = match (body.code.as_str(), detail) {
                ("review_changed", Some(review)) => {
                    return CallFailure::ReviewChanged {
                        message: body.message,
                        review,
                    };
                }
                (
                    "project_not_checked_out"
                    | "workspace_not_checked_out"
                    | "receiver_format_unsupported",
                    Some(detail),
                ) if !body.message.is_empty() => {
                    return CallFailure::MissingTargetFolder {
                        code: body.code,
                        message: body.message,
                        detail,
                    };
                }
                (_, Some(detail)) if body.message.is_empty() => format!("detail: {detail}"),
                (_, Some(detail)) => format!("{}\n  detail: {detail}", body.message),
                (_, None) => body.message,
            };
            CallFailure::Refused {
                code: body.code,
                message,
            }
        }
        subc_client_rs::CallError::OutcomeUnknown(_) => {
            CallFailure::Unknown(format!("call: {error}"))
        }
        _ => CallFailure::Transport(format!("call: {error}")),
    }
}

#[cfg(test)]
mod refusal_detail_tests {
    use super::*;
    use subc_control::operator_prompt;

    fn refused(code: &str, message: &str, detail: Option<Value>) -> (u8, String) {
        let mut body = subc_protocol::ErrorBody::new(code, message);
        body.detail = detail;
        call_failure(subc_client_rs::CallError::Module(body)).display()
    }

    #[test]
    fn presence_refusal_with_known_reason_prints_shared_sentence_not_json() {
        for reason in ["operator_prompt_setup_required", "root_user", "no_presence"] {
            let detail = json!({"reason": reason, "debug_trace": {"internal": [1, 2, 3]}});
            let expected = operator_prompt::refusal_sentence_in(Some(&detail)).unwrap();
            let (exit, text) = refused(
                "operator_presence_unavailable",
                "This computer's daemon can't ask you to verify it's you.",
                Some(detail),
            );
            assert_eq!(exit, EXIT_REFUSED);
            assert_eq!(text, format!("operator_presence_unavailable: {expected}"));
            assert!(!text.contains("detail:"), "raw detail label leaked: {text}");
            assert!(!text.contains('{'), "raw detail JSON leaked: {text}");
            assert!(
                !text.contains("debug_trace"),
                "raw detail fields leaked: {text}"
            );
        }
        assert_eq!(
            refused(
                "operator_presence_unavailable",
                "",
                Some(json!({"reason":"operator_prompt_setup_required"})),
            )
            .1,
            format!(
                "operator_presence_unavailable: {}",
                operator_prompt::SETUP_REQUIRED_REFUSAL
            )
        );
    }

    #[test]
    fn presence_refusal_with_unknown_or_null_detail_falls_back_without_json() {
        let (exit, text) = refused(
            "operator_presence_unavailable",
            "Presence check could not run here.",
            Some(json!({"reason":"unreleased_future_reason","policy":"strict-json"})),
        );
        assert_eq!(exit, EXIT_REFUSED);
        assert_eq!(
            text,
            "operator_presence_unavailable: Presence check could not run here."
        );
        assert!(!text.contains("detail:"));
        assert!(!text.contains("strict-json"));
        assert!(!text.contains('{'));

        for detail in [
            None,
            Some(Value::Null),
            Some(json!({})),
            Some(json!("text")),
        ] {
            let (exit, text) = refused("operator_presence_unavailable", "", detail);
            assert_eq!(
                (exit, text.as_str()),
                (
                    EXIT_REFUSED,
                    format!(
                        "operator_presence_unavailable: {}",
                        crate::agent_ops::CONFIRMATION_UNAVAILABLE_MESSAGE
                    )
                    .as_str()
                )
            );
            assert!(!text.contains("detail:") && !text.contains("null"));
        }
    }

    #[test]
    fn other_refusals_keep_detail_and_review_changed_payload() {
        let (_, text) = refused(
            "hub_move_refused",
            "move could not be admitted",
            Some(json!({"participant":"broca","route":"local"})),
        );
        assert!(text.contains("detail:") && text.contains("broca"), "{text}");

        let (exit, text) = refused(
            "review_changed",
            "show the new review",
            Some(json!({"review_id":"review-2"})),
        );
        assert_eq!(exit, EXIT_REFUSED);
        assert!(
            text.contains("detail:") && text.contains("review-2"),
            "{text}"
        );
    }
}

/// This seam takes the actual SDK options, so fixtures observe the timeout
/// passed to transport rather than a second copy of the timeout policy.
#[async_trait::async_trait]
pub(super) trait CliCaller: Sync {
    async fn call(
        &self,
        method: &str,
        params: Value,
        options: subc_client_rs::CallOptions,
    ) -> Result<Value, CallFailure>;
}

struct ConsumerCaller<'a> {
    consumer: &'a subc_client_rs::SubcConsumer,
}

fn connect_failure(connection: Option<&Path>, error: impl std::fmt::Display) -> String {
    match connection {
        Some(path) => format!("connect {}: {error}", path.display()),
        None => format!("connect: {error}"),
    }
}

#[async_trait::async_trait]
impl CliCaller for ConsumerCaller<'_> {
    async fn call(
        &self,
        method: &str,
        params: Value,
        options: subc_client_rs::CallOptions,
    ) -> Result<Value, CallFailure> {
        let body = serde_json::to_vec(&json!({"method":method,"params":params}))
            .map_err(|error| CallFailure::Transport(format!("serialize request: {error}")))?;
        let bytes = self
            .consumer
            .call(
                subc_protocol::RouteTarget::ManagementSurface {
                    module_id: super::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("ck-entorhinal", "operator"),
                body,
                options,
            )
            .await
            .map_err(|error| {
                crate::log_client::warn_call_error(
                    super::MODULE_ID,
                    "management_surface",
                    method,
                    &error,
                );
                call_failure(error)
            })?;
        let envelope = serde_json::from_slice(&bytes)
            .map_err(|error| CallFailure::Transport(format!("decode response: {error}")))?;
        unwrap_result(envelope).map_err(|(_, message)| CallFailure::Transport(message))
    }
}

async fn agent_read(
    caller: &impl CliCaller,
    method: &str,
    params: Value,
) -> Result<Value, CallFailure> {
    let value = caller
        .call(method, params, subc_client_rs::CallOptions::default())
        .await?;
    if let Some(code) = value["refused"]["code"].as_str() {
        return Err(CallFailure::Refused {
            code: code.into(),
            message: value["refused"]["details"].to_string(),
        });
    }
    Ok(value)
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalPreview {
    via: String,
    project_id: String,
    project_name: Option<String>,
    #[serde(default)]
    root_records: Vec<ApprovalPreviewRoot>,
}

#[derive(serde::Deserialize)]
struct ApprovalPreviewRoot {
    root: String,
    identity: String,
    approval: ApprovalPreviewState,
}

#[derive(serde::Deserialize)]
struct ApprovalPreviewState {
    state: String,
}

async fn execute_approve_projects(
    caller: &impl CliCaller,
    mut params: Value,
    stderr: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    let mut seen = std::collections::BTreeSet::new();
    let mut ready = Vec::new();
    let mut already = Vec::new();
    let mut refused = Vec::new();
    let mut expected = Vec::new();
    for path in params["canonicalRoots"]
        .as_array()
        .expect("batch CLI builds paths")
    {
        let reply = caller
            .call(
                "trust",
                json!({"canonicalRoot":path}),
                placement_call_options("trust"),
            )
            .await
            .map_err(CallFailure::display)?;
        let preview: ApprovalPreview = serde_json::from_value(reply)
            .map_err(|error| (EXIT_TRANSPORT, format!("decode approval preview: {error}")))?;
        if !matches!(preview.via.as_str(), "root" | "walk") || preview.root_records.is_empty() {
            refused.push(format!(
                "refused {}: not inside a registered root; register or name a registered folder",
                text(path)
            ));
            continue;
        }
        let ApprovalPreview {
            project_id,
            project_name,
            root_records,
            ..
        } = preview;
        if !seen.insert(project_id.clone()) {
            continue;
        }
        if seen.len() > 100 {
            return Err((
                EXIT_REFUSED,
                "invalid_params: approve at most 100 projects at once".into(),
            ));
        }
        // Keep Windows backslashes literal in names and folders, and use visible `␠`
        // markers for spaces at folder component edges.
        let name = quote_verbatim(project_name.as_deref().unwrap_or(&project_id));
        let mut all_approved = true;
        for folder in root_records {
            let root = folder.root;
            let shown = quote_folder(&root);
            if folder.identity != "bound" {
                all_approved = false;
                let fix = if matches!(folder.identity.as_str(), "unbound" | "replaced") {
                    format!("run ck projects rebind {shown}")
                } else {
                    "restore the folder and its Git metadata, if it had any, or rebind it if it is now a plain folder".to_owned()
                };
                refused.push(format!(
                    "refused {shown} (project {name}): folder is {}; {fix}",
                    folder.identity
                ));
            } else if folder.approval.state != "approved" {
                all_approved = false;
                ready.push(format!("to be approved {shown} (project {name})"));
                expected.push(json!({"projectId":project_id,"root":root}));
            }
        }
        if all_approved {
            already.push(format!(
                "already approved project {name} ({})",
                quote_verbatim(&project_id)
            ));
        }
    }
    let notice = if !refused.is_empty() {
        "Batch refused; no folders will be approved."
    } else if ready.is_empty() {
        "You need not verify it's you; all named projects are already approved."
    } else {
        AGENT_WRITE_NOTICE
    };
    // Keep stdout available for the final reply, especially with --json.
    for line in ready
        .iter()
        .chain(&already)
        .chain(&refused)
        .map(String::as_str)
        .chain([notice])
    {
        writeln!(stderr, "{line}")
            .map_err(|error| (EXIT_TRANSPORT, format!("print approval preview: {error}")))?;
    }
    stderr
        .flush()
        .map_err(|error| (EXIT_TRANSPORT, format!("flush approval preview: {error}")))?;
    if !refused.is_empty() {
        return Err((EXIT_REFUSED, "no approval request sent".into()));
    }
    params["expected"] = json!(expected);
    caller
        .call(
            "approve_projects",
            params,
            placement_call_options("approve_projects"),
        )
        .await
        .map_err(CallFailure::display)
}

async fn execute_pack_seed(
    caller: &impl CliCaller,
    mut params: Value,
    stderr: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    use super::project_pack::{PREVIEW_SEED, SEED};
    let preview = caller
        .call(
            PREVIEW_SEED,
            json!({}),
            placement_call_options(PREVIEW_SEED),
        )
        .await
        .map_err(CallFailure::display)?;
    let invalid = || (EXIT_TRANSPORT, "invalid project pack seed preview".into());
    let rows = preview["projects"].as_array().ok_or_else(invalid)?;
    let digest = preview["plan_digest"].as_str().ok_or_else(invalid)?;
    let output = |error: std::io::Error| {
        (
            EXIT_TRANSPORT,
            format!("print project pack seed preview: {error}"),
        )
    };
    let mut ready = false;
    for row in rows {
        let name = quote_verbatim(row["project_name"].as_str().ok_or_else(invalid)?);
        let id = quote_verbatim(row["project_id"].as_str().ok_or_else(invalid)?);
        match row["status"].as_str() {
            Some("ready") => {
                let pack = row["pack"]["name"].as_str().ok_or_else(invalid)?;
                let version = row["pack"]["version"].as_str().ok_or_else(invalid)?;
                ready = true;
                writeln!(stderr, "to be seeded {name} ({id}): {pack}@{version}").map_err(output)?;
            }
            Some("skipped") => {
                let reason = row["reason"].as_str().ok_or_else(invalid)?;
                writeln!(stderr, "skipped {name} ({id}): {reason}").map_err(output)?;
            }
            _ => return Err(invalid()),
        }
    }
    if !ready {
        writeln!(stderr, "nothing to seed").map_err(output)?;
        stderr.flush().map_err(output)?;
        return Ok(json!({"projects":rows}));
    }
    writeln!(stderr, "{AGENT_WRITE_NOTICE}").map_err(output)?;
    stderr.flush().map_err(output)?;
    params["plan_digest"] = json!(digest);
    caller
        .call(SEED, params, placement_call_options(SEED))
        .await
        .map_err(CallFailure::display)
}

async fn execute_kind_seed(
    caller: &impl CliCaller,
    mut params: Value,
    stderr: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    use super::project_kind::{PREVIEW_SEED, SEED};
    let preview = caller
        .call(
            PREVIEW_SEED,
            json!({}),
            placement_call_options(PREVIEW_SEED),
        )
        .await
        .map_err(CallFailure::display)?;
    let invalid = || (EXIT_TRANSPORT, "invalid project kind seed preview".into());
    let projects = preview["projects"].as_array().ok_or_else(invalid)?;
    let digest = preview["plan_digest"].as_str().ok_or_else(invalid)?;
    let output = |error| {
        (
            EXIT_TRANSPORT,
            format!("print project kind seed preview: {error}"),
        )
    };
    if projects.is_empty() {
        writeln!(stderr, "nothing to seed").map_err(output)?;
        stderr.flush().map_err(output)?;
        return Ok(json!({"domain":params["domain"],"projects":[]}));
    }
    for row in projects {
        let name = quote_verbatim(row["project_name"].as_str().ok_or_else(invalid)?);
        let id = quote_verbatim(row["project_id"].as_str().ok_or_else(invalid)?);
        writeln!(
            stderr,
            "to be seeded {name} ({id}): {}",
            text(&params["domain"])
        )
        .map_err(output)?;
    }
    writeln!(stderr, "{AGENT_WRITE_NOTICE}").map_err(output)?;
    stderr.flush().map_err(output)?;
    params["plan_digest"] = json!(digest);
    caller
        .call(SEED, params, placement_call_options(SEED))
        .await
        .map_err(CallFailure::display)
}

async fn execute_move_root(
    caller: &impl CliCaller,
    mut params: Value,
    json_output: bool,
) -> Result<Value, (u8, String)> {
    let old = caller
        .call(
            "resolve",
            json!({"canonicalRoot":params["root"]}),
            subc_client_rs::CallOptions::default(),
        )
        .await
        .map_err(CallFailure::display)?;
    if old["via"] == "implicit" || old["projectId"].as_str().is_none() {
        return Err((
            EXIT_REFUSED,
            "not_found: directory is not a registered project root".into(),
        ));
    }
    params["fromProjectId"] = old["projectId"].clone();
    let mut moved = caller
        .call(
            "move_root_to_new_project",
            params,
            placement_call_options("move_root_to_new_project"),
        )
        .await
        .map_err(CallFailure::display)?;
    if !json_output {
        moved["fromProjectName"] = old["projectName"].clone();
    }
    Ok(moved)
}

/// Heads and hirees store no workspace of their own: theirs is wherever their
/// project is placed. `show` looks that up for any live agent with no stored
/// workspace, whether it was named by id or by name, so it reports the
/// workspace the agent actually belongs to.
async fn with_project_workspace(
    caller: &impl CliCaller,
    mut row: Value,
) -> Result<Value, CallFailure> {
    if row["workspace_id"].is_null() {
        if let Some(project) = row["project_id"].as_str() {
            let projects = agent_read(caller, "enumerate", json!({})).await?;
            let placed = projects["projects"].as_array().and_then(|all| {
                all.iter()
                    .find(|p| p["projectId"] == project)
                    .and_then(|p| p["workspaceId"].as_str())
                    .map(str::to_owned)
            });
            if let Some(workspace) = placed {
                row["workspace_from_project"] = json!(workspace);
            }
        }
    }
    Ok(row)
}

async fn resolve_agent(caller: &impl CliCaller, token: &str) -> Result<String, CallFailure> {
    if is_agent_id(token) {
        return Ok(token.into());
    }
    let value = agent_read(caller, "agent.resolve_name", json!({"name":token})).await?;
    value["agent_id"]
        .as_str()
        .map(Into::into)
        .ok_or_else(|| CallFailure::Transport("resolve_name reply has no agent_id".into()))
}

async fn list_agents(caller: &impl CliCaller, mut params: Value) -> Result<Value, CallFailure> {
    let mut agents = Vec::new();
    loop {
        let page = agent_read(caller, "agent.list", params.clone()).await?;
        agents.extend(
            page["agents"]
                .as_array()
                .ok_or_else(|| {
                    CallFailure::Transport("agent.list reply has no agents array".into())
                })?
                .iter()
                .cloned(),
        );
        let Some(cursor) = page["next_cursor"].as_str() else {
            break;
        };
        if cursor.is_empty()
            || params["cursor"]
                .as_str()
                .is_some_and(|previous| cursor <= previous)
        {
            return Err(CallFailure::Transport(
                "agent.list cursor did not advance".into(),
            ));
        }
        params["cursor"] = json!(cursor);
    }
    Ok(json!({"agents":agents}))
}

fn retry_args(command: &Command, params: &Value) -> Vec<String> {
    let mut args = vec![command.verb.clone()];
    if command.verb == "create" {
        args.extend([
            text(&params["name"]),
            "--role".into(),
            text(&params["role"]).replace('_', "-"),
            "--tag".into(),
            text(&params["tag"]),
        ]);
        for (field, flag) in [
            ("project_id", "--project"),
            ("workspace_id", "--workspace"),
            ("supervisor_agent_id", "--supervisor"),
        ] {
            if let Some(value) = params[field].as_str() {
                args.extend([flag.into(), value.into()]);
            }
        }
    } else if command.verb == "repair-workspaces" {
        args.push("--yes".into());
    } else if command.verb == "avatars" {
        let path = command
            .args
            .windows(2)
            .find(|pair| pair[0] == "--manifest")
            .expect("built manifest path");
        args.extend(["--manifest".into(), path[1].clone(), "--yes".into()]);
        if params["replace"] == true {
            args.push("--replace".into());
        }
    } else if let Some(ids) = params["agent_ids"].as_array() {
        args.extend(ids.iter().map(text));
    } else if matches!(
        command.verb.as_str(),
        "move-abort" | "archive-cancel" | "restore-cancel"
    ) {
        args.push(text(&params["cut_id"]));
    } else if command.verb == "lid-close-moves" {
        args.push(
            if params["enabled"] == true {
                "on"
            } else {
                "off"
            }
            .into(),
        );
    } else {
        args.push(text(&params["agent_id"]));
        match command.verb.as_str() {
            "rename" => args.push(text(&params["name"])),
            "tag" => args.push(text(&params["tag"])),
            "move" => args.extend(["--to".into(), text(&params["to"])]),
            "labels" => {
                let labels = params["labels"].as_array().expect("built label array");
                if labels.is_empty() {
                    args.push("--none".into());
                } else {
                    args.extend(labels.iter().map(text));
                }
            }
            _ => (),
        }
    }
    // A retirement batch should be rerun with resolved ids and a fresh key.
    if !params["agent_ids"].is_array() {
        args.extend(["--request-key".into(), text(&params["request_key"])]);
    }
    if let Some(path) = &command.connection {
        args.extend(["--subc".into(), path.to_string_lossy().into_owned()]);
    }
    if command.json {
        args.push("--json".into());
    }
    args
}

async fn execute_agents(
    caller: &impl CliCaller,
    command: &Command,
    method: &str,
    mut params: Value,
) -> Result<Value, (u8, String)> {
    if method == crate::rest_ops::END {
        let current = agent_read(caller, crate::rest_ops::STATUS, json!({}))
            .await
            .map_err(CallFailure::display)?;
        if current.get("rest").is_some_and(Value::is_null) {
            return Ok(current);
        }
        let at_ms = current["rest"]["at_ms"].as_i64().ok_or_else(|| {
            CallFailure::Transport(
                "The reply did not identify when this computer was removed.".into(),
            )
            .display()
        })?;
        params["at_ms"] = json!(at_ms);
    }
    if matches!(
        method,
        "agent.preview_repair_workspaces" | "agent.preview_avatar_manifest"
    ) {
        let preview = agent_read(caller, method, params)
            .await
            .map_err(CallFailure::display)?;
        if !preview["refusal"].is_null() {
            return Err((
                EXIT_REFUSED,
                serde_json::to_string_pretty(&preview).unwrap(),
            ));
        }
        return Ok(preview);
    }
    if !agent_write(method) {
        let result = async {
            if method == "agent.list" {
                return list_agents(caller, params).await;
            }
            if matches!(method, "agent.moves" | "agent.archives") {
                return agent_read(caller, method, params).await;
            }
            if method == "agent.where" {
                let token = params["agent_id"].as_str().expect("built where target");
                let id = resolve_agent(caller, token).await?;
                if command.args.iter().any(|arg| arg == "--refresh") {
                    agent_read(caller, "agent.refresh_claims", json!({})).await?;
                }
                return agent_read(caller, method, json!({"agent_id":id})).await;
            }
            let token = params["agent_id"].as_str().expect("built show target");
            if !is_agent_id(token) {
                let value = agent_read(caller, "agent.resolve_name", json!({"name":token})).await?;
                let row = value.get("digest").cloned().ok_or_else(|| {
                    CallFailure::Transport("resolve_name reply has no digest".into())
                })?;
                return with_project_workspace(caller, row).await;
            }
            let resolved = agent_read(caller, "agent.resolve", params.clone()).await?;
            match resolved["status"].as_str() {
                Some("unknown") => Err(CallFailure::Refused {
                    code: "unknown_agent".into(),
                    message: token.into(),
                }),
                Some("live") => {
                    let listed = list_agents(caller, json!({})).await?;
                    let row = listed["agents"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|row| row["agent_id"] == token)
                        .cloned()
                        .ok_or_else(|| CallFailure::Refused {
                            code: "unknown_agent".into(),
                            message: token.into(),
                        })?;
                    with_project_workspace(caller, row).await
                }
                Some("retired" | "merged") => Ok(resolved),
                _ => Err(CallFailure::Transport(
                    "agent.resolve reply has no valid status".into(),
                )),
            }
        }
        .await;
        return result.map_err(CallFailure::display);
    }
    for field in ["agent_id", "supervisor_agent_id"] {
        if let Some(token) = params[field].as_str() {
            let id = resolve_agent(caller, token)
                .await
                .map_err(CallFailure::display)?;
            params[field] = json!(id);
        }
    }
    if let Some(tokens) = params.get_mut("agent_ids").and_then(Value::as_array_mut) {
        for token in tokens {
            let id = resolve_agent(caller, token.as_str().expect("built retire target"))
                .await
                .map_err(CallFailure::display)?;
            *token = json!(id);
        }
    }
    let args = retry_args(command, &params);
    let words: Vec<_> = args.iter().map(String::as_str).collect();
    let retry = retry_quote::render_retry(&words, cfg!(windows));
    errln!("{AGENT_WRITE_NOTICE}");
    caller.call(method, params, subc_client_rs::CallOptions {
        timeout: Duration::from_secs(300),
        ..subc_client_rs::CallOptions::default()
    }).await.map_err(|failure| {
        let uncertain = matches!(&failure, CallFailure::Unknown(_)) || matches!(&failure, CallFailure::Refused { code, .. } if code == "engram_outcome_unknown" || code == "hub_write_unsettled");
        let interrupted_retire = method == "agent.dispose_many" && matches!(&failure, CallFailure::Refused { code, .. } if code == "operator_approval_stale");
        let (exit, mut message) = if command.json {
            failure.display_json()
        } else {
            failure.display()
        };
        if uncertain || interrupted_retire { message.push_str(&format!("\n{retry}")); }
        (exit, message)
    })
}

fn call(
    connection: Option<&Path>,
    command: &Command,
    method: &str,
    params: Value,
) -> Result<Value, (u8, String)> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|error| (EXIT_TRANSPORT, format!("start runtime: {error}")))?;
    runtime.block_on(async {
        let consumer = crate::log_client::connect_consumer(
            connection,
            #[cfg(test)]
            &crate::log_client::current_test_name(),
        )
        .await
        .map_err(|error| (EXIT_TRANSPORT, connect_failure(connection, error)))?;
        if command.face == Face::Roles {
            execute_roles(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                method,
                params,
            )
            .await
        } else if command.face == Face::Agents {
            execute_agents(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                command,
                method,
                params,
            )
            .await
        } else if matches!(
            method,
            super::project_remove::PROJECT_PREVIEW | super::project_remove::WORKSPACE_PREVIEW
        ) {
            registration_remove::execute(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                method,
                params,
                &mut std::io::stderr(),
            )
            .await
        } else if method == "approve_projects" {
            execute_approve_projects(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                params,
                &mut std::io::stderr(),
            )
            .await
        } else if method == super::project_pack::SEED {
            execute_pack_seed(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                params,
                &mut std::io::stderr(),
            )
            .await
        } else if method == super::project_kind::SEED {
            execute_kind_seed(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                params,
                &mut std::io::stderr(),
            )
            .await
        } else if matches!(
            method,
            super::catalog_install_target::SET | super::catalog_install_target::review_v2::PREPARE
        ) {
            catalog::execute_computer_edit(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                command,
                method,
                params,
                &mut std::io::stderr(),
            )
            .await
        } else if catalog::is_remove(method) {
            catalog::execute_remove(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                params,
                &mut std::io::stderr(),
            )
            .await
        } else if method == super::catalog_publish::PUBLISH_RELEASE {
            catalog::execute_release(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                params,
                &mut std::io::stderr(),
            )
            .await
        } else if method == "move_root_to_new_project" {
            execute_move_root(
                &ConsumerCaller {
                    consumer: &consumer,
                },
                params,
                command.json,
            )
            .await
        } else {
            // Keep the established project/workspace transport messages unchanged.
            let body = serde_json::to_vec(&json!({"method":method,"params":params}))
                .map_err(|error| (EXIT_TRANSPORT, format!("serialize request: {error}")))?;
            let options = placement_call_options(method);
            if may_ask_operator(method, &params) {
                errln!("{AGENT_WRITE_NOTICE}");
            }
            let bytes = consumer
                .call(
                    subc_protocol::RouteTarget::ManagementSurface {
                        module_id: super::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("ck-entorhinal", "operator"),
                    body,
                    options,
                )
                .await
                .map_err(|error| {
                    crate::log_client::warn_call_error(
                        super::MODULE_ID,
                        "management_surface",
                        method,
                        &error,
                    );
                    management_call_failure_for(method, &params, error)
                })?;
            let envelope = serde_json::from_slice(&bytes)
                .map_err(|error| (EXIT_TRANSPORT, format!("decode response: {error}")))?;
            let mut value = unwrap_result(envelope)?;
            if method == crate::catalog_install_target::INSTALL_STATUS && !command.json {
                catalog::label_install_failure(&consumer, &mut value).await;
            }
            Ok(value)
        }
    })
}

fn management_call_failure_for(
    method: &str,
    params: &Value,
    error: subc_client_rs::CallError,
) -> (u8, String) {
    match error {
        // Preserve the registry's code so the operator can distinguish a
        // missing record from a store that could not open.
        subc_client_rs::CallError::Module(body) => {
            if let Some(root) = approve_rebind_hint_root(method, params, &body) {
                return (
                    EXIT_REFUSED,
                    format!(
                        "{}: {}; run ck projects rebind {} and then approve it again",
                        body.code,
                        body.message,
                        quote_folder(root)
                    ),
                );
            }
            (EXIT_REFUSED, format!("{}: {}", body.code, body.message))
        }
        other => (EXIT_TRANSPORT, format!("call: {other}")),
    }
}

/// Extract the folder path when single-folder `ck projects approve` fails
/// because the folder needs `ck projects rebind` first, matching the batch
/// `approve_projects` preview advice without changing wire error messages.
fn approve_rebind_hint_root<'a>(
    method: &str,
    params: &'a Value,
    body: &'a subc_protocol::ErrorBody,
) -> Option<&'a str> {
    if !matches!(method, "approve_project" | "approve_root") {
        return None;
    }
    let needs_rebind = body.code == "root_replaced"
        || (body.code == "root_not_bound"
            && (body.message.ends_with(" is replaced; nothing is approved")
                || body.message.ends_with(" is unbound; nothing is approved")
                || body.message.ends_with(" is not bound; nothing is approved")));
    if !needs_rebind {
        return None;
    }
    for suffix in [
        " is replaced; nothing is approved",
        " is unbound; nothing is approved",
        " is not bound; nothing is approved",
    ] {
        if let Some(root) = body.message.strip_suffix(suffix) {
            if !root.is_empty() {
                return Some(root);
            }
        }
    }
    params
        .get("canonicalRoot")
        .or_else(|| params.get("root"))
        .and_then(Value::as_str)
        .filter(|root| !root.is_empty())
}

#[cfg(test)]
fn management_call_failure(error: subc_client_rs::CallError) -> (u8, String) {
    management_call_failure_for("", &Value::Null, error)
}

#[cfg(test)]
pub(super) fn log_status_against(
    call: impl Fn(&str, Value) -> subc_protocol::ErrorBody,
) -> (ExitCode, String) {
    let Invocation::Command(command) = parse(Face::Projects, &["log".into(), "status".into()])
    else {
        panic!("expected log status command");
    };
    let mut stderr = Vec::new();
    let exit = run_command(
        command,
        std::env::current_dir,
        io::sink(),
        &mut stderr,
        |_, _, method, params| {
            Err(management_call_failure(subc_client_rs::CallError::Module(
                call(method, params),
            )))
        },
    );
    (exit, String::from_utf8(stderr).unwrap())
}

/// Whether a call sent straight to the module can open a presence prompt, so
/// the command tells the person first. Every such method also needs a timeout
/// in `placement_call_options` that outlasts the prompt.
fn may_ask_operator(method: &str, params: &Value) -> bool {
    matches!(
        method,
        "assign_workspace"
            | "register"
            | "project.set_domain"
            | "project.set_pack"
            | "project.clear_pack"
            | "placement.backfill"
            | "identity_log.enable"
            | super::store_origin::ADOPT
            | super::catalog_publish::PUBLISH
    ) || super::requires_folder_confirmation(method, params)
        || super::catalog_ops::WRITES.contains(&method)
        || super::catalog_publish::STATUS_WRITES.contains(&method)
}

fn placement_call_options(method: &str) -> subc_client_rs::CallOptions {
    // How long the module itself may take, prompt included. The margin on top
    // lets its own refusal arrive before this command gives up.
    let module_bound = match method {
        super::catalog_publish::PUBLISH => Some(
            super::catalog_publish::APPROVAL_BUDGET
                + super::catalog_network::Limits::MODULE.archive_timeout,
        ),
        super::store_origin::ADOPT => Some(super::shared_write::OPERATOR_BOUND),
        "identity_log.enable" => {
            Some(super::shared_write::OPERATOR_BOUND + super::catch_up::READ_DEADLINE)
        }
        _ => None,
    };
    if let Some(bound) = module_bound {
        return subc_client_rs::CallOptions {
            timeout: bound + Duration::from_secs(30),
            ..subc_client_rs::CallOptions::default()
        };
    }
    if method == super::catalog_seed::SEED {
        return subc_client_rs::CallOptions {
            timeout: Duration::from_secs(120),
            ..subc_client_rs::CallOptions::default()
        };
    }
    if super::catalog_publish::STATUS_WRITES.contains(&method) {
        // The approval budget, then the registry's reply to the signed request.
        return subc_client_rs::CallOptions {
            timeout: super::catalog_publish::APPROVAL_BUDGET + Duration::from_secs(35),
            ..subc_client_rs::CallOptions::default()
        };
    }
    if matches!(
        method,
        "assign_workspace"
            | "placement.backfill"
            | "project.set_domain"
            | "project.set_pack"
            | "project.clear_pack"
            | "move_root_to_new_project"
            | "set_workspace_root"
            | super::project_remove::PROJECT
            | super::project_remove::WORKSPACE
    ) || matches!(
        method,
        super::project_pack::PREVIEW_SEED
            | super::project_pack::SEED
            | super::project_kind::PREVIEW_SEED
            | super::project_kind::SEED
    ) || super::is_confirmed_folder_write(method)
    {
        return subc_client_rs::CallOptions {
            timeout: Duration::from_secs(300),
            ..subc_client_rs::CallOptions::default()
        };
    }
    if super::catalog_ops::WRITES.contains(&method)
        || matches!(
            method,
            super::catalog_install_target::SET
                | super::catalog_install_target::review_v2::PREPARE
                | super::catalog_install_target::review_v2::APPLY
                | super::catalog_install_target::review_v2::APPLY_CHECKED
        )
        || catalog::is_remove(method)
    {
        subc_client_rs::CallOptions {
            timeout: Duration::from_secs(300),
            ..subc_client_rs::CallOptions::default()
        }
    } else {
        subc_client_rs::CallOptions::default()
    }
}

/// Strip the `{"result": ...}` wrapper the registry puts on every reply.
///
/// FAILS LOUD when the wrapper is absent rather than passing the envelope
/// through. Returning it unwrapped would make every field lookup miss by one
/// level, and a miss renders as a legitimate empty answer -- `list` printed
/// "no projects registered" against a registry holding a project, which is a
/// confident wrong answer rather than a visible error. A contract violation
/// should look like one.
#[cfg(test)]
pub(super) fn project_log_test_wire(args: &[&str]) -> Vec<u8> {
    let argv = args.iter().map(|a| a.to_string()).collect::<Vec<_>>();
    let Invocation::Command(command) = parse(Face::Projects, &argv) else {
        panic!("log command did not parse: {args:?}");
    };
    let (method, params) = build(&command).unwrap();
    serde_json::to_vec(&json!({"method":method,"params":params})).unwrap()
}

pub(super) fn unwrap_result(envelope: Value) -> Result<Value, (u8, String)> {
    match envelope {
        Value::Object(mut map) => map.remove("result").ok_or_else(|| {
            let keys: Vec<&str> = map.keys().map(String::as_str).collect();
            (
                EXIT_TRANSPORT,
                format!(
                    "registry reply has no 'result' envelope (keys: {})",
                    if keys.is_empty() {
                        "none".to_string()
                    } else {
                        keys.join(", ")
                    }
                ),
            )
        }),
        other => Err((
            EXIT_TRANSPORT,
            format!("registry reply is not an object: {other}"),
        )),
    }
}

fn format_workspace_root(value: &Value) -> String {
    let workspace = text(&value["workspaceId"]);
    let Some(root) = value["root"].as_str() else {
        return format!("Workspace {workspace} has no root.");
    };
    let outcome = match value["approval"]["state"].as_str() {
        Some("approved") => "approved",
        Some("unapproved") if value["unapprovedReason"] == "file_id_unavailable" => {
            "unapproved (the folder's file identity could not be read)"
        }
        Some("unapproved") => "unapproved",
        _ => "approval not reported",
    };
    format!("Workspace {workspace} root {root}: {outcome}.")
}

fn render(command: &Command, value: &Value, stdout: impl Write) -> io::Result<()> {
    if command.json {
        return crate::write_document(stdout, &serde_json::to_vec_pretty(value)?);
    }
    let mut report = Report::new(stdout);
    render_report(command, value, &mut report)?;
    report.flush()
}

#[cfg(test)]
#[test]
fn catalog_install_status_cli_renders_refusal_and_keeps_json() {
    let Invocation::Command(mut command) =
        parse(Face::Catalog, &["status", "--computer"].map(String::from))
    else {
        panic!("expected a status command");
    };
    let mut value = json!({
        "active":null,"ready":[],
        "pending_error":{"code":"consumer_refused","module_id":"example-worker","package":"@example/lesson@1.2.3"}
    });
    command.json = true;
    let mut out = Vec::new();
    render(&command, &value, &mut out).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&out).unwrap(), value);

    command.json = false;
    out.clear();
    value["pending_error"]["display_name"] = json!("Example Lessons");
    render(&command, &value, &mut out).unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        concat!(
            "No packages are ready to use on this computer.\n",
            "Example Lessons refused to prepare @example/lesson@1.2.3.\n",
        )
    );
}

fn render_report(command: &Command, value: &Value, report: &mut impl Write) -> io::Result<()> {
    macro_rules! line {
        ($($arg:tt)*) => { writeln!(report, $($arg)*)? };
    }
    match (command.face, command.verb.as_str()) {
        (Face::Projects, "refresh-key") => line!("{}", format_refresh_key(value)),
        (Face::Projects, "kind") => match command.args.first().map(String::as_str) {
            Some("list") => {
                let kinds = value["kinds"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                if kinds.is_empty() {
                    line!("no project kinds");
                }
                for kind in kinds {
                    let sources = kind["sources"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ");
                    if let Some(pack) = kind["default_pack"]["name"].as_str() {
                        line!(
                            "{} ({sources}; default pack: {pack})",
                            text(&kind["domain"])
                        );
                    } else {
                        line!("{} ({sources})", text(&kind["domain"]));
                    }
                }
            }
            Some("seed") => {
                for row in value["projects"].as_array().into_iter().flatten() {
                    let name = quote_verbatim(&text(&row["project_name"]));
                    if row["status"] == "set" {
                        line!("set {name}: {}", text(&value["domain"]));
                    } else {
                        line!("skipped {name}: {}", text(&row["reason"]));
                    }
                }
            }
            _ => line!(
                "{}: {}",
                text(&value["project_id"]),
                value["domain"].as_str().unwrap_or("no kind")
            ),
        },
        (Face::Projects, "pack") if command.args.first().is_some_and(|arg| arg == "seed") => {
            let count = value["projects"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|row| row["status"] == "set")
                .count();
            if count > 0 {
                line!("Seeded {count} project memory pack(s).");
            }
        }
        (Face::Projects, "pack") => {
            let pack = &value["pack"];
            if value["state"] == "unset" {
                line!("{}: no recorded memory pack", text(&value["project_id"]));
            } else {
                let available = if value["local"] == true {
                    "local"
                } else {
                    "missing locally"
                };
                line!(
                    "{}: {}@{} ({available})",
                    text(&value["project_id"]),
                    text(&pack["name"]),
                    text(&pack["version"])
                );
            }
        }
        (Face::Projects, "move-root") => line!("{}", format_move_root(value)),
        (Face::Projects, "relocate") => {
            line!(
                "Relocated project {} from {} to {} and approved the folder.",
                entorhinal_core::prompt_text::quote_verbatim(&text(&value["project"]["name"])),
                entorhinal_core::prompt_text::quote_path(&text(&value["fromRoot"])),
                entorhinal_core::prompt_text::quote_path(&text(&value["toRoot"])),
            );
            line!("Your permissions and \"Don't allow\" rules for this project move with it.");
            line!("If you watch files or Git repositories in the old folder, set up those watches again for the new folder.");
        }
        (Face::Agents, "list" | "show") => line!("{}", format_agents(&command.verb, value)),
        (Face::Agents, "take") => line!("{}", format_agent_take(value)),
        (Face::Agents, "end-rest") => line!("The Fonsos on this computer are no longer resting."),
        (Face::Agents, "moves") => line!("{}", format_agent_moves(value)),
        (Face::Agents, "archives") => line!("{}", format_archives(value)),
        (Face::Agents, "archive-cancel") => line!("{}", format_archive_status("archive", value)),
        (Face::Agents, "restore-cancel") => line!("{}", format_archive_status("restore", value)),
        (Face::Agents, "avatars") => line!("{}", format_avatar_manifest(value)),
        (Face::Agents, "retire") if value["agents"].is_array() => {
            line!("{}", format_retirements(value));
        }
        (Face::Workspaces, "root" | "set-root" | "clear-root" | "approve" | "unapprove") => {
            line!("{}", format_workspace_root(value));
        }
        (Face::Workspaces, "list") => {
            let workspaces = value["workspaces"].as_array().cloned().unwrap_or_default();
            if workspaces.is_empty() {
                line!("no workspaces");
                return Ok(());
            }
            for workspace in &workspaces {
                line!(
                    "{:<28} {:<20} {}",
                    text(&workspace["workspaceId"]),
                    text(&workspace["name"]),
                    text(&workspace["root"])
                );
            }
            line!("\n{} workspace(s)", workspaces.len());
        }
        (Face::Projects, "list") => {
            let projects = value["projects"].as_array().cloned().unwrap_or_default();
            if projects.is_empty() {
                // An empty registry and a filter matching nothing are different
                // situations, and a bare blank screen is the shape that reads as
                // a broken command. Say which one this is.
                match command.args.first() {
                    Some(workspace) => line!("no projects in workspace '{workspace}'"),
                    None => line!("no projects registered"),
                }
                return Ok(());
            }
            for project in &projects {
                line!(
                    "{:<28} {}",
                    text(&project["projectId"]),
                    text(&project["name"])
                );
            }
            line!("\n{} project(s)", projects.len());
        }
        (Face::Projects, "resolve") => {
            // Field names are the REGISTRY's, not this renderer's guesses.
            // `projectName` was read as `name` here and rendered as "-" against
            // a project that has one -- absence and a wrong key look identical
            // on screen, which is why the verb-to-field mapping is pinned by a
            // test against the module's own schema rather than by memory.
            line!("project:   {}", text(&value["projectId"]));
            line!("name:      {}", text(&value["projectName"]));
            line!("workspace: {}", text(&value["workspaceId"]));
            // Labelled apart from the `root: GONE` line below, which is about
            // the project's own directory, not its workspace's.
            line!("ws root:   {}", text(&value["workspaceRoot"]));
            // AN IMPLICIT PROJECT IS NOT A REGISTERED ONE. The registry always
            // answers `resolve` -- an unregistered directory gets a derived id
            // with `via: "implicit"` and nothing stored behind it. Rendered
            // without this line, that is indistinguishable from a registered
            // project whose name happens to be unset, so an operator checking
            // whether a directory is registered would read "yes" from a reply
            // that means "no".
            if value["via"].as_str() == Some("implicit") {
                line!("status:    NOT REGISTERED (derived id; nothing stored)");
            }
            // `gone` marks a project whose root no longer exists. Rendering it
            // only when true keeps the common case quiet, and silence here
            // means the root was present rather than that nothing was checked.
            if value["gone"].as_bool() == Some(true) {
                line!("root:      GONE (registered directory no longer exists)");
            }
        }
        (Face::Projects, "trust") => {
            line!("project:   {}", text(&value["projectId"]));
            line!("via:       {}", text(&value["via"]));
            let records = value["rootRecords"].as_array().cloned().unwrap_or_default();
            if records.is_empty() {
                line!("roots:     none (this directory authorizes nothing)");
            }
            for record in &records {
                line!(
                    "  {}  {}  {}",
                    text(&record["approval"]["state"]),
                    text(&record["identity"]),
                    text(&record["root"])
                );
            }
        }
        (Face::Projects, "approve") if command.args.len() > 1 => {
            for line in format_batch_approval(value) {
                line!("{line}");
            }
        }
        (Face::Projects, "approve" | "unapprove") => {
            for line in format_project_approval(
                value,
                value["projectName"].as_str(),
                command.verb == "approve",
            ) {
                line!("{line}");
            }
        }
        (Face::Projects, "rebind") => line!("{}", format_rebind(value)),
        (Face::Projects, "register" | "add-root") => {
            line!("project:   {}", text(&value["projectId"]));
            for line in format_folder_approvals(value) {
                line!("{line}");
            }
        }
        (Face::Projects, "verify") => line!("{}", format_verify(value)),
        (Face::Projects, "attach") => line!(
            "{}",
            format_attach(
                value,
                value["projectName"].as_str(),
                command.args.iter().any(|arg| arg == "--yes"),
            )
        ),
        (Face::Projects, "owned-remotes") => line!("{}", format_owned_remotes(value)),
        (Face::Catalog, "status") => catalog::render_install_status(value, report)?,
        (Face::Catalog, "withdraw" | "unwithdraw") => {
            line!("{}", catalog::format_status_change(value));
        }
        _ => line!(
            "{}",
            serde_json::to_string_pretty(value).unwrap_or_default()
        ),
    }
    Ok(())
}

#[cfg(test)]
#[test]
#[ignore = "child process used to capture the real renderer's stdout"]
fn sharing_baseline_cli_render_child() {
    let Some(input) = std::env::var_os("ENTORHINAL_BASELINE_STATUS") else {
        return;
    };
    let Invocation::Command(command) = parse(Face::Projects, &["log", "status"].map(String::from))
    else {
        panic!("expected log status command");
    };
    let (method, params) = build(&command).expect("build status request");
    assert_eq!(method, "identity_log.status");
    assert_eq!(params, serde_json::json!({}));
    render(
        &command,
        &serde_json::from_str(&input.into_string().unwrap()).unwrap(),
        io::stdout().lock(),
    )
    .unwrap();
}

#[cfg(test)]
mod cli_output_tests {
    use super::*;
    use crate::{cli_output_tests::FailingWriter, output_status};
    use std::io::ErrorKind;

    #[test]
    fn cli_render_requires_json_but_tolerates_a_closed_human_pipe() {
        let value = json!({"projects": []});
        for json in [false, true] {
            let args = if json {
                vec!["list", "--json"]
            } else {
                vec!["list"]
            };
            let args = args.into_iter().map(String::from).collect::<Vec<_>>();
            let Invocation::Command(command) = parse(Face::Projects, &args) else {
                panic!("expected projects list");
            };
            for fail in [FailingWriter::Write, FailingWriter::Flush] {
                assert_eq!(
                    output_status(render(&command, &value, fail(ErrorKind::BrokenPipe))),
                    if json {
                        ExitCode::FAILURE
                    } else {
                        ExitCode::SUCCESS
                    }
                );
                assert_eq!(
                    output_status(render(&command, &value, fail(ErrorKind::Other))),
                    ExitCode::FAILURE
                );
            }
        }
    }

    #[test]
    fn cli_mutation_completes_rpc_with_closed_stdout() {
        let Invocation::Command(command) =
            parse(Face::Workspaces, &["clear-root".into(), "fixture".into()])
        else {
            panic!("expected workspaces clear-root");
        };
        let called = std::cell::Cell::new(false);
        let code = run_command(
            command,
            std::env::current_dir,
            FailingWriter::Write(ErrorKind::BrokenPipe),
            &mut Vec::new(),
            |_, _, method, params| {
                assert_eq!(method, "set_workspace_root");
                assert_eq!(params["workspaceId"], "fixture");
                assert!(params["root"].is_null());
                called.set(true);
                Ok(json!({"name": "fixture"}))
            },
        );
        assert!(called.get(), "the mutation reached the RPC");
        assert_eq!(code, ExitCode::SUCCESS);
    }
}

fn format_refresh_key(value: &Value) -> String {
    if value["noop"] == true {
        return "Nothing changed.".into();
    }
    format!(
        "{} ({}): repository key {}",
        text(&value["name"]),
        text(&value["projectId"]),
        text(&value["rootKey"]["rootKey"]),
    )
}

fn format_move_root(value: &Value) -> String {
    let key = if value["rootKey"].is_null() {
        "none".into()
    } else {
        format!(
            "{}:{}",
            text(&value["rootKey"]["kind"]),
            text(&value["rootKey"]["rootKey"])
        )
    };
    format!("Moved root {} with key {key} from {} ({}) to new project {} ({}).\nThe new root needs `ck projects approve` and a workspace (`ck workspaces assign`) before a head can be created.",
        text(&value["root"]), text(&value["fromProjectName"]), text(&value["fromProjectId"]), text(&value["name"]), text(&value["projectId"]))
}

fn format_avatar_manifest(value: &Value) -> String {
    let avatar = |value: &Value| {
        if value.is_null() {
            "none".to_owned()
        } else {
            format!("{} v{}", text(&value["type"]), text(&value["version"]))
        }
    };
    let mut lines = Vec::new();
    for written in value["written"].as_array().into_iter().flatten() {
        lines.push(format!(
            "{}: written {} -> {}",
            text(&written["name"]),
            avatar(&written["from"]),
            avatar(&written["to"])
        ));
    }
    for remaining in value["remaining"].as_array().into_iter().flatten() {
        lines.push(format!("{}: remaining", text(&remaining["name"])));
    }
    for change in value["changes"].as_array().into_iter().flatten() {
        lines.push(format!(
            "{}: {} -> {}",
            text(&change["name"]),
            avatar(&change["from"]),
            avatar(&change["to"])
        ));
    }
    for skipped in value["skipped"].as_array().into_iter().flatten() {
        lines.push(format!(
            "{}: skipped (already {})",
            text(&skipped["name"]),
            avatar(&skipped["from"])
        ));
    }
    if let Some(applied) = value["applied"].as_u64() {
        lines.push(format!("{applied} avatar(s) applied"));
    } else {
        lines.push("Preview only; use --yes to verify it's you once and apply.".into());
    }
    lines.join("\n")
}

fn format_rebind(value: &Value) -> String {
    let root = text(&value["canonicalRoot"]);
    let mut output = format!(
        "project:   {}\nroot:      {root}\nidentity:  {} -> {}{}\napproval:  {}",
        text(&value["projectId"]),
        text(&value["oldIdentity"]),
        text(&value["identity"]),
        if value["noop"].as_bool() == Some(true) {
            " (unchanged)"
        } else {
            ""
        },
        text(&value["approval"]["state"]),
    );
    if value["approval"]["state"].as_str() != Some("approved") {
        output.push_str(&format!(
            "\napproval still needed: ck projects approve {}",
            retry_quote::render_arguments(&[&root], cfg!(windows)),
        ));
    }
    output
}

fn format_retirements(value: &Value) -> String {
    value["agents"]
        .as_array()
        .expect("batch retirement result")
        .iter()
        .map(|agent| format!("{}  {}", text(&agent["agent_id"]), text(&agent["status"])))
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_agents(verb: &str, value: &Value) -> String {
    if verb == "list" {
        let agents = value["agents"].as_array().expect("combined agent list");
        if agents.is_empty() {
            return "no Fonsos".into();
        }
        let rows = agents
            .iter()
            .map(|agent| {
                format!(
                    "{}  {}  {}  {}",
                    text(&agent["agent_id"]),
                    text(&agent["name"]),
                    text(&agent["role"]),
                    text(&agent["tag"])
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let noun = if agents.len() == 1 { "Fonso" } else { "Fonsos" };
        return format!("{rows}\n\n{} {noun}", agents.len());
    }
    if value.get("status").is_some() {
        return format!(
            "Fonso:       {}\nstatus:      {}\ngone:        {}\nmerged_into: {}",
            text(&value["agent_id"]),
            text(&value["status"]),
            value["gone"],
            text(&value["merged_into"])
        );
    }
    let workspace = match value["workspace_from_project"].as_str() {
        Some(placed) => format!("{placed} (from project)"),
        None => text(&value["workspace_id"]),
    };
    format!("Fonso:     {}\nname:      {}\nrole:      {}\ntag:       {}\nproject:   {}\nworkspace: {}\nlabels:    {}", text(&value["agent_id"]), text(&value["name"]), text(&value["role"]), text(&value["tag"]), text(&value["project_id"]), workspace, value["labels"])
}

fn format_archive_status(kind: &str, value: &Value) -> String {
    format!(
        "{kind} {}  {}",
        text(&value["cut_id"]),
        text(&value["state"]["kind"])
    )
}

fn format_archives(value: &Value) -> String {
    let rows = value["archives"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    if rows.is_empty() {
        return "no archives".into();
    }
    rows.iter()
        .map(|row| {
            let mut summary = format!(
                "{}  Fonso {}",
                format_archive_status(&text(&row["kind"]), row),
                text(&row["agent_id"])
            );
            if row["open"] == true && row["cancel_requested"] == true {
                summary.push_str(" (cancel requested)");
            }
            let state = &row["state"];
            for (label, detail) in [
                ("module", &state["module"]),
                ("hold", &state["hold"]["code"]),
            ] {
                if let Some(detail) = detail.as_str() {
                    summary.push_str(&format!("\n  {label}: {detail}"));
                }
            }
            if let Some(waiting) = state["waiting_on"]
                .as_array()
                .filter(|items| !items.is_empty())
            {
                let modules = waiting.iter().filter_map(Value::as_str).collect::<Vec<_>>();
                summary.push_str(&format!("\n  waiting on: {}", modules.join(", ")));
            }
            if state["kind"] == "failed" {
                for key in ["step", "code"] {
                    if let Some(detail) = state[key].as_str() {
                        summary.push_str(&format!("\n  {key}: {detail}"));
                    }
                }
            }
            summary
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_agent_take(value: &Value) -> String {
    format!(
        "took {} (revision {})",
        text(&value["agent_id"]),
        text(&value["revision"])
    )
}

#[test]
fn cli_moves_prints_missing_target_part_sentence() {
    let error =
        crate::move_admission::part_unavailable_on_target("browser", "Web Browser", "Studio");
    let body = json!({"moves":[{"reason":error.code,"detail":{"message":error.message}}]});
    assert!(format_agent_moves(&body).contains(
        "Web Browser isn't running on Studio. Turn it on or install it there, then move the Fonso again."
    ));
}

fn format_agent_moves(value: &Value) -> String {
    let moves = value["moves"].as_array().cloned().unwrap_or_default();
    if moves.is_empty() {
        return "no moves".into();
    }
    moves
        .iter()
        .map(|row| {
            let mut lines = vec![format!(
                "move {}  {} {}  Fonso {}  peer {}",
                text(&row["cut_id"]),
                text(&row["side"]),
                text(&row["step"]),
                text(&row["agent_id"]),
                text(&row["peer_name"])
            )];
            if row["reason"] == "diverged" {
                let detail = &row["detail"];
                if detail.is_object() {
                    let mut line = format!("  participant {}", text(&detail["module_id"]));
                    if let Some(reference) = detail["ref"].as_str().filter(|s| !s.trim().is_empty())
                    {
                        line.push_str(", ref ");
                        line.push_str(reference);
                    }
                    if let Some(state) = detail["state"].as_str().filter(|s| !s.trim().is_empty()) {
                        line.push_str(" (");
                        line.push_str(state);
                        line.push(')');
                    }
                    if let Some(reason) = detail["reason"]
                        .as_str()
                        .filter(|s| !s.trim().is_empty())
                        .or_else(|| detail["message"].as_str().filter(|s| !s.trim().is_empty()))
                    {
                        line.push_str(" — ");
                        line.push_str(reason);
                    }
                    lines.push(line);
                }
            }
            // A refusal names what refused and the peer's own reason, so an
            // operator can read why engram or a participant said no.
            if matches!(
                row["reason"].as_str(),
                Some("door_refused" | "participant_refused")
            ) {
                let detail = &row["detail"];
                if detail.is_object() {
                    let op = text(&detail["op"]);
                    let code = text(&detail["code"]);
                    let mut line = match detail["module_id"].as_str() {
                        Some(module) => format!("  {op} at {module} refused: {code}"),
                        None => format!("  {op} refused: {code}"),
                    };
                    if let Some(message) = detail["message"].as_str() {
                        line.push_str(" — ");
                        line.push_str(message);
                    }
                    lines.push(line);
                }
            }
            if let Some(skipped) = row["skipped_participants"].as_array() {
                for module in skipped {
                    lines.push(format!(
                        "  skipped {}: not installed on this machine, no data to carry",
                        text(module)
                    ));
                }
            }
            if let (Some("participant_unavailable_on_target"), Some(message)) =
                (row["reason"].as_str(), row["detail"]["message"].as_str())
            {
                lines.push(format!("  {message}"));
            }
            // Drops reported on import mean the move must never read as a
            // clean success. Reasons are the participants' own words, shown as
            // given.
            if let Some(losses) = row["losses"].as_array().filter(|l| !l.is_empty()) {
                lines.push(
                    if matches!(
                        row["step"].as_str(),
                        Some("activated" | "done" | "taken_over")
                    ) {
                        "  completed with losses:"
                    } else {
                        "  import reported losses (move not finished yet):"
                    }
                    .into(),
                );
                for loss in losses {
                    let reason = match loss["reason"].as_str() {
                        Some("catalog_copy") => {
                            "automations whose package isn't installed there".to_owned()
                        }
                        Some("queued_event") => "events that were still waiting".to_owned(),
                        _ => text(&loss["reason"]),
                    };
                    lines.push(format!(
                        "    {}: {} {} (stream {})",
                        text(&loss["participant"]),
                        reason,
                        loss["count"],
                        text(&loss["session_ref"])
                    ));
                }
            }
            if let Some(hold) = row["hold"].as_object() {
                let code = hold
                    .get("code")
                    .and_then(Value::as_str)
                    .unwrap_or("waiting");
                let mut line = match hold.get("op").and_then(Value::as_str) {
                    Some(op) => format!("  waiting ({op}: {code})"),
                    None => format!("  waiting ({code})"),
                };
                if let Some(message) = hold.get("message").and_then(Value::as_str) {
                    line.push_str(": ");
                    line.push_str(message);
                }
                lines.push(line);
                if row["abort_requested"].is_null()
                    && !matches!(
                        row["step"].as_str(),
                        Some("released" | "aborted" | "done" | "taken_over")
                    )
                {
                    lines.push(format!(
                        "  to stop this move: ck agents move-abort {}",
                        text(&row["cut_id"])
                    ));
                }
            } else if let Some(message) = row["message"].as_str() {
                lines.push(format!("  {message}"));
            }
            lines.join("\n")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `project_name` is absent when the name lookup failed; the line is then left
/// out rather than printed as a placeholder that looks like a real name.
fn format_attach(value: &Value, project_name: Option<&str>, confirmed: bool) -> String {
    let name = project_name
        .map(|name| format!("name:      {name}\n"))
        .unwrap_or_default();
    let status = if confirmed {
        let mut lines = vec!["attached".to_string()];
        lines.extend(format_folder_approvals(value));
        lines.join("\n")
    } else {
        "preview only; pass --yes to verify it's you and attach".into()
    };
    format!(
        "project:   {}\n{name}root key:  {}:{}\nroot:      {}\n{}",
        text(&value["projectId"]),
        text(&value["rootKey"]["kind"]),
        text(&value["rootKey"]["rootKey"]),
        text(&value["root"]),
        status,
    )
}

fn format_folder_approvals(value: &Value) -> Vec<String> {
    value["folderApprovals"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|folder| {
            let root = text(&folder["root"]);
            if folder["state"] == "approved" {
                format!("approved {root}")
            } else {
                format!("{root} left unapproved: {}", text(&folder["reason"]))
            }
        })
        .collect()
}

fn format_project_approval(
    value: &Value,
    project_name: Option<&str>,
    approve: bool,
) -> Vec<String> {
    let action = if approve { "approved" } else { "unapproved" };
    let project_id = text(&value["projectId"]);
    let project = match project_name {
        Some(name) => format!("{name}, {project_id}"),
        None => project_id,
    };
    value["roots"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|root| {
            format!(
                "{action} {} (project {project}){}",
                text(&root["root"]),
                if root["noop"].as_bool() == Some(true) {
                    " (unchanged)"
                } else {
                    ""
                }
            )
        })
        .collect()
}

fn format_batch_approval(value: &Value) -> Vec<String> {
    let mut lines = Vec::new();
    for project in value["approved"].as_array().into_iter().flatten() {
        for root in project["roots"].as_array().into_iter().flatten() {
            lines.push(format!(
                "approved {} (project {}, {})",
                text(root),
                text(&project["name"]),
                text(&project["projectId"])
            ));
        }
    }
    for project in value["alreadyApproved"].as_array().into_iter().flatten() {
        lines.push(format!(
            "already approved project {} ({})",
            text(&project["name"]),
            text(&project["projectId"])
        ));
    }
    lines
}

fn project_name_from_list(projects: &Value, project_id: &Value) -> Option<String> {
    let project_id = project_id.as_str()?;
    projects["projects"]
        .as_array()?
        .iter()
        .find(|project| project["projectId"].as_str() == Some(project_id))?
        .get("name")?
        .as_str()
        .map(str::to_owned)
}

fn format_owned_remotes(value: &Value) -> String {
    let names = value["remotes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    format!(
        "{}: owned remotes: {}",
        text(&value["root"]),
        if names.is_empty() {
            "none".into()
        } else {
            names.join(", ")
        }
    )
}

fn format_verify(value: &Value) -> String {
    // Preserve the existing membership summary. A clean replay adds no noise;
    // differing tables get one line each, with counts relative to the journal.
    let mut summary = value.clone();
    if let Some(fields) = summary.as_object_mut() {
        fields.remove("replay");
    }
    let mut output = serde_json::to_string_pretty(&summary).unwrap_or_default();
    if let Some(tables) = value["replay"]["tables"].as_array() {
        for table in tables {
            output.push_str(&format!(
                "\nreplay {}: missing={} unexpected={}",
                text(&table["table"]),
                text(&table["missing"]),
                text(&table["unexpected"]),
            ));
        }
    }
    output
}

/// Render a JSON scalar for humans: strings unquoted, absence as `-`.
///
/// Absence and the string "null" must not render alike — the first means the
/// registry had nothing to say and the second would mean it said so.
fn text(value: &Value) -> String {
    match value {
        Value::String(inner) => inner.clone(),
        Value::Null => "-".to_string(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_of(args: &[&str]) -> Invocation {
        parse(
            Face::Entorhinal,
            &args.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        )
    }

    fn parse_as(face: Face, args: &[&str]) -> Invocation {
        parse(
            face,
            &args.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        )
    }

    #[test]
    fn adopt_store_cli_accepts_only_its_optional_same_machine_flag() {
        for (args, same) in [
            (vec!["adopt-store"], false),
            (vec!["adopt-store", "--same-machine"], true),
        ] {
            let Invocation::Command(command) = parse_as(Face::Projects, &args) else {
                panic!("adoption command must parse")
            };
            assert_eq!(
                build(&command).unwrap(),
                ("store.adopt".into(), json!({"same_machine":same}))
            );
        }
        let Invocation::Command(command) = parse_as(Face::Projects, &["adopt-store", "extra"])
        else {
            panic!()
        };
        assert!(build(&command).is_err());
        assert!(matches!(
            parse_as(Face::Agents, &["adopt-store", "--same-machine"]),
            Invocation::Refuse(_)
        ));
    }

    #[test]
    fn adopt_store_hint_is_added_to_the_cli_refusal() {
        let (exit, message) = CallFailure::Refused {
            code: "store_from_another_machine".into(),
            message: crate::store_origin::FOREIGN_MESSAGE.into(),
        }
        .display();
        assert_eq!(exit, EXIT_REFUSED);
        assert_eq!(message, "store_from_another_machine: This database comes from another computer. You can read it here, but nothing can be changed yet.\nTo use it here, run: ck projects adopt-store");
    }

    #[test]
    fn placement_facts_cli_backfill_has_no_arguments_and_waits_for_presence() {
        let Invocation::Command(command) = parse_as(Face::Projects, &["placement-backfill"]) else {
            panic!()
        };
        assert_eq!(
            build(&command).unwrap(),
            ("placement.backfill".into(), json!({}))
        );
        assert_eq!(
            placement_call_options("placement.backfill").timeout,
            Duration::from_secs(300)
        );
        let Invocation::Command(command) =
            parse_as(Face::Projects, &["placement-backfill", "extra"])
        else {
            panic!()
        };
        assert!(build(&command).is_err());
    }

    #[test]
    fn every_prompting_call_outlasts_the_prompt_and_announces_it() {
        let default = subc_client_rs::CallOptions::default().timeout;
        assert_eq!(default, Duration::from_secs(30));
        let set_root = json!({"root": "/folder"});
        for method in [
            "assign_workspace",
            "project.set_domain",
            "project.set_pack",
            "project.clear_pack",
            "placement.backfill",
            "set_workspace_root",
            "identity_log.enable",
            "store.adopt",
            "catalog.publish",
        ]
        .iter()
        .chain(crate::FOLDER_CONFIRM_OPERATIONS)
        .chain(crate::ALWAYS_PROMPT_FOLDER_WRITES)
        .chain(crate::catalog_ops::WRITES)
        .chain(crate::catalog_publish::STATUS_WRITES)
        {
            assert!(may_ask_operator(method, &set_root), "{method}: no notice");
            assert!(
                placement_call_options(method).timeout > default,
                "{method}: gives up while the prompt is open"
            );
        }
        assert!(!may_ask_operator("identity_log.status", &json!({})));
        // The prompt alone may take 270 s, or 60 s for a publish. Enabling then
        // has 25 s of hub work, and a publish up to 120 s of upload.
        for (method, module_seconds) in [
            ("store.adopt", 270),
            ("identity_log.enable", 270 + 25),
            ("catalog.publish", 60 + 120),
        ] {
            assert!(
                placement_call_options(method).timeout > Duration::from_secs(module_seconds),
                "{method}: gives up before the module does"
            );
        }
    }

    #[test]
    fn unapprove_refuses_a_second_folder_instead_of_ignoring_it() {
        let first = crate::tests::canonical_test_path(std::env::temp_dir());
        let first = first.to_str().unwrap();
        let Invocation::Command(command) =
            parse_as(Face::Projects, &["unapprove", first, "second-folder"])
        else {
            panic!("unapprove must parse")
        };
        let error = build(&command).unwrap_err();
        assert!(
            error.contains("unapprove takes at most 1 argument; unexpected 'second-folder'"),
            "{error}"
        );
        assert_eq!(build_failure_exit(&error), EXIT_USAGE);
    }

    #[test]
    fn fixed_argument_verbs_refuse_surplus_arguments() {
        let dir = crate::tests::canonical_test_path(std::env::temp_dir());
        let dir = dir.to_str().unwrap();
        for (face, args) in [
            (Face::Projects, &["list", "w"][..]),
            (Face::Projects, &["resolve", dir]),
            (Face::Projects, &["register", "name", dir]),
            (Face::Projects, &["remove", "p"]),
            (Face::Projects, &["verify"]),
            (Face::Projects, &["add-root", "p", dir]),
            (Face::Projects, &["remove-root", "p", dir]),
            (Face::Projects, &["refresh-key", dir]),
            (Face::Projects, &["rebind", dir]),
            (Face::Projects, &["unapprove", dir]),
            (Face::Projects, &["trust", dir]),
            (Face::Workspaces, &["list"]),
            (Face::Workspaces, &["remove", "w"]),
            (Face::Workspaces, &["assign", "p", "w"]),
            (Face::Workspaces, &["root", "w", dir]),
            (Face::Workspaces, &["set-root", "w", dir]),
            (Face::Workspaces, &["clear-root", "w"]),
            (Face::Workspaces, &["approve", "w"]),
            (Face::Workspaces, &["unapprove", "w"]),
        ] {
            let build_args = |args: &[&str]| {
                let Invocation::Command(command) = parse_as(face, args) else {
                    panic!("{args:?} must parse")
                };
                build(&command)
            };
            build_args(args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
            let surplus = [args, &["surplus"]].concat();
            let error = build_args(&surplus).expect_err("a surplus argument must refuse");
            assert!(error.contains("unexpected 'surplus'"), "{args:?}: {error}");
        }
        // `approve` takes a list of folders, so more than one is not a surplus.
        let Invocation::Command(command) = parse_as(Face::Projects, &["approve", dir, dir]) else {
            panic!("approve must parse")
        };
        assert_eq!(build(&command).unwrap().0, "approve_projects");
    }

    /// argv[0]'s file stem selects the face; anything unrecognised (including
    /// a renamed or absent argv[0]) serves as the module, which is the shape a
    /// supervisor spawn must always reach.
    #[test]
    fn face_resolution_follows_argv0() {
        assert_eq!(face_from_argv0(Some("ck-agents")), Face::Agents);
        assert_eq!(
            face_from_argv0(Some("/usr/local/bin/ck-projects")),
            Face::Projects
        );
        assert_eq!(face_from_argv0(Some("ck-workspaces")), Face::Workspaces);
        assert_eq!(
            face_from_argv0(Some("/opt/cortexkit/bin/ck-entorhinal")),
            Face::Entorhinal
        );
        assert_eq!(face_from_argv0(Some("weird-wrapper")), Face::Entorhinal);
        assert_eq!(face_from_argv0(None), Face::Entorhinal);
    }

    #[test]
    fn ckdev_face_names_match_their_ck_faces() {
        for (production_name, dev_name, expected) in [
            ("ck-projects", "ckdev-projects", Face::Projects),
            ("ck-workspaces", "ckdev-workspaces", Face::Workspaces),
            ("ck-agents", "ckdev-agents", Face::Agents),
            ("ck-roles", "ckdev-roles", Face::Roles),
            ("ck-entorhinal", "ckdev-entorhinal", Face::Entorhinal),
        ] {
            assert_eq!(face_from_argv0(Some(production_name)), expected);
            assert_eq!(face_from_argv0(Some(dev_name)), expected);
        }
    }

    #[test]
    fn unknown_ckdev_face_names_keep_the_module_default() {
        assert_eq!(face_from_argv0(Some("ckdev-")), Face::Entorhinal);
        assert_eq!(face_from_argv0(Some("ckdev-foo")), Face::Entorhinal);
        assert_eq!(face_from_argv0(Some("ckdev-ck-projects")), Face::Entorhinal);
        // Unprefixed names never selected a CLI face, and still don't.
        assert_eq!(face_from_argv0(Some("projects")), Face::Entorhinal);
        assert_eq!(face_from_argv0(Some("workspaces")), Face::Entorhinal);
    }

    /// Bare CLI faces explain; only the module face serves from empty argv.
    /// This is the `ck` convention (verbless domains print their help), and it
    /// is also what stops `ck projects` from booting a daemon.
    #[test]
    fn bare_cli_faces_explain_rather_than_serve() {
        for face in [Face::Projects, Face::Workspaces, Face::Agents] {
            match parse_as(face, &[]) {
                Invocation::Report(text) => {
                    assert!(text.contains("usage:"), "{face:?} bare must print usage")
                }
                _ => panic!("{face:?} with empty argv must report, never serve"),
            }
        }
        assert!(matches!(
            parse_as(Face::Entorhinal, &[]),
            Invocation::Module
        ));
    }

    #[test]
    fn cli_usage_names_fonsos_without_renaming_ck_agents() {
        let Invocation::Report(help) = parse_as(Face::Agents, &["move", "--help"]) else {
            panic!("expected usage for ck agents move");
        };
        assert!(help.starts_with("usage: ck agents move <Fonso> --to <machine>\n"));
        assert!(help.contains("move an idle Fonso to another named machine"));
        assert!(usage(Face::Agents).contains("<Fonso> is an id or a live name"));
    }

    /// The supervisor's spawn shape (`--subc <path>`, no verb) serves ONLY
    /// under the module's own name. On a CLI face the same shape is a verbless
    /// operator question and must not claim the module identity.
    #[test]
    fn spawn_shape_serves_only_on_the_module_face() {
        assert!(matches!(
            parse_as(Face::Entorhinal, &["--subc", "/tmp/conn.json"]),
            Invocation::Module
        ));
        for face in [Face::Projects, Face::Workspaces, Face::Agents] {
            assert!(
                !matches!(
                    parse_as(face, &["--subc", "/tmp/conn.json"]),
                    Invocation::Module
                ),
                "{face:?} must never serve"
            );
        }
    }

    /// The result envelope is stripped, and its ABSENCE fails loud.
    ///
    /// Found by driving a real registry: every renderer read one level too
    /// high, so `list` printed "no projects registered" against a store holding
    /// a project. That is the dangerous shape -- a missed lookup renders as a
    /// legitimate empty answer rather than as an error, so nothing about the
    /// output says the reply was misread.
    #[test]
    fn result_envelope_is_stripped_and_its_absence_is_loud() {
        let wrapped = json!({ "result": { "projects": [ { "projectId": "pj-1" } ] } });
        let inner = unwrap_result(wrapped).expect("wrapped reply must unwrap");
        assert_eq!(inner["projects"][0]["projectId"], "pj-1");

        // Absence must not degrade into passing the envelope through: that is
        // exactly how the original defect rendered as an empty registry.
        let bare = json!({ "projects": [] });
        let error = unwrap_result(bare).expect_err("a reply without the envelope must refuse");
        assert_eq!(error.0, EXIT_TRANSPORT);
        assert!(
            error.1.contains("no 'result' envelope"),
            "refusal must name the missing envelope, got: {}",
            error.1
        );
        // It also names what WAS there, so an operator can tell a contract
        // change from a transport fault.
        assert!(
            error.1.contains("projects"),
            "refusal must name the keys it saw, got: {}",
            error.1
        );
    }

    /// NO OPERATOR INVOCATION REACHES MODULE MODE.
    ///
    /// This is the property that keeps a mistyped command from claiming the
    /// module's identity against the daemon and sitting there looking healthy.
    /// It was originally written as "only empty argv serves", which was a
    /// stronger claim than the property needed AND was wrong -- the supervisor
    /// spawns with `--subc <path>`, so that rule sent every real spawn into the
    /// usage branch. The property that matters is about VERBS AND FLAGS, not
    /// about argv being empty.
    #[test]
    fn no_operator_invocation_reaches_module_mode() {
        for argv in [
            vec!["--help"],
            vec!["-h"],
            vec!["--version"],
            vec!["list"],
            vec!["--nonsense"],
            vec!["typo-verb"],
            // With a connection file too: a verb still never serves, which is
            // what stops `ck entorhinal list --subc <path>` from starting a
            // second module instance.
            vec!["list", "--subc", "/tmp/conn.json"],
            vec!["typo-verb", "--subc", "/tmp/conn.json"],
        ] {
            assert!(
                !matches!(parse_of(&argv), Invocation::Module),
                "{argv:?} must not reach module mode"
            );
        }
    }

    /// A help flag AFTER a verb explains rather than executing.
    #[test]
    fn help_is_honoured_after_a_verb() {
        for argv in [
            vec!["remove", "--help"],
            vec!["register", "name", "/tmp", "-h"],
        ] {
            match parse_as(Face::Projects, &argv) {
                Invocation::Report(text) => assert!(text.contains("usage:"), "{argv:?}"),
                _ => panic!("{argv:?} must report usage, not run"),
            }
        }
    }

    #[test]
    fn rootless_register_cli_sends_no_path() {
        for (args, workspace) in [
            (vec!["register", "Personal", "--no-folder"], None),
            (
                vec![
                    "register",
                    "Personal",
                    "--no-folder",
                    "--workspace",
                    "wk-personal",
                ],
                Some("wk-personal"),
            ),
        ] {
            let Invocation::Command(command) = parse_as(Face::Projects, &args) else {
                panic!("expected a project command for {args:?}");
            };
            let (method, params) = build_at(&command, "unused").unwrap();
            assert_eq!(method, "register");
            assert_eq!(params["name"], "Personal");
            assert_eq!(params["roots"], json!([]));
            assert_eq!(params.get("workspaceId").and_then(Value::as_str), workspace);
        }
        let Invocation::Command(command) = parse_as(
            Face::Projects,
            &["register", "Personal", "folder", "--no-folder"],
        ) else {
            panic!("expected a project command");
        };
        assert!(build_at(&command, "unused")
            .unwrap_err()
            .contains("--no-folder"));

        let Invocation::Report(help) = parse_as(Face::Projects, &["register", "--help"]) else {
            panic!("expected registration help");
        };
        assert!(help.contains("<name> <dir>") && help.contains("--no-folder [--workspace"));
    }

    /// An unrecognised flag REFUSES rather than being swallowed as an argument.
    ///
    /// Asserts the Refuse variant specifically, because Report exits 0 and a
    /// malformed invocation exiting 0 tells a wrapper the command succeeded.
    #[test]
    fn unknown_flag_refuses_rather_than_becoming_an_argument() {
        match parse_of(&["list", "--wat"]) {
            Invocation::Refuse(text) => assert!(text.contains("unknown flag '--wat'")),
            _ => panic!("unknown flag must refuse, not report"),
        }
        match parse_of(&["list", "--subc"]) {
            Invocation::Refuse(text) => assert!(text.contains("needs a path")),
            _ => panic!("a flag missing its value must refuse"),
        }
    }

    /// The supervisor's spawn shape must reach the serving path.
    ///
    /// subc spawns module children as `--subc <connection-file>` with no verb.
    /// An earlier version treated ONLY empty argv as Module, so every supervised
    /// spawn fell into the usage branch, printed help and exited 0 -- and the
    /// daemon reported "exited cleanly", which is true and useless. Asserts the
    /// real shape rather than the one that was easy to imagine.
    #[test]
    fn supervisor_spawn_shape_reaches_the_module_path() {
        assert!(matches!(
            parse_of(&["--subc", "/tmp/conn.json"]),
            Invocation::Module
        ));
        // Empty argv stays module mode too, so a hand-run child behaves the
        // same as a supervised one. Flags with no verb are a question instead.
        assert!(matches!(parse_of(&[]), Invocation::Module));
        assert!(matches!(parse_of(&["--json"]), Invocation::Report(_)));
    }

    /// Asking for help and being refused must not share an exit status.
    ///
    /// Both print usage, so the TEXT cannot distinguish them and only the
    /// variant can — which is the whole reason Refuse exists separately.
    #[test]
    fn help_and_refusal_are_different_outcomes() {
        assert!(matches!(parse_of(&["--help"]), Invocation::Report(_)));
        assert!(matches!(parse_of(&[]), Invocation::Module));
        assert!(matches!(parse_of(&["--wat"]), Invocation::Refuse(_)));
    }

    /// The wire vocabulary is the MODULE's, not the operator's.
    ///
    /// These assert the exact method names and camelCase spellings read from
    /// the module's dispatcher and request types. A rename on either side that
    /// does not move both fails here rather than at runtime, where it would
    /// surface as the registry refusing a request that was addressed wrongly.
    #[test]
    fn verbs_map_to_the_modules_own_method_and_field_names() {
        let cmd = |args: &[&str]| Command {
            face: Face::Projects,
            verb: args[0].to_string(),
            connection: None,
            args: args[1..].iter().map(|a| a.to_string()).collect(),
            json: false,
            show_source: false,
        };

        let (method, params) = build(&cmd(&["list"])).unwrap();
        assert_eq!(method, "enumerate");
        assert_eq!(params, json!({}));

        let (method, params) = build(&cmd(&["list", "w1"])).unwrap();
        assert_eq!(method, "enumerate");
        assert_eq!(params["workspaceId"], "w1");

        // Workspace placement lives on the workspaces face.
        let ws = |args: &[&str]| Command {
            face: Face::Workspaces,
            verb: args[0].to_string(),
            connection: None,
            args: args[1..].iter().map(|a| a.to_string()).collect(),
            json: false,
            show_source: false,
        };
        let dir = std::env::temp_dir();
        let canonical = crate::tests::canonical_test_path(&dir);
        let (method, params) = build(&ws(&["set-root", "w1", dir.to_str().unwrap()])).unwrap();
        assert_eq!(method, "set_workspace_root");
        assert_eq!(params["workspaceId"], "w1");
        assert_eq!(params["root"], canonical.to_string_lossy().as_ref());
        assert_eq!(
            build(&ws(&["root", "w1", dir.to_str().unwrap()])).unwrap(),
            (method, params)
        );
        for (verb, expected) in [
            ("approve", "approve_workspace_root"),
            ("unapprove", "unapprove_workspace_root"),
        ] {
            assert_eq!(
                build(&ws(&[verb, "w1"])).unwrap(),
                (expected.into(), json!({"workspaceId":"w1"}))
            );
        }
        let (method, params) = build(&ws(&["clear-root", "w1"])).unwrap();
        assert_eq!(method, "set_workspace_root");
        assert!(
            params["root"].is_null(),
            "clear-root must send an explicit null: {params}"
        );

        let (method, params) = build(&ws(&["assign", "p1", "w2"])).unwrap();
        assert_eq!(method, "assign_workspace");
        assert_eq!(params["projectId"], "p1");
        assert_eq!(params["workspaceId"], "w2");
        // The actor records the face the operator used, not the module name.
        assert_eq!(params["actor"], "ck-workspaces");

        let (method, _) = build(&ws(&["list"])).unwrap();
        assert_eq!(method, "enumerate");

        // The retired projects-face spelling teaches its replacement.
        let error = build(&cmd(&["workspace", "p1", "w2"])).expect_err("moved verb must refuse");
        assert!(
            error.contains("ck workspaces assign"),
            "the refusal must name the new spelling, got: {error}"
        );

        let (method, params) = build(&cmd(&["remove", "p1"])).unwrap();
        assert_eq!(method, "project.remove_preview");
        assert_eq!(params, json!({"project_id":"p1"}));
        let (method, params) = build(&ws(&["remove", "w1"])).unwrap();
        assert_eq!(method, "workspace.remove_preview");
        assert_eq!(params, json!({"workspace_id":"w1"}));

        assert_eq!(build(&cmd(&["verify"])).unwrap().0, "verify");
    }

    #[test]
    fn project_pack_cli_builds_reads_and_confirmed_writes() {
        let request = |args: &[&str]| {
            let Invocation::Command(command) = parse_as(Face::Projects, args) else {
                panic!("expected project command");
            };
            build_at(&command, "/")
        };
        let (method, params) = request(&["pack", "show", "project"]).unwrap();
        assert_eq!(method, "project.get_pack");
        assert_eq!(params, json!({"project_id": "project"}));
        let (method, params) = request(&["pack", "set", "project", "@team/pack@1.2.3"]).unwrap();
        assert_eq!(method, "project.set_pack");
        assert_eq!(params["name"], "@team/pack");
        assert_eq!(params["version"], "1.2.3");
        assert_eq!(params["request_key"].as_str().unwrap().len(), 32);
        let (_, params) = request(&["pack", "set", "project", "@team/pack"]).unwrap();
        assert_eq!(params["name"], "@team/pack");
        assert!(params.get("version").is_none());
        let (method, params) = request(&["pack", "clear", "project"]).unwrap();
        assert_eq!(method, "project.clear_pack");
        assert_eq!(params["project_id"], "project");
        assert_eq!(
            placement_call_options(&method).timeout,
            Duration::from_secs(300)
        );
        assert!(request(&["pack", "set", "project", "@team/pack@"]).is_err());
    }

    #[test]
    fn project_kind_cli_builds_reads_and_confirmed_writes() {
        let request = |args: &[&str]| {
            let Invocation::Command(command) = parse_as(Face::Projects, args) else {
                panic!("expected project command");
            };
            build_at(&command, "/")
        };
        assert_eq!(
            request(&["kind", "show", "p"]).unwrap(),
            ("project.get_domain".into(), json!({"project_id":"p"}))
        );
        assert_eq!(
            request(&["kind", "list"]).unwrap(),
            ("project.kinds".into(), json!({}))
        );
        for (args, domain) in [
            (
                &["kind", "set", "p", "@example/design"][..],
                json!("@example/design"),
            ),
            (&["kind", "clear", "p"][..], Value::Null),
        ] {
            let (method, params) = request(args).unwrap();
            assert_eq!(method, "project.set_domain");
            assert_eq!(params["project_id"], "p");
            assert_eq!(params.get("domain"), Some(&domain));
            assert_eq!(params["request_key"].as_str().unwrap().len(), 32);
        }
        assert!(request(&["kind", "seed", "@example/Bad"]).is_err());
    }

    #[test]
    fn rebind_cli_maps_canonical_root_and_renders_identity_and_approval() {
        let root = crate::tests::canonical_test_path(std::env::temp_dir())
            .to_string_lossy()
            .into_owned();
        let Invocation::Command(command) =
            parse(Face::Projects, &["rebind".into(), format!("{root}/.")])
        else {
            panic!("rebind must parse")
        };
        assert_eq!(
            build(&command).unwrap(),
            ("rebind_root".into(), json!({"root":root}),)
        );
        let Invocation::Command(missing) = parse(Face::Projects, &["rebind".into()]) else {
            panic!("rebind must parse")
        };
        assert!(build(&missing).unwrap_err().contains("a directory"));
        let output = format_rebind(&json!({
            "projectId":"project", "canonicalRoot":root,
            "oldIdentity":"replaced", "identity":"bound", "noop":false,
            "approval":{"state":"unapproved"},
        }));
        assert!(output.contains("project:   project"));
        assert!(output.contains(&format!("root:      {root}")));
        assert!(output.contains("identity:  replaced -> bound"));
        assert!(output.contains("approval:  unapproved"));
        assert!(output.contains("approval still needed: ck projects approve"));
        let output = format_rebind(&json!({
            "projectId":"project", "canonicalRoot":root,
            "oldIdentity":"bound", "identity":"bound", "noop":true,
            "approval":{"state":"approved"},
        }));
        assert!(output.contains("bound -> bound (unchanged)"));
        assert!(!output.contains("approval still needed"));
        assert!(usage(Face::Projects).contains("rebind <dir>"));
    }

    #[test]
    fn ownership_cli_maps_names_default_and_empty_set_and_renders() {
        let root = crate::tests::canonical_test_path(std::env::temp_dir())
            .to_string_lossy()
            .into_owned();
        for (tail, expected) in [
            (vec!["origin", "mirror"], json!(["origin", "mirror"])),
            (vec!["--default"], Value::Null),
            (vec!["--none"], json!([])),
        ] {
            let mut arguments = vec!["owned-remotes".to_string(), root.clone()];
            arguments.extend(tail.iter().map(|arg| arg.to_string()));
            let Invocation::Command(command) = parse(Face::Projects, &arguments) else {
                panic!("owned-remotes must parse")
            };
            assert_eq!(
                build(&command).unwrap(),
                (
                    "set_owned_remotes".into(),
                    json!({"root":root,"remotes":expected,"actor":"ck-projects"})
                )
            );
        }
        let Invocation::Command(command) = parse(
            Face::Projects,
            &[
                "owned-remotes".into(),
                root.clone(),
                "origin".into(),
                "--default".into(),
            ],
        ) else {
            panic!("parse")
        };
        assert!(build(&command).unwrap_err().contains("cannot be combined"));
        // A bare root must not silently disown it: owning nothing is `--none`.
        let Invocation::Command(command) =
            parse(Face::Projects, &["owned-remotes".into(), root.clone()])
        else {
            panic!("parse")
        };
        assert!(build(&command)
            .unwrap_err()
            .contains("name the remotes this root owns"));
        let Invocation::Command(command) = parse(
            Face::Projects,
            &["owned-remotes".into(), "--default".into()],
        ) else {
            panic!("parse")
        };
        assert!(build(&command)
            .unwrap_err()
            .contains("needs a root directory"));
        assert_eq!(
            format_owned_remotes(&json!({"root":"/repo","remotes":["mirror","origin"]})),
            "/repo: owned remotes: mirror, origin"
        );
        assert_eq!(
            format_owned_remotes(&json!({"root":"/repo","remotes":[]})),
            "/repo: owned remotes: none"
        );
    }

    #[test]
    fn refresh_root_key_cli_maps_path_and_names_project_and_key_or_noop() {
        let (dir, _) = crate::tests::scratch_descriptor("refresh-key-cli");
        let root = dir.to_str().unwrap();
        let command = match parse_as(Face::Projects, &["refresh-key", root]) {
            Invocation::Command(command) => command,
            _ => panic!("refresh-key must parse as a command"),
        };
        let (method, params) = build(&command).unwrap();
        assert_eq!(method, "refresh_root_key");
        assert_eq!(
            params,
            json!({"root":entorhinal_core::RegistryStore::canonical_mutation_root(root).unwrap()})
        );
        assert_eq!(
            format_refresh_key(
                &json!({"projectId":"P","name":"Project","rootKey":{"kind":"remote","rootKey":"o/r"},"noop":false})
            ),
            "Project (P): repository key o/r"
        );
        assert_eq!(
            format_refresh_key(&json!({"noop":true})),
            "Nothing changed."
        );
        assert!(usage(Face::Projects).contains("refresh-key <dir>"));
    }

    #[tokio::test]
    async fn attach_cli_previews_then_writes_only_with_yes_and_prints_the_same_match() {
        use crate::{tests::log_surface_handler, Principal, RouteAdmission};
        let (dir, handler, _) = log_surface_handler("attach-cli");
        let handler =
            handler.with_operator_confirmer(std::sync::Arc::new(crate::agent_ops::tests::Yes));
        let path = dir.join("label-checkout");
        let git = path.join(".git");
        std::fs::create_dir_all(&git).unwrap();
        std::fs::write(git.join("config"), "[core]\n").unwrap();
        std::fs::write(git.join("cortexkit-root-incarnation"), "malformed\n").unwrap();
        let root = crate::tests::canonical_test_path(&path)
            .to_string_lossy()
            .into_owned();
        handler.route_admissions().insert(
            (120, 1),
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        let mut args = vec![
            "attach".into(),
            path.to_string_lossy().into_owned(),
            "--project".into(),
            "pj-p".into(),
            "--label".into(),
            "local".into(),
        ];
        let head = handler
            .with_store(entorhinal_core::RegistryStore::generation)
            .unwrap();
        let mut preview = Value::Null;
        for confirmed in [false, true] {
            if confirmed {
                args.push("--yes".into());
            }
            let Invocation::Command(command) = parse(Face::Projects, &args) else {
                panic!("attach must parse")
            };
            let (method, params) = build(&command).unwrap();
            assert_eq!(
                method,
                if confirmed {
                    "attach_root"
                } else {
                    "preview_attach_root"
                }
            );
            assert_eq!(
                params,
                json!({"path":root,"projectId":"pj-p","label":"local","actor":"ck-projects"})
            );
            let wire = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
            let subc_client_rs::HandlerOutcome::Response(data) =
                handler.handle_served_request(&wire, (120, 1)).await
            else {
                panic!("{method} failed");
            };
            let value: Value = serde_json::from_slice(&data).unwrap();
            let value = unwrap_result(value).unwrap();
            let projects = json!({"projects":[{"projectId":"pj-p","name":"move-scratch"}]});
            let project_name = project_name_from_list(&projects, &value["projectId"]).unwrap();
            let rendered = format_attach(&value, Some(&project_name), confirmed);
            assert!(
                rendered
                    .contains("project:   pj-p\nname:      move-scratch\nroot key:  label:local"),
                "{rendered}"
            );
            assert!(
                rendered.contains(&format!("root:      {root}")),
                "{rendered}"
            );
            if confirmed {
                assert_eq!(value["projectId"], preview["projectId"]);
                assert_eq!(value["rootKey"], preview["rootKey"]);
                assert!(rendered.contains(&format!("{root} left unapproved:")));
                assert!(
                    handler
                        .with_store(entorhinal_core::RegistryStore::generation)
                        .unwrap()
                        > head
                );
                let roots = handler
                    .with_store(|s| {
                        s.resolve_root_key(entorhinal_core::ResolveRootKeyRequest {
                            project_id: "pj-p".into(),
                            kind: "label".into(),
                            root_key: "local".into(),
                        })
                    })
                    .unwrap();
                assert_eq!(roots.roots, vec![root.clone()]);
            } else {
                preview = value;
                assert!(rendered.contains("preview only; pass --yes"));
                assert_eq!(
                    handler
                        .with_store(entorhinal_core::RegistryStore::generation)
                        .unwrap(),
                    head
                );
                assert!(handler
                    .with_store(
                        |s| s.resolve_root_key(entorhinal_core::ResolveRootKeyRequest {
                            project_id: "pj-p".into(),
                            kind: "label".into(),
                            root_key: "local".into()
                        })
                    )
                    .unwrap()
                    .roots
                    .is_empty());
            }
        }
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn project_approval_text_names_folder_and_project_from_registry_replies() {
        let projects = json!({
            "projects": [{"projectId":"pj-17", "name":"move-scratch"}]
        });
        let approval = json!({
            "projectId":"pj-17",
            "roots":[
                {"root":"/src/move-scratch", "registrationEpoch":7, "noop":false},
                {"root":"/src/move-scratch/worktree", "registrationEpoch":8, "noop":true}
            ]
        });
        let project_name = project_name_from_list(&projects, &approval["projectId"]).unwrap();

        assert_eq!(
            format_project_approval(&approval, Some(&project_name), true),
            [
                "approved /src/move-scratch (project move-scratch, pj-17)",
                "approved /src/move-scratch/worktree (project move-scratch, pj-17) (unchanged)"
            ]
        );
        assert_eq!(
            format_project_approval(&approval, Some(&project_name), false),
            [
                "unapproved /src/move-scratch (project move-scratch, pj-17)",
                "unapproved /src/move-scratch/worktree (project move-scratch, pj-17) (unchanged)"
            ]
        );
        // A failed name lookup never invents a name: the id stands alone.
        assert_eq!(
            format_project_approval(&approval, None, true)[0],
            "approved /src/move-scratch (project pj-17)"
        );
        let attach = json!({"projectId":"pj-17","rootKey":{"kind":"remote","rootKey":"o/r"},"root":"/src/move-scratch"});
        assert!(!format_attach(&attach, None, true).contains("name:"));
    }

    #[test]
    fn project_approval_single_dir_keeps_existing_rpc() {
        let cwd = crate::tests::canonical_test_path(std::env::current_dir().unwrap());
        let root = cwd.to_str().unwrap();
        let Invocation::Command(command) = parse(Face::Projects, &["approve".into(), root.into()])
        else {
            panic!("approve must parse")
        };
        assert_eq!(
            build_at(&command, root).unwrap(),
            (
                "approve_project".into(),
                json!({"canonicalRoot":root,"actor":"ck-projects"}),
            )
        );
    }

    #[test]
    fn attach_cli_refuses_malformed_flags_and_maps_log_commands() {
        for args in [
            vec!["attach", "--project"],
            vec!["attach", "/checkout", "--label", "--yes"],
            vec!["attach", "/checkout", "--project", "p", "--project", "q"],
            vec!["attach", "/checkout", "--label", "l", "--label", "m"],
            vec!["attach", "/checkout", "--yes", "--yes"],
            vec!["attach", "/one", "/two"],
            vec!["attach", "--yes"],
            vec!["register", "n", "/checkout", "--yes"],
        ] {
            match parse_as(Face::Projects, &args) {
                Invocation::Refuse(_) => {}
                Invocation::Command(command) => assert!(build(&command).is_err(), "{args:?}"),
                _ => panic!("malformed attach invocation must refuse: {args:?}"),
            }
        }
        for (verb, method) in [
            ("enable", "identity_log.enable"),
            ("status", "identity_log.status"),
        ] {
            let Invocation::Command(command) = parse_as(Face::Projects, &["log", verb]) else {
                panic!("log must parse")
            };
            assert_eq!(build(&command).unwrap(), (method.into(), json!({})));
        }
    }

    #[test]
    fn projects_log_refuses_removed_subcommand_and_keeps_hub_commands() {
        let id = "f".repeat(32);
        for args in [
            &["log", "hub-switch"][..],
            &["log", "hub-switch", "--without", &id],
        ] {
            match parse_as(Face::Projects, args) {
                Invocation::Refuse(message) => {
                    assert_eq!(
                        message,
                        "unknown log subcommand 'hub-switch'\nTry 'ck projects --help' for usage."
                    );
                }
                _ => panic!("removed subcommand must be refused: {args:?}"),
            }
        }
        for (args, method, params) in [
            (&["log", "status"][..], "identity_log.status", json!({})),
            (&["log", "enable"], "identity_log.enable", json!({})),
            (
                &["log", "name", "Studio"],
                "member.set_name",
                json!({"display_name":"Studio"}),
            ),
        ] {
            let Invocation::Command(command) = parse_as(Face::Projects, args) else {
                panic!("log command must parse: {args:?}");
            };
            assert_eq!(build(&command).unwrap(), (method.into(), params));
        }
    }

    #[test]
    fn import_consent_cli_without_agents_is_enable_only_and_builds_boolean() {
        let Invocation::Command(command) =
            parse_as(Face::Projects, &["log", "enable", "--without-agents"])
        else {
            panic!("log enable --without-agents must parse")
        };
        assert_eq!(
            build(&command).unwrap(),
            ("identity_log.enable".into(), json!({"without_agents":true}))
        );
        assert!(usage(Face::Projects).contains("--without-agents"));
        for args in [
            vec!["log", "status", "--without-agents"],
            vec!["register", "--without-agents"],
            vec!["log", "--without-agents", "enable"],
        ] {
            assert!(
                matches!(parse_as(Face::Projects, &args), Invocation::Refuse(_)),
                "{args:?}"
            );
        }
        for face in [Face::Workspaces, Face::Entorhinal] {
            assert!(matches!(
                parse_as(face, &["log", "enable", "--without-agents"]),
                Invocation::Refuse(_)
            ));
        }
        for args in [
            vec!["log", "enable", "--without-agents", "--without-agents"],
            vec!["log", "enable", "--without-agents", "extra"],
        ] {
            let Invocation::Command(command) = parse_as(Face::Projects, &args) else {
                panic!("log must parse")
            };
            assert!(build(&command).is_err(), "{args:?}");
        }
        // Build must also refuse a status flag if handed a constructed command.
        let mut status = command;
        status.args[0] = "status".into();
        assert!(build(&status).is_err());
    }

    /// The RENDERER's field names come from the REGISTRY'S OWN REPLY TYPE.
    ///
    /// The request half was pinned from the start; the response half was not,
    /// and a renderer reading `name` where the reply carries `projectName`
    /// printed "-" for a project that has one. THAT IS THE DANGEROUS DIRECTION:
    /// a wrong key and a genuinely absent value render identically, so the
    /// screen cannot distinguish "the registry had nothing to say" from "I
    /// asked the wrong question".
    ///
    /// The fixture is SERIALIZED FROM `entorhinal_core::ResolveReply` rather
    /// than hand-written, so it carries whatever that type actually emits. A
    /// hand-written one would encode my belief about the shape -- which is the
    /// belief that was wrong in the first place -- and would keep passing after
    /// a field rename on the producer side.
    #[test]
    fn resolve_renders_the_reply_types_own_field_names() {
        let reply = serde_json::to_value(entorhinal_core::ResolveReply {
            project_id: "pj-1".to_string(),
            workspace_id: Some("ws-1".to_string()),
            workspace_root: Some("/tmp/ws".to_string()),
            project_name: Some("the-name".to_string()),
            via: "root".to_string(),
            gone: false,
            generation: 2,
            canonical_root: Some("/tmp/x".to_string()),
            worktree_of: None,
            root_fields: None,
            unmanaged: None,
        })
        .unwrap();

        // Every key the renderer reads must exist on the real reply.
        for key in [
            "projectId",
            "projectName",
            "workspaceId",
            "workspaceRoot",
            "gone",
        ] {
            assert!(
                !reply[key].is_null(),
                "renderer reads '{key}', which ResolveReply does not emit"
            );
        }
        // And the values must be the ones a reader would see, not merely present.
        assert_eq!(reply["projectName"], "the-name");
        assert_eq!(reply["projectId"], "pj-1");

        // The registry ALWAYS answers resolve: an unregistered directory comes
        // back with a derived id and `via: "implicit"`. The renderer keys on
        // that field, so pin it from the same producer type -- rendered without
        // it, "not registered" is indistinguishable from a registered project
        // with no name, and an operator asking "is this directory registered?"
        // reads yes from a reply that means no.
        let implicit = serde_json::to_value(entorhinal_core::ResolveReply {
            project_id: "pj-implicit1-deadbeef".to_string(),
            workspace_id: None,
            workspace_root: None,
            project_name: None,
            via: "implicit".to_string(),
            gone: false,
            generation: 2,
            canonical_root: Some("/tmp/x".to_string()),
            worktree_of: None,
            root_fields: None,
            unmanaged: None,
        })
        .unwrap();
        assert_eq!(implicit["via"], "implicit");
        assert!(
            implicit["projectName"].is_null(),
            "an implicit reply must carry no name; otherwise the renderer's \
             registered-vs-implicit distinction is not the one being tested"
        );
    }

    /// Directories are CANONICAL, not merely absolute, before they are sent.
    ///
    /// Two separate failures are covered, and the second is why the earlier
    /// version of this test was not enough:
    ///
    /// 1. A relative path must resolve against the OPERATOR's shell. The
    ///    registry resolves what it is handed in the DAEMON's working
    ///    directory, so sending it relative would register a different
    ///    directory than the operator named, silently and plausibly.
    /// 2. The registry REFUSES a non-canonical root outright. On macOS the
    ///    temp dir reaches through a symlink, so a perfectly ordinary absolute
    ///    path an operator can `cd` into is still rejected -- absolute was
    ///    necessary and not sufficient, and asserting only absoluteness could
    ///    not see it.
    #[test]
    fn directories_are_canonical_before_they_are_sent() {
        let sent_for = |value: &str| -> String {
            let command = Command {
                face: Face::Projects,
                verb: "resolve".to_string(),
                connection: None,
                args: vec![value.to_string()],
                json: false,
                show_source: false,
            };
            build(&command).unwrap().1["canonicalRoot"]
                .as_str()
                .unwrap()
                .to_string()
        };

        // (1) relative resolves against the operator's cwd, canonically.
        let dot = sent_for(".");
        assert!(Path::new(&dot).is_absolute(), "sent a relative path: {dot}");
        assert_eq!(
            dot,
            entorhinal_core::RegistryStore::canonical_mutation_root(".").unwrap(),
            "resolved against something other than the operator's cwd"
        );

        // (2) an absolute path through a symlinked ancestor is canonicalized.
        let dir = std::env::temp_dir().join(format!("ent-canon-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let given = dir.to_string_lossy().to_string();
        let canonical = entorhinal_core::RegistryStore::canonical_mutation_root(&given).unwrap();
        assert_eq!(
            sent_for(&given),
            canonical,
            "sent path must be canonical, not just absolute"
        );
        // Non-vacuity: leg (2) only discriminates where the temp dir actually
        // goes through a symlink. Where it does not, say so rather than
        // passing as though the stronger property had been tested.
        if given == canonical {
            eprintln!("note: temp dir is already canonical on this host; leg (2) ran weak");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A verb missing its arguments is a usage error, not a call with a hole in
    /// it. Naming the missing thing is what stops an operator retrying blind.
    #[test]
    fn missing_arguments_name_what_is_missing() {
        let cases = [
            (Face::Projects, vec!["resolve"], "a directory"),
            (
                Face::Projects,
                vec!["register", "only-a-name"],
                "a directory",
            ),
            (Face::Workspaces, vec!["assign", "p1"], "a workspace id"),
            (Face::Projects, vec!["remove"], "a project id"),
        ];
        for (face, argv, expected) in cases {
            let cmd = Command {
                face,
                verb: argv[0].to_string(),
                connection: None,
                args: argv[1..].iter().map(|a| a.to_string()).collect(),
                json: false,
                show_source: false,
            };
            let error = build(&cmd).expect_err("must refuse");
            assert!(error.contains(expected), "{argv:?} said: {error}");
        }
    }

    /// Absence and a literal "null" must not render alike.
    #[test]
    fn absent_values_render_distinctly() {
        assert_eq!(text(&Value::Null), "-");
        assert_eq!(text(&json!("null")), "null");
        assert_eq!(text(&json!("p1")), "p1");
    }

    #[test]
    fn verify_renders_only_differing_replay_tables() {
        use entorhinal_core::{ReplayReport, ReplayTableDifference, VerifyReply};

        let mode = std::env::var("ENTORHINAL_TEST_VERIFY_RENDER_MODE").ok();
        let mut reply = VerifyReply {
            ok: true,
            local_members: 2,
            project_workspaces: 2,
            mismatches: Vec::new(),
            generation: 10,
            replay: ReplayReport {
                ok: true,
                tables: Vec::new(),
            },
        };
        if mode.as_deref() != Some("clean") {
            reply.ok = false;
            reply.replay = ReplayReport {
                ok: false,
                tables: vec![
                    ReplayTableDifference {
                        table: "project".into(),
                        missing: 0,
                        unexpected: 1,
                        missing_keys: Vec::new(),
                        unexpected_keys: Vec::new(),
                    },
                    ReplayTableDifference {
                        table: "agent_name_claim".into(),
                        missing: 1,
                        unexpected: 0,
                        missing_keys: Vec::new(),
                        unexpected_keys: Vec::new(),
                    },
                ],
            };
        }
        if let Some(mode) = mode {
            render(
                &Command {
                    face: Face::Projects,
                    verb: "verify".into(),
                    connection: None,
                    args: Vec::new(),
                    json: mode == "json",
                    show_source: false,
                },
                &serde_json::to_value(reply).unwrap(),
                io::stdout().lock(),
            )
            .unwrap();
            return;
        }

        // Capture the real renderer in a child test process, so removing its
        // verify dispatch cannot pass a test of only the formatting helper.
        let capture = |mode: &str| {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "cli::tests::verify_renders_only_differing_replay_tables",
                    "--nocapture",
                ])
                .env("ENTORHINAL_TEST_VERIFY_RENDER_MODE", mode)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };
        let clean = capture("clean");
        assert!(clean.contains(
            &serde_json::to_string_pretty(&json!({
                "ok":true, "localMembers":2, "projectWorkspaces":2,
                "mismatches":[], "generation":10,
            }))
            .unwrap()
        ));
        assert!(!clean.contains("\"replay\""));
        assert!(!clean.lines().any(|line| line.starts_with("replay ")));
        let dirty = capture("dirty");
        assert!(dirty.contains("\nreplay project: missing=0 unexpected=1\nreplay agent_name_claim: missing=1 unexpected=0\n"));
        assert_eq!(
            dirty
                .lines()
                .filter(|line| line.starts_with("replay "))
                .count(),
            2
        );
        assert!(!dirty.contains("missingKeys"));
        let json = capture("json");
        assert!(json.contains("\"replay\": {"));
        assert!(json.contains("\"missingKeys\": []"));
        assert!(!json.lines().any(|line| line.starts_with("replay ")));
    }
}

#[cfg(test)]
mod agent_tests {
    use super::*;
    use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};
    use crate::{HandlerOutcome, Principal, ProjectsHandler, RegistryStore, RouteAdmission};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    };
    const ID: &str = "agent_0123456789abcdef";

    fn command(args: &[&str]) -> Command {
        match parse(
            Face::Agents,
            &args.iter().map(|s| (*s).into()).collect::<Vec<_>>(),
        ) {
            Invocation::Command(command) => command,
            _ => panic!("expected agent command: {args:?}"),
        }
    }
    async fn execute(caller: &impl CliCaller, args: &[&str]) -> Result<Value, (u8, String)> {
        let command = command(args);
        let (method, params) = build(&command).unwrap();
        execute_agents(caller, &command, &method, params).await
    }

    #[test]
    fn agent_take_formats_plain_text_with_revision() {
        assert_eq!(
            format_agent_take(&json!({"agent_id": ID, "revision": 27})),
            "took agent_0123456789abcdef (revision 27)"
        );
    }

    #[test]
    fn agent_take_help_mentions_earlier_membership() {
        let args = ["take".to_owned(), "--help".to_owned()];
        let help = verb_usage(Face::Agents, &args).expect("help for agents take");
        assert!(help.contains(
            "take residence from a removed computer or an earlier membership after you verify it's you"
        ));
    }

    #[test]
    fn agents_verbs_build_wire_shapes_keys_and_require_tag() {
        for (args, method, fields) in [
            (
                vec![
                    "create",
                    "Ada",
                    "--role",
                    "workspace-head",
                    "--tag",
                    "helper",
                    "--workspace",
                    "W",
                    "--project",
                    "P",
                    "--supervisor",
                    "Boss",
                ],
                "agent.create",
                json!({"name":"Ada","role":"workspace_head","tag":"helper","workspace_id":"W","project_id":"P","supervisor_agent_id":"Boss"}),
            ),
            (
                vec!["rename", ID, "Grace"],
                "agent.rename",
                json!({"agent_id":ID,"name":"Grace"}),
            ),
            (vec!["retire", ID], "agent.dispose", json!({"agent_id":ID})),
            (
                vec!["tag", ID, "new tag"],
                "agent.update_tag",
                json!({"agent_id":ID,"tag":"new tag"}),
            ),
            (
                vec!["labels", ID, "a", "b"],
                "agent.set_labels",
                json!({"agent_id":ID,"labels":["a","b"]}),
            ),
            (
                vec!["labels", ID, "--none"],
                "agent.set_labels",
                json!({"agent_id":ID,"labels":[]}),
            ),
            (
                vec!["list", "--project", "P", "--workspace", "W"],
                "agent.list",
                json!({"project_id":"P","workspace_id":"W"}),
            ),
            (vec!["show", ID], "agent.resolve", json!({"agent_id":ID})),
        ] {
            let (actual, mut params) = build(&command(&args)).unwrap();
            assert_eq!(actual, method);
            if agent_write(method) {
                assert_eq!(
                    params.as_object_mut().unwrap().remove("actor"),
                    Some(json!("ck-agents"))
                );
                let key = params
                    .as_object_mut()
                    .unwrap()
                    .remove("request_key")
                    .unwrap();
                let key = key.as_str().unwrap();
                assert_eq!(key.len(), 32);
                assert!(key
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
                let (_, other) = build(&command(&args)).unwrap();
                assert_ne!(other["request_key"], key);
            }
            assert_eq!(params, fields);
        }
        for role in ["assistant", "head", "hiree"] {
            assert_eq!(
                build(&command(&["create", "Ada", "--role", role, "--tag", "t"]))
                    .unwrap()
                    .1["role"],
                role
            );
        }
        let error = build(&command(&["create", "Ada", "--role", "assistant"])).unwrap_err();
        assert!(error.contains("requires --tag"), "{error}");
        assert_eq!(
            build(&command(&["retire", ID, "--request-key", "verbatim key"]))
                .unwrap()
                .1["request_key"],
            "verbatim key"
        );
        for args in [
            vec!["labels", ID],
            vec!["labels", ID, "--none", "a"],
            vec!["show", ID, "extra"],
            vec!["list", "--request-key", "read"],
            vec!["retire", ID, "--tag", "bad"],
            vec!["create", "Ada", "--role", "other", "--tag", "x"],
        ] {
            assert!(build(&command(&args)).is_err(), "{args:?}");
        }
        for token in ["agent_01234567", ID] {
            assert!(is_agent_id(token));
        }
        for token in [
            "agent_012345678",
            "agent_ABCDEF00",
            "agent_0123456g",
            "Ada",
            "W/Ada",
        ] {
            assert!(!is_agent_id(token));
        }
    }

    #[test]
    fn move_verbs_build_wire_shapes_and_retries() {
        for (args, method, expected) in [
            (
                vec!["move", ID, "--to", "Studio"],
                "agent.move",
                json!({"agent_id":ID,"to":"Studio"}),
            ),
            (vec!["take", ID], "agent.take", json!({"agent_id":ID})),
            (
                vec!["move-abort", "cut-1"],
                "agent.move_abort",
                json!({"cut_id":"cut-1"}),
            ),
            (
                vec!["lid-close-moves", "on"],
                "agent.set_lid_close_moves",
                json!({"enabled":true}),
            ),
            (
                vec!["lid-close-moves", "off"],
                "agent.set_lid_close_moves",
                json!({"enabled":false}),
            ),
        ] {
            let cmd = command(&args);
            let (actual, mut params) = build(&cmd).unwrap();
            assert_eq!(actual, method);
            assert!(params.get("actor").is_none());
            assert_eq!(params["request_key"].as_str().unwrap().len(), 32);
            let retry = command(
                &retry_args(&cmd, &params)
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            );
            assert_eq!(build(&retry).unwrap(), (actual, params.clone()));
            params.as_object_mut().unwrap().remove("request_key");
            assert_eq!(params, expected);
        }
        assert_eq!(
            build(&command(&["moves"])).unwrap(),
            ("agent.moves".into(), json!({}))
        );
        for args in [
            vec!["move", ID],
            vec!["move", ID, "--to", "machine", "--to", "machine"],
            vec!["moves", ID],
            vec!["moves", "--request-key", "k"],
            vec!["move-abort"],
            vec!["lid-close-moves", "yes"],
            vec!["retire", ID, "--to", "machine"],
        ] {
            assert!(build(&command(&args)).is_err(), "{args:?}");
        }
        assert!(matches!(
            parse(Face::Agents, &["move".into(), ID.into(), "--to".into()]),
            Invocation::Refuse(_)
        ));
    }

    #[test]
    fn archive_verbs_build_wire_shapes_and_retries() {
        let archives = command(&["archives", "--json"]);
        assert!(archives.json);
        assert_eq!(
            build(&archives).unwrap(),
            ("agent.archives".into(), json!({}))
        );
        for (verb, method) in [
            ("archive-cancel", "agent.archive_cancel"),
            ("restore-cancel", "agent.restore_cancel"),
        ] {
            let cmd = command(&[verb, "cut-test"]);
            let (actual, params) = build(&cmd).unwrap();
            let key = params["request_key"].as_str().unwrap();
            assert_eq!(key.len(), 32);
            assert!(key.bytes().all(|byte| byte.is_ascii_hexdigit()));
            assert_eq!(actual, method);
            assert_eq!(params, json!({"cut_id":"cut-test","request_key":key}));
            let retry = retry_args(&cmd, &params);
            let retry = command(&retry.iter().map(String::as_str).collect::<Vec<_>>());
            assert_eq!(build(&retry).unwrap(), (actual, params));
            assert_eq!(
                build(&command(&[verb, "cut-test", "--request-key", "retry-test"])).unwrap(),
                (
                    method.into(),
                    json!({"cut_id":"cut-test","request_key":"retry-test"})
                )
            );
            for args in [vec![verb], vec![verb, "cut-test", "extra"]] {
                assert!(build(&command(&args)).is_err(), "{args:?}");
            }
            assert!(matches!(
                parse(
                    Face::Agents,
                    &[verb.into(), "cut-test".into(), "--yes".into()]
                ),
                Invocation::Refuse(_)
            ));
        }
        for args in [
            vec!["archives", "cut-test"],
            vec!["archives", "--request-key", "key-test"],
        ] {
            assert!(build(&command(&args)).is_err(), "{args:?}");
        }
    }

    #[test]
    fn archive_verbs_show_scoped_help() {
        let all = usage(Face::Agents);
        for (verb, arguments) in [
            ("archives", ""),
            ("archive-cancel", " <cut_id>"),
            ("restore-cancel", " <cut_id>"),
        ] {
            assert!(all.contains(&format!("{verb}{arguments}")));
            let Invocation::Report(help) = parse(Face::Agents, &[verb.into(), "--help".into()])
            else {
                panic!("expected help for {verb}");
            };
            assert!(
                help.contains(&format!("usage: ck agents {verb}{arguments}")),
                "{help}"
            );
            assert!(help.contains("--json"));
            assert_eq!(help.contains("--request-key"), verb != "archives");
        }
    }

    #[test]
    fn archive_verbs_format_summary_and_cancel_status() {
        assert_eq!(format_archives(&json!({"archives":[]})), "no archives");
        let reply = json!({"archives":[
            {"cut_id":"a","kind":"archive","agent_id":"agent-a","open":true,"cancel_requested":false,
                "state":{"kind":"writing","hold":{"op":"cut.status","code":"unavailable"}}},
            {"cut_id":"b","kind":"restore","agent_id":"agent-b","open":true,"cancel_requested":false,
                "state":{"kind":"releasing","waiting_on":["test-module","engram"]}},
            {"cut_id":"c","kind":"archive","agent_id":"agent-c","open":true,"cancel_requested":false,
                "state":{"kind":"saving","module":"test-module"}},
            {"cut_id":"d","kind":"archive","agent_id":"agent-d","open":true,"cancel_requested":true,
                "state":{"kind":"cancelling"}},
            {"cut_id":"e","kind":"restore","agent_id":"agent-e","open":false,"cancel_requested":true,
                "state":{"kind":"failed","step":"taking_over","code":"cancelled"}},
        ]});
        assert_eq!(
            format_archives(&reply),
            concat!(
                "archive a  writing  Fonso agent-a\n  hold: unavailable\n",
                "restore b  releasing  Fonso agent-b\n  waiting on: test-module, engram\n",
                "archive c  saving  Fonso agent-c\n  module: test-module\n",
                "archive d  cancelling  Fonso agent-d (cancel requested)\n",
                "restore e  failed  Fonso agent-e\n  step: taking_over\n  code: cancelled",
            )
        );
        assert_eq!(
            format_archive_status("archive", &reply["archives"][3]),
            "archive d  cancelling"
        );
        assert_eq!(
            format_archive_status("restore", &reply["archives"][4]),
            "restore e  failed"
        );
    }

    type ObservedCall = (String, Value, Duration);
    struct Script {
        calls: Mutex<Vec<ObservedCall>>,
        replies: Mutex<std::collections::VecDeque<Result<Value, CallFailure>>>,
    }
    impl Script {
        fn new(replies: Vec<Result<Value, CallFailure>>) -> Self {
            Self {
                calls: Mutex::new(vec![]),
                replies: Mutex::new(replies.into()),
            }
        }
        fn calls(&self) -> Vec<ObservedCall> {
            self.calls.lock().unwrap().clone()
        }
    }
    #[async_trait::async_trait]
    impl CliCaller for Script {
        async fn call(
            &self,
            method: &str,
            params: Value,
            options: subc_client_rs::CallOptions,
        ) -> Result<Value, CallFailure> {
            self.calls
                .lock()
                .unwrap()
                .push((method.into(), params, options.timeout));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected extra RPC")
        }
    }

    #[tokio::test]
    async fn agent_rest_cli_confirms_the_removal_it_read() {
        let caller = Script::new(vec![
            Ok(json!({"rest":{"reason":"removed_from_account","at_ms":55,"fonsos":3}})),
            Ok(json!({"rest":null})),
        ]);
        assert_eq!(
            execute(&caller, &["end-rest", "--request-key", "allow"])
                .await
                .unwrap(),
            json!({"rest":null})
        );
        let calls = caller.calls();
        assert_eq!(calls[0].0, "computer.rest_status");
        assert_eq!(calls[0].1, json!({}));
        assert_eq!(
            calls[1],
            (
                "computer.end_rest".into(),
                json!({"at_ms":55,"request_key":"allow"}),
                Duration::from_secs(300)
            )
        );
        let already_working = Script::new(vec![Ok(json!({"rest":null}))]);
        execute(&already_working, &["end-rest"]).await.unwrap();
        assert_eq!(already_working.calls().len(), 1);
        let (_, text) = CallFailure::Refused {
            code: "computer_removed".into(),
            message: "The Fonsos rest here.".into(),
        }
        .display();
        assert!(text.ends_with("To let them work here, run: ck agents end-rest"));
    }

    fn batch_preview(id: &str, root: &str, identity: &str, state: &str) -> Value {
        json!({"projectId":id,"projectName":format!("Project {id}"),"via":"root",
            "rootRecords":[{"root":root,"identity":identity,"approval":{"state":state}}]})
    }

    #[tokio::test]
    async fn project_remove_cli_prints_review_and_uses_digest_for_confirmed_write() {
        for (face, kind, id) in [
            (Face::Projects, "project", "pj-remove"),
            (Face::Workspaces, "workspace", "wk-remove"),
        ] {
            let Invocation::Command(command) = parse(face, &["remove".into(), id.into()]) else {
                panic!("expected a removal command");
            };
            let (method, params) = build(&command).unwrap();
            let effect = if kind == "project" {
                json!({"code":"folder_approvals_removed","count":1})
            } else {
                json!({"code":"projects_unplaced","count":1})
            };
            let digest = "a".repeat(64);
            let preview = json!({(kind):{"name":"Example"},"shared":true,"computers":[{"machine_id":"a32","name":"Studio","folders":1}],"effects":[effect],"plan_digest":digest});
            let expected = json!({"generation":12});
            let script = Script::new(vec![Ok(preview), Ok(expected.clone())]);
            let mut shown = Vec::new();
            assert_eq!(
                registration_remove::execute(&script, &method, params.clone(), &mut shown)
                    .await
                    .unwrap(),
                expected
            );
            let calls = script.calls();
            assert_eq!(calls[0].0, format!("{kind}.remove_preview"));
            assert_eq!(calls[0].1, params);
            assert_eq!(calls[1].0, format!("{kind}.remove"));
            assert_eq!(calls[1].1[format!("{kind}_id")], id);
            assert_eq!(calls[1].1["plan_digest"], digest);
            assert_eq!(calls[1].1["request_key"].as_str().unwrap().len(), 32);
            assert_eq!(calls[1].2, Duration::from_secs(300));
            let shown = String::from_utf8(shown).unwrap();
            assert!(shown.contains(&format!("Remove {kind} Example ({id})")));
            assert!(shown.contains("every computer in the fleet"));
            assert!(shown.contains("Studio (a32): 1 folder"));
            assert!(shown.contains(if kind == "project" {
                "Remove approvals for folders on this computer: 1."
            } else {
                "Keep these projects registered with no workspace: 1."
            }));
        }
    }

    #[tokio::test]
    async fn catalog_defaults_seed_cli_shows_plan_and_submits_its_digest() {
        use crate::project_pack::{PREVIEW_SEED, SEED};
        let Invocation::Command(command) = parse(Face::Projects, &["pack".into(), "seed".into()])
        else {
            panic!("pack seed must parse");
        };
        let cwd = crate::tests::canonical_test_path(std::env::current_dir().unwrap());
        let (method, params) = build_at(&command, cwd.to_str().unwrap()).unwrap();
        assert_eq!(method, SEED);
        assert!(!params["request_key"].as_str().unwrap().is_empty());
        let skipped = json!({"project_id":"B","project_name":"Project B","status":"skipped","reason":"no_default_pack"});
        let preview = json!({"plan_digest":"plan-a","projects":[
            {"project_id":"A","project_name":"Project A","status":"ready","pack":{"name":"@cortexkit/memory-swe","version":"1.0.0"}}, skipped
        ]});
        let script = Script::new(vec![Ok(preview), Ok(json!({"projects":[]}))]);
        let mut terminal = Vec::new();
        execute_pack_seed(&script, params.clone(), &mut terminal)
            .await
            .unwrap();
        assert_eq!(
            script.calls(),
            [
                (PREVIEW_SEED.into(), json!({}), Duration::from_secs(300)),
                (
                    SEED.into(),
                    json!({"request_key":params["request_key"],"plan_digest":"plan-a"}),
                    Duration::from_secs(300)
                ),
            ]
        );
        let shown = String::from_utf8(terminal).unwrap();
        assert!(shown.contains("to be seeded \"Project A\" (\"A\"): @cortexkit/memory-swe@1.0.0"));
        assert!(shown.contains("skipped \"Project B\" (\"B\"): no_default_pack"));

        let script = Script::new(vec![Ok(
            json!({"plan_digest":"plan-b","projects":[skipped]}),
        )]);
        let mut terminal = Vec::new();
        execute_pack_seed(&script, params, &mut terminal)
            .await
            .unwrap();
        assert_eq!(script.calls().len(), 1);
        assert!(String::from_utf8(terminal)
            .unwrap()
            .ends_with("nothing to seed\n"));
    }

    #[tokio::test]
    async fn project_kind_cli_seed_prints_preview_and_only_sends_nonempty_plan() {
        let Invocation::Command(command) = parse(
            Face::Projects,
            &["kind".into(), "seed".into(), "@example/design".into()],
        ) else {
            panic!("kind seed must parse");
        };
        let (method, params) = build_at(&command, "/").unwrap();
        assert_eq!(method, "project.seed_kinds");
        assert_eq!(params["request_key"].as_str().unwrap().len(), 32);
        let project = json!({"project_name":"Project A","project_id":"A"});
        let outcome = json!({"projects":[]});
        let script = Script::new(vec![
            Ok(json!({"projects":[project],"plan_digest":"plan-a"})),
            Ok(outcome.clone()),
        ]);
        let mut output = Vec::new();
        assert_eq!(
            execute_kind_seed(&script, params.clone(), &mut output)
                .await
                .unwrap(),
            outcome
        );
        assert_eq!(
            script.calls(),
            [
                (
                    "project.preview_kind_seed".into(),
                    json!({}),
                    Duration::from_secs(300)
                ),
                (
                    "project.seed_kinds".into(),
                    json!({"request_key":params["request_key"],"domain":"@example/design","plan_digest":"plan-a"}),
                    Duration::from_secs(300)
                ),
            ]
        );
        assert!(String::from_utf8(output)
            .unwrap()
            .contains("to be seeded \"Project A\" (\"A\"): @example/design"));

        let script = Script::new(vec![Ok(json!({"projects":[],"plan_digest":"plan-b"}))]);
        let mut output = Vec::new();
        execute_kind_seed(&script, params, &mut output)
            .await
            .unwrap();
        assert_eq!(script.calls().len(), 1);
        assert_eq!(output, b"nothing to seed\n");
    }

    #[tokio::test]
    async fn project_approval_batch_cli_flushes_preview_before_sending_write() {
        struct Terminal<'a> {
            script: &'a Script,
            output: Vec<u8>,
        }
        impl std::io::Write for Terminal<'_> {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.output.write(buf)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                assert_eq!(
                    self.script
                        .calls()
                        .iter()
                        .map(|call| call.0.as_str())
                        .collect::<Vec<_>>(),
                    ["trust", "trust"]
                );
                Ok(())
            }
        }
        let cwd = crate::tests::canonical_test_path(std::env::current_dir().unwrap());
        let a = cwd.join("preview-a").to_string_lossy().into_owned();
        let b = cwd.join("preview-b").to_string_lossy().into_owned();
        let Invocation::Command(command) = parse(
            Face::Projects,
            &[
                "approve".into(),
                "preview-a".into(),
                "preview-b".into(),
                "--json".into(),
            ],
        ) else {
            panic!("batch approve must parse")
        };
        assert!(command.json);
        let (method, params) = build_at(&command, cwd.to_str().unwrap()).unwrap();
        assert_eq!(method, "approve_projects");
        let final_reply = json!({"approved":[{"projectId":"A","name":"Project A","roots":[a]}],
                                 "alreadyApproved":[{"projectId":"B","name":"Project B"}], "generation":9});
        let script = Script::new(vec![
            Ok(batch_preview("A", &a, "bound", "unapproved")),
            Ok(batch_preview("B", &b, "bound", "approved")),
            Ok(final_reply.clone()),
        ]);
        let mut terminal = Terminal {
            script: &script,
            output: Vec::new(),
        };
        assert_eq!(
            execute_approve_projects(&script, params, &mut terminal)
                .await
                .unwrap(),
            final_reply
        );
        let calls = script.calls();
        assert_eq!(calls[0].1, json!({"canonicalRoot":a}));
        assert_eq!(calls[1].1, json!({"canonicalRoot":b}));
        assert_eq!(
            calls[2],
            (
                "approve_projects".into(),
                json!({"canonicalRoots":[a,b],"actor":"ck-projects",
            "expected":[{"projectId":"A","root":a}]}),
                Duration::from_secs(300)
            )
        );
        assert_eq!(String::from_utf8(terminal.output).unwrap(), format!(
            "to be approved \"{a}\" (project \"Project A\")\nalready approved project \"Project B\" (\"B\")\n{AGENT_WRITE_NOTICE}\n"
        ));
    }

    #[tokio::test]
    async fn project_approval_batch_cli_keeps_windows_separators_in_preview() {
        let root = "D:\\work\\repo\u{2028}\u{2029}\u{202e}\n\\u{202e}";
        let script = Script::new(vec![
            Ok(batch_preview("A", root, "bound", "unapproved")),
            Ok(json!({})),
        ]);
        let mut preview = Vec::new();
        execute_approve_projects(&script, json!({"canonicalRoots":[root]}), &mut preview)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(preview).unwrap(),
            format!(
                "{}\n{AGENT_WRITE_NOTICE}\n",
                r#"to be approved "D:\work\repo\u{2028}\u{2029}\u{202e}\u{a}\u{202e}" (project "Project A")"#,
            ),
        );
        assert_eq!(script.calls()[1].1["expected"][0]["root"], root);
    }

    #[tokio::test]
    async fn project_approval_batch_cli_marks_edge_spaces_without_changing_root() {
        let root = "/fixture/project ";
        let script = Script::new(vec![
            Ok(batch_preview("A", root, "bound", "unapproved")),
            Ok(json!({})),
        ]);
        let mut preview = Vec::new();
        execute_approve_projects(&script, json!({"canonicalRoots":[root]}), &mut preview)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(preview).unwrap(),
            format!(
                "{}\n{AGENT_WRITE_NOTICE}\n",
                r#"to be approved "/fixture/project␠" (project "Project A")"#,
            ),
        );
        assert_eq!(script.calls()[0].1["canonicalRoot"], root);
        assert_eq!(script.calls()[1].1["expected"][0]["root"], root);
    }

    #[tokio::test]
    async fn project_approval_batch_cli_refusal_names_fix_and_never_sends_write() {
        let script = Script::new(vec![
            Ok(batch_preview("A", "/a", "bound", "unapproved")),
            Ok(batch_preview("B", "/b", "unbound", "unapproved")),
        ]);
        let mut preview = Vec::new();
        let error =
            execute_approve_projects(&script, json!({"canonicalRoots":["/a","/b"]}), &mut preview)
                .await
                .unwrap_err();
        assert_eq!(error.0, EXIT_REFUSED);
        assert_eq!(script.calls().len(), 2);
        let preview = String::from_utf8(preview).unwrap();
        assert!(preview.contains("refused \"/b\" (project \"Project B\"): folder is unbound; run ck projects rebind \"/b\""));
        assert!(!preview.contains(AGENT_WRITE_NOTICE));
    }

    #[tokio::test]
    async fn move_root_cli_resolves_source_and_reports_key_and_required_setup() {
        let script = Script::new(vec![
            Ok(json!({"projectId":"old","projectName":"Original","via":"root"})),
            Ok(
                json!({"fromProjectId":"old","projectId":"new","name":"Separated","root":"/checkout","rootKey":{"kind":"remote","rootKey":"owner/repo"}}),
            ),
        ]);
        let moved = execute_move_root(
            &script,
            json!({"root":"/checkout","name":"Separated","actor":"ck-projects"}),
            false,
        )
        .await
        .unwrap();
        let calls = script.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "resolve");
        assert_eq!(calls[0].1, json!({"canonicalRoot":"/checkout"}));
        assert_eq!(calls[1].0, "move_root_to_new_project");
        assert_eq!(
            calls[1].1,
            json!({"fromProjectId":"old","root":"/checkout","name":"Separated","actor":"ck-projects"})
        );
        assert_eq!(calls[1].2, Duration::from_secs(300));
        assert_eq!(format_move_root(&moved), "Moved root /checkout with key remote:owner/repo from Original (old) to new project Separated (new).\nThe new root needs `ck projects approve` and a workspace (`ck workspaces assign`) before a head can be created.");
        let script = Script::new(vec![Ok(json!({"projectId":"implicit","via":"implicit"}))]);
        assert_eq!(
            execute_move_root(&script, json!({"root":"/checkout"}), false)
                .await
                .unwrap_err()
                .0,
            EXIT_REFUSED
        );
        assert_eq!(script.calls().len(), 1);
    }

    #[tokio::test]
    async fn move_cli_resolves_only_agent_targets_and_uses_write_timeout() {
        let script = Script::new(vec![
            Ok(json!({"agent_id":ID})),
            Ok(json!({"cut_id":"cut-1","step":"preparing"})),
        ]);
        execute(&script, &["move", "Ada", "--to", "Studio"])
            .await
            .unwrap();
        let calls = script.calls();
        assert_eq!(calls[0].0, "agent.resolve_name");
        assert_eq!(calls[1].0, "agent.move");
        assert_eq!(calls[1].1["agent_id"], ID);
        assert_eq!(calls[1].1["to"], "Studio");
        assert_eq!(calls[1].2, Duration::from_secs(300));
        for (args, method) in [
            (vec!["moves"], "agent.moves"),
            (vec!["move-abort", "cut-1"], "agent.move_abort"),
            (vec!["archives"], "agent.archives"),
            (vec!["archive-cancel", "cut-1"], "agent.archive_cancel"),
            (vec!["restore-cancel", "cut-1"], "agent.restore_cancel"),
            (vec!["lid-close-moves", "on"], "agent.set_lid_close_moves"),
        ] {
            let script = Script::new(vec![Ok(json!({}))]);
            execute(&script, &args).await.unwrap();
            let calls = script.calls();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, method);
            assert_eq!(
                calls[0].2,
                if agent_write(method) {
                    Duration::from_secs(300)
                } else {
                    subc_client_rs::CallOptions::default().timeout
                }
            );
        }
    }

    #[tokio::test]
    async fn avatar_manifest_cli_previews_and_only_yes_applies_exact_entries() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../entorhinal-core/src/agent/wild-manifest-sample.json"
        );
        let entries: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let preview = json!({"changes":[{"agent_id":"a","name":"Ada","from":{"type":"creature.classic","version":2},"to":{"type":"creature.wild","version":1}},{"agent_id":"b","name":"Grace","from":null,"to":{"type":"creature.wild","version":1}}],"skipped":[{"name":"Linus","from":{"type":"creature.classic","version":2}}]});
        let script = Script::new(vec![Ok(preview.clone())]);
        assert_eq!(
            execute(&script, &["avatars", "--manifest", path])
                .await
                .unwrap(),
            preview
        );
        assert_eq!(script.calls()[0].0, "agent.preview_avatar_manifest");
        assert_eq!(
            script.calls()[0].1,
            json!({"entries":entries,"replace":false})
        );
        assert_eq!(format_avatar_manifest(&preview), "Ada: creature.classic v2 -> creature.wild v1\nGrace: none -> creature.wild v1\nLinus: skipped (already creature.classic v2)\nPreview only; use --yes to verify it's you once and apply.");
        let script = Script::new(vec![Ok(json!({"applied":2,"skipped":[]}))]);
        execute(
            &script,
            &[
                "avatars",
                "--manifest",
                path,
                "--replace",
                "--yes",
                "--request-key",
                "retry",
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            script.calls(),
            vec![(
                "agent.apply_avatar_manifest".into(),
                json!({"entries":entries,"replace":true,"request_key":"retry","actor":"ck-agents"}),
                Duration::from_secs(300)
            )]
        );
        let cmd = command(&[
            "avatars",
            "--manifest",
            path,
            "--replace",
            "--yes",
            "--request-key",
            "retry",
        ]);
        let (method, params) = build(&cmd).unwrap();
        let retry = retry_args(&cmd, &params);
        let rebuilt = command(&retry.iter().map(String::as_str).collect::<Vec<_>>());
        assert_eq!(build(&rebuilt).unwrap(), (method, params));
        assert!(build(&command(&["avatars"])).is_err());
        assert!(build(&command(&[
            "avatars",
            "--manifest",
            path,
            "--request-key",
            "no-yes"
        ]))
        .is_err());
    }

    #[tokio::test]
    async fn repair_workspaces_previews_refusal_and_yes_sends_confirmed_write() {
        let preview = json!({"changes":[],"refusal":null,"incarnation":"fixed","generation":0});
        let script = Script::new(vec![Ok(preview.clone())]);
        assert_eq!(
            execute(&script, &["repair-workspaces"]).await.unwrap(),
            preview
        );
        assert_eq!(script.calls()[0].0, "agent.preview_repair_workspaces");
        assert_eq!(script.calls()[0].1, json!({}));
        let refused = json!({"changes":[],"refusal":{"code":"authority_not_cut_over","message":"not yet","detail":null}});
        let script = Script::new(vec![Ok(refused.clone())]);
        let error = execute(&script, &["repair-workspaces"]).await.unwrap_err();
        assert_eq!(error.0, EXIT_REFUSED);
        assert_eq!(serde_json::from_str::<Value>(&error.1).unwrap(), refused);
        assert_eq!(script.calls().len(), 1);
        let script = Script::new(vec![Ok(json!({"cleared":1,"moved":0}))]);
        execute(
            &script,
            &["repair-workspaces", "--yes", "--request-key", "retry"],
        )
        .await
        .unwrap();
        assert_eq!(
            script.calls(),
            vec![(
                "agent.repair_workspaces".into(),
                json!({"actor":"ck-agents","request_key":"retry"}),
                Duration::from_secs(300)
            )]
        );
        for method in [
            "assign_workspace",
            "register",
            "attach_root",
            "add_root",
            "approve_project",
            "approve_projects",
        ] {
            assert_eq!(
                placement_call_options(method).timeout,
                Duration::from_secs(300)
            );
        }
    }

    #[tokio::test]
    async fn agents_resolution_refuses_before_any_write_and_ids_skip_reads() {
        for code in ["name_ambiguous", "name_unknown"] {
            for args in [
                vec!["rename", "W/Ada", "Grace"],
                vec![
                    "create",
                    "Ada",
                    "--role",
                    "assistant",
                    "--tag",
                    "t",
                    "--supervisor",
                    "Boss",
                ],
            ] {
                let script = Script::new(vec![Ok(
                    json!({"refused":{"code":code,"details":{"name":"Ada"}}}),
                )]);
                let error = execute(&script, &args).await.unwrap_err();
                assert_eq!(error.0, EXIT_REFUSED);
                assert!(error.1.starts_with(code));
                assert_eq!(script.calls().len(), 1);
                assert_eq!(script.calls()[0].0, "agent.resolve_name");
            }
        }
        let script = Script::new(vec![
            Ok(json!({"agent_id":ID,"digest":{}})),
            Ok(json!({"ok":true})),
        ]);
        execute(&script, &["rename", "W/Ada", "Grace"])
            .await
            .unwrap();
        assert_eq!(script.calls()[0].1, json!({"name":"W/Ada"}));
        assert_eq!(script.calls()[1].1["agent_id"], ID);
        for id in [ID, "agent_01234567"] {
            let script = Script::new(vec![Ok(json!({"ok":true}))]);
            execute(&script, &["retire", id]).await.unwrap();
            assert_eq!(script.calls().len(), 1);
            assert_eq!(script.calls()[0].0, "agent.dispose");
            assert_eq!(script.calls()[0].1["agent_id"], id);
        }
    }

    #[tokio::test]
    async fn retirement_batch_cli_resolves_names_and_formats_each_result() {
        const OTHER: &str = "agent_01234567";
        let reply = json!({"agents":[{"agent_id":ID,"status":"retired"},{"agent_id":OTHER,"status":"already retired"}]});
        let script = Script::new(vec![Ok(json!({"agent_id":ID})), Ok(reply.clone())]);
        let args = ["retire", "W/Ada", OTHER, "--request-key", "old-key"];
        assert_eq!(execute(&script, &args).await.unwrap(), reply);
        let calls = script.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "agent.resolve_name");
        assert_eq!(calls[0].1, json!({"name":"W/Ada"}));
        assert_eq!(calls[1].0, "agent.dispose_many");
        assert_eq!(
            calls[1].1,
            json!({"agent_ids":[ID,OTHER],"actor":"ck-agents","request_key":"old-key"})
        );
        assert_eq!(
            format_retirements(&reply),
            format!("{ID}  retired\n{OTHER}  already retired")
        );

        let stale = Script::new(vec![
            Ok(json!({"agent_id":ID})),
            Err(CallFailure::Refused {
                code: "operator_approval_stale".into(),
                message: "changed".into(),
            }),
        ]);
        let (code, message) = execute(&stale, &args).await.unwrap_err();
        assert_eq!(code, EXIT_REFUSED);
        assert!(message.contains(ID) && message.contains(OTHER));
        assert!(!message.contains("old-key") && !message.contains("W/Ada"));
    }

    #[tokio::test]
    async fn agents_transport_observes_300_second_writes_and_default_reads() {
        assert_eq!(
            AGENT_WRITE_NOTICE,
            "You may be asked to verify it's you; approve to continue"
        );
        for args in [
            vec![
                "create",
                "Ada",
                "--role",
                "assistant",
                "--tag",
                "t",
                "--supervisor",
                "Boss",
            ],
            vec!["rename", "Ada", "Grace"],
            vec!["retire", "Ada"],
            vec!["tag", "Ada", "t"],
            vec!["labels", "Ada", "a"],
            vec!["labels", "Ada", "--none"],
        ] {
            let script = Script::new(vec![Ok(json!({"agent_id":ID})), Ok(json!({"ok":true}))]);
            execute(&script, &args).await.unwrap();
            let calls = script.calls();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].2, subc_client_rs::CallOptions::default().timeout);
            assert_eq!(
                calls[1].2,
                Duration::from_secs(300),
                "{} write budget",
                calls[1].0
            );
        }
        let script = Script::new(vec![Ok(json!({"agents":[]}))]);
        execute(&script, &["list"]).await.unwrap();
        assert_eq!(
            script.calls()[0].2,
            subc_client_rs::CallOptions::default().timeout
        );
    }

    #[tokio::test]
    async fn agents_where_resolves_names_and_refreshes_before_cache_read() {
        let answer = json!({"known":true,"status":"unclaimed","epoch":0});
        let script = Script::new(vec![
            Ok(json!({"agent_id":ID})),
            Ok(json!({"refreshed":1,"failed":0})),
            Ok(answer.clone()),
        ]);
        assert_eq!(
            execute(&script, &["where", "Ada", "--refresh"])
                .await
                .unwrap(),
            answer
        );
        let calls = script.calls();
        assert_eq!(
            calls.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(),
            vec!["agent.resolve_name", "agent.refresh_claims", "agent.where"]
        );
        assert_eq!(calls[1].1, json!({}));
        assert_eq!(calls[2].1, json!({"agent_id":ID}));
        let script = Script::new(vec![Ok(answer.clone())]);
        assert_eq!(execute(&script, &["where", ID]).await.unwrap(), answer);
        assert_eq!(script.calls().len(), 1);
        let script = Script::new(vec![Err(CallFailure::Refused {
            code: "engram_unavailable".into(),
            message: "offline".into(),
        })]);
        assert!(execute(&script, &["where", ID, "--refresh"])
            .await
            .unwrap_err()
            .1
            .starts_with("engram_unavailable"));
        assert_eq!(script.calls().len(), 1);
        assert!(build(&command(&["show", ID, "--refresh"])).is_err());
    }

    /// A head stores no workspace, so `show` reports its project's placement,
    /// marked as derived. An unplaced project shows none, and an agent that
    /// stores its own workspace (a workspace head) needs no project lookup.
    #[tokio::test]
    async fn agents_show_reports_a_heads_workspace_from_its_project() {
        let head = json!({"agent_id":ID,"name":"Ada","role":"head","tag":"t","project_id":"P","workspace_id":null,"labels":[]});
        let show = |projects: Value, row: Value| {
            Script::new(vec![
                Ok(json!({"agent_id":ID,"status":"live","gone":null,"merged_into":null})),
                Ok(json!({"agents":[row]})),
                Ok(projects),
            ])
        };
        let script = show(
            json!({"projects":[{"projectId":"Q","workspaceId":"other"},{"projectId":"P","workspaceId":"W"}]}),
            head.clone(),
        );
        let shown = execute(&script, &["show", ID]).await.unwrap();
        assert_eq!(script.calls()[2].0, "enumerate");
        assert!(format_agents("show", &shown).contains("workspace: W (from project)"));

        // Named by name: resolve_name returns the digest directly, and the
        // lookup must still run on it.
        let script = Script::new(vec![
            Ok(json!({"agent_id":ID,"digest":head.clone()})),
            Ok(json!({"projects":[{"projectId":"P","workspaceId":"W"}]})),
        ]);
        let shown = execute(&script, &["show", "W/Ada"]).await.unwrap();
        assert_eq!(script.calls()[0].0, "agent.resolve_name");
        assert_eq!(script.calls()[1].0, "enumerate");
        assert!(format_agents("show", &shown).contains("workspace: W (from project)"));

        let script = show(json!({"projects":[{"projectId":"P"}]}), head);
        let shown = execute(&script, &["show", ID]).await.unwrap();
        let output = format_agents("show", &shown);
        assert!(output.contains("workspace: -") && !output.contains("from project"));

        let workspace_head = json!({"agent_id":ID,"name":"Ada","role":"workspace_head","tag":"t","project_id":null,"workspace_id":"W","labels":[]});
        let script = Script::new(vec![
            Ok(json!({"agent_id":ID,"status":"live","gone":null,"merged_into":null})),
            Ok(json!({"agents":[workspace_head]})),
        ]);
        let shown = execute(&script, &["show", ID]).await.unwrap();
        assert_eq!(script.calls().len(), 2);
        assert!(format_agents("show", &shown).contains("workspace: W\n"));
    }

    #[tokio::test]
    async fn agents_list_and_show_page_digests_and_report_terminal_or_unknown() {
        let digest =
            json!({"agent_id":ID,"name":"Ada","role":"assistant","tag":"helper","labels":["a"]});
        let pages = || {
            vec![
                Ok(
                    json!({"agents":[{"agent_id":"agent_0000000000000001"}],"next_cursor":"agent_0000000000000001"}),
                ),
                Ok(json!({"agents":[digest.clone()]})),
            ]
        };
        let script = Script::new(pages());
        let listed = execute(
            &script,
            &["list", "--project", "P", "--workspace", "W", "--json"],
        )
        .await
        .unwrap();
        assert_eq!(
            listed,
            json!({"agents":[{"agent_id":"agent_0000000000000001"},digest.clone()]})
        );
        assert_eq!(
            script.calls()[1].1,
            json!({"project_id":"P","workspace_id":"W","cursor":"agent_0000000000000001"})
        );
        assert!(format_agents("list", &listed).ends_with("\n2 Fonsos"));
        assert!(format_agents("list", &json!({"agents":[digest.clone()]})).ends_with("\n1 Fonso"));
        assert_eq!(format_agents("list", &json!({"agents":[]})), "no Fonsos");
        let mut replies = vec![Ok(
            json!({"agent_id":ID,"status":"live","gone":null,"merged_into":null}),
        )];
        replies.extend(pages());
        let script = Script::new(replies);
        assert_eq!(execute(&script, &["show", ID]).await.unwrap(), digest);
        assert_eq!(script.calls()[0].1, json!({"agent_id":ID}));
        assert_eq!(script.calls().len(), 3);
        let script = Script::new(vec![Ok(json!({"agent_id":ID,"digest":digest.clone()}))]);
        assert_eq!(execute(&script, &["show", "W/Ada"]).await.unwrap(), digest);
        assert_eq!(script.calls()[0].0, "agent.resolve_name");
        assert!(format_agents("show", &digest).contains("helper"));
        for status in ["retired", "merged"] {
            let resolved = json!({"agent_id":ID,"status":status,"gone":{"reason":status},"merged_into":"agent_00000001"});
            let script = Script::new(vec![Ok(resolved.clone())]);
            assert_eq!(execute(&script, &["show", ID]).await.unwrap(), resolved);
            assert_eq!(script.calls().len(), 1);
            let output = format_agents("show", &resolved);
            assert!(
                output.contains(status)
                    && output.contains("gone:")
                    && output.contains("merged_into:")
                    && output.contains("agent_00000001")
            );
        }
        let script = Script::new(vec![Ok(json!({"status":"unknown"}))]);
        let error = execute(&script, &["show", ID]).await.unwrap_err();
        assert_eq!(error, (EXIT_REFUSED, format!("unknown_agent: {ID}")));
        let script = Script::new(vec![Ok(json!({"refused":{"code":"name_unknown"}}))]);
        assert!(execute(&script, &["show", "Retired Ada"])
            .await
            .unwrap_err()
            .1
            .starts_with("name_unknown"));
    }

    #[test]
    fn agent_moves_render_diverged_reason_with_participant_and_ref() {
        let with_reason = json!({"moves":[{
            "cut_id":"cut-1","side":"receiver","step":"picked_up",
            "agent_id":"agent-1","peer_name":"Studio","reason":"diverged",
            "detail":{"module_id":"broca","ref":"session-1","state":"unknown","reason":"cut failed verify_failed"}
        }]});
        let rendered = format_agent_moves(&with_reason);
        assert!(rendered
            .contains("participant broca, ref session-1 (unknown) — cut failed verify_failed"));

        let without_reason = json!({"moves":[{
            "cut_id":"cut-1","side":"receiver","step":"picked_up",
            "agent_id":"agent-1","peer_name":"Studio","reason":"diverged",
            "detail":{"module_id":"broca","ref":"session-1","state":"unknown"}
        }]});
        let rendered = format_agent_moves(&without_reason);
        assert!(rendered.contains("participant broca, ref session-1 (unknown)"));
        assert!(!rendered.contains("cut failed"));
        assert!(!rendered.contains("none"));
    }

    #[test]
    fn agent_moves_render_local_advanced_and_legacy_diverged_without_placeholders() {
        const EXPLANATION: &str = "This computer has messages missing from the cut.";
        for (detail, summary, explanation) in [
            (
                json!({"ref":"session-1","state":"advanced","reason":EXPLANATION,"message":"unused"}),
                "  participant broca, ref session-1 (advanced)",
                Some(EXPLANATION),
            ),
            (
                json!({"state":"advanced","reason":EXPLANATION}),
                "  participant broca (advanced)",
                Some(EXPLANATION),
            ),
            (
                json!({"ref":"session-1","state":null,"reason":" ","message":EXPLANATION}),
                "  participant broca, ref session-1",
                Some(EXPLANATION),
            ),
            (
                json!({"message":EXPLANATION}),
                "  participant broca",
                Some(EXPLANATION),
            ),
            (
                json!({"ref":" ","state":"","reason":null,"message":" "}),
                "  participant broca",
                None,
            ),
        ] {
            let mut detail = detail;
            detail["module_id"] = json!("broca");
            detail["op"] = json!("agent_data.import");
            detail["code"] = json!("local_advanced");
            let rendered = format_agent_moves(&json!({"moves":[{
                "cut_id":"cut-1","side":"receiver","step":"aborted",
                "agent_id":"agent-1","peer_name":"Studio","reason":"diverged","detail":detail
            }]}));
            let line = rendered.lines().nth(1).unwrap();
            let suffix = line
                .strip_prefix(summary)
                .unwrap_or_else(|| panic!("{line}"));
            if let Some(explanation) = explanation {
                assert!(!suffix.starts_with([',', '(', ')']), "{line}");
                assert!(suffix.ends_with(explanation), "{line}");
            } else {
                assert_eq!(suffix, "", "{line}");
            }
            assert!(!line.contains("ref -") && !line.contains("(-)"), "{line}");
        }
    }

    #[test]
    fn agent_moves_render_a_refusal_with_its_op_code_and_message() {
        let door = json!({"moves":[{
            "cut_id":"cut-1","side":"source","step":"aborted",
            "agent_id":"agent-1","peer_name":"Studio","reason":"door_refused",
            "detail":{"op":"cut.seal","code":"invalid_request","detail":null,
                "contract_violation":false,"message":"a cut needs items"}
        }]});
        assert!(format_agent_moves(&door)
            .contains("  cut.seal refused: invalid_request — a cut needs items"));
        let participant = json!({"moves":[{
            "cut_id":"cut-1","side":"source","step":"aborted",
            "agent_id":"agent-1","peer_name":"Studio","reason":"participant_refused",
            "detail":{"op":"agent_data.prepare","code":"busy","module_id":"broca",
                "detail":null,"contract_violation":false}
        }]});
        let rendered = format_agent_moves(&participant);
        assert!(rendered.contains("  agent_data.prepare at broca refused: busy"));
        assert!(!rendered.contains(" — "));
    }

    #[test]
    fn agent_moves_name_each_participant_skipped_as_absent() {
        let skipped = json!({"moves":[{
            "cut_id":"cut-1","side":"receiver","step":"activated",
            "agent_id":"agent-1","peer_name":"Desk","skipped_participants":["broca"]
        }]});
        assert!(format_agent_moves(&skipped)
            .contains("  skipped broca: not installed on this machine, no data to carry"));
        let none = json!({"moves":[{
            "cut_id":"cut-1","side":"receiver","step":"activated",
            "agent_id":"agent-1","peer_name":"Desk"
        }]});
        assert!(!format_agent_moves(&none).contains("skipped"));
    }

    #[test]
    fn agent_moves_show_import_losses_as_completed_with_losses() {
        let losses = json!([
            {"participant":"aft","session_ref":"c6ea741d409f833ee60be91d9176e493","reason":"content_mismatch","count":3},
            {"participant":"aft","session_ref":"c6ea741d409f833ee60be91d9176e493","reason":"root_missing","count":12}
        ]);
        let done = json!({"moves":[{
            "cut_id":"cut-1","side":"receiver","step":"done",
            "agent_id":"agent-1","peer_name":"Desk","losses":losses
        }]});
        assert_eq!(
            format_agent_moves(&done),
            "move cut-1  receiver done  Fonso agent-1  peer Desk\n  completed with losses:\n    aft: content_mismatch 3 (stream c6ea741d409f833ee60be91d9176e493)\n    aft: root_missing 12 (stream c6ea741d409f833ee60be91d9176e493)"
        );
        let staged = json!({"moves":[{
            "cut_id":"cut-1","side":"receiver","step":"staged",
            "agent_id":"agent-1","peer_name":"Desk","losses":losses
        }]});
        let rendered = format_agent_moves(&staged);
        assert!(rendered.contains("  import reported losses (move not finished yet):"));
        assert!(!rendered.contains("completed"));
        let clean = json!({"moves":[{
            "cut_id":"cut-1","side":"receiver","step":"done",
            "agent_id":"agent-1","peer_name":"Desk"
        }]});
        assert_eq!(
            format_agent_moves(&clean),
            "move cut-1  receiver done  Fonso agent-1  peer Desk"
        );
        let basal = json!({"moves":[{
            "cut_id":"cut-2","side":"receiver","step":"done",
            "agent_id":"agent-1","peer_name":"Desk",
            "losses":[
                {"participant":"basal","session_ref":"agent-1","reason":"catalog_copy","count":2},
                {"participant":"basal","session_ref":"agent-1","reason":"queued_event","count":1}
            ]
        }]});
        assert_eq!(
            format_agent_moves(&basal),
            "move cut-2  receiver done  Fonso agent-1  peer Desk\n  completed with losses:\n    basal: automations whose package isn't installed there 2 (stream agent-1)\n    basal: events that were still waiting 1 (stream agent-1)"
        );
    }

    #[test]
    fn agent_moves_formats_hold_and_abort_hint() {
        let held = json!({"moves":[{
            "cut_id":"cut-hold-1","side":"source","step":"published",
            "agent_id":"agent-1","peer_name":"Desk",
            "abort_requested":null,
            "message":"waiting for the target machine to pick up the move",
            "hold":{
                "module_id":"entorhinal","op":"agent_data.import","code":"busy",
                "message":"Plan provider demo-plugin does not advertise StepTransform on this computer yet."
            }
        }]});
        let rendered = format_agent_moves(&held);
        assert_eq!(
            rendered,
            "move cut-hold-1  source published  Fonso agent-1  peer Desk\n  waiting (agent_data.import: busy): Plan provider demo-plugin does not advertise StepTransform on this computer yet.\n  to stop this move: ck agents move-abort cut-hold-1"
        );
        let cancelling = json!({"moves":[{
            "cut_id":"cut-hold-2","side":"receiver","step":"picked_up",
            "agent_id":"agent-1","peer_name":"Desk",
            "abort_requested":12345,
            "hold":{"op":"agent_data.import","code":"busy"}
        }]});
        assert_eq!(
            format_agent_moves(&cancelling),
            "move cut-hold-2  receiver picked_up  Fonso agent-1  peer Desk\n  waiting (agent_data.import: busy)"
        );
    }

    struct Confirm(AtomicUsize);
    #[async_trait::async_trait]
    impl OperatorConfirmer for Confirm {
        async fn confirm_operator(
            &self,
            _: &str,
            _: crate::RouteKey,
        ) -> Result<(), OperatorConfirmError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct Served {
        handler: ProjectsHandler,
        root: PathBuf,
        calls: Mutex<Vec<String>>,
        // Which failure to inject: 1 lets the write land and then loses its
        // reply; 2 loses the request before entorhinal's handler sees it.
        lose: AtomicUsize,
    }
    impl Served {
        fn new(confirm: Option<Arc<Confirm>>) -> Self {
            let (root, descriptor) = crate::tests::scratch_descriptor("agents-cli");
            let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
            if let Some(confirm) = confirm {
                handler = handler.with_operator_confirmer(confirm);
            }
            let store = RegistryStore::open(&descriptor).unwrap();
            store
                .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
                .unwrap();
            *handler.store.lock().unwrap() = Some(store);
            handler.route_admissions().insert(
                (91, 1),
                RouteAdmission {
                    principal: Some(Principal::Direct),
                    ..RouteAdmission::default()
                },
            );
            Self {
                handler,
                root,
                calls: Mutex::new(vec![]),
                lose: AtomicUsize::new(0),
            }
        }
        fn store(&self) -> RegistryStore {
            self.handler.with_store(|store| Ok(store.clone())).unwrap()
        }
        fn core_create(&self) -> String {
            let bytes = self.store().with_principal("reserved:prefrontal").agent_mutation_with_id("agent.create", json!({"name":"Ada","role":"assistant","tag":"helper","request_key":"core-create"}), 700, Some(ID)).unwrap();
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            value["result"]["agent"]["agent_id"]
                .as_str()
                .unwrap()
                .into()
        }
    }
    impl Drop for Served {
        fn drop(&mut self) {
            self.handler.store.lock().unwrap().take();
            std::fs::remove_dir_all(&self.root).unwrap();
        }
    }
    #[async_trait::async_trait]
    impl CliCaller for Served {
        async fn call(
            &self,
            method: &str,
            params: Value,
            options: subc_client_rs::CallOptions,
        ) -> Result<Value, CallFailure> {
            self.calls.lock().unwrap().push(method.into());
            assert_eq!(
                options.timeout,
                if agent_write(method) {
                    Duration::from_secs(300)
                } else {
                    subc_client_rs::CallOptions::default().timeout
                }
            );
            let lose = if agent_write(method) {
                self.lose.swap(0, Ordering::SeqCst)
            } else {
                0
            };
            if lose == 2 {
                return Err(CallFailure::Unknown(
                    "transport timeout: the write outcome is unknown".into(),
                ));
            }
            let outcome = self
                .handler
                .handle_served_request(
                    &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                    (91, 1),
                )
                .await;
            if lose == 1 {
                assert!(matches!(outcome, HandlerOutcome::Response(_)));
                return Err(CallFailure::Unknown(
                    "transport timeout: the write outcome is unknown".into(),
                ));
            }
            match outcome {
                HandlerOutcome::Response(body) => {
                    Ok(unwrap_result(serde_json::from_slice(&body).unwrap()).unwrap())
                }
                HandlerOutcome::Error { code, message }
                | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
                    Err(CallFailure::Refused { code, message })
                }
                _ => panic!("unexpected streamed reply"),
            }
        }
    }

    #[test]
    fn removed_hiring_cap_is_not_an_agents_command() {
        assert!(build(&command(&["hire-cap", "P", "0"])).is_err());
        assert!(!usage(Face::Agents).contains("hire-cap"));
    }

    #[tokio::test]
    async fn agents_create_reaches_confirming_handler() {
        let confirm = Arc::new(Confirm(AtomicUsize::new(0)));
        let served = Served::new(Some(confirm.clone()));
        let value = execute(
            &served,
            &["create", "Ada", "--role", "assistant", "--tag", "helper"],
        )
        .await
        .unwrap();
        assert_eq!(value["agent"]["name"], "Ada");
        assert_eq!(confirm.0.load(Ordering::SeqCst), 1);
        let listed = execute(&served, &["list"]).await.unwrap();
        assert_eq!(listed["agents"].as_array().unwrap().len(), 1);
        assert_eq!(listed["agents"][0]["agent_id"], value["agent"]["agent_id"]);
    }

    #[tokio::test]
    async fn agents_create_unsupported_refuses_with_one_line_explanation() {
        let served = Served::new(None);
        let before = served.store().generation().unwrap();
        let error = execute(
            &served,
            &["create", "Ada", "--role", "assistant", "--tag", "helper"],
        )
        .await
        .unwrap_err();
        assert_eq!(
            error,
            (
                EXIT_REFUSED,
                "operator_presence_unavailable: This computer's daemon can't ask you to verify it's you."
                    .into()
            )
        );
        assert_eq!(error.1.lines().count(), 1);
        assert_eq!(served.store().generation().unwrap(), before);
        assert!(execute(&served, &["list"]).await.unwrap()["agents"]
            .as_array()
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn agents_timeout_retry_uses_resolved_id_and_replays_without_resolution_or_prompt() {
        for landed in [true, false] {
            let confirm = Arc::new(Confirm(AtomicUsize::new(0)));
            let served = Served::new(Some(confirm.clone()));
            assert_eq!(served.core_create(), ID);
            served
                .lose
                .store(if landed { 1 } else { 2 }, Ordering::SeqCst);
            let error = execute(
                &served,
                &["rename", "Ada", "Grace", "--request-key", "retry-key"],
            )
            .await
            .unwrap_err();
            assert_eq!(error.0, EXIT_TRANSPORT);
            assert!(error
                .1
                .starts_with("transport timeout: the write outcome is unknown"));
            let prefix = if cfg!(windows) {
                "retry (pwsh): ck agents "
            } else {
                "retry: ck agents "
            };
            let retry = error.1.split_once(prefix).unwrap().1;
            let expected = if cfg!(windows) {
                format!("'rename' '{ID}' 'Grace' '--request-key' 'retry-key'")
            } else {
                format!("rename {ID} Grace --request-key retry-key")
            };
            assert_eq!(retry, expected);
            let count = confirm.0.load(Ordering::SeqCst);
            assert_eq!(count, usize::from(landed));
            served.calls.lock().unwrap().clear();
            let retry_words: Vec<_> = retry
                .split_whitespace()
                .map(|word| {
                    if cfg!(windows) {
                        word.trim_matches('\'')
                    } else {
                        word
                    }
                })
                .collect();
            let value = execute(&served, &retry_words).await.unwrap();
            assert_eq!(value["agent"]["name"], "Grace");
            assert_eq!(*served.calls.lock().unwrap(), vec!["agent.rename"]);
            assert_eq!(confirm.0.load(Ordering::SeqCst), 1);
            let named = execute(&served, &["show", "Grace"]).await.unwrap();
            assert_eq!(named["agent_id"], ID);
        }
    }

    #[tokio::test]
    async fn agents_uncertain_retry_preserves_supervisor_ids_flags_and_shell_quoting() {
        let script = Script::new(vec![
            Ok(json!({"agent_id":ID})),
            Err(CallFailure::Refused {
                code: "engram_outcome_unknown".into(),
                message: "append outcome unknown".into(),
            }),
        ]);
        let error = execute(
            &script,
            &[
                "create",
                "O'Neil",
                "--role",
                "hiree",
                "--tag",
                "quoted tag",
                "--project",
                "P",
                "--workspace",
                "W",
                "--supervisor",
                "Boss",
                "--request-key",
                "key",
                "--subc",
                "/tmp/conn.json",
                "--json",
            ],
        )
        .await
        .unwrap_err();
        assert_eq!(error.0, EXIT_REFUSED);
        let expected = if cfg!(windows) {
            format!("retry (pwsh): ck agents 'create' 'O''Neil' '--role' 'hiree' '--tag' 'quoted tag' '--project' 'P' '--workspace' 'W' '--supervisor' '{ID}' '--request-key' 'key' '--subc' '/tmp/conn.json' '--json'")
        } else {
            format!("retry: ck agents create 'O'\\''Neil' --role hiree --tag 'quoted tag' --project P --workspace W --supervisor {ID} --request-key key --subc /tmp/conn.json --json")
        };
        assert!(error.1.contains(&expected), "{}", error.1);
        assert_eq!(script.calls()[1].1["supervisor_agent_id"], ID);
        for code in [
            "operator_declined",
            "operator_presence_unavailable",
            "operator_confirmation_busy",
            "operator_approval_stale",
            "operator_summary_too_long",
            "authority_not_cut_over",
        ] {
            let (_, message) = CallFailure::Refused {
                code: code.into(),
                message: String::new(),
            }
            .display();
            assert!(message.starts_with(code));
            assert_eq!(message.lines().count(), 1);
            assert!(message.len() > code.len() + 2);
        }
    }

    #[tokio::test]
    async fn agents_move_without_a_target_folder_prints_a_sentence_and_json_keeps_detail() {
        for (code, message, detail) in [
            (
                "project_not_checked_out",
                "Ada's project Field notes has no folder on Studio yet. Add one on Studio with: ck projects add-root pj-field <folder>",
                json!({"project_id":"pj-field","project_name":"Field notes","peer":"02".repeat(16),"peer_name":"Studio"}),
            ),
            (
                "workspace_not_checked_out",
                "Ada's workspace Field notes has no folder on Studio yet. Set one on Studio with: ck workspaces root wk-field <folder>",
                json!({"workspace_id":"wk-field","workspace_name":"Field notes","peer":"02".repeat(16),"peer_name":"Studio"}),
            ),
            (
                "receiver_format_unsupported",
                "Willow has an older version of Automations. Update CortexKit on Willow, then move fern-shop again.",
                json!({"module":"basal","ref_kind":"agent","format":"basal-flows/2"}),
            ),
        ] {
            for (flags, expected) in [
                (vec![], format!("{code}: {message}")),
                (
                    vec!["--json"],
                    format!("{code}: {message}\n  detail: {detail}"),
                ),
            ] {
                let script = Script::new(vec![
                    Ok(json!({"agent_id":ID})),
                    Err(call_failure(subc_client_rs::CallError::Module(
                        subc_protocol::ErrorBody::new(code, message).with_detail(detail.clone()),
                    ))),
                ]);
                let mut args = vec!["move", "Ada", "--to", "Studio"];
                args.extend(flags);
                assert_eq!(
                    execute(&script, &args).await.unwrap_err(),
                    (EXIT_REFUSED, expected)
                );
            }
        }
    }

    #[test]
    fn cli_folder_access_refusals_use_friendly_text_and_keep_json_codes() {
        for (code, message, plain) in [
            (
                "folder_access_pending",
                "Waiting for permission to access this folder. Allow access in the macOS prompt, then try again.",
                "Waiting for permission to access this folder. Allow access in the macOS prompt, then try again.",
            ),
            (
                "hub_sql_timeout",
                "precheck_operator_confirmation deadline expired; retry to observe committed state",
                "Agents and Projects is temporarily busy; try again in a moment.",
            ),
        ] {
            let refusal = || CallFailure::Refused { code: code.into(), message: message.into() };
            assert_eq!(refusal().display(), (EXIT_REFUSED, plain.into()));
            assert_eq!(refusal().display_json(), (EXIT_REFUSED, format!("{code}: {message}")));
        }
    }

    #[test]
    fn cli_confirmation_unavailable_fallback_covers_no_answer() {
        assert_eq!(
            CallFailure::Refused {
                code: "operator_presence_unavailable".into(),
                message: String::new(),
            }
            .display(),
            (
                EXIT_REFUSED,
                "operator_presence_unavailable: Not changed. Verifying it's you didn't complete."
                    .into(),
            )
        );
    }
}

#[cfg(test)]
mod cli_transport_tests {
    use super::*;
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{
        authenticate_server, generate_daemon_id, generate_key, read_frame, write_atomic,
        write_frame, ConnectionInfo, Endpoint, SCHEMA_VERSION,
    };

    // The client tells a timeout from a closed route by the error's typed
    // cause, which only the subc client library can set. So this test makes a
    // real library call; an error built by hand from a string would not
    // exercise that classification.
    #[tokio::test]
    async fn agents_sdk_timeout_is_unknown_and_daemon_route_closure_is_distinct() {
        for close_route in [false, true] {
            let (root, _) = crate::tests::scratch_descriptor("cli-transport");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let info = ConnectionInfo {
                schema: SCHEMA_VERSION,
                wire_version: None,
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port: listener.local_addr().unwrap().port(),
                }],
                key: generate_key().unwrap(),
                daemon_id: generate_daemon_id().unwrap(),
                pid: std::process::id(),
                // The SDK only sends project-free binds to compatible daemon versions.
                daemon_ver: "0.39.0".into(),
            };
            let path = root.join("connection.json");
            write_atomic(&path, &info).unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                authenticate_server(
                    &mut stream,
                    &info.key,
                    &info.daemon_id,
                    &info.daemon_ver,
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
                while let Some(frame) = read_frame(&mut stream).await.unwrap() {
                    let (ty, body) = if frame.header.ty == FrameType::Ping {
                        (FrameType::Pong, vec![])
                    } else if frame.header.ty == FrameType::Request && frame.header.channel == 0 {
                        let request: Value = serde_json::from_slice(&frame.body).unwrap();
                        // The SDK asks the daemon what it supports before its
                        // first route.open. A real daemon answers at once; an
                        // unanswered probe would spend this test's short call
                        // deadline before the request is ever sent.
                        let reply = if request["op"] == "server.describe" {
                            Some(
                                json!({"op":"server.describe","protocol_ver":2,"subc_ops":[],"capabilities":[],"connected_clients":1}),
                            )
                        } else {
                            None
                        };
                        if let Some(reply) = reply {
                            let reply = Frame::build_with_version(
                                frame.header.ver,
                                FrameType::Response,
                                Flags::new(false, Priority::Interactive, false),
                                frame.header.channel,
                                frame.header.epoch,
                                frame.header.corr,
                                serde_json::to_vec(&reply).unwrap(),
                            )
                            .unwrap();
                            write_frame(&mut stream, &reply).await.unwrap();
                            continue;
                        }
                        if request["op"] != "route.open" {
                            continue;
                        }
                        let identity = request["identity"].as_object().unwrap();
                        assert_eq!(identity["harness"], "ck-entorhinal");
                        assert_eq!(identity["session"], "operator");
                        assert!(!identity.contains_key("project_root"));
                        assert!(!identity.contains_key("project_id"));
                        (
                            FrameType::Response,
                            serde_json::to_vec(
                                &json!({"op":"route.open","route_channel":41,"route_epoch":1}),
                            )
                            .unwrap(),
                        )
                    } else if frame.header.ty == FrameType::Request && close_route {
                        (FrameType::Goodbye, vec![])
                    } else {
                        continue;
                    };
                    let reply = Frame::build_with_version(
                        frame.header.ver,
                        ty,
                        Flags::new(false, Priority::Interactive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        body,
                    )
                    .unwrap();
                    write_frame(&mut stream, &reply).await.unwrap();
                }
            });
            let consumer = subc_client_rs::SubcConsumer::connect(
                &path,
                subc_client_rs::ConsumerOptions::default(),
            )
            .await
            .unwrap();
            let error = tokio::time::timeout(
                Duration::from_secs(10),
                CliCaller::call(
                    &ConsumerCaller {
                        consumer: &consumer,
                    },
                    "agent.dispose",
                    json!({"agent_id":"agent_01234567","request_key":"key"}),
                    subc_client_rs::CallOptions {
                        // After a closed route the client still waits briefly for
                        // proof that the request was not sent.
                        timeout: Duration::from_millis(if close_route { 5_000 } else { 100 }),
                        ..subc_client_rs::CallOptions::default()
                    },
                ),
            )
            .await
            .expect("transport test hung")
            .unwrap_err();
            if close_route {
                assert!(matches!(error, CallFailure::Transport(_)));
                assert!(error
                    .display()
                    .1
                    .starts_with("daemon reported route closure:"));
            } else {
                assert!(
                    matches!(error, CallFailure::Unknown(_)),
                    "expected an unknown outcome, got {:?}",
                    error.display()
                );
                assert_eq!(
                    error.display(),
                    (
                        EXIT_TRANSPORT,
                        "transport timeout: the write outcome is unknown".into()
                    )
                );
            }
            consumer.close().await;
            server.abort();
            let _ = server.await;
            std::fs::remove_dir_all(root).unwrap();
        }
    }
}

#[cfg(test)]
mod launch_path_tests {
    use super::*;

    #[test]
    fn relocate_root_cli_keeps_paths_for_retry_and_sends_all_flags() {
        let args = [
            "relocate",
            "pj-0123456789abcdef",
            "orchard/./",
            "orchard-2027",
            "--confirm-token",
            "rel1:test",
            "--expected-revision",
            "rev1:1:00000000000000000000000000000001",
            "--request-key",
            "retry-1",
            "--json",
        ]
        .map(str::to_owned);
        let Invocation::Command(command) = parse(Face::Projects, &args) else {
            panic!("expected a relocation command")
        };
        let (method, payload) = build_at(&command, "/work").unwrap();
        assert!(command.json);
        assert_eq!(method, "project.relocate_root");
        assert_eq!(
            payload,
            json!({
                "projectId":"pj-0123456789abcdef", "fromRoot":Path::new("/work").join("orchard/./"),
                "toRoot":Path::new("/work").join("orchard-2027"), "confirmToken":"rel1:test",
                "expectedRegistrationRevision":"rev1:1:00000000000000000000000000000001", "requestKey":"retry-1",
            })
        );
        assert!(may_ask_operator(&method, &payload));
        let Invocation::Report(help) = parse(Face::Projects, &["relocate".into(), "--help".into()])
        else {
            panic!("expected relocation help")
        };
        for flag in [
            "--confirm-token",
            "--expected-revision",
            "--request-key",
            "--json",
        ] {
            assert!(help.contains(flag), "missing {flag}: {help}");
        }
    }

    fn command(face: Face, verb: &str, args: &[&str]) -> Command {
        Command {
            face,
            verb: verb.into(),
            args: args.iter().map(|arg| (*arg).into()).collect(),
            connection: None,
            json: false,
            show_source: false,
        }
    }

    #[test]
    fn every_windows_path_class_is_classified_on_every_os() {
        for input in ["C:", "C:repo"] {
            assert_eq!(path_class(input), PathClass::DriveRelative, "{input}");
        }
        for input in ["\\", "\\repo", "/repo"] {
            assert_eq!(path_class(input), PathClass::RootedNoDrive, "{input}");
        }
        for input in [
            "repo",
            "C:\\repo",
            "C:/repo",
            "\\\\server\\share\\repo",
            "//server/share/repo",
            "\\\\?\\C:\\repo",
            "1:repo",
            "",
            "\\/repo",
        ] {
            assert_eq!(path_class(input), PathClass::Ordinary, "{input}");
        }
    }

    #[test]
    fn face_mapping_accepts_paths_case_and_one_exe_suffix() {
        for (stem, expected) in [
            ("projects", Face::Projects),
            ("workspaces", Face::Workspaces),
            ("agents", Face::Agents),
            ("roles", Face::Roles),
            ("entorhinal", Face::Entorhinal),
        ] {
            for name in [
                format!("ck-{stem}"),
                format!("ckdev-{stem}"),
                format!("/usr/local/bin/ck-{stem}"),
                format!("C:\\tools\\ckdev-{stem}.exe"),
                format!("CKDEV-{}.EXE", stem.to_ascii_uppercase()),
            ] {
                assert_eq!(face_from_argv0(Some(&name)), expected, "{name}");
            }
        }
        assert_eq!(
            face_from_argv0(Some("ck-projects.exe.exe")),
            Face::Entorhinal
        );
        assert_eq!(face_from_argv0(Some("ck-projects.other")), Face::Entorhinal);
    }

    #[test]
    fn move_root_cli_requires_explicit_destination_and_checks_cwd() {
        let (dir, _) = crate::tests::scratch_descriptor("move-cli-path");
        let cwd = dir.to_str().unwrap();
        let args = ["move-root", "missing", "--to-new-project", "Separated"].map(str::to_string);
        let Invocation::Command(cmd) = parse(Face::Projects, &args) else {
            panic!("move-root must parse as an operator command");
        };
        let (method, params) = build_at(&cmd, cwd).unwrap();
        assert_eq!(method, "move_root_to_new_project");
        assert_eq!(
            params["root"],
            entorhinal_core::RegistryStore::canonical_query_path(&dir.join("missing"))
                .unwrap()
                .0
        );
        assert_eq!(params["name"], "Separated");
        assert!(params["fromProjectId"].is_null());
        for args in [
            vec![],
            vec!["."],
            vec![".", "--to-new-project"],
            vec![".", "--to-new-project", "Name", "extra"],
            vec![".", "--unknown", "Name"],
        ] {
            assert!(build_at(&command(Face::Projects, "move-root", &args), cwd).is_err());
        }
        let mut stderr = Vec::new();
        assert_eq!(
            run_with_directory(
                cmd,
                || Err(std::io::Error::other("injected cwd failure")),
                &mut stderr
            ),
            ExitCode::from(EXIT_REFUSED)
        );
        assert_eq!(
            String::from_utf8(stderr).unwrap(),
            "cwd_unreadable: injected cwd failure\n"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cwd_read_failure_refuses_before_dialing() {
        let mut stderr = Vec::new();
        let mut command = command(Face::Projects, "list", &[]);
        let (dir, _) = crate::tests::scratch_descriptor("cli-cwd-failure");
        command.connection = Some(dir.join("absent.json"));
        let exit = run_with_directory(
            command,
            || Err(std::io::Error::other("injected cwd failure")),
            &mut stderr,
        );
        assert_eq!(exit, ExitCode::from(EXIT_REFUSED));
        assert_eq!(
            String::from_utf8(stderr).unwrap(),
            "cwd_unreadable: injected cwd failure\n"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn all_mutations_use_core_paths_and_refuse_missing_directories() {
        let (dir, _) = crate::tests::scratch_descriptor("cli-paths");
        let root = dir.to_str().unwrap();
        let expected = entorhinal_core::RegistryStore::canonical_mutation_root(root).unwrap();
        for (face, verb, args, field) in [
            (Face::Projects, "register", vec!["name", root], "roots"),
            (Face::Projects, "add-root", vec!["p1", root], "root"),
            (Face::Projects, "refresh-key", vec![root], "root"),
            (Face::Projects, "attach", vec![root, "--yes"], "path"),
            (Face::Workspaces, "set-root", vec!["w1", root], "root"),
        ] {
            let params = build(&command(face, verb, &args)).unwrap().1;
            let sent = if field == "roots" {
                &params[field][0]
            } else {
                &params[field]
            };
            assert_eq!(sent, &json!(expected));
            let missing = dir.join("missing");
            let missing = missing.to_str().unwrap();
            let args: Vec<_> = args
                .iter()
                .map(|arg| if *arg == root { missing } else { *arg })
                .collect();
            let mut stderr = Vec::new();
            let mut missing_command = command(face, verb, &args);
            missing_command.connection = Some(dir.join("absent.json"));
            assert_eq!(
                run_with_directory(missing_command, std::env::current_dir, &mut stderr),
                ExitCode::from(EXIT_REFUSED)
            );
            assert!(String::from_utf8(stderr).unwrap().contains(missing));
        }
        #[cfg(unix)]
        for name in ["C:repo", "\\repo"] {
            std::fs::create_dir(dir.join(name)).unwrap();
            assert_eq!(
                cli_path(name, root, true).unwrap(),
                entorhinal_core::RegistryStore::canonical_mutation_root(
                    dir.join(name).to_str().unwrap()
                )
                .unwrap()
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn default_connect_failure_preserves_sdk_display() {
        let (dir, _) = crate::tests::scratch_descriptor("discovery-display");
        let error = subc_client_rs::SubcConsumer::connect(
            &dir.join("absent.json"),
            subc_client_rs::ConsumerOptions::default(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(connect_failure(None, &error), format!("connect: {error}"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn non_unicode_canonical_paths_are_refused() {
        use std::os::unix::ffi::OsStringExt;
        let (dir, _) = crate::tests::scratch_descriptor("cli-non-unicode");
        let invalid = dir.join(std::ffi::OsString::from_vec(vec![0xff]));
        // Linux filesystems store names as raw bytes, so this only fails when
        // the setup itself is broken; that must fail the test, not skip it.
        std::fs::create_dir(&invalid)
            .unwrap_or_else(|error| panic!("creating a non-UTF-8 directory failed: {error}"));
        let alias = dir.join("alias");
        std::os::unix::fs::symlink(&invalid, &alias).unwrap();
        let raw = alias.to_str().unwrap();
        assert!(cli_path(raw, "/", true)
            .unwrap_err()
            .contains("path_not_unicode"));
        assert!(cli_path(raw, "/", false)
            .unwrap_err()
            .contains("path_not_unicode"));
        assert!(
            cli_path(alias.join("missing").to_str().unwrap(), "/", false)
                .unwrap_err()
                .contains("path_not_unicode")
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    // The working directory is injected, so no non-UTF-8 name is created on
    // disk and this case runs on every Unix, not only Linux.
    #[cfg(unix)]
    #[test]
    fn non_unicode_cwd_is_refused() {
        use std::os::unix::ffi::OsStringExt;
        fn invalid_cwd() -> std::io::Result<PathBuf> {
            Ok(PathBuf::from(std::ffi::OsString::from_vec(vec![
                b'/', 0xff,
            ])))
        }
        let mut stderr = Vec::new();
        assert_eq!(
            run_with_directory(
                command(Face::Projects, "list", &[]),
                invalid_cwd,
                &mut stderr
            ),
            ExitCode::from(EXIT_REFUSED)
        );
        assert!(String::from_utf8(stderr)
            .unwrap()
            .contains("path_not_unicode"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_call_site_refuses_ambiguous_but_not_unc_paths() {
        for (value, class) in [
            ("C:", "drive-relative"),
            ("C:repo", "drive-relative"),
            ("\\", "rooted-no-drive"),
            ("\\repo", "rooted-no-drive"),
            ("/repo", "rooted-no-drive"),
        ] {
            let error = cli_path(value, "C:\\scratch", true).unwrap_err();
            assert!(error.contains(class));
            assert_eq!(build_failure_exit(&error), EXIT_USAGE);
        }
        let error = cli_path("\\\\server\\share\\absent", "C:\\scratch", true).unwrap_err();
        assert!(!error.contains("rooted-no-drive"));
    }
}

#[cfg(test)]
mod role_tests {
    use super::*;
    use std::sync::Mutex;
    #[derive(Default)]
    struct Caller {
        calls: Mutex<Vec<(String, Value, Duration)>>,
    }
    #[async_trait::async_trait]
    impl CliCaller for Caller {
        async fn call(
            &self,
            method: &str,
            params: Value,
            options: subc_client_rs::CallOptions,
        ) -> Result<Value, CallFailure> {
            self.calls
                .lock()
                .unwrap()
                .push((method.into(), params, options.timeout));
            Ok(if method == "role.read" {
                json!({"role":"x","known":true,"epoch":7})
            } else {
                json!({"epoch":8,"held_here":true})
            })
        }
    }
    fn command(args: &[&str]) -> Command {
        match parse(
            Face::Roles,
            &args.iter().map(|s| (*s).into()).collect::<Vec<_>>(),
        ) {
            Invocation::Command(command) => command,
            _ => panic!("expected command"),
        }
    }
    #[test]
    fn roles_cli_read_accepts_lease_role_names() {
        for role in ["dreamer.global", "dreamer.pj-16a17c32f5e0199b"] {
            assert_eq!(
                build(&command(&["read", role])).unwrap(),
                ("role.read".into(), json!({"role":role}))
            );
        }
        assert!(build(&command(&["read", "dreamer..global"])).is_err());
    }

    #[tokio::test]
    async fn roles_cli_reads_and_takes_with_cached_epoch_and_fresh_id() {
        let caller = Caller::default();
        let read = command(&["read", "x"]);
        let (method, params) = build(&read).unwrap();
        assert_eq!(
            (method.as_str(), params.clone()),
            ("role.read", json!({"role":"x"}))
        );
        execute_roles(&caller, &method, params).await.unwrap();
        let take = command(&["take", "x", "--reason", "run coordinator"]);
        let (method, params) = build(&take).unwrap();
        let first_id = params["request_id"].as_str().unwrap().to_owned();
        assert_eq!(first_id.len(), 32);
        assert!(first_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        assert_ne!(build(&take).unwrap().1["request_id"], first_id);
        assert_eq!(
            execute_roles(&caller, &method, params).await.unwrap(),
            json!({"epoch":8,"held_here":true})
        );
        let calls = caller.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(),
            ["role.read", "role.read", "role.take"]
        );
        assert_eq!(
            calls[2].1,
            json!({"role":"x","expected_epoch":7,"reason":"run coordinator","request_id":first_id})
        );
        assert_eq!(calls[2].2, Duration::from_secs(300));
        let (no_reason_method, no_reason_params) =
            build(&command(&["take", "watch.github"])).unwrap();
        assert_eq!(no_reason_method, "role.take");
        assert_eq!(no_reason_params["role"], "watch.github");
        assert_eq!(no_reason_params["reason"], "");
        assert_eq!(no_reason_params["request_id"].as_str().unwrap().len(), 32);
        for args in [
            ["take", "x", "--reason", "why", "extra"].as_slice(),
            ["take", "X"].as_slice(),
            ["read", "X"].as_slice(),
            ["read", "x", "extra"].as_slice(),
        ] {
            assert!(build(&command(args)).is_err());
        }
        assert!(matches!(
            parse(Face::Roles, &["take".into(), "x".into(), "--reason".into()]),
            Invocation::Refuse(_)
        ));
        assert!(matches!(
            parse(Face::Roles, &["--reason".into()]),
            Invocation::Refuse(_)
        ));
        assert!(matches!(parse(Face::Roles, &[]), Invocation::Report(_)));
        assert!(
            matches!(parse(Face::Roles,&["--ck-domain".into()]),Invocation::Report(text) if text.starts_with("ck roles"))
        );
    }
}

#[cfg(test)]
mod catalog_publish_cli_tests {
    use super::*;
    #[test]
    fn seed_file_is_canonical_and_requires_one_path() {
        let (root, _) = crate::tests::scratch_descriptor("seed-cli");
        std::fs::write(root.join("starter.tar"), b"fixture").unwrap();
        let Invocation::Command(command) =
            parse(Face::Catalog, &["seed".into(), "starter.tar".into()])
        else {
            panic!("expected seed command");
        };
        let (method, params) = build_at(&command, root.to_str().unwrap()).unwrap();
        assert_eq!(method, crate::catalog_seed::SEED);
        assert_eq!(
            placement_call_options(&method).timeout,
            Duration::from_secs(120)
        );
        assert_eq!(
            params["bundle_file"],
            crate::tests::canonical_test_path(root.join("starter.tar"))
                .to_str()
                .unwrap()
        );
        for args in [
            vec!["seed".into()],
            vec!["seed".into(), "a".into(), "b".into()],
        ] {
            match parse(Face::Catalog, &args) {
                Invocation::Command(command) => {
                    assert!(build_at(&command, root.to_str().unwrap()).is_err())
                }
                Invocation::Refuse(_) => {}
                _ => panic!("expected seed refusal"),
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn publish_path_is_shared_canonical_and_flags_are_closed() {
        let (root, _) = crate::tests::scratch_descriptor("publish-cli");
        let arguments = [
            "publish",
            ".",
            "--registry",
            "https://registry.example",
            "--scope",
            "@example",
        ]
        .map(String::from);
        let Invocation::Command(command) = parse(Face::Catalog, &arguments) else {
            panic!("expected command");
        };
        let (_, params) = build_at(&command, root.to_str().unwrap()).unwrap();
        assert_eq!(
            params["package_dir"],
            entorhinal_core::RegistryStore::canonical_mutation_root(root.to_str().unwrap())
                .unwrap()
        );
        for tail in [
            vec!["--scope", "@example", "--scope", "@example"],
            vec!["--registry", "https://registry.example", "--default", "x"],
            vec![
                "--registry",
                "https://registry.example",
                "--scope",
                "@example",
                "--json",
            ],
        ] {
            let args = [vec!["publish", root.to_str().unwrap()], tail]
                .concat()
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>();
            match parse(Face::Catalog, &args) {
                Invocation::Command(command) => {
                    assert!(build_at(&command, root.to_str().unwrap()).is_err())
                }
                Invocation::Refuse(_) => {}
                _ => panic!("expected refusal"),
            }
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn single_folder_approve_refusal_adds_rebind_hint_for_replaced_and_unbound_roots() {
        let replaced = subc_protocol::ErrorBody {
            code: "root_not_bound".into(),
            message: r"C:\Users\Demo\my project is replaced; nothing is approved".into(),
            detail: None,
        };
        let (code, text) = management_call_failure_for(
            "approve_project",
            &json!({"canonicalRoot": r"C:\Users\Demo\my project"}),
            subc_client_rs::CallError::Module(replaced),
        );
        assert_eq!(code, EXIT_REFUSED);
        assert_eq!(
            text,
            r#"root_not_bound: C:\Users\Demo\my project is replaced; nothing is approved; run ck projects rebind "C:\Users\Demo\my project" and then approve it again"#
        );

        let unbound = subc_protocol::ErrorBody {
            code: "root_not_bound".into(),
            message: "/tmp/demo is not bound; nothing is approved".into(),
            detail: None,
        };
        let (_, text) = management_call_failure_for(
            "approve_root",
            &json!({"root": "/tmp/demo"}),
            subc_client_rs::CallError::Module(unbound),
        );
        assert_eq!(
            text,
            "root_not_bound: /tmp/demo is not bound; nothing is approved; run ck projects rebind \"/tmp/demo\" and then approve it again"
        );

        // Missing-folder and non-approve refusals keep their original wording.
        let missing = subc_protocol::ErrorBody {
            code: "root_not_bound".into(),
            message: "/tmp/demo: the project folder does not exist; nothing is approved".into(),
            detail: Some(json!({"reason": "folder_missing"})),
        };
        let (_, text) = management_call_failure_for(
            "approve_project",
            &json!({"canonicalRoot": "/tmp/demo"}),
            subc_client_rs::CallError::Module(missing),
        );
        assert_eq!(
            text,
            "root_not_bound: /tmp/demo: the project folder does not exist; nothing is approved"
        );

        let other = subc_protocol::ErrorBody {
            code: "root_not_bound".into(),
            message: "/tmp/demo is replaced; nothing is approved".into(),
            detail: None,
        };
        let (_, text) = management_call_failure_for(
            "trust",
            &json!({"canonicalRoot": "/tmp/demo"}),
            subc_client_rs::CallError::Module(other),
        );
        assert_eq!(
            text,
            "root_not_bound: /tmp/demo is replaced; nothing is approved"
        );
    }
}
