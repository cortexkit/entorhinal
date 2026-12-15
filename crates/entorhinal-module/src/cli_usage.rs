use std::fmt::Write as _;

#[derive(Clone, Copy)]
struct Form {
    args: &'static str,
    face_gap: &'static str,
    description: &'static str,
}

const fn form(args: &'static str, face_gap: &'static str, description: &'static str) -> Form {
    Form {
        args,
        face_gap,
        description,
    }
}

pub(super) struct Verb {
    // Alternative spellings on one row, such as `pack show|clear`, share a synopsis.
    names: &'static str,
    alias: Option<&'static str>,
    form: Form,
    alternatives: &'static [Form],
    pub(super) children: &'static [Verb],
    pub(super) json: bool,
}

const fn verb(
    names: &'static str,
    args: &'static str,
    face_gap: &'static str,
    description: &'static str,
) -> Verb {
    Verb {
        names,
        alias: None,
        form: form(args, face_gap, description),
        alternatives: &[],
        children: &[],
        json: true,
    }
}

const fn group(name: &'static str, description: &'static str, children: &'static [Verb]) -> Verb {
    Verb {
        children,
        ..verb(name, "", "", description)
    }
}

impl Verb {
    const fn alias(self, alias: &'static str) -> Self {
        Self {
            alias: Some(alias),
            ..self
        }
    }

    const fn alternatives(self, alternatives: &'static [Form]) -> Self {
        Self {
            alternatives,
            ..self
        }
    }

    const fn without_json(self) -> Self {
        Self {
            json: false,
            ..self
        }
    }

    pub(super) fn spellings(&self) -> impl Iterator<Item = &str> {
        self.names.split('|').chain(self.alias)
    }

    fn forms(&self) -> impl Iterator<Item = &Form> {
        std::iter::once(&self.form).chain(self.alternatives)
    }

    fn face_rows(&self, out: &mut String, prefix: &str) {
        if !self.children.is_empty() {
            let prefix = format!("{prefix}{} ", self.names);
            for child in self.children {
                child.face_rows(out, &prefix);
            }
            return;
        }
        for form in self.forms() {
            let _ = write!(out, "  {prefix}{}", self.names);
            if !form.args.is_empty() {
                let _ = write!(out, " {}", form.args);
            }
            if let Some(alias) = self.alias {
                let _ = write!(out, "  (also {alias})");
            }
            if !form.face_gap.is_empty() {
                out.push_str(form.face_gap);
                if self.names.contains('|') {
                    let _ = write!(out, "{} ", self.names.replace('|', " or "));
                }
                out.push_str(form.description);
            }
            out.push('\n');
        }
    }

    fn synopsis(&self, out: &mut String, prefix: &str, name: &str) {
        if self.children.is_empty() {
            for (index, form) in self.forms().enumerate() {
                let indent = if index == 0 { "usage: " } else { "       " };
                let _ = write!(out, "{indent}{prefix} {name}");
                for arg in form.args.split_whitespace() {
                    let _ = write!(out, " {arg}");
                }
                out.push('\n');
            }
        } else {
            let names = self
                .children
                .iter()
                .map(|child| child.names)
                .collect::<Vec<_>>()
                .join("|");
            let _ = writeln!(out, "usage: {prefix} {name} <{names}> [args]");
        }
    }

    pub(super) fn usage(&self, prefix: &str, name: &str, request_key: Option<&str>) -> String {
        let mut out = String::new();
        self.synopsis(&mut out, prefix, name);
        out.push('\n');
        if self.names.contains('|') {
            let _ = write!(out, "{name} ");
        }
        let description = self
            .form
            .description
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let _ = writeln!(out, "{description}\n");
        if !self.children.is_empty() {
            for child in self.children {
                child.face_rows(&mut out, "");
            }
            out.push('\n');
        }
        if let Some(note) = request_key {
            let _ = writeln!(
                out,
                "  --request-key <key>  reuse a write's key for a safe retry{note}"
            );
        }
        out.push_str("  --subc <path>        daemon connection file; defaults to discovery\n");
        if self.children.is_empty() && self.json
            || !self.children.is_empty() && self.children.iter().all(|child| child.json)
        {
            out.push_str("  --json               raw response instead of the rendered form\n");
        } else if self.children.iter().any(|child| child.json) {
            let names = self
                .children
                .iter()
                .filter(|child| child.json)
                .map(|child| child.names)
                .collect::<Vec<_>>()
                .join(", ");
            let _ = writeln!(
                out,
                "  --json               raw response (only for {names})"
            );
        }
        out.push_str("  -h, --help           show this usage\n  --version            show the binary version");
        out
    }
}

pub(super) fn lookup<'a>(verbs: &'a [Verb], name: &str) -> Option<&'a Verb> {
    verbs
        .iter()
        .find(|verb| verb.spellings().any(|spelling| spelling == name))
}

pub(super) fn face_rows(verbs: &[Verb]) -> String {
    let mut out = String::new();
    for verb in verbs {
        verb.face_rows(&mut out, "");
    }
    out
}

pub(super) fn catalog_usage(include_publish: bool) -> String {
    let [registry, seed, install, update, remove, status, publish, publish_release] = CATALOG;
    let mut out = "ck packages — package registries and computer installs\n\nusage: ck packages registry <verb> [--subc <connection file>] [--json]\n\n".to_owned();
    out.push_str(&face_rows(registry.children));
    out.push_str("\nRegistry writes require operator confirmation. Repin retains earlier keys; remove clears mappings and held state.\n\n");
    seed.face_rows(&mut out, "");
    out.push('\n');
    install.face_rows(&mut out, "ck packages ");
    update.face_rows(&mut out, "ck packages ");
    remove.face_rows(&mut out, "ck packages ");
    status.face_rows(&mut out, "ck packages ");
    out.push('\n');
    if include_publish {
        out.push('\n');
        publish.face_rows(&mut out, "ck packages ");
        publish_release.face_rows(&mut out, "ck packages ");
    }
    out
}

pub(super) const PROJECTS: &[Verb] = &[
    verb("list", "[workspace]", "        ", "projects, optionally scoped to one workspace"),
    verb("resolve", "<dir>", "           ", "which project owns a directory"),
    verb("register", "<name> <dir>", "   ", "register a project and approve its checkout after confirmation").alternatives(&[
        form("<name> --no-folder [--workspace <id>]", "\n                           ", "register a project without a folder, after confirmation"),
    ]),
    verb("domain", "<project-id> <@scope/name> | --clear", "\n                           ", "set or clear memory domain after operator confirmation"),
    group("kind", "inspect or change project kinds", &[
        verb("show", "<project-id>", "\n                           ", "show a project's recorded kind"),
        verb("set", "<project-id> <domain>", "\n                           ", "set a project kind after operator confirmation"),
        verb("clear", "<project-id>", "\n                           ", "clear a project kind after operator confirmation"),
        verb("list", "", "\n                           ", "list kinds from signed defaults and installed packs"),
        verb("seed", "<domain>", "\n                           ", "preview and set unset kinds after one operator confirmation"),
    ]),
    group("pack", "inspect or change the project's memory pack", &[
        verb("show|clear", "<project-id>", "\n                           ", "the recorded memory pack"),
        verb("set", "<project-id> <name[@version]>", "", "set a memory pack after operator confirmation"),
        verb("seed", "", "\n                           ", "verify and set a memory pack after operator confirmation"),
    ]),
    verb("remove", "<project>", "        ", "remove a project from the registry"),
    verb("add-root", "<project> <dir>", "\n                           ", "add and approve another checkout after confirmation"),
    verb("refresh-key", "<dir>", "        ", "fill a missing repository key, preserving approval"),
    verb("attach", "<path> [--project ID] [--label L] [--yes]", "\n                           ", "preview the matched project/key; --yes requests confirmation"),
    verb("remove-root", "<project> <dir>", "\n                          ", "remove one root from a project"),
    verb("move-root", "<dir> --to-new-project <name>", "\n                          ", "move a checkout and its key into a new project"),
    verb("rebind", "<dir>", "            ", "rebind a replaced checkout (approval still needed)"),
    verb("owned-remotes", "<root> <name>...", "\n                          ", "own exactly these remote names").alternatives(&[
        form("<root> --none", "\n                          ", "own no remote"),
        form("<root> --default", "\n                          ", "reset ownership to origin"),
    ]),
    verb("approve", "<dir> [<dir>...]", "\n                          ", "approve the named projects' roots with one confirmation"),
    verb("unapprove", "<dir>", "         ", "withdraw that approval"),
    verb("trust", "<dir>", "             ", "show each root's identity and approval"),
    verb("verify", "", "                  ", "check the store against its journal"),
    verb("placement-backfill", "", "      ", "share placement history once, after operator confirmation"),
    verb("adopt-store", "[--same-machine]", "\n                          ", "adopt a foreign store after operator confirmation"),
    group("log", "inspect or configure this machine's shared identity log", &[
        verb("status", "", "              ", "show local identity log state"),
        verb("name", "<display name>", " ", "set this member's shared display name"),
        verb("enable", "[--without-agents]", "\n                          ", "enable or join the shared log (operator only);\n                          skip agent import only when the fleet has no agents"),
    ]),
];

pub(super) const WORKSPACES: &[Verb] = &[
    verb(
        "list",
        "",
        "                    ",
        "workspaces known to the registry",
    ),
    verb(
        "assign",
        "<project-id> <workspace-id>",
        "\n                          ",
        "put a project in a workspace (moves it if already in another)",
    ),
    verb(
        "root",
        "<workspace> <directory>",
        "\n                          ",
        "set and approve the root with operator confirmation",
    )
    .alias("set-root"),
    verb(
        "clear-root",
        "<workspace>",
        "  ",
        "remove the recorded root",
    ),
    verb(
        "approve",
        "<workspace>",
        "     ",
        "approve its current root with operator confirmation",
    ),
    verb(
        "unapprove",
        "<workspace>",
        "   ",
        "revoke approval without clearing the root",
    ),
    group(
        "document",
        "read or edit an accepted workspace document",
        &[
            verb(
                "show",
                "<workspace> [--revision N]",
                "\n                           ",
                "read an accepted workspace document",
            ),
            verb(
                "set",
                "<workspace> [--charter-file PATH] [--document-file PATH] [--yes]",
                "\n                           ",
                "preview a unified diff; --yes accepts after operator confirmation",
            )
            .without_json(),
        ],
    ),
];

pub(super) const AGENTS: &[Verb] = &[
    verb("create", "<name> --role <assistant|workspace-head|head|hiree> --tag <text>\n                 [--project <id>] [--workspace <id>] [--supervisor <agent>]", "", "create an agent identity after operator confirmation"),
    verb("rename", "<agent> <new-name>", "", "rename an agent after operator confirmation"),
    verb("retire", "<agent> [<agent> …]", "", "retire one or more agents after operator confirmation"),
    verb("tag", "<agent> <text>", "", "change an agent's tag after operator confirmation"),
    verb("labels", "<agent> <label>...", "   ", "replace the whole label set").alternatives(&[
        form("<agent> --none", "      ", "clear the label set"),
    ]),
    verb("list", "[--project <id>] [--workspace <id>]", "", "list agent identities, optionally scoped to a project or workspace"),
    verb("show", "<agent>", "               ", "a live digest or a retired/merged identity"),
    verb("repair-workspaces", "[--yes]", "   ", "preview the correction; --yes asks for confirmation"),
    verb("avatars", "--manifest <file> [--replace] [--yes]", "\n                             ", "preview owner-minted avatars; --yes applies with operator confirmation"),
    verb("where", "<agent> [--refresh]", "  ", "cached checkout claim; optionally refresh first"),
    verb("take", "<agent>", "              ", "take residence from a removed computer with operator confirmation"),
    verb("move", "<agent> --to <machine>", "\n                             ", "move an idle agent to another named machine"),
    verb("moves", "", "                     ", "open moves and the last 32 finished moves"),
    verb("move-abort", "<cut_id>", "        ", "request cleanup before the irreversible boundary"),
    verb("lid-close-moves", "on|off", "     ", "allow or deny engram's lid-close moves"),
];

pub(super) const ROLES: &[Verb] = &[
    verb("read", "<role>", "", "read the cached claim for a role"),
    verb(
        "take",
        "<role> --reason <text>",
        "",
        "take a role after operator confirmation",
    ),
];

pub(super) const CATALOG: &[Verb; 8] = &[
    group("registry", "manage the machine's package registries", &[
        verb("add", "<url> (--scope <@scope>... | --default) [--root <root-id>:<64 hex>]...", "", "add a registry and pin its roots; omit roots only for the built-in registry"),
        verb("repin", "<url> --root <root-id>:<64 hex> [--root <root-id>:<64 hex>]...", "", "replace the registry's active root set after operator confirmation"),
        verb("remove", "<url>", "", "remove a registry and clear its mappings and held state after operator confirmation"),
        verb("list", "", "", "list the machine's configured package registries"),
    ]),
    verb("seed", "<bundle file>", "\n\n", "Seed verifies offline starter content and initial statuses only: no pins, grants or confirmation."),
    verb("install", "--computer <name>[@<version>]", "", "install a computer-wide package after operator confirmation; use the Alfonso app if the package needs choices"),
    verb("update", "--computer <name>@<version>", "", "update an installed package to an exact version after operator confirmation; use the Alfonso app if the package needs choices"),
    verb("remove", "(--computer <name> | --all <name>)", "", "remove a package after operator confirmation; --all lists and detaches its fleet uses"),
    verb("status", "--computer", "", "show local install generations and skipped packages"),
    verb("publish", "<package dir> --registry <url> --scope <name>", "", "publish a package to a registry after operator confirmation").without_json(),
    verb("publish-release", "<release-dir> --registry <url> --scope <name>", "", "preview a release and publish its packages with one operator confirmation").without_json(),
];
