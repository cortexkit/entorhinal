use serde_json::json;

use super::*;

/// A `catalog.list` reply with one entry per `(module, first_party, state, roles)`.
/// `roles` is the `role-lease/v1` object, or `None` for no declaration.
fn catalog(entries: &[(&str, Option<bool>, &str, Option<Value>)]) -> std::sync::Arc<ModuleTable> {
    let modules: Vec<Value> = entries
        .iter()
        .map(|(module, first_party, state, roles)| {
            let mut entry = json!({
                "module_id": module, "state": state, "roles": [], "control_ops": [],
            });
            if let Some(first_party) = first_party {
                entry["first_party"] = json!(first_party);
            }
            if let Some(roles) = roles {
                entry["role_declarations"] = json!({ CAPABILITY: roles });
            }
            entry
        })
        .collect();
    ModuleTable::from_catalog(
        serde_json::from_value(json!({"generation": 1, "modules": modules})).unwrap(),
    )
}

fn roles(patterns: &[&str]) -> Option<Value> {
    Some(json!({ "roles": patterns }))
}

fn loaded(entries: &[(&str, Option<bool>, &str, Option<Value>)]) -> (Declarations, Vec<Note>) {
    let mut declarations = Declarations::default();
    let notes = declarations.apply(&catalog(entries));
    (declarations, notes)
}

fn conflict(modules: &[&str]) -> Admission {
    Admission::Conflict(modules.iter().map(|module| (*module).to_owned()).collect())
}

#[test]
fn declared_exact_and_prefix_roles_admit_only_their_module() {
    let (declarations, notes) = loaded(&[(
        "service-connections",
        Some(true),
        "running",
        roles(&["watch.*", "mail_home"]),
    )]);
    assert!(notes.is_empty(), "{notes:?}");
    for role in ["watch.github", "watch.gmail.inbox", "mail_home"] {
        assert_eq!(
            declarations.admit("service-connections", role),
            Admission::Declared,
            "{role}"
        );
        assert_eq!(declarations.admit("other", role), Admission::Forbidden);
    }
    // A prefix pattern covers names under the prefix, never the prefix itself.
    for role in ["watch", "watcher.github", "mail_home.x", "connector_home"] {
        assert_eq!(
            declarations.admit("service-connections", role),
            Admission::Forbidden,
            "{role}"
        );
    }
}

#[test]
fn third_party_declarations_are_ignored_and_never_conflict() {
    let (declarations, notes) = loaded(&[
        (
            "acme-sync",
            Some(false),
            "running",
            roles(&["watch.github"]),
        ),
        (
            "service-connections",
            Some(true),
            "running",
            roles(&["watch.*"]),
        ),
        // A running entry with no first-party mark is not first-party.
        ("unmarked", None, "running", roles(&["watch.gmail"])),
    ]);
    assert_eq!(
        notes,
        vec![
            Note::Info(
                r#"role_declaration_ignored module="acme-sync" reason=not_first_party"#.into()
            ),
            Note::Info(
                r#"role_declaration_ignored module="unmarked" reason=not_first_party"#.into()
            ),
        ]
    );
    assert_eq!(
        declarations.admit("acme-sync", "watch.github"),
        Admission::Forbidden
    );
    assert_eq!(
        declarations.admit("unmarked", "watch.gmail"),
        Admission::Forbidden
    );
    for role in ["watch.github", "watch.gmail"] {
        assert_eq!(
            declarations.admit("service-connections", role),
            Admission::Declared
        );
    }
}

#[test]
fn a_role_two_modules_declare_is_refused_for_both() {
    let (declarations, _) = loaded(&[
        (
            "service-connections",
            Some(true),
            "running",
            roles(&["watch.*"]),
        ),
        (
            "mail-bridge",
            Some(true),
            "running",
            roles(&["watch.gmail", "mail.*"]),
        ),
        ("archiver", Some(true), "running", roles(&["mail.*"])),
    ]);
    // Exact against prefix.
    let both = conflict(&["mail-bridge", "service-connections"]);
    assert_eq!(
        declarations.admit("service-connections", "watch.gmail"),
        both
    );
    assert_eq!(declarations.admit("mail-bridge", "watch.gmail"), both);
    // Prefix against the same prefix.
    let both = conflict(&["archiver", "mail-bridge"]);
    assert_eq!(declarations.admit("archiver", "mail.inbox"), both);
    assert_eq!(declarations.admit("mail-bridge", "mail.inbox"), both);
    // Names only one declaration matches stay admitted.
    assert_eq!(
        declarations.admit("service-connections", "watch.github"),
        Admission::Declared
    );
    // A module that doesn't declare the role is refused plainly.
    assert_eq!(
        declarations.admit("archiver", "watch.gmail"),
        Admission::Forbidden
    );
}

#[test]
fn a_malformed_declaration_counts_as_none() {
    let mut too_many: Vec<String> = (0..=MAX_PATTERNS).map(|n| format!("r{n}")).collect();
    let cases = [
        (
            json!({"roles": ["watch.github", "Watch"]}),
            r#"reason="invalid pattern \"Watch\"""#,
        ),
        (json!({"roles": ["*"]}), r#"reason="invalid pattern \"*\"""#),
        (
            json!({"roles": [".*"]}),
            r#"reason="invalid pattern \".*\"""#,
        ),
        (
            json!({"roles": ["watch.**"]}),
            r#"reason="invalid pattern \"watch.**\"""#,
        ),
        (json!({"roles": [7]}), r#"reason="invalid pattern 7""#),
        (
            json!({"roles": "watch.*"}),
            r#"reason="roles is not an array""#,
        ),
        (
            json!({"patterns": ["watch.*"]}),
            r#"reason="roles is missing""#,
        ),
        (
            json!({"roles": too_many.clone()}),
            r#"reason="more than 64 patterns""#,
        ),
    ];
    for (object, reason) in cases {
        let (declarations, notes) = loaded(&[
            ("magic-context", Some(true), "running", Some(object.clone())),
            ("service-connections", Some(true), "running", Some(object)),
        ]);
        assert_eq!(notes.len(), 2, "{notes:?}");
        assert!(
            matches!(&notes[0], Note::Warn(line) if line == &format!("role_declaration_malformed module=\"magic-context\" {reason}")),
            "{notes:?}"
        );
        // Magic Context falls back to its built-in role; nothing else is declared.
        assert_eq!(
            declarations.admit("magic-context", "dreamer.global"),
            Admission::BuiltIn
        );
        assert_eq!(
            declarations.admit("magic-context", "connector_home"),
            Admission::Forbidden
        );
        assert_eq!(
            declarations.admit("service-connections", "watch.github"),
            Admission::Forbidden
        );
        assert_eq!(
            declarations.admit("plexus", "connector_home"),
            Admission::Forbidden
        );
    }
    // Exactly 64 patterns is allowed, and other members are ignored.
    too_many.pop();
    let (declarations, notes) = loaded(&[(
        "service-connections",
        Some(true),
        "running",
        Some(json!({"roles": too_many, "priority": "high"})),
    )]);
    assert!(notes.is_empty(), "{notes:?}");
    assert_eq!(
        declarations.admit("service-connections", "r63"),
        Admission::Declared
    );
}

#[test]
fn built_in_roles_apply_only_to_modules_that_declare_nothing() {
    // Before any read, and when the modules declare nothing, only Magic
    // Context's built-in table row admits; Plexus has no built-in role.
    for (declarations, _) in [
        (Declarations::default(), Vec::new()),
        loaded(&[
            ("plexus", Some(true), "running", None),
            ("magic-context", Some(true), "running", None),
        ]),
    ] {
        assert_eq!(
            declarations.admit("plexus", "connector_home"),
            Admission::Forbidden
        );
        assert_eq!(
            declarations.admit("magic-context", "connector_home"),
            Admission::Forbidden
        );
        assert_eq!(
            declarations.admit("magic-context", "dreamer.pj-fern_01"),
            Admission::BuiltIn
        );
        assert_eq!(
            declarations.admit("magic-context", "dreamer"),
            Admission::Forbidden
        );
        assert_eq!(
            declarations.admit("plexus", "dreamer.global"),
            Admission::Forbidden
        );
        assert_eq!(
            declarations.admit("other", "dreamer.global"),
            Admission::Forbidden
        );
    }
    // Once a module declares, only its declaration counts.
    let (declarations, _) = loaded(&[
        ("plexus", Some(true), "running", roles(&["watch.github"])),
        (
            "magic-context",
            Some(true),
            "running",
            roles(&["dreamer.global"]),
        ),
    ]);
    assert_eq!(
        declarations.admit("plexus", "connector_home"),
        Admission::Forbidden
    );
    assert_eq!(
        declarations.admit("plexus", "watch.github"),
        Admission::Declared
    );
    assert_eq!(
        declarations.admit("magic-context", "dreamer.global"),
        Admission::Declared
    );
    assert_eq!(
        declarations.admit("magic-context", "dreamer.pj-fern_01"),
        Admission::Forbidden
    );
    // An empty list is a declaration too.
    let (declarations, _) = loaded(&[("magic-context", Some(true), "running", roles(&[]))]);
    assert_eq!(
        declarations.admit("magic-context", "dreamer.global"),
        Admission::Forbidden
    );
}

#[test]
fn a_built_in_role_stays_with_its_module_while_it_declares_nothing() {
    let (declarations, _) = loaded(&[
        ("plexus", Some(true), "running", None),
        (
            "squatter",
            Some(true),
            "running",
            roles(&["connector_home", "dreamer.*"]),
        ),
    ]);
    // `connector_home` has no built-in owner, so one declaration is enough.
    assert_eq!(
        declarations.admit("plexus", "connector_home"),
        Admission::Forbidden
    );
    assert_eq!(
        declarations.admit("squatter", "connector_home"),
        Admission::Declared
    );
    // Magic Context isn't installed here, and still keeps its names.
    assert_eq!(
        declarations.admit("squatter", "dreamer.global"),
        conflict(&["magic-context", "squatter"])
    );
    // Once Magic Context declares, the ordinary two-declaration rule applies.
    let (declarations, _) = loaded(&[
        (
            "magic-context",
            Some(true),
            "running",
            roles(&["dreamer.global"]),
        ),
        (
            "squatter",
            Some(true),
            "running",
            roles(&["dreamer.global"]),
        ),
    ]);
    let both = conflict(&["magic-context", "squatter"]);
    assert_eq!(declarations.admit("magic-context", "dreamer.global"), both);
    assert_eq!(declarations.admit("squatter", "dreamer.global"), both);
}

#[test]
fn a_stopped_module_keeps_its_names_until_its_running_entry_drops_them() {
    let mut declarations = Declarations::default();
    declarations.apply(&catalog(&[
        (
            "mail-bridge",
            Some(true),
            "running",
            roles(&["watch.gmail"]),
        ),
        (
            "service-connections",
            Some(true),
            "running",
            roles(&["watch.*"]),
        ),
    ]));
    let both = conflict(&["mail-bridge", "service-connections"]);
    // Restarting: no mark and no declaration on the entry.
    for entries in [
        vec![("mail-bridge", None, "restarting", None)],
        vec![("mail-bridge", None, "stopped", roles(&["watch.gmail"]))],
        vec![],
    ] {
        let mut entries = entries;
        entries.push((
            "service-connections",
            Some(true),
            "running",
            roles(&["watch.*"]),
        ));
        declarations.apply(&catalog(&entries));
        assert_eq!(
            declarations.admit("service-connections", "watch.gmail"),
            both,
            "{entries:?}"
        );
        // Admission still needs the caller's own running entry.
        assert!(!declarations.knows("mail-bridge"));
        assert_eq!(
            declarations.admit("mail-bridge", "watch.gmail"),
            Admission::Forbidden
        );
    }
    // Running again without a declaration frees the name.
    declarations.apply(&catalog(&[
        ("mail-bridge", Some(true), "running", None),
        (
            "service-connections",
            Some(true),
            "running",
            roles(&["watch.*"]),
        ),
    ]));
    assert_eq!(
        declarations.admit("service-connections", "watch.gmail"),
        Admission::Declared
    );
    // A module now marked third-party loses its remembered names too.
    declarations.apply(&catalog(&[
        (
            "mail-bridge",
            Some(true),
            "running",
            roles(&["watch.gmail"]),
        ),
        (
            "service-connections",
            Some(true),
            "running",
            roles(&["watch.*"]),
        ),
    ]));
    declarations.apply(&catalog(&[
        ("mail-bridge", Some(false), "stopped", None),
        (
            "service-connections",
            Some(true),
            "running",
            roles(&["watch.*"]),
        ),
    ]));
    assert_eq!(
        declarations.admit("service-connections", "watch.gmail"),
        Admission::Declared
    );
}
