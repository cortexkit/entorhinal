use std::{
    fs::{self, FileTimes, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, SystemTime},
};

use cortexkit_doctor::{runner, CheckOutput, EvidenceValue, Finding, FixClass, FixOutput, Mode};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use cortexkit_test_support::{ckdev_binary, ScratchDir};
use entorhinal_core::{RegisterRequest, RegistryStore, SCHEMA_VERSION};
use rusqlite::Connection;
use serde_json::{json, Value};

fn program() -> PathBuf {
    ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal")).to_path_buf()
}

fn seed(data: &Path) -> PathBuf {
    let dir = data.join("cortexkit/entorhinal");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.db");
    drop(RegistryStore::open(&descriptor(&path)).unwrap());
    offline(&path);
    path
}

fn descriptor(path: &Path) -> StorageDescriptor {
    StorageDescriptor {
        module_id: "entorhinal".into(),
        storage_namespace: "default".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_str().unwrap().into(),
        },
    }
}

fn offline(path: &Path) {
    // The writer uses WAL. Close a checkpointed scratch database without its
    // sidecars so these fixtures exercise the checks beyond store.in_use.
    let mode: String = Connection::open(path)
        .unwrap()
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

struct Fixture {
    scratch: ScratchDir,
    data: PathBuf,
    config: PathBuf,
    store: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("entorhinal-doctor");
        let data = scratch.path().join("data #% home");
        let config = scratch.path().join("config");
        fs::create_dir(&config).unwrap();
        let store = seed(&data);
        Self {
            scratch,
            data,
            config,
            store,
        }
    }

    fn connection(&self) -> Connection {
        Connection::open(&self.store).unwrap()
    }

    fn check(&self, mode: Mode) -> CheckOutput {
        runner::check(
            program(),
            mode,
            &runner::Options::new()
                .with_data_home(&self.data)
                .with_config_home(&self.config),
        )
        .unwrap()
    }

    fn root(&self, folder: &str, approved: bool) -> PathBuf {
        let path = self.scratch.path().join(folder);
        let conn = self.connection();
        conn.execute(
            "INSERT OR IGNORE INTO project(project_id,name) VALUES('pj-fixture','My Project')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO project_root(canonical_root,project_id) VALUES(?1,'pj-fixture')",
            [path.to_str().unwrap()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO root_binding(canonical_root,project_id,incarnation,registration_epoch,bound_seq)
             VALUES(?1,'pj-fixture','token',?2,1)",
            [path.to_str().unwrap(), folder],
        ).unwrap();
        if approved {
            conn.execute(
                "INSERT INTO root_approval(registration_epoch,approved_seq) VALUES(?1,2)",
                [folder],
            )
            .unwrap();
        }
        path
    }
}

fn only<'a>(output: &'a CheckOutput, id: &str) -> &'a Finding {
    let [finding] = output.findings() else {
        panic!("expected only {id}");
    };
    assert_eq!(finding.id().as_str(), id);
    assert_eq!(finding.fix().class(), FixClass::None);
    finding
}

fn evidence<'a>(finding: &'a Finding, name: &str) -> &'a EvidenceValue {
    finding
        .evidence()
        .iter()
        .find(|entry| entry.name() == name)
        .unwrap()
        .value()
}

#[test]
fn doctor_newer_than_program_and_fix_refusal() {
    let f = Fixture::new();
    assert!(f.check(Mode::Quick).findings().is_empty());
    f.connection()
        .pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .unwrap();
    let checked = f.check(Mode::Quick);
    let finding = only(&checked, "store.newer_than_program");
    assert_eq!(
        evidence(finding, "store_version"),
        &EvidenceValue::Count(u64::from(SCHEMA_VERSION) + 1)
    );
    assert_eq!(
        evidence(finding, "command"),
        &EvidenceValue::Ref("ck upgrade".into())
    );
    let digest = format!("sha256:{}", "0".repeat(64));
    let output = Command::new(program())
        .env_clear()
        .env("XDG_DATA_HOME", &f.data)
        .env("XDG_CONFIG_HOME", &f.config)
        .args(["doctor", "fix", finding.id().as_str(), "--digest", &digest])
        .output()
        .unwrap();
    assert!(output.status.success());
    let refusal = FixOutput::decode(&output.stdout).unwrap();
    assert_eq!(refusal.result(), cortexkit_doctor::FixResult::Refused);
    assert_eq!(refusal.code(), Some("plan_changed"));
}

#[test]
fn doctor_newer_migration_version_without_header_version() {
    let f = Fixture::new();
    let conn = f.connection();
    conn.pragma_update(None, "user_version", 0).unwrap();
    let affected = conn
        .execute(
            "UPDATE cortexkit_schema_version SET version=?1 WHERE namespace='projects' AND version=?2",
            [SCHEMA_VERSION + 1, SCHEMA_VERSION],
        )
        .unwrap();
    assert_eq!(affected, 1);
    drop(conn);
    // With `cortexkit_schema_needed` still at SCHEMA_VERSION, the extra step is
    // marked harmless, so both quick and full checks pass cleanly.
    for mode in [Mode::Quick, Mode::Full] {
        assert!(f.check(mode).findings().is_empty(), "{mode:?}");
    }

    // Raising `cortexkit_schema_needed` above SCHEMA_VERSION makes the store
    // unreadable by this build.
    let conn = f.connection();
    let needed_rows = conn
        .execute(
            "UPDATE cortexkit_schema_needed SET version=?1 WHERE namespace='projects'",
            [SCHEMA_VERSION + 1],
        )
        .unwrap();
    assert_eq!(needed_rows, 1);
    drop(conn);
    for mode in [Mode::Quick, Mode::Full] {
        let checked = f.check(mode);
        let finding = only(&checked, "store.newer_than_program");
        assert_eq!(
            evidence(finding, "store_version"),
            &EvidenceValue::Count(u64::from(SCHEMA_VERSION) + 1)
        );
    }

    // An unmarked ahead-of-program store also fails closed.
    let conn = f.connection();
    conn.execute("DROP TABLE cortexkit_schema_needed", [])
        .unwrap();
    drop(conn);
    for mode in [Mode::Quick, Mode::Full] {
        let checked = f.check(mode);
        let finding = only(&checked, "store.newer_than_program");
        assert_eq!(
            evidence(finding, "store_version"),
            &EvidenceValue::Count(u64::from(SCHEMA_VERSION) + 1)
        );
    }
}

#[test]
fn doctor_does_not_search_outside_the_descriptor_path() {
    let f = Fixture::new();
    let legacy = f.data.join("entorhinal/store.db");
    fs::create_dir(legacy.parent().unwrap()).unwrap();
    fs::rename(&f.store, &legacy).unwrap();
    Connection::open(&legacy)
        .unwrap()
        .pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .unwrap();
    assert!(f.check(Mode::Quick).findings().is_empty());
}

#[test]
fn doctor_finds_store_under_a_canonical_data_home() {
    let mut f = Fixture::new();
    f.data = f.data.canonicalize().unwrap();
    f.connection()
        .pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .unwrap();
    only(&f.check(Mode::Quick), "store.newer_than_program");
}

#[test]
fn doctor_failed_check_explains_the_error_on_stderr() {
    let output = Command::new(program())
        .env_clear()
        .env("XDG_DATA_HOME", "relative-data-home")
        .args(["doctor", "check", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("XDG_DATA_HOME must be absolute"),
        "{stderr:?}"
    );
}

#[test]
fn doctor_missing_root_identifies_project_and_remove_command() {
    let f = Fixture::new();
    let root = f.root("project folder", true);
    fs::create_dir(&root).unwrap();
    assert!(f.check(Mode::Quick).findings().is_empty());
    fs::remove_dir(&root).unwrap();
    let checked = f.check(Mode::Quick);
    let finding = only(&checked, "root.missing");
    assert_eq!(
        evidence(finding, "project"),
        &EvidenceValue::Ref("My Project".into())
    );
    assert_eq!(
        evidence(finding, "command"),
        &EvidenceValue::Ref(format!(
            "ck projects remove-root 'pj-fixture' '{}'",
            root.display()
        ))
    );
}

#[test]
fn doctor_bound_root_needs_approval_for_its_current_epoch() {
    let f = Fixture::new();
    let root = f.root("current", false);
    fs::create_dir(&root).unwrap();
    f.connection()
        .execute("INSERT INTO root_approval VALUES('previous',2)", [])
        .unwrap();
    let checked = f.check(Mode::Quick);
    let finding = only(&checked, "root.not_approved");
    assert_eq!(
        evidence(finding, "command"),
        &EvidenceValue::Ref(format!("ck projects approve '{}'", root.display()))
    );
    f.connection()
        .execute("INSERT INTO root_approval VALUES('current',3)", [])
        .unwrap();
    assert!(f.check(Mode::Quick).findings().is_empty());
}

#[test]
fn doctor_root_finding_limit_and_commands_never_truncate() {
    let f = Fixture::new();
    let padding =
        "x".repeat(235_usize.saturating_sub(f.scratch.path().to_str().unwrap().len() + 11));
    for index in 0..34 {
        // The path fits the evidence, but adding the shell command pushes it past the reference limit.
        f.root(&format!("folder-{index:02}-{padding}"), true);
    }
    let checked = f.check(Mode::Quick);
    let (summary, roots) = checked.findings().split_last().unwrap();
    assert_eq!(roots.len(), 32);
    assert_eq!(summary.id().as_str(), "root.more");
    assert_eq!(
        evidence(summary, "remaining_count"),
        &EvidenceValue::Count(2)
    );
    for root in roots {
        assert!(root.id().as_str().starts_with("root.missing"));
        assert!(matches!(
            evidence(root, "root_path"),
            EvidenceValue::Path { .. }
        ));
        assert!(root
            .evidence()
            .iter()
            .all(|entry| entry.name() != "command"));
    }
}

#[test]
fn doctor_install_set_waits_for_matching_release_approval() {
    let f = Fixture::new();
    let manifest = "01".repeat(32);
    let archive = "02".repeat(32);
    let publisher = "03".repeat(32);
    let pin = json!({
        "name":"@example/skills", "version":"1.0.0", "kind":"skill",
        "manifest_sha256":manifest, "archive_sha256":archive, "publisher_fingerprint":publisher,
        "root":true, "range":"=1.0.0"
    });
    let conn = f.connection();
    conn.execute(
        "INSERT INTO catalog_install_pin(name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,set_at_ms)
         VALUES('@example/skills','1.0.0','skill',?1,?2,?3,'person',1)",
        [&manifest, &archive, &publisher],
    ).unwrap();
    conn.execute(
        "INSERT INTO catalog_install_lock(name,pin,incarnation) VALUES('@example/skills',?1,'fixture')",
        [pin.to_string()],
    ).unwrap();
    conn.execute(
        "INSERT INTO catalog_install_approval VALUES('@example/skills','1.0.0',?1,?2)",
        [&manifest, &"04".repeat(32)],
    )
    .unwrap();
    drop(conn);
    let checked = f.check(Mode::Quick);
    let finding = only(&checked, "packages.waiting_trust");
    assert_eq!(
        evidence(finding, "package_1"),
        &EvidenceValue::Ref("@example/skills@1.0.0".into())
    );
    assert_eq!(
        evidence(finding, "command"),
        &EvidenceValue::Ref("ck packages status --computer".into())
    );
    f.connection()
        .execute(
            "UPDATE catalog_install_approval SET archive_sha256=?1",
            [&archive],
        )
        .unwrap();
    assert!(f.check(Mode::Quick).findings().is_empty());
}

#[test]
fn doctor_full_reports_corrupt_sqlite_pages() {
    let f = Fixture::new();
    assert!(f.check(Mode::Full).findings().is_empty());
    let mut store = OpenOptions::new().write(true).open(&f.store).unwrap();
    // Keep the 100-byte SQLite header valid but damage the first B-tree page.
    store.seek(SeekFrom::Start(100)).unwrap();
    store.write_all(&[0]).unwrap();
    drop(store);
    only(&f.check(Mode::Full), "store.corrupt");
}

#[test]
fn doctor_full_detects_registry_journal_mismatch() {
    let f = Fixture::new();
    assert!(f.check(Mode::Full).findings().is_empty());
    f.connection()
        .execute(
            "INSERT INTO project(project_id,name) VALUES('pj-unrecorded','Unrecorded')",
            [],
        )
        .unwrap();
    assert!(f.check(Mode::Quick).findings().is_empty());
    only(&f.check(Mode::Full), "registry.journal_mismatch");
    assert_eq!(
        f.connection()
            .query_row(
                "SELECT name FROM project WHERE project_id='pj-unrecorded'",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        "Unrecorded"
    );
}

#[test]
fn doctor_full_reports_old_root_key_independently_of_replay() {
    let f = Fixture::new();
    let root = f.scratch.path().join("project");
    fs::create_dir(&root).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .current_dir(&root)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    };
    git(&["init", "--quiet"]);
    let canonical = fs::canonicalize(&root).unwrap();
    let store = RegistryStore::open(&descriptor(&f.store)).unwrap();
    store
        .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
            Ok(())
        })
        .unwrap();
    store
        .register(RegisterRequest {
            name: "My Project".into(),
            label: Some("my-project".into()),
            roots: vec![canonical.to_str().unwrap().into()],
            ..Default::default()
        })
        .unwrap();
    store
        .approve_root(canonical.to_str().unwrap(), "test")
        .unwrap();
    assert!(store.verify().unwrap().ok);
    drop(store);
    offline(&f.store);
    git(&[
        "remote",
        "add",
        "origin",
        "https://github.com/example/project.git",
    ]);

    let checked = f.check(Mode::Full);
    let warning = only(&checked, "registry.root_key_outdated");
    assert_eq!(warning.severity(), cortexkit_doctor::Severity::Warning);
    assert_eq!(
        evidence(warning, "project"),
        &EvidenceValue::Ref("My Project".into())
    );
    assert!(
        matches!(evidence(warning, "root_path"), EvidenceValue::Path { path, .. } if fs::canonicalize(path).unwrap() == canonical)
    );
    assert!(f.check(Mode::Quick).findings().is_empty());
    f.connection()
        .execute(
            "INSERT INTO project(project_id,name) VALUES('pj-unrecorded','Unrecorded')",
            [],
        )
        .unwrap();
    let both = f.check(Mode::Full);
    let ids: Vec<_> = both
        .findings()
        .iter()
        .map(|finding| finding.id().as_str())
        .collect();
    assert_eq!(
        ids,
        ["registry.root_key_outdated", "registry.journal_mismatch"]
    );
}

#[test]
fn doctor_accepts_full_and_json_flags_in_either_order() {
    let f = Fixture::new();
    let run = |args: &[&str]| {
        let output = Command::new(program())
            .env_clear()
            .env("XDG_DATA_HOME", &f.data)
            .env("XDG_CONFIG_HOME", &f.config)
            .arg("doctor")
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        output.stdout
    };
    assert_eq!(
        run(&["check", "--json", "--full"]),
        run(&["check", "--full", "--json"])
    );
    let digest = format!("sha256:{}", "0".repeat(64));
    let id = "registry.root_key_outdated";
    assert_eq!(
        run(&["fix", id, "--json", "--full", "--digest", &digest]),
        run(&["fix", id, "--digest", &digest, "--full"]),
    );
}

#[test]
fn doctor_read_only_preserves_mtime_and_creates_no_sqlite_sidecars() {
    let f = Fixture::new();
    let path = f.store.parent().unwrap();
    let original_entries = entries(path);
    assert_eq!(
        original_entries
            .iter()
            .filter(|name| name.starts_with("store.db"))
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["store.db"]
    );
    let past = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
    OpenOptions::new()
        .write(true)
        .open(&f.store)
        .unwrap()
        .set_times(FileTimes::new().set_modified(past))
        .unwrap();
    let before = fs::metadata(&f.store).unwrap().modified().unwrap();
    let bytes = fs::read(&f.store).unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        assert!(f.check(mode).findings().is_empty());
        assert_eq!(entries(path), original_entries);
        assert_eq!(fs::metadata(&f.store).unwrap().modified().unwrap(), before);
        assert_eq!(fs::read(&f.store).unwrap(), bytes);
    }
}

#[test]
fn doctor_refuses_to_open_sqlite_if_either_wal_sidecar_exists() {
    let f = Fixture::new();
    assert!(f.check(Mode::Quick).findings().is_empty());
    for name in ["store.db-wal", "store.db-shm"] {
        let sidecar = f.store.with_file_name(name);
        fs::write(&sidecar, b"leave this file alone").unwrap();
        let before = fs::metadata(&sidecar).unwrap().modified().unwrap();
        let original_entries = entries(f.store.parent().unwrap());
        for mode in [Mode::Quick, Mode::Full] {
            let checked = f.check(mode);
            let finding = only(&checked, "store.in_use");
            assert_eq!(finding.severity(), cortexkit_doctor::Severity::Info);
            assert_eq!(entries(f.store.parent().unwrap()), original_entries);
            assert_eq!(fs::metadata(&sidecar).unwrap().modified().unwrap(), before);
            assert_eq!(fs::read(&sidecar).unwrap(), b"leave this file alone");
        }
        fs::remove_file(sidecar).unwrap();
    }
}

fn entries(path: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn doctor_manifest_declared_in_module_capabilities() {
    let output = Command::new(program()).arg("--manifest").output().unwrap();
    assert!(output.status.success());
    let manifest: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry == "doctor/v1"));
}

#[test]
fn doctor_v1_conformance() {
    struct Entorhinal(PathBuf);
    impl Adapter for Entorhinal {
        fn program(&self) -> &Path {
            &self.0
        }

        fn seed(&mut self, data: &Path, _config: &Path) -> std::io::Result<()> {
            seed(data);
            Ok(())
        }
    }
    let program = program();
    let results = cortexkit_doctor_conformance::run(&mut Entorhinal(program.clone()));
    for rule in &results {
        eprintln!("{}: {:?}", rule.name, rule.outcome);
        let expected_skip =
            rule.name.starts_with("fix.") && matches!(rule.outcome, Outcome::Skipped { .. });
        if rule.outcome != Outcome::Passed && !expected_skip {
            print_conformance_child_output(&program, rule.name);
        }
    }
    for expected in [
        "output.valid",
        "check.read_only",
        "check.full",
        "manifest.valid",
        "manifest.digest",
    ] {
        let rule = results.iter().find(|rule| rule.name == expected).unwrap();
        assert_eq!(rule.outcome, Outcome::Passed, "{expected}");
    }
    // These fix rules expect a refusal when the computer can't show an OS
    // presence prompt. This module offers no fixes, so the loop below requires
    // them, like every other fix rule, to be skipped.
    for expected in ["fix.no_presence_prompt", "fix.full_recheck"] {
        assert!(
            results.iter().any(|rule| rule.name == expected),
            "{expected}"
        );
    }
    for rule in results {
        if rule.name.starts_with("fix.") {
            assert!(
                matches!(rule.outcome, Outcome::Skipped { .. }),
                "no automatic fixes: {rule:?}"
            );
        } else {
            assert_eq!(rule.outcome, Outcome::Passed, "{}", rule.name);
        }
    }
}

fn print_conformance_child_output(program: &Path, rule: &str) {
    // The conformance runner discards stderr. Repeat the read-only invocation
    // with freshly seeded, canonical scratch homes to capture it for CI.
    let scratch = ScratchDir::new("doctor-conformance-diagnostic");
    let root = scratch.path().canonicalize().unwrap();
    let data = root.join("data");
    let config = root.join("config");
    fs::create_dir(&config).unwrap();
    seed(&data);
    let probes: &[&[&str]] = match rule {
        "check.full" => &[&["check", "--full", "--json"]],
        "manifest.valid" | "manifest.digest" => &[&["manifest"]],
        "cli.help" => &[
            &["--help"],
            &["manifest", "--help"],
            &["check", "--help"],
            &["fix", "--help"],
            &["check", "--json", "--help"],
        ],
        _ => &[&["check", "--json"]],
    };
    for args in probes {
        match Command::new(program)
            .env_clear()
            .env("XDG_DATA_HOME", &data)
            .env("XDG_CONFIG_HOME", &config)
            .arg("doctor")
            .args(*args)
            .output()
        {
            Ok(output) => eprintln!(
                "{rule}: doctor {}: {}; stderr: {:?}",
                args.join(" "),
                output.status,
                String::from_utf8_lossy(&output.stderr),
            ),
            Err(error) => eprintln!("{rule}: doctor {}: launch failed: {error}", args.join(" ")),
        }
    }
}
