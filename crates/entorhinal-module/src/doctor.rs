use std::{
    error::Error,
    ffi::OsString,
    fs::{self, File},
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use cortexkit_cli_output::errln;
use cortexkit_doctor::{
    module::{self, CheckError, FixOutcome, FixRefusal},
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use entorhinal_core::{
    catalog_install_target::install_set_waiting_trust, check_schema_compatibility,
    open_immutable_store, probe_registered_folder, verify_connection, FolderPresence,
    SCHEMA_VERSION,
};
use rusqlite::{Connection, ErrorCode};
use sha2::{Digest, Sha256};

const MANIFEST: &str = include_str!("../doctor-manifest.json");
const QUICK_BUDGET: Duration = Duration::from_secs(9);
const FULL_BUDGET: Duration = Duration::from_secs(29 * 60);
const FOLDER_BUDGET: Duration = Duration::from_secs(4);
const ROOT_FINDING_LIMIT: usize = 32;

type CheckResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

pub(super) fn run(args: &[OsString]) -> ExitCode {
    let ordered = ordered_flags(args);
    module::run(
        ordered.as_deref().unwrap_or(args),
        |mode| {
            let result = match std::env::var_os("XDG_DATA_HOME") {
                Some(data) => check(PathBuf::from(data), mode),
                None => Err("XDG_DATA_HOME is not set".into()),
            };
            result.map_err(|error| {
                errln!("ck-entorhinal doctor: {error}");
                CheckError
            })
        },
        |_| Ok(()),
        |_| FixOutcome::refused(FixRefusal::PlanChanged),
        MANIFEST,
    )
}

fn ordered_flags(args: &[OsString]) -> Option<Vec<OsString>> {
    let (verb, rest) = args.split_first()?;
    if verb == "check" {
        if matches!(rest, [json, full] if json == "--json" && full == "--full") {
            return Some(["check", "--full", "--json"].map(OsString::from).into());
        }
        return None;
    }
    if verb != "fix" {
        return None;
    }
    // The shared runner already emits JSON for fixes and expects its options
    // in a fixed order. Only reorder complete requests; let it report errors.
    let (mut id, mut digest, mut full, mut json) = (None, None, false, false);
    let mut rest = rest.iter();
    while let Some(arg) = rest.next() {
        match arg.to_str()? {
            "--digest" if digest.is_none() => digest = Some(rest.next()?),
            "--full" if !full => full = true,
            "--json" if !json => json = true,
            value if !value.starts_with('-') && id.is_none() => id = Some(arg),
            _ => return None,
        }
    }
    let mut ordered = vec![
        verb.clone(),
        id?.clone(),
        "--digest".into(),
        digest?.clone(),
    ];
    if full {
        ordered.push("--full".into());
    }
    Some(ordered)
}

fn check(data: PathBuf, mode: Mode) -> CheckResult<Vec<Finding>> {
    if !data.is_absolute() {
        return Err("XDG_DATA_HOME must be absolute".into());
    }
    // Match the descriptor's location without its literal '/' joins, which
    // Windows rejects when the data home is a verbatim path (\\?\...).
    let path = data
        .join("cortexkit")
        .join(crate::MODULE_ID)
        .join("store.db");
    let budget = match mode {
        Mode::Quick => QUICK_BUDGET,
        Mode::Full => FULL_BUDGET,
    };
    let deadline = Instant::now() + budget;
    let (send, receive) = mpsc::sync_channel(1);
    // Filesystem calls can stall outside SQLite too, including the header read.
    // Returning without joining lets the doctor process exit even in that case.
    thread::Builder::new()
        .name("doctor-check".into())
        .spawn(move || {
            let _ = send.send(check_store(&path, mode, deadline));
        })
        .map_err(|error| format!("starting the check worker: {error}"))?;
    receive
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .map_err(|error| format!("waiting for the check worker: {error}"))?
}

fn check_store(path: &Path, mode: Mode, deadline: Instant) -> CheckResult<Vec<Finding>> {
    if sidecar_exists(path)? {
        return store_in_use(path);
    }
    let checked = inspect_store(path, mode, deadline);
    // Discard the immutable snapshot if the writer appeared during the check.
    if sidecar_exists(path)? {
        return store_in_use(path);
    }
    checked
}

fn sidecar_exists(path: &Path) -> CheckResult<bool> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        match fs::symlink_metadata(sidecar) {
            Ok(_) => return Ok(true),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("checking the store.db{suffix} sidecar: {error}").into())
            }
        }
    }
    Ok(false)
}

fn inspect_store(path: &Path, mode: Mode, deadline: Instant) -> CheckResult<Vec<Finding>> {
    let mut store = match File::open(path) {
        Ok(store) => store,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("opening store.db: {error}").into()),
    };
    if !store
        .metadata()
        .map_err(|error| format!("reading store.db metadata: {error}"))?
        .is_file()
    {
        return Err("store.db is not a regular file".into());
    }
    let mut header = [0; 100];
    match store.read_exact(&mut header) {
        Ok(()) if &header[..16] == b"SQLite format 3\0" => {}
        Ok(()) => return invalid_store(path, mode),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => return invalid_store(path, mode),
        Err(error) => return Err(format!("reading the store.db header: {error}").into()),
    }
    let header_version = u32::from_be_bytes(header[60..64].try_into().expect("four header bytes"));
    let mut findings = Vec::new();
    if header_version > SCHEMA_VERSION {
        findings.push(newer_store(path, header_version)?);
        if mode == Mode::Quick {
            return Ok(findings);
        }
    }
    if sidecar_exists(path)? {
        return store_in_use(path);
    }
    match inspect_sqlite(path, mode, deadline, header_version) {
        Ok(mut sqlite) => findings.append(&mut sqlite),
        Err(error) => match error
            .downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code)
        {
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => return store_in_use(path),
            Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => {
                findings.extend(invalid_store(path, mode)?);
            }
            _ => return Err(error),
        },
    }
    Ok(findings)
}

fn inspect_sqlite(
    path: &Path,
    mode: Mode,
    deadline: Instant,
    header_version: u32,
) -> CheckResult<Vec<Finding>> {
    let conn = open_immutable_store(path)?;
    conn.execute_batch("PRAGMA query_only=ON; PRAGMA temp_store=MEMORY;")?;
    if mode == Mode::Full {
        let intact =
            conn.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))? == "ok";
        if !intact {
            return invalid_store(path, mode);
        }
    }
    if header_version > SCHEMA_VERSION {
        return Ok(Vec::new());
    }
    // The writer uses the namespaced migration ledger and marked floor, which
    // can be ahead even when SQLite's header user_version is zero.
    let outcome = check_schema_compatibility(&conn)?;
    if !outcome.can_serve() {
        return Ok(vec![newer_store(
            path,
            outcome.needed.unwrap_or(outcome.migrated.recorded),
        )?]);
    }
    // Projection queries and replay use this build's schema and never migrate
    // an older store. A store ahead only by harmless steps is safe to inspect.
    if outcome.migrated.recorded < SCHEMA_VERSION {
        return Ok(Vec::new());
    }
    let roots = registered_roots(&conn)?;
    let packages = install_set_waiting_trust(&conn)?;
    let verification = (mode == Mode::Full)
        .then(|| verify_connection(&conn))
        .transpose()?;
    let mut findings = root_findings(roots, deadline, verification.as_ref())?;
    if !packages.is_empty() {
        findings.push(packages_finding(packages)?);
    }
    if verification.is_some_and(|verified| !verified.journal_matches) {
        findings.push(finding(
            "registry.journal_mismatch",
            Severity::Error,
            "Fonsos and Projects' records don't match its own history. Send a doctor report before changing anything.",
            store_evidence(path),
        )?);
    }
    Ok(findings)
}

fn newer_store(path: &Path, version: u32) -> CheckResult<Finding> {
    let mut evidence = store_evidence(path);
    evidence.push(count("store_version", u64::from(version))?);
    evidence.push(count("program_version", u64::from(SCHEMA_VERSION))?);
    add_ref(&mut evidence, "command", "ck upgrade".into());
    finding(
        "store.newer_than_program",
        Severity::Error,
        "Fonsos and Projects' store was upgraded by a newer build, so this build can't start on it. Run `ck upgrade` to install the newest release.",
        evidence,
    )
}

fn store_in_use(path: &Path) -> CheckResult<Vec<Finding>> {
    let mut evidence = store_evidence(path);
    add_ref(&mut evidence, "command", "ck health entorhinal".into());
    Ok(vec![finding(
        "store.in_use",
        Severity::Info,
        "Fonsos and Projects' store is in use, so this check skipped it. Run `ck health entorhinal` to see its live state.",
        evidence,
    )?])
}

fn invalid_store(path: &Path, mode: Mode) -> CheckResult<Vec<Finding>> {
    if mode == Mode::Quick {
        return Ok(Vec::new());
    }
    Ok(vec![finding(
        "store.corrupt",
        Severity::Error,
        crate::store_damage::SUMMARY,
        store_evidence(path),
    )?])
}

struct Root {
    path: String,
    project_id: String,
    project: String,
    needs_approval: bool,
}

fn registered_roots(conn: &Connection) -> rusqlite::Result<Vec<Root>> {
    // Only project_root holds this store's local paths; root keys and fleet
    // computer records can also describe folders registered elsewhere.
    conn.prepare(
        "SELECT r.canonical_root, p.project_id, COALESCE(p.name, p.project_id),
                b.registration_epoch IS NOT NULL AND a.registration_epoch IS NULL
         FROM project_root r JOIN project p USING (project_id)
         LEFT JOIN root_binding b ON b.canonical_root=r.canonical_root AND b.project_id=r.project_id
         LEFT JOIN root_approval a ON a.registration_epoch=b.registration_epoch
         ORDER BY r.canonical_root",
    )?
    .query_map([], |row| {
        Ok(Root {
            path: row.get(0)?,
            project_id: row.get(1)?,
            project: row.get(2)?,
            needs_approval: row.get(3)?,
        })
    })?
    .collect()
}

fn root_findings(
    roots: Vec<Root>,
    deadline: Instant,
    verification: Option<&entorhinal_core::OfflineVerification>,
) -> CheckResult<Vec<Finding>> {
    let deadline = (deadline - Duration::from_millis(500)).min(Instant::now() + FOLDER_BUDGET);
    let mut findings = Vec::new();
    let mut extra = 0;
    let mut add = |code: &str, summary, root: &Root, command| -> CheckResult<()> {
        if findings.len() == ROOT_FINDING_LIMIT {
            extra += 1;
            return Ok(());
        }
        let id = if findings
            .iter()
            .any(|finding: &Finding| finding.id().as_str() == code)
        {
            let digest = Sha256::digest(root.path.as_bytes());
            format!(
                "{code}.{:x}",
                u64::from_be_bytes(digest[..8].try_into().expect("eight digest bytes"))
            )
        } else {
            code.to_owned()
        };
        let mut evidence = path_evidence("root_path", PathCategory::Project, Path::new(&root.path));
        add_ref(&mut evidence, "project", root.project.clone());
        if let Some(command) = command {
            add_ref(&mut evidence, "command", command);
        }
        let severity = if code == "root.unreadable" {
            Severity::Info
        } else {
            Severity::Warning
        };
        findings.push(finding(&id, severity, summary, evidence)?);
        Ok(())
    };
    for root in &roots {
        if verification.is_some_and(|verified| verified.outdated_root_paths.contains(&root.path)) {
            add(
                "registry.root_key_outdated",
                "This project folder still goes by its old name on your other computers. Nothing is lost. You can give it the new name there, too.",
                root,
                None,
            )?;
        }
        match probe_registered_folder(&root.path, deadline) {
            FolderPresence::Present => {}
            FolderPresence::Missing => add(
                "root.missing",
                "A project folder registered on this computer no longer exists. Run the command shown to remove it from its project.",
                root,
                // The CLI passes an id to remove_root, not the display name.
                Some(format!(
                    "ck projects remove-root {} {}",
                    quote(&root.project_id),
                    quote(&root.path)
                )),
            )?,
            FolderPresence::Unreadable => add(
                "root.unreadable",
                "A project folder couldn't be checked; the computer may be waiting for permission to read it.",
                root,
                None,
            )?,
        }
        if root.needs_approval {
            add(
                "root.not_approved",
                "A project folder on this computer isn't approved, so its Fonsos can't use it. Run the command shown to approve it.",
                root,
                Some(format!("ck projects approve {}", quote(&root.path))),
            )?;
        }
    }
    if extra > 0 {
        findings.push(finding(
            "root.more",
            Severity::Info,
            "More project folders have the same problems as above.",
            vec![count("remaining_count", extra)?],
        )?);
    }
    Ok(findings)
}

fn packages_finding(packages: Vec<String>) -> CheckResult<Finding> {
    let mut evidence = vec![count("package_count", packages.len() as u64)?];
    add_ref(
        &mut evidence,
        "command",
        "ck packages status --computer".into(),
    );
    for (index, package) in packages.into_iter().take(14).enumerate() {
        add_ref(&mut evidence, &format!("package_{}", index + 1), package);
    }
    finding(
        "packages.waiting_trust",
        Severity::Warning,
        "Some packages are waiting for a release approval on this computer, so they aren't installed here yet. Run `ck packages status --computer` to see them.",
        evidence,
    )
}

#[cfg(not(windows))]
fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

#[cfg(windows)]
fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn store_evidence(path: &Path) -> Vec<Evidence> {
    path_evidence("store_path", PathCategory::Data, path)
}

fn path_evidence(name: &str, category: PathCategory, path: &Path) -> Vec<Evidence> {
    path.to_str()
        .and_then(|path| {
            Evidence::new(
                name,
                EvidenceValue::Path {
                    category,
                    path: path.into(),
                },
            )
            .ok()
        })
        .into_iter()
        .collect()
}

fn add_ref(evidence: &mut Vec<Evidence>, name: &str, value: String) {
    // A reference has a wire size limit; omitting it is safer than shortening a command.
    if let Ok(value) = Evidence::new(name, EvidenceValue::Ref(value)) {
        evidence.push(value);
    }
}

fn count(name: &str, value: u64) -> CheckResult<Evidence> {
    Ok(Evidence::new(name, EvidenceValue::Count(value))?)
}

fn finding(
    id: &str,
    severity: Severity,
    summary: &str,
    evidence: Vec<Evidence>,
) -> CheckResult<Finding> {
    let id = FindingId::new(id)?;
    Ok(Finding::new(
        id,
        severity,
        summary,
        evidence,
        Fix::none(false),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    use cortexkit_test_support::ScratchDir;
    use entorhinal_core::RegistryStore;

    #[test]
    fn doctor_stalled_folder_returns_unreadable_within_quick_limit() {
        let scratch = ScratchDir::new("doctor-stalled-folder");
        let data = scratch.path();
        let path = data.join("cortexkit/entorhinal/store.db");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        drop(
            RegistryStore::open(&StorageDescriptor {
                module_id: "entorhinal".into(),
                storage_namespace: "default".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.to_str().unwrap().into(),
                },
            })
            .unwrap(),
        );
        let root = data.join("project");
        fs::create_dir(&root).unwrap();
        let root = root.to_str().unwrap();
        let conn = Connection::open(path).unwrap();
        conn.execute(
            "INSERT INTO project(project_id,name) VALUES('pj-fixture','Project')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO project_root(canonical_root,project_id) VALUES(?1,'pj-fixture')",
            [root],
        )
        .unwrap();
        drop(conn);

        let (entered, observed) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        RegistryStore::before_root_read(root.into(), move || {
            entered.send(()).unwrap();
            let _ = stalled.recv_timeout(Duration::from_secs(12));
        });
        let start = Instant::now();
        let result = check(data.to_path_buf(), Mode::Quick);
        let elapsed = start.elapsed();
        observed
            .try_recv()
            .expect("the filesystem worker reached the stall");
        let _ = release.send(());
        assert!(
            elapsed < Duration::from_secs(10),
            "quick check took {elapsed:?}"
        );
        let findings = result.unwrap();
        let [finding] = findings.as_slice() else {
            panic!("expected one unreadable folder");
        };
        assert_eq!(finding.id().as_str(), "root.unreadable");
    }
}
