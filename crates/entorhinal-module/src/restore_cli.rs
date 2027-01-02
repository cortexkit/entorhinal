//! Operator restore command. A run's verified step supplies authority and paths;
//! a manual call can only operate on the usual local destination.

use std::{
    ffi::OsString,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use cortexkit_cli_output::{errln, Report};
use cortexkit_restore::{
    answer::{codes, Answer, AnswerError, AnswerResult, CountRow, HereNow, Progress},
    call::{Call, CallError, CallKind, EXIT_WRONG_CALL},
    folder::{Destination, FolderError, Handoff},
    plan::Plan,
    run::{Phase, Step},
    What,
};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use entorhinal_core::{
    store_restore::{
        check_offline_restore_lease, inspect_offline_store_here, replacement_placement,
        stage_and_adopt_backup_store_guarded, undo_restore_swap, LocalOriginCheck,
        OfflineHereInspection, OfflineInspectError, OfflineRestoreError, ReplacementPlacement,
        RestoreAdoption, RestoreFleet, RestoreInventory, UndoOutcome,
    },
    SCHEMA_VERSION,
};
use serde_json::{json, Value};
use subc_client_rs::{ConsumerOptions, SubcConsumer};

use crate::{
    restore_ops::{
        comes_back_fonsos, decode_restore_run_reply, here_now_rows, identities, RestoreRunClient,
        RestoreRunFetchError, RESTORE_RUN_TIMEOUT,
    },
    DEFAULT_STORAGE_NAMESPACE, MODULE_ID,
};

mod first_start;
pub(crate) mod fleet;
pub(super) use first_start::PendingTakeover;

const STORE_ENTRY: &str = "entorhinal/store";
const ORIGIN_REFUSAL: &str = "fonso_not_made_here";

// Refusals travel with their structured values up to the single answer writer.
type Decision<T> = Result<T, Box<Answer>>;

/// Queries the local CortexKit service for the active restore run while the
/// module itself may be stopped, using the local socket or pipe only (no TCP).
struct LocalRestoreRunClient;

#[async_trait::async_trait]
impl RestoreRunClient for LocalRestoreRunClient {
    async fn fetch_restore_run(
        &self,
        run_id: &str,
    ) -> Result<cortexkit_restore::run::RestoreRunReply, RestoreRunFetchError> {
        let consumer = SubcConsumer::connect_default_local(ConsumerOptions::default())
            .await
            .map_err(|error| {
                tracing::warn!(%error, run = %run_id, "could not reach local service for restore.run");
                RestoreRunFetchError::RunUnknown(format!(
                    "could not reach the local CortexKit service: {error}"
                ))
            })?;
        decode_restore_run_reply(
            run_id,
            consumer.restore_run(run_id, RESTORE_RUN_TIMEOUT).await,
        )
    }
}

fn refused(code: &str, sentence: &str) -> Box<Answer> {
    Box::new(Answer::refused(code, sentence))
}

fn joined_refusal(code: &str, values: Option<Value>) -> Box<Answer> {
    let sentence = match code {
        ORIGIN_REFUSAL => "Some Fonsos were not made on this computer.",
        codes::PLAN_CHANGED => "What would be lost has changed since the restore was confirmed.",
        "hub_not_ready" => "Your other computers are not ready to restore these Fonsos.",
        codes::RUN_UNKNOWN => "The service could not confirm this restore step.",
        "computer_replaced" => "This computer has been replaced and cannot take over Fonsos.",
        _ => "The running module refused the restore.",
    };
    let code = if cortexkit_restore::answer::valid_code(code) {
        code
    } else {
        "hub_not_ready"
    };
    let mut answer = refused(code, sentence);
    if let Some(Value::Object(values)) = values {
        for key in ["ids", "names"] {
            if let Some(value) = values.get(key) {
                answer.extra.insert(key.into(), value.clone());
            }
        }
    }
    answer
}

fn parse_call(args: &[OsString]) -> Result<(Call, Option<RestoreFleet>), CallError> {
    let (call, extras) = Call::parse_with_extras(args)?;
    if extras.since.is_some() {
        // Only for modules that say what is newer here than a backup.
        return Err(CallError::new("unknown argument: --since"));
    }
    let facts = extras
        .facts
        .and_then(|facts| crate::plan_facts::from_value(&Value::Object(facts)));
    Ok((call, facts))
}

pub(super) fn run(args: &[OsString]) -> ExitCode {
    let (call, facts) = match parse_call(args) {
        Ok(call) => call,
        Err(error) => {
            let _ = error.write_report(io::stderr().lock());
            return ExitCode::from(EXIT_WRONG_CALL as u8);
        }
    };
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            errln!("Could not start the restore command: {error}");
            return ExitCode::from(1);
        }
    };
    let default_data_dir = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .map(|path| path.join("cortexkit").join(MODULE_ID));
    match runtime.block_on(write_call(
        &call,
        facts.as_ref(),
        &LocalRestoreRunClient,
        default_data_dir,
        io::stdout().lock(),
    )) {
        Ok(code) => ExitCode::from(code as u8),
        Err(error) => {
            errln!("Could not write the restore answer: {error}");
            ExitCode::from(1)
        }
    }
}

pub(crate) async fn write_call<W: Write>(
    call: &Call,
    facts: Option<&RestoreFleet>,
    client: &dyn RestoreRunClient,
    default_data_dir: Option<PathBuf>,
    writer: W,
) -> Result<i32, AnswerError> {
    if call.json {
        let mut progress = Progress::new(writer, What::FONSOS);
        let mut output_error = None;
        let answer = execute(call, facts, client, default_data_dir, &mut |done, total| {
            // Finish the restore even if a progress line cannot be delivered.
            // A later successful answer cannot repair that incomplete stream.
            if output_error.is_none() {
                output_error = progress.worked(done, total).err();
            }
        })
        .await;
        if let Some(error) = output_error {
            return Err(error);
        }
        progress.write_answer(&answer)
    } else {
        let answer = execute(call, facts, client, default_data_dir, &mut |_, _| {}).await;
        answer.validate()?;
        let mut report = Report::new(writer);
        writeln!(report, "{}", answer.sentence)?;
        report.flush()?;
        Ok(answer.exit_code())
    }
}

async fn execute(
    call: &Call,
    facts: Option<&RestoreFleet>,
    client: &dyn RestoreRunClient,
    default_data_dir: Option<PathBuf>,
    progress: &mut dyn FnMut(u64, Option<u64>),
) -> Answer {
    let outcome = execute_call(call, facts, client, default_data_dir, progress).await;
    outcome.unwrap_or_else(|answer| *answer)
}

async fn execute_call(
    call: &Call,
    facts: Option<&RestoreFleet>,
    client: &dyn RestoreRunClient,
    default_data_dir: Option<PathBuf>,
    progress: &mut dyn FnMut(u64, Option<u64>),
) -> Decision<Answer> {
    let phase = match call.kind {
        CallKind::Here => Phase::Here,
        CallKind::Check { .. } => Phase::Check,
        CallKind::TakeOver { .. } => Phase::Place,
        CallKind::Undo { .. } => Phase::Undo,
    };
    let reply;
    let verified = if let Some(run) = call.run.as_deref() {
        reply = client.fetch_restore_run(run).await.map_err(
            |RestoreRunFetchError::RunUnknown(message)| {
                tracing::warn!(%message, "could not look up restore run");
                joined_refusal(codes::RUN_UNKNOWN, None)
            },
        )?;
        let (plan, step) = reply.verify_step_for(run, MODULE_ID).map_err(|error| {
            tracing::warn!(%error, "could not verify restore run");
            joined_refusal(error.code(), None)
        })?;
        if step.phase != phase {
            return Err(joined_refusal(codes::RUN_UNKNOWN, None));
        }
        Some((plan, step))
    } else {
        None
    };
    let (data_dir, descriptor) = destination(verified.map(|(_, step)| step), default_data_dir)?;
    match &call.kind {
        CallKind::Here => {
            let here = inspect_offline_store_here(&data_dir.join("store.db"));
            if let Some(backup) = facts {
                fleet::offline_placement(backup, &here, verified.map(|(plan, _)| plan))
                    .refusal()?;
            }
            let mut answer = Answer::new(
                AnswerResult::Nothing,
                "The local store was inspected without changing it.",
            );
            answer.here_now = offline_rows(here, false)?;
            Ok(answer)
        }
        CallKind::Undo { folder } => {
            if let Some((_, step)) = verified {
                require_same_folder(step.undo.as_deref(), folder)?;
            }
            if let Some(run) = call.run.as_deref() {
                if let Some(answer) = first_start::undo(&data_dir, &descriptor, run)? {
                    return Ok(answer);
                }
            }
            let outcome =
                undo_restore_swap(&data_dir, folder, &descriptor).map_err(restore_error)?;
            if outcome == UndoOutcome::Undone || call.run.is_some() {
                first_start::undo_replacement_watch(&data_dir, call.run.as_deref())?;
            }
            let mut answer = Answer::new(AnswerResult::Undone, "The local restore was taken back.");
            answer.undo = Some(folder.clone());
            Ok(answer)
        }
        CallKind::Check { folder } | CallKind::TakeOver { folder, .. } => {
            let replace = matches!(call.kind, CallKind::TakeOver { replace: true, .. });
            let offline = OfflineCall {
                data_dir,
                descriptor,
                verified,
                run: call.run.as_deref(),
            };
            offline.take(folder, phase == Phase::Check, replace, progress)
        }
    }
}

fn no_destination() -> Box<Answer> {
    refused(
        codes::NO_DESTINATION,
        "The local store location is not available.",
    )
}

fn destination(
    step: Option<&Step>,
    default_data_dir: Option<PathBuf>,
) -> Decision<(PathBuf, StorageDescriptor)> {
    if let Some(step) = step {
        let value = step.storage.clone().ok_or_else(no_destination)?;
        let descriptor: StorageDescriptor =
            serde_json::from_value(value).map_err(|_| no_destination())?;
        let StorageBackend::Sqlite { path } = &descriptor.backend else {
            return Err(no_destination());
        };
        let path = Path::new(path);
        if descriptor.module_id != MODULE_ID
            || !path.is_absolute()
            || path.file_name().and_then(|name| name.to_str()) != Some("store.db")
        {
            return Err(no_destination());
        }
        let data_dir = path.parent().ok_or_else(no_destination)?.to_owned();
        Ok((data_dir, descriptor))
    } else {
        let data_dir = default_data_dir
            .filter(|path| path.is_absolute())
            .ok_or_else(no_destination)?;
        let path = data_dir.join("store.db");
        let descriptor = StorageDescriptor {
            module_id: MODULE_ID.into(),
            storage_namespace: DEFAULT_STORAGE_NAMESPACE.into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_str().ok_or_else(no_destination)?.into(),
            },
        };
        Ok((data_dir, descriptor))
    }
}

fn require_same_folder(expected: Option<&Path>, actual: &Path) -> Decision<()> {
    let expected = expected.ok_or_else(|| joined_refusal(codes::RUN_UNKNOWN, None))?;
    match (expected.canonicalize(), actual.canonicalize()) {
        (Ok(expected), Ok(actual)) if expected == actual => Ok(()),
        _ => Err(refused(
            codes::FOLDER_UNREADABLE,
            "The folder does not match the confirmed restore step.",
        )),
    }
}

fn folder_error(error: FolderError) -> Box<Answer> {
    tracing::warn!(%error, "could not verify restore handoff");
    let sentence = if error.code() == codes::OTHER_MODULE {
        "The backup folder belongs to a different module."
    } else {
        "The backup folder could not be read or verified."
    };
    refused(error.code(), sentence)
}

fn backup_unreadable() -> Box<Answer> {
    refused(
        codes::FOLDER_UNREADABLE,
        "The backup folder does not contain a readable store file.",
    )
}

fn backup_too_new() -> Box<Answer> {
    refused(
        codes::UPDATE_REQUIRED,
        "The backup needs a newer version of the program.",
    )
}

fn backup_error(error: OfflineInspectError) -> Box<Answer> {
    match error {
        OfflineInspectError::UpdateRequired { .. } => backup_too_new(),
        _ => backup_unreadable(),
    }
}

fn restore_error(error: OfflineRestoreError) -> Box<Answer> {
    tracing::warn!(%error, "offline restore could not finish");
    let reason = error.to_string();
    match error {
        OfflineRestoreError::InUse => refused(
            codes::IN_USE,
            "The local store is in use. Stop the running module before trying again.",
        ),
        OfflineRestoreError::Store(_) | OfflineRestoreError::ReplayMismatch => {
            // The run keeps what a part writes here. The answer itself has no
            // place for a cause that only a developer can use.
            eprintln!("The saved Fonsos and projects could not be brought back: {reason}");
            refused(
                "backup_not_restorable",
                "Fonsos and Projects could not bring the saved Fonsos and projects back. Nothing was changed.",
            )
        }
        OfflineRestoreError::Io(error) if error.kind() == io::ErrorKind::StorageFull => refused(
            codes::NO_ROOM,
            "There is not enough room to restore the store.",
        ),
        OfflineRestoreError::Backup(error) => backup_error(error),
        _ => refused(
            codes::FOLDER_UNREADABLE,
            "The local store or restore folder could not be used.",
        ),
    }
}

fn offline_rows(inspection: OfflineHereInspection, replace_store: bool) -> Decision<Vec<HereNow>> {
    let rows = |fonsos, inventory| {
        here_now_rows(fonsos, inventory).map_err(|_| {
            refused(
                codes::HERE_UNREADABLE,
                "The local store inventory could not be reported.",
            )
        })
    };
    match &inspection {
        OfflineHereInspection::Missing => Ok(vec![]),
        OfflineHereInspection::Unreadable(error) => {
            tracing::warn!(%error, "could not read local restore inventory");
            Ok(vec![HereNow::unreadable_store()])
        }
        OfflineHereInspection::Joined {
            inventory,
            projected_here,
            fleet,
        } => {
            if replace_store {
                rows(&inventory.fonsos, Some(inventory))
            } else {
                let solo = !fleet::has_peers(fleet, fleet.origin.as_deref().unwrap_or_default());
                rows(projected_here, solo.then_some(inventory))
            }
        }
        OfflineHereInspection::Local {
            origin: LocalOriginCheck::NotMadeHere(bad),
            ..
        } => Err(joined_refusal(ORIGIN_REFUSAL, Some(json!(identities(bad))))),
        OfflineHereInspection::Local {
            inventory,
            origin: LocalOriginCheck::MadeHere(fonsos),
        } => rows(fonsos, Some(inventory)),
    }
}

fn comes_back(inventory: &RestoreInventory) -> Vec<CountRow> {
    let mut rows = comes_back_fonsos(inventory.fonsos.len());
    rows.extend(
        [
            (What::PROJECTS, inventory.projects),
            (What::WORKSPACES, inventory.workspaces),
            (What::PACKAGES, inventory.packages),
        ]
        .into_iter()
        .filter(|(_, count)| *count != 0)
        .map(|(what, count)| CountRow::new(what, count)),
    );
    rows
}

fn backup_path(handoff: &Handoff) -> Decision<PathBuf> {
    let entry = handoff
        .entries
        .iter()
        .find(|entry| entry.id == STORE_ENTRY)
        .ok_or_else(backup_unreadable)?;
    if entry.destination() != Some(Destination::File("store.db")) {
        return Err(backup_unreadable());
    }
    if entry
        .formats
        .get("store.db")
        .is_some_and(|version| *version > u64::from(SCHEMA_VERSION))
    {
        return Err(backup_too_new());
    }
    let path = handoff.entry(STORE_ENTRY).map_err(folder_error)?;
    let mut files = fs::read_dir(path).map_err(|_| backup_unreadable())?;
    let file = files
        .next()
        .transpose()
        .map_err(|_| backup_unreadable())?
        .ok_or_else(backup_unreadable)?;
    let metadata = fs::symlink_metadata(file.path()).map_err(|_| backup_unreadable())?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(backup_unreadable());
        }
    }
    if !metadata.is_file() || files.next().is_some() {
        return Err(backup_unreadable());
    }
    Ok(file.path())
}

struct OfflineCall<'a> {
    data_dir: PathBuf,
    descriptor: StorageDescriptor,
    verified: Option<(&'a Plan, &'a Step)>,
    run: Option<&'a str>,
}

impl OfflineCall<'_> {
    fn authorize(
        &self,
        inspection: OfflineHereInspection,
        check_only: bool,
        replace: bool,
    ) -> Decision<Vec<HereNow>> {
        let here_now = offline_rows(inspection, true)?;
        if let Some((plan, _)) = self.verified {
            if let Err(not_in_plan) = plan.may_delete(MODULE_ID, &here_now) {
                return Err(Box::new(not_in_plan.refusal()));
            }
        } else if !check_only && !here_now.is_empty() && !replace {
            let mut answer = refused(codes::WOULD_DELETE, "The restore would replace local data. Confirm it with the replace option before continuing.");
            answer.here_now = here_now;
            return Err(answer);
        }
        Ok(here_now)
    }

    fn take(
        &self,
        folder: &Path,
        check_only: bool,
        replace: bool,
        progress: &mut dyn FnMut(u64, Option<u64>),
    ) -> Decision<Answer> {
        let step = self.verified.map(|(_, step)| step);
        let prepared = fleet::PreparedBackup::read(folder, self.verified)?;
        if !check_only {
            if let Some((run, undo)) = self.run.zip(step.and_then(|step| step.undo.as_deref())) {
                if let Some(placed) = replacement_placement(&self.data_dir, undo, run) {
                    if let Some(handoff_undo) = prepared.handoff.undo.as_deref() {
                        require_same_folder(Some(undo), Path::new(handoff_undo))?;
                    }
                    let mut answer =
                        Answer::new(AnswerResult::Placed, "The local store was restored.");
                    answer.comes_back = comes_back(&prepared.inspection.inventory);
                    answer.undo = Some(undo.to_owned());
                    answer.needs_bytes = Some(0);
                    self.replacement_folders(
                        &prepared.inspection,
                        &prepared.digest,
                        matches!(placed, ReplacementPlacement::Started),
                        &mut answer,
                    );
                    return Ok(answer);
                }
            }
        }
        let db_path = self.data_dir.join("store.db");
        let here = inspect_offline_store_here(&db_path);
        let decision = self.placement(&prepared.inspection.fleet, &here);
        decision.refusal()?;
        if matches!(decision, fleet::Placement::AlreadyCurrent) {
            return Ok(Answer::new(AnswerResult::Nothing, fleet::ALREADY_CURRENT));
        }
        if matches!(decision, fleet::Placement::SameFleet) {
            return self.same_fleet(&prepared, here, check_only);
        }
        let fleet::PreparedBackup {
            handoff,
            path: backup,
            inspection,
            digest: document_sha256,
        } = prepared;
        if db_path.exists() {
            check_offline_restore_lease(&self.data_dir, &self.descriptor).map_err(restore_error)?;
        }
        let here_now = self.authorize(here, check_only, replace)?;
        let undo = if let Some(step) = step {
            if step.undo.is_none() {
                return Err(joined_refusal(codes::RUN_UNKNOWN, None));
            }
            if let Some(handoff_undo) = handoff.undo.as_deref() {
                require_same_folder(step.undo.as_deref(), Path::new(handoff_undo))?;
            }
            step.undo.clone()
        } else {
            handoff.undo.as_deref().map(PathBuf::from)
        };
        let mut answer = if check_only {
            let mut answer =
                Answer::new(AnswerResult::WouldPlace, "The local store can be restored.");
            answer.needs_bytes = Some(inspection.file_bytes.saturating_mul(2));
            answer.here_now = here_now;
            answer
        } else {
            let undo_dir = undo.as_deref().ok_or_else(|| {
                refused(
                    codes::FOLDER_UNREADABLE,
                    "An undo folder is required to replace the local store.",
                )
            })?;
            let adoption = RestoreAdoption {
                preserve_fleet_for: self.verified.map(|(plan, _)| plan.here.machine_id.as_str()),
                source_machine_id: self
                    .verified
                    .and_then(|(plan, _)| plan.lost.as_ref())
                    .map(|lost| lost.machine_id.as_str())
                    .or(inspection.fleet.origin.as_deref())
                    .or_else(|| {
                        handoff
                            .computer
                            .as_ref()
                            .and_then(|computer| computer.machine_id.as_deref())
                    })
                    .unwrap_or("unknown"),
                restore_run: self
                    .run
                    .or(handoff.restore_run.as_deref())
                    .unwrap_or(&document_sha256),
                this_computer: handoff.this_computer,
                now_ms: crate::unix_millis(),
            };
            let mut under_lease = Ok(here_now);
            let placement = stage_and_adopt_backup_store_guarded(
                &backup,
                &self.data_dir,
                undo_dir,
                &self.descriptor,
                adoption,
                Some(&mut |done, total| progress(done, Some(total))),
                |here| {
                    under_lease = match self.placement(&inspection.fleet, &here) {
                        fleet::Placement::ReplaceStore => self.authorize(here, false, replace),
                        fleet::Placement::SameFleet | fleet::Placement::AlreadyCurrent => {
                            Err(joined_refusal(codes::PLAN_CHANGED, None))
                        }
                        other => other.refusal().map(|()| Vec::new()),
                    };
                    under_lease.is_ok()
                },
            );
            let mut answer = Answer::new(AnswerResult::Placed, "The local store was restored.");
            answer.here_now = under_lease?;
            placement.map_err(restore_error)?;
            if let Err(error) = first_start::end_folder_watch(&self.data_dir) {
                undo_restore_swap(&self.data_dir, undo_dir, &self.descriptor)
                    .map_err(restore_error)?;
                return Err(error);
            }
            answer.needs_bytes = Some(0);
            self.replacement_folders(&inspection, &document_sha256, false, &mut answer);
            answer
        };
        answer.comes_back = comes_back(&inspection.inventory);
        answer.undo = undo;
        Ok(answer)
    }
}

#[cfg(test)]
pub(crate) mod fleet_fixtures;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod cli_output_tests {
    use super::*;
    use crate::{cli_output_tests::FailingWriter, restore_ops::UnavailableRestoreRunClient};
    use cortexkit_test_support::ScratchDir;
    use std::io::ErrorKind;

    #[tokio::test]
    async fn restore_cli_reports_ignore_only_broken_pipes_and_json_requires_a_flush() {
        let scratch = ScratchDir::new("restore-cli-output");
        let mut call = Call::parse(&[OsString::from("--here")]).unwrap();
        for json in [false, true] {
            call.json = json;
            for fail in [FailingWriter::Write, FailingWriter::Flush] {
                for kind in [ErrorKind::BrokenPipe, ErrorKind::Other] {
                    let result = write_call(
                        &call,
                        None,
                        &UnavailableRestoreRunClient,
                        Some(scratch.path().to_path_buf()),
                        fail(kind),
                    )
                    .await;
                    if !json && kind == ErrorKind::BrokenPipe {
                        assert_eq!(result.unwrap(), 0);
                    } else {
                        assert!(matches!(result, Err(AnswerError::Io { .. })), "{result:?}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn restore_cli_keeps_progress_flush_failure_after_placing_store() {
        #[derive(Default)]
        struct FailFirstFlush {
            bytes: Vec<u8>,
            flushed: bool,
        }
        impl Write for FailFirstFlush {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.bytes.write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                if std::mem::replace(&mut self.flushed, true) {
                    Ok(())
                } else {
                    Err(io::Error::other("progress flush failed"))
                }
            }
        }

        let scratch = ScratchDir::new("restore-cli-progress-flush");
        let root = scratch.path();
        let folder = root.join("handoff");
        let data = root.join("data");
        test_support::handoff(&folder, &root.join("undo"), &root.join("old-project"));
        let call = Call::parse(&[folder.into_os_string(), "--json".into()]).unwrap();
        let mut writer = FailFirstFlush::default();
        let result = write_call(
            &call,
            None,
            &UnavailableRestoreRunClient,
            Some(data.clone()),
            &mut writer,
        )
        .await;
        assert!(data.join("store.db").is_file(), "the restore must finish");
        let first = writer.bytes.split(|&byte| byte == b'\n').next().unwrap();
        let progress: Value = serde_json::from_slice(first).unwrap();
        assert!(progress.get("progress").is_some(), "{progress}");
        assert!(matches!(result, Err(AnswerError::Io { .. })), "{result:?}");
    }
}
