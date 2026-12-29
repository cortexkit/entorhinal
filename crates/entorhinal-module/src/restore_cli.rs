//! Operator restore command. A run's verified step supplies authority and paths;
//! a manual call can only operate on the usual local destination.

use std::{
    ffi::OsString,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use cortexkit_causes::{Cause, Group};
use cortexkit_cli_output::{errln, Report};
use cortexkit_restore::{
    answer::{codes, Answer, AnswerError, AnswerResult, CountRow, HereNow, Progress},
    call::{Call, CallKind, EXIT_WRONG_CALL},
    folder::{Destination, FolderError, Handoff},
    plan::Plan,
    run::{HereReply, Phase, Step},
    What,
};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use entorhinal_core::{
    store_restore::{
        check_offline_restore_lease, inspect_offline_store_here, inspect_store_path_readonly,
        stage_and_adopt_backup_store_guarded, undo_restore_swap, LocalOriginCheck,
        OfflineHereInspection, OfflineInspectError, OfflineRestoreError, RestoreAdoption,
        RestoreInventory,
    },
    SCHEMA_VERSION,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::{
    restore_ops::{
        comes_back_fonsos, decode_restore_run_reply, here_now_rows, identities, RestoreRunClient,
        RestoreRunFetchError, HERE, RESTORE_RUN_TIMEOUT, TAKE_ALL, TAKE_CHECK,
    },
    DEFAULT_STORAGE_NAMESPACE, MODULE_ID,
};

const STORE_ENTRY: &str = "entorhinal/store";
const ORIGIN_REFUSAL: &str = "fonso_not_made_here";
const FONSOS_NOT_TAKEN_OVER: &str = "fonsos_not_taken_over";
const UNKNOWN_SOURCE_CHECK_SENTENCE: &str =
    "CortexKit doesn't know which computer this backup is from, so no Fonsos will be taken over automatically.";
const UNKNOWN_SOURCE_PLACE_SENTENCE: &str =
    "CortexKit doesn't know which computer this backup is from, so its Fonsos weren't taken over. Under Computers, choose the old computer and take them over here.";

// Refusals travel with their structured values up to the single answer writer.
type Decision<T> = Result<T, Box<Answer>>;

#[derive(Deserialize)]
struct JoinedTakeReply {
    comes_back: Vec<CountRow>,
    here_now: Vec<HereNow>,
    skipped_archived: Vec<String>,
    #[serde(default)]
    retired: Vec<String>,
    #[serde(default)]
    taken: Vec<String>,
    #[serde(default)]
    already_here: Vec<String>,
    #[serde(default)]
    unknown_source: bool,
}

#[async_trait::async_trait]
trait JoinedRestoreRpc: Sync {
    async fn restore_here(&self) -> Decision<HereReply>;
    async fn restore_take_check(&self, run: &str) -> Decision<JoinedTakeReply>;
    async fn restore_take_all(&self, run: &str) -> Decision<JoinedTakeReply>;
}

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

struct LiveJoinedRestoreRpc;

impl LiveJoinedRestoreRpc {
    async fn call(&self, method: &str, params: Value) -> Decision<Vec<u8>> {
        let consumer = SubcConsumer::connect_default_local(ConsumerOptions::default())
            .await
            .map_err(|error| {
                tracing::warn!(%error, method, "could not connect to request restore");
                joined_refusal("hub_not_ready", None)
            })?;
        consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: MODULE_ID.into(),
                },
                BindIdentity::new("ck-entorhinal", "operator"),
                json!({"method": method, "params": params})
                    .to_string()
                    .into_bytes(),
                CallOptions {
                    timeout: if method == TAKE_ALL {
                        Duration::from_secs(150)
                    } else {
                        Duration::from_secs(15)
                    },
                    ..CallOptions::default()
                },
            )
            .await
            .map_err(|error| {
                crate::log_client::warn_call_error(MODULE_ID, "management_surface", method, &error);
                match error {
                    CallError::Module(body) => joined_refusal(&body.code, body.detail),
                    _ => joined_refusal("hub_not_ready", None),
                }
            })
    }

    async fn take(&self, method: &str, run: &str) -> Decision<JoinedTakeReply> {
        #[derive(Deserialize)]
        struct Envelope {
            result: JoinedTakeReply,
        }
        let bytes = self.call(method, json!({"restore_run": run})).await?;
        serde_json::from_slice::<Envelope>(&bytes)
            .map(|reply| reply.result)
            .map_err(|_| joined_refusal("hub_not_ready", None))
    }
}

#[async_trait::async_trait]
impl JoinedRestoreRpc for LiveJoinedRestoreRpc {
    async fn restore_here(&self) -> Decision<HereReply> {
        let bytes = self.call(HERE, json!({})).await?;
        HereReply::read(&bytes).map_err(|_| joined_refusal("hub_not_ready", None))
    }

    async fn restore_take_check(&self, run: &str) -> Decision<JoinedTakeReply> {
        self.take(TAKE_CHECK, run).await
    }

    async fn restore_take_all(&self, run: &str) -> Decision<JoinedTakeReply> {
        self.take(TAKE_ALL, run).await
    }
}

fn refused(code: &str, sentence: &str) -> Box<Answer> {
    Box::new(Answer::refused(code, sentence))
}

fn joined_refusal(code: &str, values: Option<Value>) -> Box<Answer> {
    let sentence = match code {
        ORIGIN_REFUSAL => "Some Fonsos were not made on this computer.",
        codes::PLAN_CHANGED => "What would be lost has changed since the restore was confirmed.",
        "hub_not_ready" => "The fleet is not ready to restore these Fonsos.",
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

pub(super) fn run(args: &[OsString]) -> ExitCode {
    let call = match Call::parse(args) {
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
        &LocalRestoreRunClient,
        &LiveJoinedRestoreRpc,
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

async fn write_call<W: Write>(
    call: &Call,
    client: &dyn RestoreRunClient,
    joined: &dyn JoinedRestoreRpc,
    default_data_dir: Option<PathBuf>,
    writer: W,
) -> Result<i32, AnswerError> {
    if call.json {
        let mut progress = Progress::new(writer, What::FONSOS);
        let mut output_error = None;
        let answer = execute(
            call,
            client,
            joined,
            default_data_dir,
            &mut |done, total| {
                // Finish the restore even if a progress line cannot be delivered.
                // A later successful answer cannot repair that incomplete stream.
                if output_error.is_none() {
                    output_error = progress.worked(done, total).err();
                }
            },
        )
        .await;
        if let Some(error) = output_error {
            return Err(error);
        }
        progress.write_answer(&answer)
    } else {
        let answer = execute(call, client, joined, default_data_dir, &mut |_, _| {}).await;
        answer.validate()?;
        let mut report = Report::new(writer);
        writeln!(report, "{}", answer.sentence)?;
        report.flush()?;
        Ok(answer.exit_code())
    }
}

async fn execute(
    call: &Call,
    client: &dyn RestoreRunClient,
    joined: &dyn JoinedRestoreRpc,
    default_data_dir: Option<PathBuf>,
    progress: &mut dyn FnMut(u64, Option<u64>),
) -> Answer {
    let outcome = execute_call(call, client, joined, default_data_dir, progress).await;
    outcome.unwrap_or_else(|answer| *answer)
}

async fn execute_call(
    call: &Call,
    client: &dyn RestoreRunClient,
    joined: &dyn JoinedRestoreRpc,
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
        if plan.joined {
            return execute_joined(phase, run, plan, joined, progress).await;
        }
        Some((plan, step))
    } else {
        None
    };
    let (data_dir, descriptor) = destination(verified.map(|(_, step)| step), default_data_dir)?;
    match &call.kind {
        CallKind::Here => {
            let mut answer = Answer::new(
                AnswerResult::Nothing,
                "The local store was inspected without changing it.",
            );
            answer.here_now = offline_rows(inspect_offline_store_here(&data_dir.join("store.db")))?;
            Ok(answer)
        }
        CallKind::Undo { folder } => {
            if let Some((_, step)) = verified {
                require_same_folder(step.undo.as_deref(), folder)?;
            }
            undo_restore_swap(&data_dir, folder, &descriptor).map_err(restore_error)?;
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

async fn execute_joined(
    phase: Phase,
    run: &str,
    plan: &Plan,
    joined: &dyn JoinedRestoreRpc,
    progress: &mut dyn FnMut(u64, Option<u64>),
) -> Decision<Answer> {
    match phase {
        Phase::Here => {
            let reply = joined.restore_here().await?;
            if let Some(refusal) = reply.refused {
                return Err(joined_refusal(&refusal.code, Some(json!(refusal.values))));
            }
            let mut answer = Answer::new(
                AnswerResult::Nothing,
                "The running store was inspected without changing it.",
            );
            answer.here_now = reply.here_now;
            Ok(answer)
        }
        Phase::Undo => Ok(Answer::new(
            AnswerResult::Nothing,
            "No local files were replaced in a joined restore.",
        )),
        Phase::Check | Phase::Place => {
            let unknown_source = plan.lost.is_none();
            let (mut answer, reply) = if phase == Phase::Check {
                let reply = joined.restore_take_check(run).await?;
                let answer = if unknown_source || reply.unknown_source {
                    Answer::new(AnswerResult::Nothing, UNKNOWN_SOURCE_CHECK_SENTENCE)
                } else {
                    Answer::new(
                        AnswerResult::WouldPlace,
                        "The Fonsos can be brought back from the fleet.",
                    )
                };
                (answer, reply)
            } else {
                let reply = joined.restore_take_all(run).await?;
                if unknown_source || reply.unknown_source {
                    let answer = Answer::new(AnswerResult::Nothing, UNKNOWN_SOURCE_PLACE_SENTENCE)
                        .with_todo(Cause::new(FONSOS_NOT_TAKEN_OVER, Group::OTHER))
                        .map_err(|_| joined_refusal("hub_not_ready", None))?;
                    (answer, reply)
                } else {
                    let done = (reply.taken.len() + reply.retired.len()) as u64;
                    progress(done, Some(done));
                    (
                        Answer::new(
                            AnswerResult::Placed,
                            "The Fonsos were brought back from the fleet.",
                        ),
                        reply,
                    )
                }
            };
            answer.here_now = reply.here_now;
            answer.comes_back = reply.comes_back;
            answer
                .extra
                .insert("skipped_archived".into(), json!(reply.skipped_archived));
            if phase == Phase::Place {
                answer.extra.insert("retired".into(), json!(reply.retired));
                answer.extra.insert("taken".into(), json!(reply.taken));
                answer
                    .extra
                    .insert("already_here".into(), json!(reply.already_here));
            }
            Ok(answer)
        }
        _ => Err(joined_refusal(codes::RUN_UNKNOWN, None)),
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
    match error {
        OfflineRestoreError::InUse => refused(
            codes::IN_USE,
            "The local store is in use. Stop the running module before trying again.",
        ),
        OfflineRestoreError::Backup(error) => backup_error(error),
        OfflineRestoreError::Io(error) if error.kind() == io::ErrorKind::StorageFull => refused(
            codes::NO_ROOM,
            "There is not enough room to restore the store.",
        ),
        _ => refused(
            codes::FOLDER_UNREADABLE,
            "The local store or restore folder could not be used.",
        ),
    }
}

fn offline_rows(inspection: OfflineHereInspection) -> Decision<Vec<HereNow>> {
    match inspection {
        OfflineHereInspection::Missing => Ok(vec![]),
        OfflineHereInspection::Unreadable(error) => {
            tracing::warn!(%error, "could not read local restore inventory");
            Ok(vec![HereNow::unreadable_store()])
        }
        OfflineHereInspection::Joined => Err(refused(
            codes::IN_USE,
            "This store belongs to a fleet. Inspect it through the running module.",
        )),
        OfflineHereInspection::Local {
            origin: LocalOriginCheck::NotMadeHere(bad),
            ..
        } => Err(joined_refusal(
            ORIGIN_REFUSAL,
            Some(json!(identities(&bad))),
        )),
        OfflineHereInspection::Local {
            inventory,
            origin: LocalOriginCheck::MadeHere(fonsos),
        } => here_now_rows(&fonsos, Some(&inventory)).map_err(|_| {
            refused(
                codes::HERE_UNREADABLE,
                "The local store inventory could not be reported.",
            )
        }),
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
        let here_now = offline_rows(inspection)?;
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
        if let Some(step) = step {
            require_same_folder(step.folder.as_deref(), folder)?;
            if step.undo.is_none() || step.document_sha256.is_none() {
                return Err(joined_refusal(codes::RUN_UNKNOWN, None));
            }
        }
        let handoff = Handoff::open(folder, MODULE_ID).map_err(folder_error)?;
        let document_sha256 = handoff.document_sha256().map_err(folder_error)?;
        if let Some((plan, step)) = self.verified {
            if step.document_sha256.as_deref() != Some(&document_sha256) {
                return Err(refused(
                    codes::FOLDER_UNREADABLE,
                    "The backup document does not match the confirmed restore step.",
                ));
            }
            let handoff_source = handoff
                .computer
                .as_ref()
                .and_then(|computer| computer.machine_id.as_deref());
            let plan_source = plan.lost.as_ref().map(|lost| lost.machine_id.as_str());
            // Source IDs are compared only when restoring another computer's
            // backup (`this_computer: false`): restoring this computer's own
            // backup names this computer in `handoff.computer` while `plan.lost`
            // is absent unless the account holds a second entry for it.
            if handoff.this_computer != plan.this_computer
                || (!plan.this_computer && handoff_source != plan_source)
            {
                return Err(refused(
                    codes::FOLDER_UNREADABLE,
                    "The backup source computer does not match the confirmed restore plan.",
                ));
            }
        }
        handoff.verify().map_err(folder_error)?;
        let backup = backup_path(&handoff)?;
        let db_path = self.data_dir.join("store.db");
        if db_path.exists() {
            check_offline_restore_lease(&self.data_dir, &self.descriptor).map_err(restore_error)?;
        }
        let here_now = self.authorize(inspect_offline_store_here(&db_path), check_only, replace)?;
        let inspection = inspect_store_path_readonly(&backup).map_err(backup_error)?;
        let undo = if let Some(step) = step {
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
                source_machine_id: handoff
                    .computer
                    .as_ref()
                    .and_then(|computer| computer.machine_id.as_deref())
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
                |inspection| {
                    under_lease = self.authorize(inspection, false, replace);
                    under_lease.is_ok()
                },
            );
            let mut answer = Answer::new(AnswerResult::Placed, "The local store was restored.");
            answer.here_now = under_lease?;
            placement.map_err(restore_error)?;
            answer.needs_bytes = Some(0);
            answer
        };
        answer.comes_back = comes_back(&inspection.inventory);
        answer.undo = undo;
        Ok(answer)
    }
}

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
                        &UnavailableRestoreRunClient,
                        &LiveJoinedRestoreRpc,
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
            &UnavailableRestoreRunClient,
            &LiveJoinedRestoreRpc,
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
