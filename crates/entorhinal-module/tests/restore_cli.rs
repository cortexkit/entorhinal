use std::{
    ffi::OsString,
    fs,
    path::Path,
    process::{Command, Output},
};

use cortexkit_restore::{
    answer::{codes, read_lines, AnswerResult, HereNow, ReadOutput},
    call::Call,
    What,
};
use cortexkit_test_support::{ckdev_binary, ScratchDir};
use entorhinal_core::RegistryStore;

#[path = "../src/restore_cli/test_support.rs"]
mod support;

fn child(xdg: &Path) -> Command {
    let mut child = Command::new(ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal")));
    child.env_clear().env("XDG_DATA_HOME", xdg).arg("restore");
    #[cfg(windows)]
    for name in ["SYSTEMROOT", "PATH", "TEMP", "TMP"] {
        if let Some(value) = std::env::var_os(name) {
            child.env(name, value);
        }
    }
    child
}

fn invoke<const N: usize>(xdg: &Path, args: [OsString; N]) -> (Output, ReadOutput) {
    let output = child(xdg).args(&args).output().unwrap();
    let call = Call::parse(&args).unwrap();
    let decoded = read_lines(
        output.stdout.as_slice(),
        &call,
        output.status.code().unwrap(),
    )
    .unwrap_or_else(|error| panic!("{error}: {output:?}"));
    (output, decoded)
}

#[test]
fn restore_cli_binary_wrong_arguments_print_only_usage_on_stderr() {
    let scratch = ScratchDir::new("restore-cli-wrong-call");
    let output = child(scratch.path())
        .args(["--here", "--replace", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
}

#[test]
fn restore_cli_binary_here_reads_empty_running_and_unreadable_stores() {
    let scratch = ScratchDir::new("restore-cli-live-here");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    let read = || invoke(root, ["--here".into(), "--json".into()]).1.answer;
    let empty = read();
    assert_eq!(empty.result, AnswerResult::Nothing);
    assert!(empty.here_now.is_empty());
    assert!(!data.exists());
    let store = RegistryStore::open(&support::descriptor(&data)).unwrap();
    support::register(&store, "pj-0123456789abcd02", &root.join("live-project"));
    assert_eq!(read().here_now, [HereNow::counted(What::PROJECTS, 1)]);
    drop(store);
    fs::write(data.join("store.db"), [0; 128]).unwrap();
    assert_eq!(read().here_now, [HereNow::unreadable_store()]);
}

#[test]
fn restore_cli_binary_check_replace_verify_and_undo_preserve_newer_store() {
    let scratch = ScratchDir::new("restore-cli-place-undo");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let old_root = root.join("old-computer-path");
    support::handoff(&folder, &undo, &old_root);
    let folder_arg = folder.as_os_str().to_owned();
    let (output, check) = invoke(
        root,
        [folder_arg.clone(), "--check".into(), "--json".into()],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(check.answer.result, AnswerResult::WouldPlace);
    assert!(!data.exists());

    let descriptor = support::descriptor(&data);
    let live = RegistryStore::open(&descriptor).unwrap();
    support::register(&live, "pj-0123456789abcd02", &root.join("original-project"));
    drop(live);
    let original = fs::read(data.join("store.db")).unwrap();
    // Manual --check previews what would be replaced without refusing would_delete.
    let (output, check_nonempty) = invoke(
        root,
        [folder_arg.clone(), "--check".into(), "--json".into()],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(check_nonempty.answer.result, AnswerResult::WouldPlace);
    assert_eq!(
        check_nonempty.answer.here_now,
        [HereNow::counted(What::PROJECTS, 1)]
    );
    assert!(check_nonempty.answer.needs_bytes.unwrap_or_default() > 0);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);

    let (output, refused) = invoke(root, [folder_arg.clone(), "--json".into()]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(refused.answer.code, codes::WOULD_DELETE);
    assert_eq!(
        refused.answer.here_now,
        [HereNow::counted(What::PROJECTS, 1)]
    );
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);

    let (output, placed) = invoke(root, [folder_arg, "--replace".into(), "--json".into()]);
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(placed.answer.result, AnswerResult::Placed);
    let replaced = RegistryStore::open(&descriptor).unwrap();
    assert!(replaced.verify().unwrap().ok);
    let restored = replaced.enumerate(None).unwrap();
    assert_eq!(restored.projects.len(), 1);
    assert_eq!(restored.projects[0].project_id, "pj-0123456789abcd01");
    assert!(restored.projects[0].roots.is_empty());
    support::register(
        &replaced,
        "pj-0123456789abcd03",
        &root.join("newer-project"),
    );
    drop(replaced);
    let newer = fs::read(data.join("store.db")).unwrap();
    let (output, undone) = invoke(
        root,
        ["--undo".into(), undo.into_os_string(), "--json".into()],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(undone.answer.result, AnswerResult::Undone);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);
    let taken_back = root.join("undo/taken-back");
    assert_eq!(fs::read(taken_back.join("store.db")).unwrap(), newer);
}
