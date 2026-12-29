//! End-to-end archive restore and direct move coverage for Fonsos bound to a
//! rootless (`--no-folder`) project, alongside the folder-backed control.

use super::{
    progress::{hand_over, watched_move},
    *,
};
use crate::two_machine_acceptance::archives::samples as archive_samples;

const PROJECT: &str = "pj-nomad";
const MODULES: &[&str] = &["entorhinal", "runner"];

fn bind_project(machine: &ArchiveMachine, rootless: bool) {
    machine
        .machine
        .store()
        .apply_entry("fixture.project", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO project(project_id,name,rootless) VALUES(?1,'nomad',?2)",
                rusqlite::params![PROJECT, i64::from(rootless)],
            )?;
            tx.execute(
                "UPDATE agent SET role='head',project_id=?1 WHERE agent_id=?2",
                rusqlite::params![PROJECT, AGENT],
            )?;
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn rootless_project_agent_archives_and_restores_without_local_roots() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, MODULES);
    let b = world.machine(B, MODULES);
    bind_project(&a, true);
    bind_project(&b, true);
    ready(&a, &b).await;
    let mut records = Records::default();

    // Archive and restore back onto the same computer with no local roots.
    let first = archive_samples::admit(
        &mut records,
        &a,
        RELAY,
        ARCHIVE,
        archive_request("archive-same"),
        "11111111111111111111111111111111",
    )
    .await;
    a.drive_to(&first, MoveStep::Done).await;
    claim_ready(&a, "archived").await;
    let restore_same = archive_samples::admit(
        &mut records,
        &a,
        RELAY,
        RESTORE,
        restore_request(&first, "restore-same"),
        "22222222222222222222222222222222",
    )
    .await;
    a.drive_to(&restore_same, MoveStep::Done).await;

    // Archive again and restore onto the second computer, also with zero roots.
    claim_ready(&a, "held_here").await;
    let second = archive_samples::admit(
        &mut records,
        &a,
        RELAY,
        ARCHIVE,
        archive_request("archive-peer"),
        "33333333333333333333333333333333",
    )
    .await;
    a.drive_to(&second, MoveStep::Done).await;
    claim_ready(&b, "archived").await;
    let restore_peer = archive_samples::admit(
        &mut records,
        &b,
        RELAY,
        RESTORE,
        restore_request(&second, "restore-peer"),
        "44444444444444444444444444444444",
    )
    .await;
    b.drive_to(&restore_peer, MoveStep::Done).await;
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn rootless_project_agent_moves_while_folder_backed_without_root_aborts() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, MODULES);
    let b = world.machine(B, MODULES);
    bind_project(&a, true);
    bind_project(&b, true);
    ready(&a, &b).await;

    let mut move_records = MoveRecords::default();
    let cut = start(&mut move_records, &a, "move-rootless").await;
    a.drive_to(&cut, MoveStep::Published).await;
    watched_move(&b, &cut, hub_moves::State::Published).await;
    hand_over(&a, &b, &cut).await;
    b.drive_to(&cut, MoveStep::Done).await;
    a.drive_to(&cut, MoveStep::Released).await;

    // Control: a folder-backed project with zero local roots on the receiving
    // computer still aborts restore with project_not_checked_out.
    for machine in [&a, &b] {
        machine
            .machine
            .store()
            .apply_entry("fixture.rooted", "{}", "fixture", None, |tx| {
                tx.execute(
                    "UPDATE project SET rootless=0 WHERE project_id=?1",
                    [PROJECT],
                )?;
                Ok(())
            })
            .unwrap();
    }
    let mut records = Records::default();
    claim_ready(&b, "held_here").await;
    let archive = archive_samples::admit(
        &mut records,
        &b,
        RELAY,
        ARCHIVE,
        archive_request("archive-rooted"),
        "55555555555555555555555555555555",
    )
    .await;
    b.drive_to(&archive, MoveStep::Done).await;
    claim_ready(&a, "archived").await;
    let restore = archive_samples::admit(
        &mut records,
        &a,
        RELAY,
        RESTORE,
        restore_request(&archive, "restore-rooted-missing-checkout"),
        "66666666666666666666666666666666",
    )
    .await;
    a.drive_to(&restore, MoveStep::Aborted).await;
    assert_eq!(
        a.row(&restore).reason.as_deref(),
        Some("project_not_checked_out")
    );
    ArchiveMachine::close_all([a, b]).await;
}
