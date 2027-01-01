//! A small, advisory projection of fleet membership for a restore plan.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use entorhinal_core::{store_restore::RestoreFleet, RegistryError, RegistryStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
    time::Instant,
};

use crate::move_driver::SqlOperations;

pub(super) use entorhinal_core::store_restore::PLAN_FACTS_FOLDER as FOLDER;
const FILE: &str = "plan-facts.json";
const MAX_BYTES: usize = 1024;
const MAX_COMPUTERS: usize = 5;

#[derive(Serialize, Deserialize)]
struct Facts {
    v: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    computers: Option<Vec<Computer>>,
}

#[derive(Serialize, Deserialize)]
struct Computer {
    id: String,
    name: Option<String>,
}

fn is_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(super) fn from_bytes(bytes: &[u8]) -> Option<RestoreFleet> {
    if bytes.len() > MAX_BYTES {
        return None;
    }
    let Facts {
        v,
        group,
        computers,
    } = serde_json::from_slice(bytes).ok()?;
    let id = group.filter(|id| v == 1 && is_id(id))?;
    let computers = computers?;
    if computers.len() > MAX_COMPUTERS || computers.iter().any(|computer| !is_id(&computer.id)) {
        return None;
    }
    let count = computers.len();
    // The writer already excluded the source computer. A hint has no source
    // identity to assert or compare with this computer's recorded origin.
    let fleet = RestoreFleet {
        id: Some(id),
        members: computers.into_iter().map(|c| (c.id, c.name)).collect(),
        ..RestoreFleet::default()
    };
    (fleet.members.len() == count).then_some(fleet)
}

pub(super) fn from_value(value: &Value) -> Option<RestoreFleet> {
    let mut buffer = [0; MAX_BYTES];
    let mut unused = buffer.as_mut_slice();
    serde_json::to_writer(&mut unused, value).ok()?;
    let len = MAX_BYTES - unused.len();
    from_bytes(&buffer[..len])
}

fn encode(fleet: RestoreFleet, own: Option<&str>) -> Vec<u8> {
    let group = fleet.id.filter(|id| is_id(id) && own.is_some());
    let computers = group.as_ref().map(|_| {
        let mut computers: Vec<_> = fleet
            .members
            .into_iter()
            .filter(|(id, _)| Some(id.as_str()) != own && is_id(id))
            .map(|(id, name)| Computer { id, name })
            .collect();
        computers.sort_unstable_by(|a, b| {
            a.name
                .is_none()
                .cmp(&b.name.is_none())
                .then_with(|| a.id.cmp(&b.id))
        });
        computers.truncate(MAX_COMPUTERS);
        computers
    });
    let mut facts = Facts {
        v: 1,
        group,
        computers,
    };
    loop {
        let bytes = serde_json::to_vec(&facts).expect("plan facts are JSON data");
        if bytes.len() <= MAX_BYTES {
            return bytes;
        }
        // Keep ids and labels intact: dropping from the end preserves the
        // named peers most useful to someone reconnecting a computer.
        facts
            .computers
            .as_mut()
            .expect("only labels can exceed the limit")
            .pop();
    }
}

fn publish(data: &Path, bytes: &[u8], compare_disk: bool) -> io::Result<()> {
    let folder = data.join(FOLDER);
    match fs::symlink_metadata(&folder) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Err(io::Error::other("plan facts path is not a directory")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            subc_os::create_private_directory_exclusive(&folder)?;
        }
        Err(error) => return Err(error),
    }
    let path = folder.join(FILE);
    if compare_disk {
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() => {
                let mut existing = Vec::new();
                File::open(&path)?
                    .take((MAX_BYTES + 1) as u64)
                    .read_to_end(&mut existing)?;
                if existing == bytes {
                    return Ok(());
                }
            }
            Ok(_) => return Err(io::Error::other("plan facts path is not a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }

    // Keep staging outside the filetree so a concurrent backup can only see
    // the published file, never a partial file or a second entry.
    let mut random = [0; 16];
    getrandom::getrandom(&mut random).map_err(|error| io::Error::other(error.to_string()))?;
    let temp = data.join(format!(
        ".plan-facts-{:032x}.tmp",
        u128::from_le_bytes(random)
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&temp)?;
    let synced = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);
    let result = synced.and_then(|()| subc_os::durable_replace(&temp, &path).map_err(Into::into));
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result?;
    #[cfg(unix)]
    File::open(data)?.sync_all()?;
    Ok(())
}

type StoreSlot = Mutex<Option<RegistryStore>>;

#[derive(Default)]
pub(super) struct Publisher {
    running: Mutex<Option<Running>>,
    sql: Arc<SqlOperations>,
}

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Publisher {
    pub(super) fn start(&self, slot: &Arc<StoreSlot>) {
        let mut running = self.running.lock().unwrap();
        if running.is_some() {
            return;
        }
        let (wake, changes) = watch::channel(());
        {
            let guard = slot.lock().unwrap();
            let Some(store) = guard.as_ref() else { return };
            store.set_restore_fleet_listener(Arc::new(move || {
                wake.send_replace(());
            }));
        }
        let slot = Arc::downgrade(slot);
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run(slot, changes, stopped, self.sql.clone()));
        *running = Some(Running { stop, task });
    }

    pub(super) async fn stop(&self) {
        let running = self.running.lock().unwrap().take();
        if let Some(Running { stop, task }) = running {
            let _ = stop.send(());
            let _ = task.await;
        }
        self.sql.wait().await;
    }
}

async fn run(
    slot: Weak<StoreSlot>,
    mut changes: watch::Receiver<()>,
    mut stopped: oneshot::Receiver<()>,
    sql: Arc<SqlOperations>,
) {
    let mut state = Publication::default();
    let mut finishing = false;
    loop {
        let weak = slot.clone();
        let job = tokio::task::spawn_blocking(sql.tracked(move || {
            state.refresh(&weak);
            state
        }));
        match job.await {
            Ok(updated) => state = updated,
            Err(error) => {
                tracing::warn!(%error, "restore plan facts publisher stopped");
                return;
            }
        }
        if finishing {
            return;
        }
        tokio::select! {
            stop = &mut stopped => {
                if stop.is_err() { return }
                // A clean stop may interrupt the quiet period just after a
                // fleet commit. Flush its last view for the stopped backup.
                finishing = true;
            }
            ready = wait_for_changes(&mut changes) => if !ready { return },
        }
    }
}

async fn wait_for_changes(changes: &mut watch::Receiver<()>) -> bool {
    if changes.changed().await.is_err() {
        return false;
    }
    // Busy fleets can commit continuously. Absorb bursts without letting
    // ongoing requests indefinitely postpone refreshing the backup hint.
    let limit = Instant::now() + Duration::from_secs(10);
    loop {
        let quiet = (Instant::now() + Duration::from_secs(1)).min(limit);
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(quiet) => return true,
            next = changes.changed() => if next.is_err() { return false },
        }
    }
}

fn snapshot(slot: &Weak<StoreSlot>) -> Result<Option<(PathBuf, Vec<u8>)>, RegistryError> {
    let Some(store) = slot.upgrade().and_then(|slot| slot.lock().unwrap().clone()) else {
        return Ok(None);
    };
    if store.is_foreign() {
        return Ok(None);
    }
    let fleet = store.restore_fleet()?;
    let own = match &fleet.origin {
        Some(own) => Some(own.clone()),
        None if fleet.id.is_some() => store.own_member_box()?,
        None => None,
    };
    Ok(Some((
        store.store_folder().to_owned(),
        encode(fleet, own.as_deref()),
    )))
}

#[derive(Default)]
struct Publication {
    observed: Option<Vec<u8>>,
    written: Option<Vec<u8>>,
}

impl Publication {
    fn refresh(&mut self, slot: &Weak<StoreSlot>) {
        // Snapshot owns its path and bytes; it releases the reader, store clone
        // and slot mutex before any file operation.
        let (data, bytes) = match snapshot(slot) {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(%error, "reading restore plan facts");
                return;
            }
        };
        if self.observed.as_ref() == Some(&bytes) {
            return;
        }
        self.observed = Some(bytes.clone());
        if self.written.as_ref() == Some(&bytes) {
            return;
        }
        match publish(&data, &bytes, self.written.is_none()) {
            Ok(()) => self.written = Some(bytes),
            Err(error) => {
                // A failed sync can still have changed the file. Compare it
                // again on the next change rather than trusting cached bytes.
                self.written = None;
                tracing::warn!(path = %data.join(FOLDER).join(FILE).display(), %error, "writing restore plan facts");
            }
        }
    }
}

#[cfg(test)]
mod tests;
