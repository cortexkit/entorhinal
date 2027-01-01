use std::{collections::BTreeMap, future::Future, sync::Arc};

use futures_util::{stream, StreamExt};
use tokio::{
    sync::{Mutex, OwnedMutexGuard},
    time::{timeout_at, Instant},
};

use crate::{hub_identity_log::fleet_id, hub_write::Transport, HandlerError};

use super::{changed, unavailable};

const IN_FLIGHT: usize = 16;
const MAX_BYTES: usize = 64 * 1024 * 1024;
type Entry = Result<Option<Vec<u8>>, HandlerError>;

#[derive(Default)]
pub(crate) struct Cache {
    prefix: Arc<Mutex<Prefix>>,
}

#[derive(Default)]
struct Prefix {
    entries: Vec<Box<[u8]>>,
    bytes: usize,
}

impl Prefix {
    fn get(&self, sequence: u64) -> Option<&[u8]> {
        let index = usize::try_from(sequence.checked_sub(1)?).ok()?;
        self.entries.get(index).map(Box::as_ref)
    }

    fn retain(&mut self, sequence: u64, bytes: Vec<u8>) -> Result<(), Vec<u8>> {
        if sequence != self.entries.len() as u64 + 1 {
            return Err(bytes);
        }
        // The index also counts against the bound, even for tiny entries.
        let slot_bytes = std::mem::size_of::<Box<[u8]>>();
        let capacity = self.entries.capacity();
        let free = MAX_BYTES - self.bytes - capacity * slot_bytes;
        if bytes.len() > free {
            return Err(bytes);
        }
        if self.entries.len() == capacity {
            let slots = (free - bytes.len()) / slot_bytes;
            if slots == 0 {
                return Err(bytes);
            }
            self.entries
                .reserve_exact(slots.min(capacity.max(IN_FLIGHT)));
        }
        self.bytes += bytes.len();
        self.entries.push(bytes.into_boxed_slice());
        Ok(())
    }
}

/// A checked view for one replay. Hold the prefix lock until the replay drops
/// this reader so another report cannot replace its bytes under verification.
pub(crate) struct Reader {
    head: u64,
    fleet: String,
    deadline: Instant,
    reads: Mutex<Reads>,
}

struct Reads {
    prefix: OwnedMutexGuard<Prefix>,
    // Entries past the memory limit are shared only within the current batch.
    window: BTreeMap<u64, Entry>,
}

impl Reader {
    pub(crate) async fn open(
        cache: &Cache,
        fleet: &str,
        transport: &(impl Transport + Sync),
        deadline: Instant,
    ) -> Result<Self, HandlerError> {
        let mut prefix = timeout_at(deadline, cache.prefix.clone().lock_owned())
            .await
            .map_err(|_| unavailable())?;
        let head = timeout_at(deadline, transport.log_head(deadline))
            .await
            .map_err(|_| unavailable())??;
        if let Some(tip) = prefix.entries.last() {
            let end = prefix.entries.len() as u64;
            if head < end
                || timeout_at(deadline, transport.log_entry(end, deadline))
                    .await
                    .map_err(|_| unavailable())??
                    .as_deref()
                    != Some(tip)
            {
                *prefix = Prefix::default();
            }
        }
        Ok(Self {
            head,
            fleet: fleet.to_owned(),
            deadline,
            reads: Mutex::new(Reads {
                prefix,
                window: BTreeMap::new(),
            }),
        })
    }

    pub(crate) fn head(&self) -> u64 {
        self.head
    }

    pub(crate) async fn entry<F: Future<Output = Entry>>(
        &self,
        sequence: u64,
        deadline: Instant,
        fetch: impl Fn(u64, Instant) -> F,
    ) -> Entry {
        let deadline = self.deadline.min(deadline);
        if Instant::now() >= deadline {
            return Err(unavailable());
        }
        if sequence == 0 || sequence > self.head {
            return Ok(None);
        }
        let mut reads = timeout_at(deadline, self.reads.lock())
            .await
            .map_err(|_| unavailable())?;
        if let Some(bytes) = reads.prefix.get(sequence) {
            return Ok(Some(bytes.to_vec()));
        }
        if let Some(entry) = reads.window.get(&sequence) {
            return entry.clone();
        }
        reads.window.clear();
        let end = self.head.min(sequence.saturating_add(IN_FLIGHT as u64 - 1));
        let mut batch = stream::iter(sequence..=end)
            .map(|position| {
                let request = fetch(position, deadline);
                async move {
                    let result = timeout_at(deadline, request)
                        .await
                        .unwrap_or_else(|_| Err(unavailable()));
                    (position, result)
                }
            })
            .buffered(IN_FLIGHT);
        while let Some((position, result)) = batch.next().await {
            match result {
                Ok(Some(bytes)) => {
                    if position == 1 && fleet_id(&bytes).as_deref() != Some(&self.fleet) {
                        return Err(changed());
                    }
                    // Store each ordered reply as it arrives, before waiting for
                    // the others. Cancellation or an error leaves a usable prefix.
                    if let Err(bytes) = reads.prefix.retain(position, bytes) {
                        reads.window.insert(position, Ok(Some(bytes)));
                    }
                }
                absent => {
                    reads.window.insert(position, absent);
                    break;
                }
            }
        }
        if let Some(bytes) = reads.prefix.get(sequence) {
            return Ok(Some(bytes.to_vec()));
        }
        reads
            .window
            .get(&sequence)
            .cloned()
            .unwrap_or_else(|| Err(unavailable()))
    }
}
