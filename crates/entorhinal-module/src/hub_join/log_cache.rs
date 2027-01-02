use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex as StdMutex, Weak},
};

use futures_util::{stream, StreamExt};
use tokio::{
    sync::Mutex,
    time::{timeout_at, Instant},
};

use crate::{hub_identity_log::fleet_id, hub_write::Transport, HandlerError};

use super::{changed, unavailable};

const IN_FLIGHT: usize = 16;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const GENERATION_CHANGED: &str = "join_log_generation_changed";
type Entry = Result<Option<Vec<u8>>, HandlerError>;
type Window = StdMutex<BTreeMap<u64, Entry>>;

pub(super) fn generation_changed(error: &HandlerError) -> bool {
    error.code == GENERATION_CHANGED
}

pub(crate) fn report_error(error: HandlerError) -> HandlerError {
    if generation_changed(&error) {
        changed()
    } else {
        error
    }
}

#[derive(Default)]
pub(crate) struct Cache {
    reads: Arc<Mutex<Reads>>,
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

/// A checked view of one head. Key discovery can open its own view while replay
/// waits for a new key. Readers of a replaced prefix cannot continue on the new
/// history, and overlapping readers share the same memory budget.
pub(crate) struct Reader {
    head: u64,
    fleet: String,
    deadline: Instant,
    reads: Arc<Mutex<Reads>>,
    generation: u64,
    window: Arc<Window>,
}

#[derive(Default)]
struct Reads {
    prefix: Prefix,
    generation: u64,
    // At most one reader keeps an overflow batch. Drop its bytes with that
    // reader instead of retaining them in the longer-lived cache.
    window: Weak<Window>,
}

impl Reads {
    fn clear_window(&mut self) {
        if let Some(window) = std::mem::take(&mut self.window).upgrade() {
            window.lock().unwrap().clear();
        }
    }
}

impl Reader {
    pub(crate) async fn open(
        cache: &Cache,
        fleet: &str,
        transport: &(impl Transport + Sync),
        deadline: Instant,
    ) -> Result<Self, HandlerError> {
        Self::open_with(
            cache,
            fleet,
            deadline,
            transport.log_head(deadline),
            |end| transport.log_entry(end, deadline),
        )
        .await
    }

    pub(crate) async fn open_with<F: Future<Output = Entry>>(
        cache: &Cache,
        fleet: &str,
        deadline: Instant,
        head: impl Future<Output = Result<u64, HandlerError>>,
        fetch: impl FnOnce(u64) -> F,
    ) -> Result<Self, HandlerError> {
        let mut reads = timeout_at(deadline, cache.reads.lock())
            .await
            .map_err(|_| unavailable())?;
        let head = timeout_at(deadline, head)
            .await
            .map_err(|_| unavailable())??;
        if let Some(tip) = reads.prefix.entries.last() {
            let end = reads.prefix.entries.len() as u64;
            if head < end
                || timeout_at(deadline, fetch(end))
                    .await
                    .map_err(|_| unavailable())??
                    .as_deref()
                    != Some(tip)
            {
                reads.prefix = Prefix::default();
                reads.generation = reads.generation.wrapping_add(1);
                reads.clear_window();
            }
        }
        Ok(Self {
            head,
            fleet: fleet.to_owned(),
            deadline,
            reads: cache.reads.clone(),
            generation: reads.generation,
            window: Arc::default(),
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
        if self.generation != reads.generation {
            return Err(HandlerError::new(
                GENERATION_CHANGED,
                "another reader invalidated the shared join log prefix",
            ));
        }
        if let Some(bytes) = reads.prefix.get(sequence) {
            return Ok(Some(bytes.to_vec()));
        }
        let window = Arc::downgrade(&self.window);
        if !reads.window.ptr_eq(&window) {
            reads.clear_window();
            reads.window = window;
        }
        {
            let mut window = self.window.lock().unwrap();
            if let Some(entry) = window.get(&sequence) {
                return entry.clone();
            }
            window.clear();
        }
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
                        self.window
                            .lock()
                            .unwrap()
                            .insert(position, Ok(Some(bytes)));
                    }
                }
                absent => {
                    self.window.lock().unwrap().insert(position, absent);
                    break;
                }
            }
        }
        if let Some(bytes) = reads.prefix.get(sequence) {
            return Ok(Some(bytes.to_vec()));
        }
        self.window
            .lock()
            .unwrap()
            .get(&sequence)
            .cloned()
            .unwrap_or_else(|| Err(unavailable()))
    }
}
