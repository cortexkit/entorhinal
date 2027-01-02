//! The discovery facts the registry uses, without the daemon's manifests.

use std::sync::{Arc, Mutex};

use futures_util::future::{BoxFuture, FutureExt, Shared, WeakShared};
use subc_control::{CatalogEntry, CatalogState, NotReadyReason};
use subc_protocol::manifest::ProviderRole;

use crate::{catalog_consumer, log_client::TransportError, role_leases::declarations};

#[derive(Debug)]
pub(crate) struct ModuleFacts {
    pub(crate) module_id: Box<str>,
    pub(crate) display_name: Option<Box<str>>,
    pub(crate) module_version: Option<Box<str>>,
    pub(crate) incarnation: Option<Box<str>>,
    pub(crate) spawn: Option<u64>,
    pub(crate) state: Option<CatalogState>,
    pub(crate) ready: bool,
    pub(crate) not_ready: Option<NotReadyReason>,
    pub(crate) configured_enabled: Option<bool>,
    pub(crate) first_party: Option<bool>,
    pub(crate) provides: Option<Box<[Box<str>]>>,
    pub(crate) role_lease: Option<Result<declarations::Declaration, Box<str>>>,
    pub(crate) catalog_consumer: bool,
    running: bool,
    present: bool,
}

impl ModuleFacts {
    pub(crate) fn is_running(&self) -> bool {
        self.running
    }

    pub(crate) fn is_present(&self) -> bool {
        self.present
    }

    pub(crate) fn provides(&self, capability: &str) -> bool {
        self.provided().any(|name| name == capability)
    }

    pub(crate) fn provided(&self) -> impl Iterator<Item = &str> {
        self.provides
            .as_deref()
            .into_iter()
            .flatten()
            .map(Box::as_ref)
    }
}

impl From<CatalogEntry> for ModuleFacts {
    fn from(entry: CatalogEntry) -> Self {
        Self {
            running: entry.is_running(),
            present: entry.is_present(),
            module_id: entry.module_id.into_boxed_str(),
            display_name: entry.display_name.map(String::into_boxed_str),
            module_version: entry.module_version.map(String::into_boxed_str),
            incarnation: entry.incarnation.map(String::into_boxed_str),
            spawn: entry.spawn,
            state: entry.state,
            ready: entry.ready,
            not_ready: entry.not_ready,
            configured_enabled: entry.configured_enabled,
            first_party: entry.first_party,
            provides: entry.capabilities.map(|caps| {
                caps.provides.into_iter().map(String::into_boxed_str).collect()
            }),
            role_lease: entry
                .role_declarations
                .get(declarations::CAPABILITY)
                .map(|object| declarations::parse(object).map_err(String::into_boxed_str)),
            catalog_consumer: entry.roles.iter().any(|role| {
                matches!(role, ProviderRole::InternalService { service_id, .. } if service_id == catalog_consumer::SERVICE)
            }),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ModuleTable {
    generation: u64,
    pub(crate) modules: Box<[ModuleFacts]>,
}

impl ModuleTable {
    pub(crate) fn new(generation: u64, modules: Vec<CatalogEntry>) -> Self {
        Self {
            generation,
            modules: modules.into_iter().map(ModuleFacts::from).collect(),
        }
    }

    pub(crate) fn running(&self) -> impl Iterator<Item = &ModuleFacts> {
        self.modules.iter().filter(|entry| entry.is_running())
    }

    #[cfg(test)]
    pub(crate) fn from_catalog(catalog: subc_client_rs::CatalogList) -> Arc<Self> {
        Arc::new(Self::new(catalog.generation, catalog.modules))
    }
}

type ReadResult = Result<Arc<ModuleTable>, TransportError>;
type Fetch = BoxFuture<'static, ReadResult>;

#[derive(Default)]
pub(crate) struct ModuleTableCache {
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    epoch: u64,
    generation: Option<u64>,
    kept: Option<Arc<ModuleTable>>,
    /// How many fetches have started, which also numbers them.
    started: u64,
    flight: Option<Flight>,
}

struct Flight {
    number: u64,
    epoch: u64,
    fetch: WeakShared<Fetch>,
}

impl ModuleTableCache {
    /// Only an acknowledged subscription supplies a generation. Every notice
    /// makes an outstanding fetch ineligible for reuse, even if the daemon
    /// repeated the generation or reconnected with the same number.
    pub(crate) fn watch_generation(&self, generation: Option<u64>) {
        let mut state = self.state.lock().unwrap();
        if generation.is_none() && state.generation.is_none() {
            return;
        }
        state.epoch = state.epoch.wrapping_add(1);
        state.generation = generation;
        state.kept = None;
    }

    pub(crate) fn fetches(&self) -> u64 {
        self.state.lock().unwrap().started
    }

    pub(crate) async fn read(
        self: &Arc<Self>,
        fresh: bool,
        fetch: impl Fn() -> Fetch,
    ) -> ReadResult {
        loop {
            let (flight, current) = {
                let mut state = self.state.lock().unwrap();
                if let Some(table) = state.kept.as_ref().filter(|_| !fresh) {
                    return Ok(table.clone());
                }
                let epoch = state.epoch;
                // The daemon may have answered a fetch that's already on its way
                // before the change a fresh read has to see, so it never joins one.
                let joined = state
                    .flight
                    .as_ref()
                    .filter(|_| !fresh)
                    .and_then(|flight| Some((flight.fetch.upgrade()?, flight.epoch == epoch)));
                match joined {
                    Some(flight) => flight,
                    None => (self.start(&mut state, fetch()), true),
                }
            };
            let result = flight.await;
            if current {
                return result;
            }
            // A reader arriving after a notice can wait for the old fetch to
            // finish, but must not take its result as the new catalog.
        }
    }

    fn start(self: &Arc<Self>, state: &mut CacheState, fetch: Fetch) -> Shared<Fetch> {
        let cache = self.clone();
        let epoch = state.epoch;
        state.started += 1;
        let number = state.started;
        let flight = async move {
            let result = fetch.await;
            let mut state = cache.state.lock().unwrap();
            if state.epoch == epoch {
                state.kept = result
                    .as_ref()
                    .ok()
                    .filter(|table| state.generation == Some(table.generation))
                    .cloned();
            }
            if state.flight.as_ref().is_some_and(|f| f.number == number) {
                state.flight = None;
            }
            result
        }
        .boxed()
        .shared();
        // The last caller timing out should cancel the fetch rather than leave
        // a future (and possibly its wire reply) idle in the cache.
        state.flight = flight.downgrade().map(|fetch| Flight {
            number,
            epoch,
            fetch,
        });
        flight
    }
}

#[cfg(test)]
mod tests;
