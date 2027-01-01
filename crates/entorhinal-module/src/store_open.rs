use std::sync::{Mutex, Weak};

use entorhinal_core::{RegistryError, RegistryStore};

use crate::HandlerError;

const LEGACY_SHARING_UNSUPPORTED: &str = "legacy_sharing_unsupported";

#[derive(Debug)]
pub(super) struct OpenFailure {
    pub(super) log: String,
    pub(super) refusal: Option<HandlerError>,
}

impl OpenFailure {
    pub(super) fn from_open(context: &str, error: RegistryError) -> Self {
        let refusal = match &error {
            _ if error.is_damaged() => Some(crate::store_damage::refusal()),
            RegistryError::Domain { code, message, .. } if code == LEGACY_SHARING_UNSUPPORTED => {
                Some(HandlerError::new(code, message.clone()))
            }
            _ => None,
        };
        Self {
            log: format!("{context}: {error}"),
            refusal,
        }
    }
}

impl From<String> for OpenFailure {
    fn from(log: String) -> Self {
        Self { log, refusal: None }
    }
}

/// The last open refusal. Installation changes it under the store slot lock,
/// so a served lookup never observes an empty slot before its refusal is set.
/// Health can read the reason without taking the store slot lock.
#[derive(Default)]
pub(super) struct Refusal(Mutex<State>);

#[derive(Default)]
struct State {
    refusal: Option<HandlerError>,
    damage: Option<entorhinal_core::store_damage::Damage>,
}

impl Refusal {
    pub(super) fn publish(&self, refusal: Option<HandlerError>) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = State {
            refusal,
            damage: None,
        };
    }

    pub(super) fn attach(&self, store: &RegistryStore) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = State {
            refusal: None,
            damage: Some(store.damage()),
        };
    }

    pub(super) fn damaged(&self) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state
            .damage
            .as_ref()
            .is_some_and(|damage| damage.detected())
            || state
                .refusal
                .as_ref()
                .is_some_and(|error| error.code == crate::store_damage::CODE)
    }

    pub(super) fn get(&self) -> Option<HandlerError> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .refusal
            .clone()
    }

    pub(super) fn lookup(
        &self,
        slot: &Mutex<Option<RegistryStore>>,
        unavailable: impl FnOnce() -> HandlerError,
    ) -> Result<RegistryStore, HandlerError> {
        let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
        if self.damaged() {
            return Err(crate::store_damage::refusal());
        }
        guard
            .clone()
            .ok_or_else(|| self.get().unwrap_or_else(unavailable))
    }

    pub(super) fn lookup_weak(
        &self,
        slot: &Weak<Mutex<Option<RegistryStore>>>,
        unavailable: impl FnOnce() -> HandlerError,
    ) -> Result<RegistryStore, HandlerError> {
        match slot.upgrade() {
            Some(slot) => self.lookup(&slot, unavailable),
            None => Err(unavailable()),
        }
    }
}
