use std::sync::atomic::Ordering;

use tokio::time::Instant;

use crate::{hub_transport::BARRIER_DEGRADE_AFTER, HealthGauges};

pub(super) const NOT_CHOSEN: &str = "hub_not_chosen";
pub(super) const NOT_CHOSEN_SUMMARY: &str = "No main computer is chosen for your shared list. Run `ck callosum hub set self` here, or connect this computer with the others.";

impl HealthGauges {
    pub(super) fn observe_hub_setup(&self, state: u8) {
        let mut since = self.hub_not_chosen_since.lock().unwrap();
        if state == Self::HUB_SETUP_NOT_SET_UP {
            since.get_or_insert_with(Instant::now);
        } else {
            *since = None;
        }
        self.hub_setup_state.store(state, Ordering::Relaxed);
    }

    pub(super) fn hub_not_chosen(&self) -> bool {
        self.log_mode.load(Ordering::Relaxed) == 3
            && self
                .hub_not_chosen_since
                .lock()
                .unwrap()
                .is_some_and(|since| since.elapsed() >= BARRIER_DEGRADE_AFTER)
    }
}
