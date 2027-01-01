use std::{collections::BTreeMap, time::Duration};
use tokio::time::Instant;

const FIRST_RETRY: Duration = Duration::from_secs(1);
const WRAP_REFUSED_CAP: Duration = Duration::from_secs(60);
const OTHER_ERROR_CAP: Duration = Duration::from_secs(300);

#[derive(Clone, Copy)]
pub(super) struct JoinJob {
    pub(super) at: Instant,
    backoff: Duration,
}

impl JoinJob {
    fn ready() -> Self {
        Self {
            at: Instant::now(),
            backoff: FIRST_RETRY,
        }
    }
}

#[derive(Default)]
pub(super) struct JoinQueue {
    pub(super) requests: BTreeMap<String, u64>,
    // None is this computer's import/request job; each other box retries on its own schedule.
    pub(super) pending: BTreeMap<Option<String>, JoinJob>,
}

impl JoinQueue {
    pub(super) fn next(&self) -> Option<(Option<String>, JoinJob)> {
        self.pending
            .iter()
            .min_by_key(|(_, job)| job.at)
            .map(|(key, job)| (key.clone(), *job))
    }

    pub(super) fn wake(&mut self, peer: Option<String>) {
        self.pending.entry(peer).or_insert_with(JoinJob::ready);
    }

    pub(super) fn wake_all(&mut self) {
        self.wake(None);
        for peer in self.requests.keys().cloned().collect::<Vec<_>>() {
            self.wake(Some(peer));
        }
    }

    /// A membership change or a new answer to our wrap request can make an
    /// operation that the vault just refused succeed now.
    pub(super) fn reset_own(&mut self) {
        self.pending.insert(None, JoinJob::ready());
    }

    pub(super) fn retry(&mut self, peer: Option<String>, job: JoinJob, code: &str) {
        let cap = if code == "fleet_wrap_refused" {
            WRAP_REFUSED_CAP
        } else {
            OTHER_ERROR_CAP
        };
        let delay = job.backoff.min(cap);
        self.pending.insert(
            peer,
            JoinJob {
                at: Instant::now() + delay,
                backoff: (delay * 2).min(cap),
            },
        );
    }
}

#[cfg(test)]
mod tests;
