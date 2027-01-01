use std::{future::Future, time::Duration};

use tokio::time::Instant;

use crate::HandlerError;

#[derive(Default)]
pub(crate) struct Steps {
    pub(crate) reviews: Duration,
    pub(crate) confirmation: Duration,
    pub(crate) keys: Duration,
    pub(crate) adoption: Duration,
    pub(crate) replay: Duration,
    pub(crate) first_tail: Duration,
    pub(crate) own_entries: Duration,
    pub(crate) residence: Duration,
    pub(crate) consumers: Duration,
}

impl Steps {
    /// Boxes the step: a wrapper that held it by value would double the step's
    /// size in every caller, and these callers already nest deeply enough to
    /// overflow a 2 MiB thread stack.
    pub(crate) fn measure<'a, T>(
        elapsed: &'a mut Duration,
        future: impl Future<Output = T> + Send + 'a,
    ) -> impl Future<Output = T> + Send + 'a
    where
        T: Send + 'a,
    {
        let future = Box::pin(future);
        async move {
            let started = Instant::now();
            let result = future.await;
            *elapsed += started.elapsed();
            result
        }
    }

    pub(crate) fn log<T>(&self, source: &str, started: Instant, result: &Result<T, HandlerError>) {
        if result.is_err() {
            return;
        }
        let ms = |duration: Duration| duration.as_millis() as u64;
        tracing::info!(target: "hub_join",
            source,
            elapsed_ms = ms(started.elapsed()),
            reviews_ms = ms(self.reviews),
            confirmation_ms = ms(self.confirmation),
            keys_ms = ms(self.keys),
            adoption_ms = ms(self.adoption),
            replay_ms = ms(self.replay),
            first_tail_ms = ms(self.first_tail),
            own_entries_ms = ms(self.own_entries),
            residence_ms = ms(self.residence),
            consumers_ms = ms(self.consumers),
            "hub join apply timing"
        );
    }
}
