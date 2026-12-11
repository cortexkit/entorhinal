//! Account-local durable revokes from Cingulate. Grants never leave this store.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
#[cfg(not(test))]
use cortexkit_bus_client::{BusClient, BusClientOptions, EventDelivery, EventItem, EventReader};
#[cfg(not(test))]
use cortexkit_bus_naming::AccountNames;
use entorhinal_core::grant_revoke::RevokeOutcome;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::{
    sync::watch,
    time::{timeout_at, Instant},
};

#[cfg(not(test))]
use super::log_client::SubcConnector;
use super::{
    permissions::{Revoker, REVOKE_BOUND},
    ProjectsHandler, MODULE_ID,
};

pub(super) const CAPABILITY: &str = "grant-revoke/v1";
#[cfg(not(test))]
const DURABLE: &str = "m_entorhinal_revokes";
const CINGULATE: &str = "cingulate";
#[cfg(not(test))]
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
#[cfg(not(test))]
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const DRAIN_WAIT: Duration = Duration::from_secs(2);

pub(super) struct FirstDrain(watch::Sender<bool>);

impl Default for FirstDrain {
    fn default() -> Self {
        Self(watch::channel(false).0)
    }
}

impl FirstDrain {
    pub(super) fn ready(&self) -> bool {
        *self.0.borrow()
    }

    pub(super) fn complete(&self) {
        self.0.send_replace(true);
    }

    pub(super) async fn wait(&self, deadline: Instant) -> bool {
        let mut drain = self.0.subscribe();
        timeout_at(
            deadline.min(Instant::now() + DRAIN_WAIT),
            drain.wait_for(|ready| *ready),
        )
        .await
        .is_ok_and(|ready| ready.is_ok())
    }
}

#[derive(Deserialize)]
struct Revoke {
    revoke_id: String,
    module: String,
    grant_id: String,
    requested_at_ms: i64,
}

#[derive(Serialize)]
struct Confirmation {
    revoke_id: String,
    grant_id: String,
    outcome: RevokeOutcome,
    applied_at_ms: i64,
}

#[async_trait]
trait Delivery: Send {
    fn body(&self) -> &[u8];
    async fn ack(self) -> Result<(), String>;
    async fn term(self) -> Result<(), String>;
}

#[async_trait]
trait Inbox: Send {
    type Delivery: Delivery;
    async fn is_empty(&mut self) -> Result<bool, String>;
    async fn next(&mut self) -> Result<Option<Self::Delivery>, String>;
    async fn publish(&mut self, revoke_id: &str, body: Vec<u8>) -> Result<(), String>;
}

#[async_trait]
#[cfg(not(test))]
impl Delivery for EventDelivery {
    fn body(&self) -> &[u8] {
        &self.body
    }

    async fn ack(self) -> Result<(), String> {
        EventDelivery::ack(&self).await.map_err(|e| e.to_string())
    }

    async fn term(self) -> Result<(), String> {
        EventDelivery::term(&self).await.map_err(|e| e.to_string())
    }
}

#[cfg(not(test))]
struct BusInbox {
    client: BusClient,
    reader: EventReader,
}

#[cfg(not(test))]
impl BusInbox {
    async fn connect(
        connector: &SubcConnector,
        reachability: &super::bus_health::Tracker,
    ) -> Result<Self, String> {
        let consumer = connector.consumer().await.map_err(|e| format!("{e:?}"))?;
        let mut options = BusClientOptions::new(MODULE_ID).map_err(|e| e.to_string())?;
        options.startup_grace = Duration::ZERO;
        let client = reachability
            .connect_bus(BusClient::connect(consumer, options))
            .await
            .map_err(|e| e.to_string())?;
        let reader = client
            .event_reader(DURABLE)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Self { client, reader })
    }
}

#[async_trait]
#[cfg(not(test))]
impl Inbox for BusInbox {
    type Delivery = EventDelivery;

    async fn is_empty(&mut self) -> Result<bool, String> {
        // EventReader::next waits through empty pulls. Until the SDK exposes
        // drain state, ask the bus for the provisioned durable's counters.
        let names = AccountNames::derive(self.client.acct()).map_err(|e| e.to_string())?;
        let js = async_nats::jetstream::new(self.client.connection().client());
        let consumer = js
            .get_consumer_from_stream::<async_nats::jetstream::consumer::pull::Config, _, _>(
                DURABLE,
                &names.streams().event,
            )
            .await
            .map_err(|e| e.to_string())?;
        let info = consumer.cached_info();
        // A previous reader instance may have pulled a revoke without confirming it.
        Ok(info.num_pending == 0 && info.num_ack_pending == 0)
    }

    async fn next(&mut self) -> Result<Option<EventDelivery>, String> {
        match self.reader.next().await.map_err(|e| e.to_string())? {
            EventItem::Delivery(item)
                if item.subject.module == CINGULATE
                    && item.subject.event == "grant_revoke"
                    && item.subject.version == 1
                    && item.subject.reader.as_deref() == Some(MODULE_ID) =>
            {
                Ok(Some(item))
            }
            EventItem::Delivery(item) => {
                tracing::warn!(subject = ?item.subject, "discarding an unexpected grant revoke subject");
                Delivery::term(item).await?;
                Ok(None)
            }
            EventItem::Malformed(item) => {
                tracing::warn!(reason = ?item.reason, "discarding a malformed grant revoke delivery");
                item.term().await.map_err(|e| e.to_string())?;
                Ok(None)
            }
            _ => Err("unrecognized grant revoke delivery".into()),
        }
    }

    async fn publish(&mut self, revoke_id: &str, body: Vec<u8>) -> Result<(), String> {
        let id = format!("{MODULE_ID}:grant_revoke_applied:{revoke_id}");
        self.client
            .publish_event("grant_revoke_applied", 1, Some(CINGULATE), &id, body)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

struct Worker {
    revoker: Revoker,
    drain: Arc<FirstDrain>,
    clock: fn() -> i64,
}

impl Worker {
    #[cfg(not(test))]
    async fn run(self, connector: SubcConnector, reachability: Arc<super::bus_health::Tracker>) {
        let mut backoff = INITIAL_BACKOFF;
        loop {
            if self.revoker.local_store_ready() {
                let result = async {
                    let mut inbox = BusInbox::connect(&connector, &reachability).await?;
                    loop {
                        if let Err(error) = self.step(&mut inbox).await {
                            break Err::<(), _>(error);
                        }
                        backoff = INITIAL_BACKOFF;
                    }
                }
                .await;
                if let Err(error) = result {
                    tracing::warn!(%error, "grant revoke reader will retry");
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    async fn step(&self, inbox: &mut impl Inbox) -> Result<(), String> {
        if !self.drain.ready() && inbox.is_empty().await? {
            self.drain.complete();
        }
        let Some(item) = inbox.next().await? else {
            return Ok(());
        };
        let revoke = match serde_json::from_slice::<Revoke>(item.body()) {
            Ok(revoke)
                if revoke.module == MODULE_ID
                    && !revoke.revoke_id.is_empty()
                    && !revoke.grant_id.is_empty() =>
            {
                revoke
            }
            _ => {
                tracing::warn!("discarding an invalid grant revoke body");
                return item.term().await;
            }
        };
        let outcome = self
            .revoker
            .apply(
                revoke.grant_id.clone(),
                Some(revoke.requested_at_ms),
                json!(subc_protocol::Principal::Reserved {
                    module_id: CINGULATE.into()
                }),
                Instant::now() + REVOKE_BOUND,
            )
            .await
            .map_err(|e| format!("{}: {}", e.code, e.message))?;
        let confirmation = Confirmation {
            revoke_id: revoke.revoke_id,
            grant_id: revoke.grant_id,
            outcome,
            applied_at_ms: (self.clock)(),
        };
        let body = serde_json::to_vec(&confirmation).map_err(|e| e.to_string())?;
        inbox.publish(&confirmation.revoke_id, body).await?;
        item.ack().await
    }
}

impl ProjectsHandler {
    fn grant_revoke_worker(&self) -> Worker {
        Worker {
            revoker: self.permission_revoker(),
            drain: self.grant_revoke_drain.clone(),
            clock: self.clock,
        }
    }

    #[cfg(not(test))]
    pub(super) fn start_grant_revokes(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut task = self.grant_revoke_task.lock().unwrap();
        if task.is_none() {
            *task = Some(tokio::spawn(self.grant_revoke_worker().run(
                SubcConnector::from_args(std::env::args_os().skip(1)),
                self.health.local_bus.clone(),
            )));
        }
    }

    #[cfg(test)]
    pub(super) async fn stop_grant_revokes(&self) {
        let task = self.grant_revoke_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.permission_revoke_sql.wait().await;
    }
}

#[cfg(test)]
#[path = "grant_revokes_tests.rs"]
mod tests;
