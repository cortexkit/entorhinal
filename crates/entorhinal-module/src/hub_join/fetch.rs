//! Fetch retained keys on the target connection before replay or adoption.

use std::sync::{Arc, Mutex, Weak};

use cortexkit_claustrum_client::CredentialResolver;
use entorhinal_core::hub_store::HubAttemptWrite;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout_at, Duration, Instant},
};

use super::{keys_pending, log_cache, removed, scoped_refusal, unavailable, JoinKeys, Target};
use crate::{
    fleet_record::{self, Header},
    hub_epoch::{
        joining::{self, Request, WrapReader, MAX_EPOCHS},
        EpochReader,
    },
    hub_identity_log::{fleet_id, Link, LogTransport, Scratch},
    hub_membership::{AnchorSource, Membership},
    hub_transport::Session,
    hub_write::{new_op_id, HubSql, KvEntry, Transport},
    HandlerError, HealthGauges,
};
type Readiness = Result<(), HandlerError>;
const FETCH_BUDGET: Duration = Duration::from_secs(25);

#[derive(Default)]
pub(crate) struct Slot(Option<Fetch>);

struct Fetch {
    target: Target,
    cancel: watch::Sender<bool>,
    status: watch::Receiver<Readiness>,
    task: JoinHandle<()>,
}

impl Slot {
    pub(crate) async fn stop(&mut self) {
        if let Some(fetch) = &mut self.0 {
            fetch.cancel.send_replace(true);
            // Let any vault import finish before the caller drops the keys.
            let _ = (&mut fetch.task).await;
            self.0 = None;
        }
    }

    pub(crate) async fn start<T: LogTransport, U>(
        &mut self,
        target: &Target,
        own_box: &str,
        health: &Arc<HealthGauges>,
        sql: &HubSql,
        link: &Link<T, U>,
    ) -> Readiness {
        if !health.hub.movement.fetches_keys_for(target) {
            return Err(unavailable());
        }
        if let Some(fetch) = &self.0 {
            if &fetch.target == target && !*fetch.cancel.borrow() && !fetch.task.is_finished() {
                return fetch.status.borrow().clone();
            }
        }
        self.stop().await;
        if !health.hub.movement.fetches_keys_for(target) {
            return Err(unavailable());
        }
        let connection = Arc::new(Connection {
            target: target.clone(),
            own_box: own_box.into(),
            health: Arc::downgrade(health),
            transport: Arc::downgrade(&link.transport),
            cache: health.hub.movement.join_log(target),
            log: tokio::sync::Mutex::new(None),
        });
        let signer = link.signer.clone();
        let source = AnchorSource {
            own_box: own_box.into(),
            peers: link.peers.clone(),
            signer: link.signer.clone(),
        };
        let sql = sql.clone();
        let vault = link.vault.clone();
        let (cancel, mut cancelled) = watch::channel(false);
        let (publish, status) = watch::channel(Err(keys_pending()));
        let task = tokio::spawn(async move {
            let result = async {
                let deadline = Instant::now() + FETCH_BUDGET;
                // Keep the scanner's checkpoints and register cache out of
                // the installed fleet's database.
                let (_scratch, store) = sql.copy(deadline, "hub_join_keys", Scratch::open).await?;
                let slot = Arc::new(Mutex::new(Some(store)));
                let isolated = sql.for_scratch(&slot);
                let membership = Arc::new(Membership::new(
                    connection.clone(),
                    isolated.clone(),
                    source,
                ));
                let reader = EpochReader::new(
                    connection.clone(),
                    membership,
                    isolated,
                    vault,
                    connection.own_box.clone(),
                    0,
                    Arc::default(),
                );
                let mut request = None;
                let mut first = true;
                while sql.available() && !*cancelled.borrow() {
                    let Some(health) = connection.health.upgrade() else {
                        break;
                    };
                    if !health.hub.movement.has_join_target(&connection.target) {
                        break;
                    }
                    let keys = health.hub.movement.join_keys.get();
                    drop(health);
                    let deadline = Instant::now() + FETCH_BUDGET;
                    let mut diagnosis = None;
                    let result = async {
                        if first {
                            let bytes = connection
                                .log_entry(1, deadline)
                                .await?
                                .ok_or_else(unavailable)?;
                            if fleet_id(&bytes).as_deref() != Some(&connection.target.fleet) {
                                return Err(unavailable());
                            }
                            first = false;
                        }
                        fetch(
                            &reader,
                            signer.as_ref(),
                            keys.as_ref(),
                            &mut request,
                            &cancelled,
                            deadline,
                            &mut diagnosis,
                        )
                        .await
                    }
                    .await;
                    if let Err(error) = &result {
                        tracing::debug!(code = %error.code, "target fleet keys not ready");
                    }
                    if let Some(health) = connection.health.upgrade() {
                        let movement = &health.hub.movement;
                        movement.for_current_join(&connection.target, || {
                            if let Some(error) = diagnosis {
                                movement.join_wait.fetch_result(&Err(error));
                            } else {
                                movement.join_wait.fetch_result(&result);
                            }
                        });
                    }
                    let _ = publish.send_replace(result);
                    tokio::select! {
                        _ = sleep(Duration::from_millis(500)) => {},
                        _ = cancelled.changed() => break,
                    }
                }
                Ok::<(), HandlerError>(())
            }
            .await;
            if let Err(error) = result {
                if let Some(health) = connection.health.upgrade() {
                    let movement = &health.hub.movement;
                    movement.for_current_join(&connection.target, || {
                        movement.join_wait.fetch_result(&Err(error.clone()));
                    });
                }
                let _ = publish.send_replace(Err(error));
            }
        });
        self.0 = Some(Fetch {
            target: target.clone(),
            cancel,
            status,
            task,
        });
        Err(keys_pending())
    }
}

struct Connection<T> {
    target: Target,
    own_box: String,
    health: Weak<HealthGauges>,
    transport: Weak<T>,
    cache: Arc<log_cache::Cache>,
    log: tokio::sync::Mutex<Option<Arc<log_cache::Reader>>>,
}

impl<T: LogTransport> Connection<T> {
    fn check(&self) -> Result<Arc<HealthGauges>, HandlerError> {
        self.health
            .upgrade()
            .filter(|health| health.hub.movement.fetches_keys_for(&self.target))
            .ok_or_else(unavailable)
    }

    async fn session(&self, deadline: Instant) -> Result<Session, HandlerError> {
        self.check()?;
        let transport = self.transport.upgrade().ok_or_else(unavailable)?;
        let session = transport
            .seed_session(deadline)
            .await?
            .ok_or_else(unavailable)?;
        self.check()?;
        if session.hub.as_ref() != Some(&self.target.hub) {
            return Err(unavailable());
        }
        Ok(session)
    }

    async fn remote_head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.session(deadline).await?.log_head(deadline).await
    }

    async fn remote_entry(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        self.session(deadline)
            .await?
            .log_entry(sequence, deadline)
            .await
    }

    async fn write_request(
        &self,
        header: &Header,
        bytes: Vec<u8>,
        expected: u64,
        deadline: Instant,
    ) -> Readiness {
        let session = self.session(deadline).await?;
        self.check()?
            .hub
            .require_join_request(&self.target, &self.own_box, &header.key)?;
        session
            .update(&header.key, bytes, expected, &header.entry_id, deadline)
            .await?;
        Ok(())
    }
}

impl<T: LogTransport> Transport for Connection<T> {
    async fn log_head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        // Key discovery needs the live head even while replay is checking an
        // older one. Only the matching prefix is shared between those views.
        let reader = log_cache::Reader::open_with(
            &self.cache,
            &self.target.fleet,
            deadline,
            self.remote_head(deadline),
            |end| self.remote_entry(end, deadline),
        )
        .await?;
        let head = reader.head();
        *self.log.lock().await = Some(Arc::new(reader));
        Ok(head)
    }

    async fn log_entry(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        self.check()?;
        let reader = self.log.lock().await.clone();
        match reader {
            Some(reader) => reader
                .entry(sequence, deadline, |p, d| self.remote_entry(p, d))
                .await
                .map_err(log_cache::report_error),
            None => self.remote_entry(sequence, deadline).await,
        }
    }

    async fn kv_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<KvEntry>, HandlerError> {
        Transport::kv_entry(&self.session(deadline).await?, key, deadline).await
    }

    async fn kv_fence_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<KvEntry>, HandlerError> {
        self.session(deadline)
            .await?
            .kv_fence_entry(key, deadline)
            .await
    }

    async fn send(
        &self,
        _: &HubAttemptWrite,
        _: &str,
        _: Instant,
    ) -> Result<Option<u64>, HandlerError> {
        Err(HandlerError::new("hub_not_ready", "joining another hub"))
    }
}

async fn fetch<T: LogTransport>(
    reader: &EpochReader<Connection<T>>,
    signer: &dyn CredentialResolver,
    keys: &dyn JoinKeys,
    request: &mut Option<Request>,
    cancelled: &watch::Receiver<bool>,
    deadline: Instant,
    diagnosis: &mut Option<HandlerError>,
) -> Readiness {
    let connection = &reader.transport;
    let membership = &reader.membership;
    let fleet = &connection.target.fleet;
    let own = &connection.own_box;
    let head = connection.log_head(deadline).await?;
    membership.discover(head, deadline).await?;
    if membership.removed_at(own, head).is_some() {
        return Err(removed());
    }
    let registered = reader.join_committed_epoch(head, deadline).await;
    let epoch = match registered {
        Ok(Some(epoch)) if (1..=MAX_EPOCHS).contains(&epoch) => epoch,
        Ok(_) => return Err(keys_pending()),
        Err(error) => {
            tracing::debug!(code = %error.code, "target epoch register not verified");
            *diagnosis = Some(error);
            return Err(keys_pending());
        }
    };
    if has_keys(keys, fleet, epoch).await? {
        *request = None;
        return Ok(());
    }
    if let Some(sent) = request {
        let key = joining::manifest_key(own, sent);
        let assembly = WrapReader {
            transport: connection.as_ref(),
            membership,
            applied: head,
            require_publication: true,
        }
        .assemble(&key, deadline)
        .await;
        let assembly = match assembly {
            Ok(Some(assembly)) => assembly,
            Ok(None) => return Err(keys_pending()),
            Err(error) => {
                // A rejected value can occupy this request's response slot.
                // Use a fresh request id to give a fleet member another chance.
                *request = None;
                tracing::debug!(code = %error.code, "target fleet wrap refused");
                *diagnosis = Some(error);
                return Err(keys_pending());
            }
        };
        if assembly.through_epoch() != epoch {
            *request = None;
            return Err(keys_pending());
        }
        if connection.remote_head(deadline).await? != head || *cancelled.borrow() {
            return Err(keys_pending());
        }
        connection.check()?;
        keys.import(fleet, assembly.wrap()).await.map_err(|error| {
            *diagnosis = Some(error.clone());
            scoped_refusal(error)
        })?;
        *request = None;
        return if has_keys(keys, fleet, epoch).await? {
            Ok(())
        } else {
            Err(keys_pending())
        };
    }

    let key = joining::request_key(own);
    let expected = connection
        .kv_fence_entry(&key, deadline)
        .await?
        .map_or(0, |entry| entry.revision);
    let next = Request::new(None)?;
    let header = Header {
        kind: "wrapreq".into(),
        key,
        writer: own.clone(),
        writer_ep: membership.open_episode(own, head).ok_or_else(removed)?,
        entry_id: new_op_id()?,
    };
    let wire = next.wire();
    let signed = timeout_at(
        deadline,
        fleet_record::prepare(signer, reader.vault.as_ref(), &header, &wire),
    )
    .await
    .map_err(|_| unavailable())??;
    if !*cancelled.borrow() {
        connection
            .write_request(&header, signed.into_bytes(), expected, deadline)
            .await?;
        *request = Some(next);
    }
    Err(keys_pending())
}

async fn has_keys(keys: &dyn JoinKeys, fleet: &str, epoch: u64) -> Result<bool, HandlerError> {
    match keys.request(fleet, epoch).await.map_err(scoped_refusal) {
        Ok(()) => Ok(true),
        Err(error) if error.code == "join_keys_pending" => Ok(false),
        Err(error) => Err(error),
    }
}
