use super::{
    box_id, fleet_record, poll_peer_keys, Key, PeerAnchor, PeerKeysRead, PeerRoster,
    PEER_POLL_PERIOD,
};
use crate::{
    log_client::{service_call_error, SubcConnector, TransportError},
    HandlerError,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cortexkit_fleet_records::{DeviceKey, KeyBook};
use futures_util::{
    future::BoxFuture,
    stream::{self, BoxStream},
    FutureExt, StreamExt,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, RouteHandle, SubscribeOptions, Subscription};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{self, Instant};

const METHOD: &str = "callosum.peer_keys_read";
const WATCH: &str = "callosum.peer_keys_watch";
const IDENTITY: &str = "callosum.identity_read";
const COMPUTERS: &str = "callosum.computers_read";
const KEYBOOK: &str = "callosum.fleet_keybook_read";
/// An app is waiting while the keybook is read, and a prompt can always take
/// the place of the answer.
const KEYBOOK_TIMEOUT: Duration = Duration::from_secs(5);
/// An operator's rename waits for this read, so a silent Callosum must not
/// hold it for long.
const ACCOUNT_NAME_TIMEOUT: Duration = Duration::from_secs(2);
/// Without a peer-key watch, how long an answer from `COMPUTERS` serves an
/// unchanged roster, so the roster poll does not repeat that read every time.
const PERSON_PAIRED_MAX_AGE: Duration = Duration::from_secs(60);
const PERSON_PAIRED_RETRY: Duration = Duration::from_secs(30);
const WATCH_RETRY_MIN: Duration = Duration::from_secs(1);
const WATCH_RETRY_MAX: Duration = Duration::from_secs(5 * 60);

#[cfg(test)]
#[path = "watch_tests.rs"]
mod watch_tests;

mod person_paired;
pub(crate) use person_paired::PersonPaired;

pub(in crate::hub_membership) fn key_id(bytes: &[u8]) -> String {
    entorhinal_catalog::hex(&Sha256::digest(bytes)[..8])
}

pub(crate) struct Callosum {
    pub connector: SubcConnector,
    pub local: Arc<dyn LocalComputer>,
    pub person_paired: PersonPaired,
}

#[async_trait]
pub(crate) trait LocalComputer: Send + Sync {
    async fn member_id(&self, connector: &SubcConnector) -> Result<String, HandlerError>;
}

#[derive(Default)]
pub(crate) struct LocalIdentity {
    saved: tokio::sync::Mutex<Option<(RouteHandle, Result<String, HandlerError>)>>,
}

#[async_trait]
impl LocalComputer for LocalIdentity {
    async fn member_id(&self, connector: &SubcConnector) -> Result<String, HandlerError> {
        let on_error = |error| {
            crate::log_client::warn_call_error("callosum", "management_surface", IDENTITY, &error);
            identity_error(service_call_error(error))
        };
        let consumer = connector.consumer().await.map_err(identity_error)?;
        let mut saved = self.saved.lock().await;
        let route = consumer
            .open_route(target(), bind_identity(), CallOptions::default())
            .await
            .map_err(on_error)?;
        if let Some((previous, result)) = saved.as_ref() {
            if *previous == route {
                return result.clone();
            }
        }
        let result = consumer
            .request(&route, request(IDENTITY), CallOptions::default())
            .await
            .map_err(on_error)
            .and_then(|bytes| decode_reply(&bytes))
            .and_then(identity);
        if !result
            .as_ref()
            .is_err_and(|error| error.code == "local_identity_unavailable")
        {
            *saved = Some((route, result.clone()));
        }
        result
    }
}

fn identity(reply: Value) -> Result<String, HandlerError> {
    let fingerprint = reply["fingerprint_hex"]
        .as_str()
        .filter(|id| box_id(id))
        .ok_or_else(invalid_reply)?;
    Ok(format!("fed-computer:{fingerprint}"))
}

fn identity_error(error: TransportError) -> HandlerError {
    match error {
        TransportError::Refusal { code, .. } if code == "fed_internal" => {
            HandlerError::new("fed_internal", "Callosum could not read its local identity")
        }
        TransportError::Refusal { code, .. } if code != "fed_not_ready" => {
            HandlerError::new(&code, "Callosum refused its local identity read")
        }
        _ => HandlerError::new(
            "local_identity_unavailable",
            "Callosum local identity is not available yet",
        ),
    }
}

#[cfg(test)]
mod identity_tests {
    use super::*;

    struct TestComputer(Value);

    #[async_trait]
    impl LocalComputer for TestComputer {
        async fn member_id(&self, _: &SubcConnector) -> Result<String, HandlerError> {
            identity(self.0.clone())
        }
    }

    #[tokio::test]
    async fn hub_callosum_identity_reply_accepts_new_fields_but_not_bad_fingerprints() {
        let reply = json!({"fingerprint_hex":"ab".repeat(16), "x25519_pubkey_hex":"23".repeat(32),
            "ed25519_pubkey_hex":"45".repeat(32), "future":true});
        let callosum = Callosum {
            connector: SubcConnector::default(),
            local: Arc::new(TestComputer(reply)),
            person_paired: PersonPaired::default(),
        };
        assert_eq!(callosum.own_fingerprint().await.unwrap(), "ab".repeat(16));
        for fingerprint in ["AB".repeat(16), "ab".repeat(15), "g0".repeat(16)] {
            assert_eq!(
                identity(json!({"fingerprint_hex":fingerprint}))
                    .unwrap_err()
                    .code,
                "invalid_reply"
            );
        }
    }

    fn refusal(code: &str) -> TransportError {
        TransportError::Refusal {
            code: code.into(),
            detail: None,
            message: None,
        }
    }

    #[test]
    fn hub_callosum_identity_not_ready_can_retry() {
        assert_eq!(
            identity_error(refusal("fed_not_ready")).code,
            "local_identity_unavailable"
        );
    }

    #[test]
    fn hub_callosum_identity_internal_is_not_retried() {
        assert_eq!(identity_error(refusal("fed_internal")).code, "fed_internal");
    }
}

/// Reads Callosum's record of this computer, without caching it.
#[async_trait]
pub(crate) trait IdentityRead: Send + Sync {
    async fn identity_read(&self) -> Result<Value, TransportError>;
}

pub(crate) struct CallosumIdentity(pub Arc<SubcConnector>);

#[async_trait]
impl IdentityRead for CallosumIdentity {
    async fn identity_read(&self) -> Result<Value, TransportError> {
        let bytes = self
            .0
            .consumer()
            .await?
            .call(
                target(),
                bind_identity(),
                request(IDENTITY),
                CallOptions::default(),
            )
            .await
            .map_err(service_call_error)?;
        decode_reply(&bytes).map_err(|_| TransportError::Unavailable)
    }
}

/// The name Callosum has for this computer, trimmed, or None while it has no
/// usable one. Callosum refuses `fed_not_ready` just after it starts and omits
/// the name until it knows one, so failures here are ordinary and only logged
/// at debug.
pub(crate) async fn account_name(source: &dyn IdentityRead) -> Option<String> {
    let reply = match time::timeout(ACCOUNT_NAME_TIMEOUT, source.identity_read()).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(error)) => {
            tracing::debug!(
                method = IDENTITY,
                ?error,
                "Callosum has no computer name yet"
            );
            return None;
        }
        Err(_) => {
            tracing::debug!(method = IDENTITY, "timed out reading the computer name");
            return None;
        }
    };
    let name = crate::member::valid_name(reply["account_name"].as_str()?);
    if name.is_none() {
        tracing::debug!(
            method = IDENTITY,
            "Callosum's computer name is empty or longer than a member name allows"
        );
    }
    name
}

/// Reads which devices of the person may sign permissions right now.
#[async_trait]
pub(crate) trait FleetKeybook: Send + Sync {
    async fn devices(&self) -> Result<FleetDevices, HandlerError>;
}

/// The devices that may sign at the time of the read, by key fingerprint.
/// Currently-removed devices (`removed_after >= registered_at_ms`) and
/// unregistered rows (`registered_at_ms == 0`) are left out, so `verify` knows
/// no key for them; a re-registered device (`removed_after < registered_at_ms`)
/// keeps its `removed_after` watermark so `cortexkit_fleet_records::verify`
/// still rejects signatures made before the removal.
#[derive(Clone, Debug, Default)]
pub(crate) struct FleetDevices(BTreeMap<String, DeviceKey>);

impl KeyBook for FleetDevices {
    fn device(&self, fingerprint: &str) -> Option<DeviceKey> {
        self.0.get(fingerprint).cloned()
    }

    /// A computer can't allow anything, so none is ever offered as a signer.
    fn computer(&self, _: &str) -> Vec<[u8; 32]> {
        vec![]
    }
}

impl FleetDevices {
    /// Reads only `devices` of the reply. Its other lists, such as devices
    /// that only answer a tap, prove no presence check.
    pub(crate) fn decode(reply: &Value) -> Result<Self, HandlerError> {
        #[derive(Deserialize)]
        struct Device {
            fingerprint: String,
            public_key_b64url: String,
            registered_at_ms: u64,
            #[serde(default)]
            removed_after: Option<u64>,
        }
        let rows = reply["devices"].as_array().ok_or_else(|| {
            HandlerError::new("invalid_reply", "invalid Callosum device keybook reply")
        })?;
        // A row this build can't read is a device it doesn't trust.
        let devices = rows
            .iter()
            .filter_map(|row| Device::deserialize(row).ok())
            .filter(|device| {
                device.registered_at_ms > 0
                    && device
                        .removed_after
                        .is_none_or(|removed| removed < device.registered_at_ms)
            })
            .filter_map(|device| {
                let key = DeviceKey {
                    public_key: URL_SAFE_NO_PAD.decode(device.public_key_b64url).ok()?,
                    registered_at_ms: device.registered_at_ms,
                    removed_after: device.removed_after,
                };
                Some((device.fingerprint, key))
            })
            .collect();
        Ok(Self(devices))
    }
}

pub(crate) struct CallosumKeybook(pub Arc<SubcConnector>);

#[async_trait]
impl FleetKeybook for CallosumKeybook {
    async fn devices(&self) -> Result<FleetDevices, HandlerError> {
        let reply = time::timeout(KEYBOOK_TIMEOUT, call(&self.0, KEYBOOK))
            .await
            .map_err(|_| unavailable())??;
        FleetDevices::decode(&reply)
    }
}

#[async_trait]
impl PeerKeysRead for Callosum {
    async fn peer_keys_read(&self) -> Result<Vec<PeerAnchor>, HandlerError> {
        let peers = decode(&self.read().await?)?;
        Ok(self.person_paired.mark(&self.connector, peers).await)
    }

    async fn computer_display_name(&self, box_id: &str) -> Option<String> {
        person_paired::computer_name(&self.connector, box_id).await
    }

    fn peer_key_updates(self: Arc<Self>) -> BoxStream<'static, PeerRoster> {
        stream::unfold((self, PeerUpdates::Starting), |(source, mut state)| async {
            let roster = state.next(&source).await;
            Some((roster, (source, state)))
        })
        .boxed()
    }

    async fn own_fingerprint(&self) -> Result<String, HandlerError> {
        self.local
            .member_id(&self.connector)
            .await?
            .strip_prefix("fed-computer:")
            .filter(|id| box_id(id))
            .map(str::to_owned)
            .ok_or_else(invalid_reply)
    }

    async fn fleet_peers(&self) -> Result<Vec<(String, String)>, HandlerError> {
        let reply = self.read().await?;
        let peers = reply["peers"].as_array().ok_or_else(invalid_reply)?;
        Ok(peers
            .iter()
            .filter_map(|peer| {
                if peer["class"]
                    .as_str()
                    .is_some_and(|class| class != "computer")
                {
                    return None;
                }
                let id = peer["machine_id"].as_str().filter(|id| box_id(id))?;
                let fingerprint = peer["fingerprint"].as_str().filter(|id| box_id(id))?;
                Some((id.to_owned(), fingerprint.to_owned()))
            })
            .collect())
    }

    async fn wrap_peers(&self) -> Result<Vec<(Option<String>, String)>, HandlerError> {
        wrap_peers(&self.read().await?)
    }
}

/// The vault counts a computer if it has published its wrap key, which Callosum
/// shows to the vault alone. A vault publishes its record key together with it,
/// and that one is public. So go by the record key: a computer that was paired
/// but hasn't been heard from yet has neither, and naming it here would make
/// the vault refuse the mint.
fn wrap_peers(reply: &Value) -> Result<Vec<(Option<String>, String)>, HandlerError> {
    Ok(reply["peers"]
        .as_array()
        .ok_or_else(invalid_reply)?
        .iter()
        .filter(|peer| {
            peer["class"]
                .as_str()
                .is_none_or(|class| class == "computer")
                && peer
                    .pointer("/key_record/keys/fleet_record_ed25519/pub")
                    .and_then(Value::as_str)
                    .is_some_and(|key| fleet_record::is_hex(key, 64))
        })
        .filter_map(|peer| {
            let fingerprint = peer["fingerprint"].as_str().filter(|id| box_id(id))?;
            let id = peer["machine_id"].as_str().filter(|id| box_id(id));
            Some((id.map(str::to_owned), fingerprint.to_owned()))
        })
        .collect())
}

enum PeerUpdates {
    Starting,
    Watching {
        watch: Subscription,
        /// The last roster and when to ask again which of its computers a
        /// person paired. The watch does not repeat an unchanged roster.
        retry: Option<(Instant, Vec<PeerAnchor>)>,
    },
    Polling {
        reads: BoxStream<'static, PeerRoster>,
        open: BoxFuture<'static, Option<OpenWatch>>,
        next_delay: Duration,
    },
}

type OpenWatch = (Subscription, Vec<PeerAnchor>);

impl PeerUpdates {
    async fn next(&mut self, source: &Arc<Callosum>) -> PeerRoster {
        match self {
            Self::Starting => {
                if let Some(opened) = open_watch(source).await {
                    return Ok(self.watching(source, opened).await);
                }
            }
            Self::Watching { watch, retry } => loop {
                let retry_at = retry.as_ref().map(|(at, _)| *at);
                tokio::select! {
                    biased;
                    notice = next_notice(watch) => match notice {
                        Some(peers) => return Ok(refresh_person_paired(source, retry, peers).await),
                        None => break,
                    },
                    () = async { time::sleep_until(retry_at.expect("scheduled retry")).await },
                        if retry_at.is_some() =>
                    {
                        let (_, peers) = retry.take().expect("scheduled retry");
                        let peers = refresh_person_paired(source, retry, peers).await;
                        if retry.is_none() {
                            return Ok(peers);
                        }
                    }
                }
            },
            Self::Polling { .. } => {}
        }
        if !matches!(self, Self::Polling { .. }) {
            *self = Self::Polling {
                reads: poll_peer_keys(source.clone(), Instant::now()),
                open: reopen_after(source.clone(), WATCH_RETRY_MIN),
                next_delay: WATCH_RETRY_MIN * 2,
            };
        }
        let Self::Polling {
            reads,
            open,
            next_delay,
        } = self
        else {
            unreachable!();
        };
        loop {
            tokio::select! {
                biased;
                reopened = &mut *open => {
                    if let Some(opened) = reopened {
                        return Ok(self.watching(source, opened).await);
                    }
                    *open = reopen_after(source.clone(), *next_delay);
                    *next_delay = (*next_delay * 2).min(WATCH_RETRY_MAX);
                }
                read = reads.next() => return read.expect("peer-key polling does not end"),
            }
        }
    }

    async fn watching(&mut self, source: &Callosum, (watch, peers): OpenWatch) -> Vec<PeerAnchor> {
        let mut retry = None;
        let peers = refresh_person_paired(source, &mut retry, peers).await;
        *self = Self::Watching { watch, retry };
        peers
    }
}

/// Mark a roster from the watch, scheduling another read if this one fails.
async fn refresh_person_paired(
    source: &Callosum,
    retry: &mut Option<(Instant, Vec<PeerAnchor>)>,
    peers: Vec<PeerAnchor>,
) -> Vec<PeerAnchor> {
    let (peers, read) = source.person_paired.refresh(&source.connector, peers).await;
    *retry = (!read).then(|| (Instant::now() + PERSON_PAIRED_RETRY, peers.clone()));
    peers
}

fn reopen_after(source: Arc<Callosum>, delay: Duration) -> BoxFuture<'static, Option<OpenWatch>> {
    let retry_at = Instant::now() + delay;
    async move {
        time::sleep_until(retry_at).await;
        open_watch(&source).await
    }
    .boxed()
}

async fn open_watch(source: &Callosum) -> Option<OpenWatch> {
    // A request being sent does not mean the watch was accepted. Bound the
    // wait for the initial roster so a silent provider cannot stall refreshes.
    match time::timeout(PEER_POLL_PERIOD, async {
        let consumer = source.connector.consumer().await.ok()?;
        let mut watch = consumer
            .subscribe(
                target(),
                bind_identity(),
                request(WATCH),
                SubscribeOptions::default(),
            )
            .await
            .map_err(log_watch_error)
            .ok()?;
        let peers = next_notice(&mut watch).await?;
        Some((watch, peers))
    })
    .await
    {
        Ok(watch) => watch,
        Err(_) => {
            tracing::warn!(method = WATCH, "timed out opening Callosum peer-key watch");
            None
        }
    }
}

async fn next_notice(watch: &mut Subscription) -> Option<Vec<PeerAnchor>> {
    let Some(bytes) = watch.events().recv().await else {
        if let Err(error) = watch.closed().await {
            log_watch_error(error);
        }
        return None;
    };
    match decode_reply(&bytes).and_then(|reply| decode(&reply)) {
        Ok(peers) => Some(peers),
        Err(error) => {
            tracing::warn!(
                method = WATCH,
                code = error.code,
                "discarding malformed Callosum peer-key notice"
            );
            None
        }
    }
}

fn log_watch_error(error: subc_client_rs::CallError) {
    crate::log_client::warn_call_error("callosum", "management_surface", WATCH, &error);
}

impl Callosum {
    pub(crate) async fn computer_name(connector: &SubcConnector, id: &str) -> Option<String> {
        time::timeout(
            Duration::from_secs(1),
            person_paired::computer_name(connector, id),
        )
        .await
        .ok()
        .flatten()
    }

    pub(crate) async fn lists_box(&self, box_id: &str) -> Result<bool, HandlerError> {
        let reply = self.read().await?;
        Ok(reply["peers"]
            .as_array()
            .ok_or_else(invalid_reply)?
            .iter()
            .any(|peer| peer["machine_id"].as_str() == Some(box_id)))
    }

    async fn read(&self) -> Result<Value, HandlerError> {
        call(&self.connector, METHOD).await
    }
}

async fn call(connector: &SubcConnector, method: &str) -> Result<Value, HandlerError> {
    let consumer = connector.consumer().await.map_err(|_| unavailable())?;
    let bytes = consumer
        .call(
            target(),
            bind_identity(),
            request(method),
            CallOptions::default(),
        )
        .await
        .map_err(|error| {
            crate::log_client::warn_call_error("callosum", "management_surface", method, &error);
            unavailable()
        })?;
    decode_reply(&bytes)
}

fn target() -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: "callosum".into(),
    }
}

fn bind_identity() -> BindIdentity {
    BindIdentity::new(crate::MODULE_ID, "fleet-membership")
}

fn request(method: &str) -> Vec<u8> {
    json!({"method":method,"params":{}})
        .to_string()
        .into_bytes()
}

fn decode_reply(bytes: &[u8]) -> Result<Value, HandlerError> {
    let reply: Value = serde_json::from_slice(bytes).map_err(|_| invalid_reply())?;
    Ok(reply.get("result").cloned().unwrap_or(reply))
}

fn unavailable() -> HandlerError {
    HandlerError::new("hub_unavailable", "Callosum peer keys unavailable")
}

fn invalid_reply() -> HandlerError {
    HandlerError::new("invalid_reply", "invalid Callosum peer keys reply")
}

fn decode(reply: &Value) -> Result<Vec<PeerAnchor>, HandlerError> {
    #[derive(Deserialize)]
    struct Reply<'a> {
        #[serde(borrow)]
        peers: Vec<Peer<'a>>,
    }
    #[derive(Deserialize)]
    struct Peer<'a> {
        class: Option<&'a str>,
        machine_id: Option<&'a str>,
        fingerprint: &'a str,
        key_record: Option<Record>,
    }
    #[derive(Deserialize)]
    struct Record {
        keys: std::collections::BTreeMap<String, Value>,
    }
    let reply = Reply::deserialize(reply).map_err(|_| invalid_reply())?;
    Ok(reply
        .peers
        .into_iter()
        .filter_map(|peer| {
            if peer.class.is_some_and(|class| class != "computer") {
                return None;
            }
            let box_id = peer.machine_id.filter(|value| box_id(value))?;
            let record = peer.key_record?;
            let key = record.keys.get("fleet_record_ed25519")?;
            let public = key["pub"]
                .as_str()
                .filter(|pubkey| fleet_record::is_hex(pubkey, 64))?;
            // Callosum's version is the decimal generation, not the envelope key id.
            let generation = key["version"].as_str()?.parse::<u64>().ok()?;
            Some(PeerAnchor {
                box_id: box_id.into(),
                fingerprint: peer.fingerprint.into(),
                generation: Some(generation),
                fleet_record_ed25519: Key {
                    version: key_id(&entorhinal_catalog::decode_hex::<32>(public)?),
                    public: public.into(),
                },
                // `PersonPaired` decides this from a separate read.
                verified_by_person: false,
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Answer(fn() -> Option<Result<Value, TransportError>>);

    #[async_trait]
    impl IdentityRead for Answer {
        async fn identity_read(&self) -> Result<Value, TransportError> {
            match (self.0)() {
                Some(answer) => answer,
                None => std::future::pending().await,
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn member_name_sync_account_name_accepts_only_a_usable_name() {
        let longest = "é".repeat(64);
        for (answer, expected) in [
            (
                Answer(|| Some(Ok(json!({"account_name":" MacBook\n","future":true})))),
                Some("MacBook"),
            ),
            (
                Answer(|| Some(Ok(json!({"account_name":"é".repeat(64)})))),
                Some(longest.as_str()),
            ),
            (
                Answer(|| Some(Ok(json!({"account_name":"é".repeat(65)})))),
                None,
            ),
            (Answer(|| Some(Ok(json!({"account_name":" \t "})))), None),
            (Answer(|| Some(Ok(json!({"account_name":null})))), None),
            (Answer(|| Some(Ok(json!({"account_name":7})))), None),
            (Answer(|| Some(Ok(json!({})))), None),
            (
                Answer(|| {
                    Some(Err(TransportError::Refusal {
                        code: "fed_not_ready".into(),
                        detail: None,
                        message: None,
                    }))
                }),
                None,
            ),
            (Answer(|| Some(Err(TransportError::Unavailable))), None),
        ] {
            assert_eq!(account_name(&answer).await.as_deref(), expected);
        }
        let asked = Instant::now();
        assert_eq!(account_name(&Answer(|| None)).await, None);
        assert!(
            asked.elapsed() <= ACCOUNT_NAME_TIMEOUT + Duration::from_millis(1),
            "a silent Callosum held the read too long"
        );
    }

    #[test]
    fn option_grant_keybook_offers_only_devices_that_are_registered_now() {
        let device = |fingerprint: &str, registered: u64, removed: Value| {
            json!({"fingerprint":fingerprint,"public_key_b64url":"BAEC",
                "registered_at_ms":registered,"removed_after":removed,"future":true})
        };
        let mut unreadable = device("unreadable", 1, Value::Null);
        unreadable["public_key_b64url"] = json!("not base64!");
        let mut never_removed = device("never-removed", 1, Value::Null);
        never_removed
            .as_object_mut()
            .unwrap()
            .remove("removed_after");
        let reply = json!({
            "box_id": "0000000000000000000000000000000a",
            "fleet_id": "fixture-fleet",
            "devices":[
                device("live", 1, Value::Null),
                device("removed-after", 100, json!(200)),
                device("removed-equal", 100, json!(100)),
                device("reregistered", 500, json!(200)),
                device("ended-zero", 0, json!(300)),
                device("unregistered", 0, Value::Null),
                unreadable,
                never_removed,
            ],
            "tap_devices":[device("tap", 1, Value::Null)],
            "computers":[{"box_id":"box","paired":true,"public_keys_b64url":["AAAA"]}],
        });
        let book = FleetDevices::decode(&reply).unwrap();
        let live = |id: &str| book.device(id).is_some();
        assert!(live("live") && live("never-removed") && live("reregistered"));
        for id in [
            "removed-after",
            "removed-equal",
            "ended-zero",
            "unregistered",
            "unreadable",
            "tap",
        ] {
            assert!(!live(id), "{id}");
        }
        assert_eq!(book.device("live").unwrap().public_key, [4, 1, 2]);
        assert_eq!(book.device("reregistered").unwrap().registered_at_ms, 500);
        assert_eq!(
            book.device("reregistered").unwrap().removed_after,
            Some(200)
        );
        assert!(book.computer("box").is_empty());
        assert_eq!(
            FleetDevices::decode(&json!({})).unwrap_err().code,
            "invalid_reply"
        );
    }

    #[test]
    fn hub_epoch_counts_only_computers_that_have_published_their_keys() {
        let keys = json!({"keys":{
            "fleet_record_ed25519":{"pub":"ab".repeat(32),"version":"1"},
            "msgsig_ed25519":{"pub":"cd".repeat(32),"version":"1"}}});
        let (heard, silent, unnamed, phone) = (
            "11".repeat(16),
            "22".repeat(16),
            "33".repeat(16),
            "44".repeat(16),
        );
        let reply = json!({"peers":[
            {"fingerprint":heard,"machine_id":"aa".repeat(16),"key_record":keys},
            // Paired through the account, but never online at the same time.
            {"fingerprint":silent,"machine_id":"bb".repeat(16)},
            {"fingerprint":unnamed,"key_record":keys},
            {"fingerprint":phone,"key_record":{"keys":{"msgsig_ed25519":{"pub":"ef".repeat(32),"version":"1"}}}},
        ]});
        assert_eq!(
            wrap_peers(&reply).unwrap(),
            [(Some("aa".repeat(16)), heard), (None, unnamed)]
        );
    }

    #[test]
    fn hub_membership_peer_keys_read_decodes_the_callosum_management_shape() {
        // A non-vault caller's reply: only verification keys are visible. Copied
        // from callosum's test-vectors/peer-keys-v4/cases.json, case
        // non_vault_sees_only_verification_keys.
        let mut reply = json!({"peers":[{
            "fingerprint":"72cd6e8422c407fb6d098690f1130b7d",
            "key_record":{"keys":{"fleet_record_ed25519":{"pub":"ee05","version":"13"},"msgsig_ed25519":{"pub":"bb02","version":"5"}}},
            "machine_id":"fedcba9876543210fedcba9876543210","registry_platform":"ios"
        }]});
        assert!(decode(&reply).unwrap().is_empty());
        reply["peers"][0]["key_record"]["keys"]["fleet_record_ed25519"]["pub"] =
            "01".repeat(32).into();
        let peers = decode(&reply).unwrap();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].box_id, "fedcba9876543210fedcba9876543210");
        assert_eq!(peers[0].generation, Some(13));
        assert_eq!(peers[0].fleet_record_ed25519.version, "72cd6e8422c407fb");
        reply["peers"][0]
            .as_object_mut()
            .unwrap()
            .remove("key_record");
        assert!(decode(&reply).unwrap().is_empty());

        if let Ok(path) = std::env::var("ENTORHINAL_CALLOSUM_PEER_KEYS_VECTORS") {
            let cases: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            let mut success_cases = 0;
            for case in cases["cases"].as_array().unwrap() {
                assert_eq!(case["request"], json!({"method": METHOD, "params": {}}));
                if case["reply"].get("peers").is_some() {
                    assert!(
                        decode(&case["reply"]).unwrap().is_empty(),
                        "{}",
                        case["name"]
                    );
                    success_cases += 1;
                }
            }
            assert_eq!(success_cases, 11);
        }
    }
}
