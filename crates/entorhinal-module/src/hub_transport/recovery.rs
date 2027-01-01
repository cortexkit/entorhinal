use async_nats::header::NATS_EXPECTED_LAST_SEQUENCE;
use tokio::time::timeout_at;

use crate::hub_recovery::{self, Bucket, Quota, RESERVE};

use super::*;

struct RecoveryBinding(Binding);

impl Hub {
    pub(crate) async fn bound_recovery_bucket(
        &self,
        hub_id: &str,
        fleet: &str,
        deadline: Instant,
    ) -> Result<Box<dyn Bucket>, HandlerError> {
        let binding = self
            .open(deadline)
            .await
            .map_err(|_| hub_recovery::hub_not_ready())?;
        if binding.session.hub.as_ref().map(|hub| hub.id.as_str()) != Some(hub_id) {
            return Err(hub_recovery::hub_not_ready());
        }
        let binding = RecoveryBinding(binding);
        let first = binding
            .0
            .session
            .log_entry(1, deadline)
            .await
            .map_err(|_| hub_recovery::hub_not_ready())?;
        if first
            .as_deref()
            .and_then(crate::hub_identity_log::install_hub::fleet_id)
            .as_deref()
            != Some(fleet)
        {
            return Err(hub_recovery::hub_not_ready());
        }
        binding.check()?;
        Ok(Box::new(binding))
    }
}

fn create_headers(last_sequence: u64) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        NATS_EXPECTED_LAST_SUBJECT_SEQUENCE,
        HeaderValue::from(0_u64),
    );
    headers.insert(
        NATS_EXPECTED_LAST_SEQUENCE,
        HeaderValue::from(last_sequence),
    );
    headers
}

fn storage_bytes(key: &str, envelope: usize, sequence: u64) -> u64 {
    // JetStream file-store bytes include the stored subject, the NATS header
    // block and 34 bytes for the record framing (including the header length).
    let len = "NATS/1.0\r\n\r\n".len()
        + create_headers(sequence)
            .iter()
            .flat_map(|(name, values)| {
                values
                    .iter()
                    .map(move |value| AsRef::<str>::as_ref(name).len() + value.as_str().len() + 4)
            })
            .sum::<usize>();
    (34 + "$KV.residence.".len() + key.len() + len + envelope) as u64
}

impl RecoveryBinding {
    fn check(&self) -> Result<(), HandlerError> {
        if self
            .0
            .changes
            .as_ref()
            .is_none_or(|changes| changes.has_changed().unwrap_or(true))
        {
            return Err(hub_recovery::hub_not_ready());
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Bucket for RecoveryBinding {
    async fn entry(&self, key: &str, deadline: Instant) -> Result<Option<KvEntry>, HandlerError> {
        self.check()?;
        let result = self
            .0
            .session
            .kv_fence_entry(key, deadline)
            .await
            .map_err(|_| hub_recovery::hub_not_ready())?;
        self.check()?;
        Ok(result)
    }

    async fn delete(
        &self,
        key: &str,
        expected: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.check()?;
        let subject = format!("$JS.{DOMAIN}.API.$KV.{BUCKET}.{key}");
        let mut headers = HeaderMap::new();
        headers.insert("KV-Operation", "DEL");
        headers.insert(
            NATS_EXPECTED_LAST_SUBJECT_SEQUENCE,
            HeaderValue::from(expected),
        );
        self.0
            .session
            .publish(
                subject,
                headers,
                Vec::new(),
                key,
                "revision_moved",
                deadline,
            )
            .await
            .map_err(|_| hub_recovery::hub_not_ready())?;
        self.check()
    }

    async fn keys(
        &self,
        prefix: &str,
        limit: usize,
        deadline: Instant,
    ) -> Result<Vec<String>, HandlerError> {
        self.check()?;
        let session = &self.0.session;
        let subject_prefix = format!("$KV.{BUCKET}.{prefix}");
        let keys = timeout_at(deadline, async {
            let stream = session
                .js
                .get_stream(RESIDENCE_STREAM)
                .await
                .map_err(|error| Failure::kind("recovery_key_list", error.kind()))?;
            let mut subjects = stream
                .info_with_subjects(format!("{subject_prefix}*"))
                .await
                .map_err(|error| Failure::kind("recovery_key_list", error.kind()))?;
            let mut matching = Vec::new();
            while let Some(subject) = subjects.next().await {
                let (subject, _) =
                    subject.map_err(|error| Failure::kind("recovery_key_list", error.kind()))?;
                if let Some(tail) = subject.strip_prefix(&subject_prefix) {
                    if matching.len() == limit {
                        return Err(Failure::code("recovery_key_list_limit"));
                    }
                    matching.push(format!("{prefix}{tail}"));
                }
            }
            Ok(matching)
        })
        .await
        .map_err(|_| hub_recovery::hub_not_ready())?
        .map_err(|_| hub_recovery::hub_not_ready())?;
        self.check()?;
        Ok(keys)
    }

    async fn quota(&self, deadline: Instant) -> Result<Quota, HandlerError> {
        self.check()?;
        let session = &self.0.session;
        let quota = session
            .confirm_hub(deadline, async {
                let status = session
                    .kv()
                    .await?
                    .status()
                    .await
                    .map_err(|error| Failure::kind("recovery_quota", error.kind()))?;
                let config = &status.info.config;
                if config.max_bytes != MAX_KV_BYTES || config.max_message_size != MAX_KV_VALUE {
                    return Err(Failure::code("kv_bucket_config_invalid"));
                }
                Ok(Quota {
                    remaining: (config.max_bytes as u64)
                        .saturating_sub(status.info.state.bytes)
                        .saturating_sub(RESERVE),
                    sequence: status.info.state.last_sequence,
                })
            })
            .await
            .map_err(|_| hub_recovery::hub_not_ready())?;
        self.check()?;
        Ok(quota)
    }

    fn write_bytes(&self, key: &str, envelope: usize, quota: Quota) -> u64 {
        storage_bytes(key, envelope, quota.sequence)
    }

    async fn create(
        &self,
        key: &str,
        bytes: Vec<u8>,
        quota: Quota,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        self.check()?;
        let subject = format!("$JS.{DOMAIN}.API.$KV.{BUCKET}.{key}");
        // The global stream sequence binds the checked byte usage to the put;
        // the subject sequence independently prevents replacing a record.
        let result = self
            .0
            .session
            .publish(
                subject,
                create_headers(quota.sequence),
                bytes,
                key,
                "revision_moved",
                deadline,
            )
            .await;
        self.check()?;
        match result {
            Ok(_) => Ok(true),
            Err(error) if error.code == "revision_moved" => Ok(false),
            Err(_) => Err(hub_recovery::hub_not_ready()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_recovery_max_envelope_fits_jetstream_create() {
        let headers = create_headers(u64::MAX);
        assert_eq!(
            headers
                .get("Nats-Expected-Last-Subject-Sequence")
                .unwrap()
                .as_str(),
            "0"
        );
        assert_eq!(
            headers.get("Nats-Expected-Last-Sequence").unwrap().as_str(),
            "18446744073709551615"
        );
        // Status stores the file record length, but MaxMsgSize checks the
        // message payload and serialized header block only, not the subject.
        let header_len = "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\nNats-Expected-Last-Sequence: 18446744073709551615\r\n\r\n".len();
        let envelope = entorhinal_core::hub_recovery::ENVELOPE_LIMIT;
        assert!(envelope + header_len <= MAX_KV_VALUE as usize);
        assert_eq!(
            storage_bytes("recovery.done.r.s", envelope, u64::MAX),
            (34 + "$KV.residence.recovery.done.r.s".len() + header_len + envelope) as u64
        );
    }
}
