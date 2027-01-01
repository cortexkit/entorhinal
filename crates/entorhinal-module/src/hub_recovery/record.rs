use entorhinal_catalog::{is_hex, jcs, sha256_hex, MAX_SAFE_INTEGER};
use entorhinal_core::hub_recovery::{VerifiedRecoveryRecord, ENVELOPE_LIMIT, PAGE_LIMIT};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::{
    fleet_record::{Header, UnverifiedRecord},
    HandlerError,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Hold,
    Start,
    Page,
    Receipt,
    Done,
}

impl Kind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Hold => "hold",
            Self::Start => "start",
            Self::Page => "page",
            Self::Receipt => "receipt",
            Self::Done => "done",
        }
    }

    fn fields(self) -> &'static [&'static str] {
        match self {
            Self::Hold => &["origin"],
            Self::Start => &[
                "origin",
                "recovery_id",
                "witnesses",
                "episodes",
                "start_log_position",
            ],
            Self::Page => &[
                "recovery_id",
                "signer",
                "witnesses_sha256",
                "index",
                "pairs",
            ],
            Self::Receipt => &[
                "recovery_id",
                "signer",
                "witnesses_sha256",
                "page_count",
                "total_pairs",
                "pages_sha256",
            ],
            Self::Done => &["recovery_id", "signer", "witnesses_sha256"],
        }
    }
}

pub(super) fn key(kind: Kind, id: &str, signer: &str, index: Option<u64>) -> String {
    let prefix = format!("recovery.{}.{}.{signer}", kind.name(), id);
    match index {
        Some(index) => format!("{prefix}.{index}"),
        None => prefix,
    }
}

pub(super) fn start_prefix(incident: &str, recovery: &str) -> String {
    format!("recovery.start.{incident}.{recovery}.")
}

pub(super) fn number(value: &Value) -> Option<u64> {
    value.as_u64().filter(|n| *n <= MAX_SAFE_INTEGER)
}

pub(super) fn hex(value: &Value, len: usize) -> bool {
    value.as_str().is_some_and(|s| is_hex(s, len))
}

pub(crate) struct Body {
    pub(super) kind: Kind,
    pub(super) value: Value,
}

impl Body {
    pub(super) fn parse(kind: Kind, value: Value) -> Option<Self> {
        let fields = kind.fields();
        let object = value.as_object()?;
        if object.len() != 4 + fields.len()
            || fields.iter().any(|field| !object.contains_key(*field))
            || number(&value["v"]) != Some(1)
            || !hex(&value["incident_id"], 32)
            || !hex(&value["fleet_id"], 32)
            || !hex(&value["hub_id"], 64)
            || (kind != Kind::Hold && !hex(&value["recovery_id"], 64))
        {
            return None;
        }
        let valid = match kind {
            Kind::Hold => hex(&value["origin"], 32),
            Kind::Start => {
                let witnesses = value["witnesses"].as_array()?;
                let episodes = value["episodes"].as_array()?;
                hex(&value["origin"], 32)
                    && number(&value["start_log_position"]).is_some_and(|n| n > 0)
                    && witnesses.len() == episodes.len()
                    && witnesses.iter().all(|v| hex(v, 32))
                    && witnesses.windows(2).all(|p| p[0].as_str() < p[1].as_str())
                    && witnesses.contains(&value["origin"])
                    && episodes.iter().all(|v| v.is_null() || number(v).is_some())
            }
            Kind::Page => {
                number(&value["index"]).is_some_and(|i| i < PAGE_LIMIT)
                    && pairs_valid(value["pairs"].as_array()?)
            }
            Kind::Receipt => {
                number(&value["page_count"]).is_some_and(|n| n <= PAGE_LIMIT)
                    && number(&value["total_pairs"]).is_some()
                    && hex(&value["pages_sha256"], 64)
            }
            Kind::Done => true,
        };
        if valid
            && (matches!(kind, Kind::Hold | Kind::Start)
                || hex(&value["signer"], 32) && hex(&value["witnesses_sha256"], 64))
        {
            Some(Self { kind, value })
        } else {
            None
        }
    }

    pub(crate) fn str(&self, field: &str) -> &str {
        self.value[field]
            .as_str()
            .expect("validated recovery field")
    }

    pub(crate) fn signer(&self) -> &str {
        self.str(if matches!(self.kind, Kind::Hold | Kind::Start) {
            "origin"
        } else {
            "signer"
        })
    }

    pub(super) fn key(&self) -> String {
        if self.kind == Kind::Start {
            return format!(
                "{}{}",
                start_prefix(self.str("incident_id"), self.str("recovery_id")),
                self.signer()
            );
        }
        key(
            self.kind,
            self.str(if self.kind == Kind::Hold {
                "incident_id"
            } else {
                "recovery_id"
            }),
            self.signer(),
            number(&self.value["index"]),
        )
    }

    pub(crate) fn header(&self, episode: u64) -> Result<Header, HandlerError> {
        Ok(Header {
            kind: "recovery".into(),
            key: self.key(),
            writer: self.signer().into(),
            writer_ep: episode,
            entry_id: entorhinal_core::hub_leave::new_id()?,
        })
    }

    pub(super) fn digest(&self) -> String {
        sha256_hex(jcs::to_string(&self.value).expect("validated recovery body"))
    }

    pub(crate) fn row(&self, envelope: Vec<u8>) -> VerifiedRecoveryRecord {
        VerifiedRecoveryRecord {
            key: self.key(),
            kind: self.kind.name(),
            incident_id: self.str("incident_id").into(),
            recovery_id: self.value["recovery_id"].as_str().map(str::to_owned),
            signer: self.signer().into(),
            page_index: number(&self.value["index"]).map(|n| n as u32),
            body_sha256: self.digest(),
            envelope,
        }
    }

    pub(crate) fn start_position(&self) -> u64 {
        number(&self.value["start_log_position"]).expect("validated start position")
    }

    pub(super) fn witnesses(&self) -> impl Iterator<Item = (&str, Option<u64>)> {
        self.value["witnesses"]
            .as_array()
            .expect("validated witnesses")
            .iter()
            .zip(
                self.value["episodes"]
                    .as_array()
                    .expect("validated episodes"),
            )
            .map(|(id, ep)| (id.as_str().expect("validated witness ID"), number(ep)))
    }

    pub(crate) fn witness(&self, signer: &str) -> Option<Option<u64>> {
        self.witnesses()
            .find_map(|(id, ep)| (id == signer).then_some(ep))
    }

    pub(super) fn covers(&self, body: &Self) -> bool {
        self.same_incident(body)
            && self.value["recovery_id"] == body.value["recovery_id"]
            && self.witness(body.signer()).is_some()
            && body.value["witnesses_sha256"]
                == sha256_hex(
                    jcs::to_string(&self.value["witnesses"]).expect("validated witnesses"),
                )
    }

    pub(super) fn same_incident(&self, body: &Self) -> bool {
        ["incident_id", "fleet_id", "hub_id"]
            .iter()
            .all(|field| self.value[*field] == body.value[*field])
    }
}

pub(super) fn decode(key: &str, bytes: &[u8]) -> Result<(UnverifiedRecord, Body), HandlerError> {
    use super::{
        invalid_params,
        service::{scope_mismatch, too_large},
    };
    if bytes.len() > ENVELOPE_LIMIT {
        return Err(too_large());
    }
    let kind = match key.split('.').nth(1).ok_or_else(invalid_params)? {
        "hold" => Kind::Hold,
        "start" => Kind::Start,
        "page" => Kind::Page,
        "receipt" => Kind::Receipt,
        "done" => Kind::Done,
        _ => return Err(invalid_params()),
    };
    let envelope = UnverifiedRecord::parse(key, bytes).map_err(|_| invalid_params())?;
    if envelope.header().kind != "recovery" {
        return Err(invalid_params());
    }
    let body = Body::parse(
        kind,
        envelope.unsealed().ok_or_else(invalid_params)?.clone(),
    )
    .ok_or_else(invalid_params)?;
    if body.signer() != envelope.header().writer {
        return Err(if matches!(kind, Kind::Hold | Kind::Start) {
            scope_mismatch()
        } else {
            invalid_params()
        });
    }
    if body.key() != key {
        return Err(invalid_params());
    }
    Ok((envelope, body))
}

fn pairs_valid(pairs: &[Value]) -> bool {
    (1..=64).contains(&pairs.len())
        && pairs.iter().all(|pair| {
            pair.as_array().is_some_and(|pair| {
                pair.len() == 2
                    && pair[0]
                        .as_str()
                        .is_some_and(crate::hub_transport::valid_kv_key)
                    && hex(&pair[1], 64)
            })
        })
        && pairs
            .windows(2)
            .all(|page| page[0][0].as_str() < page[1][0].as_str())
}

#[derive(Default)]
pub(super) struct Pages {
    digest: Sha256,
    last_key: Option<String>,
    pairs: u64,
    count: u64,
}

impl Pages {
    pub(super) fn add(&mut self, page: &Body) -> bool {
        let pairs = page.value["pairs"].as_array().expect("validated page");
        if number(&page.value["index"]) != Some(self.count)
            || self.last_key.as_deref() >= pairs[0][0].as_str()
        {
            return false;
        }
        self.last_key = pairs.last().and_then(|p| p[0].as_str()).map(str::to_owned);
        self.pairs += pairs.len() as u64;
        self.count += 1;
        self.digest.update(Sha256::digest(
            jcs::to_string(&page.value["pairs"]).expect("validated pairs"),
        ));
        true
    }

    pub(super) fn matches(self, receipt: &Body) -> bool {
        json!(self.pairs) == receipt.value["total_pairs"]
            && json!(self.count) == receipt.value["page_count"]
            && format!("{:x}", self.digest.finalize()) == receipt.str("pages_sha256")
    }
}
