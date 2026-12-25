//! Signed permissions behind the picks of an install review.
//!
//! A consumer can put a `grant` on a pick section: which Fonso stands behind
//! each option, and what it would be allowed. The app shows and signs the
//! permission records of the ticked options, and sends the signed containers
//! with the apply. The records always come from the grants of the stored review,
//! because every later check of the same offer mints new ids and times.
use super::{check_review_route, check_selections, review_changed, ProjectsHandler, StoredReview};
use crate::catalog_consumer::{
    approvals_declares, modules_declare, APPROVALS_PUBLISH_NAMES, SIGNATURE_LIST,
};
use crate::catalog_install_target::{Change, Proposal};
use crate::consent_client::{ConsentClient, ConsentError};
use crate::{encode_result, invalid_params, HandlerError};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cingulate_grant::{GrantPayload, Holder, Name, Names, PickedRecord, RecordFacts};
use cortexkit_fleet_records::{Computers, Context, Grant, Kind, Record};
use entorhinal_catalog::{jcs, sha256_hex};
use entorhinal_core::agent::consent::GrantContainer;
use entorhinal_core::catalog_agent::strip_minted_grant_fields;
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::Instant;

/// The most canonical bytes that the grants of all sections can have together.
const MAX_REVIEW_GRANT_BYTES: usize = 256 * 1024;
/// A whole `catalog.review_picked_grants` reply, and all signed containers of
/// one apply.
const MAX_GRANT_BYTES: usize = 1_048_576;
/// How long an apply that has already committed waits for Approvals.
const PUBLISH_BUDGET: Duration = Duration::from_secs(10);

fn pick_sections(body: &mut Value) -> impl Iterator<Item = &mut Value> {
    body.get_mut("picks")
        .and_then(|picks| picks.get_mut("sections"))
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
}

/// Takes the grants out of `body`, as `{section, grant}` in section order.
pub(super) fn take(body: &mut Value) -> Vec<Value> {
    pick_sections(body)
        .filter_map(|section| {
            let grant = section.as_object_mut()?.remove("grant")?;
            Some(json!({"section":section["key"],"grant":grant}))
        })
        .collect()
}

/// Leaves out what every check mints anew, so that the review digest changes
/// only when the offered permissions do.
pub(super) fn strip_minted(body: &mut Value) {
    pick_sections(body)
        .filter_map(|section| section.get_mut("grant"))
        .for_each(strip_minted_grant_fields);
}

pub(super) fn check_size(grants: &[Value]) -> Result<(), HandlerError> {
    let mut size = 0;
    for offer in grants {
        size += jcs::to_string(&offer["grant"])
            .map_err(|_| HandlerError::new("invalid_reply", "review is not canonical JSON"))?
            .len();
    }
    if size > MAX_REVIEW_GRANT_BYTES {
        return Err(HandlerError {
            code: "review_too_large".into(),
            message: format!("the permissions of the review exceed {MAX_REVIEW_GRANT_BYTES} bytes"),
            detail: Some(json!({"field":"grant"})),
        });
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Offer<'a> {
    section: &'a str,
    grant: &'a Value,
}

/// The grants the person saw, in section order.
fn offers(review: &StoredReview) -> impl Iterator<Item = Offer<'_>> {
    let offers = review.internal["grants"].as_array().into_iter().flatten();
    offers.filter_map(|offer| {
        Some(Offer {
            section: offer["section"].as_str()?,
            grant: &offer["grant"],
        })
    })
}

/// Display names of what a permission is about, by subject id. The consumer
/// supplies them, and no signature covers them.
fn subject_names(grant: &Value) -> impl Iterator<Item = (&str, &str)> {
    let names = grant["subject_names"].as_object().into_iter().flatten();
    names.filter_map(|(id, name)| Some((id.as_str(), name.as_str()?)))
}

/// One unsigned permission record behind the ticked options.
struct Picked<'a> {
    offer: Offer<'a>,
    record: PickedRecord,
}

/// The records behind `selections`, in section order and then in the order of
/// each grant's records.
fn picked<'a>(
    review: &'a StoredReview,
    selections: Option<&Value>,
) -> Result<Vec<Picked<'a>>, HandlerError> {
    let mut records = Vec::new();
    for offer in offers(review) {
        let ticked: Vec<_> = selections
            .and_then(|selections| selections[offer.section].as_array())
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let picked = cingulate_grant::picked(offer.grant, &ticked).map_err(|refusal| {
            HandlerError::new("consent_lost", format!("stored review grant: {refusal}"))
        })?;
        records.extend(picked.into_iter().map(|record| Picked { offer, record }));
    }
    Ok(records)
}

impl Picked<'_> {
    fn grant(&self) -> Result<Grant, HandlerError> {
        match Record::decode(&self.record.record) {
            Ok(Record::Grant(grant)) => Ok(grant),
            _ => Err(invalid_record()),
        }
    }

    fn payload(&self) -> Result<GrantPayload, HandlerError> {
        let grant = self.grant()?;
        let Computers::Listed(computers) = &grant.computers else {
            return Err(invalid_record());
        };
        GrantPayload::decode(
            &self.record.payload,
            RecordFacts {
                id: &grant.id,
                computers,
                payload_digest: &grant.payload_digest,
                issued_at_ms: i64::try_from(grant.issued_at_ms).map_err(|_| invalid_record())?,
            },
        )
        .map_err(|_| invalid_record())
    }
}

fn invalid_record() -> HandlerError {
    HandlerError::new(
        "consent_lost",
        "a stored review grant gives no valid record",
    )
}

/// One permission that the asking device signed.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GrantContainerInput {
    section: String,
    grant_id: String,
    container_b64url: String,
}

/// The members of a signed container. The signature is not looked at here.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Container<'a> {
    #[serde(borrow)]
    record: &'a RawValue,
    payload: String,
    #[serde(rename = "signer")]
    _signer: IgnoredAny,
    #[serde(rename = "signature")]
    _signature: IgnoredAny,
    #[serde(default, rename = "digests")]
    _digests: Option<IgnoredAny>,
}

/// A container that carries exactly the record and payload the review offers.
pub(super) struct SignedGrant {
    pub(super) container: GrantContainer,
    bytes: Vec<u8>,
    grant: Grant,
}

fn mismatch() -> HandlerError {
    HandlerError::new(
        "grant_containers_mismatch",
        "the signed permissions are not exactly those of the ticked options",
    )
}

/// The container's bytes, when it carries `record` and its payload unchanged.
/// Whole containers can't be compared, because every device's signature differs.
fn container_bytes(record: &PickedRecord, container_b64url: &str) -> Option<Vec<u8>> {
    let bytes = URL_SAFE_NO_PAD.decode(container_b64url).ok()?;
    let container: Container<'_> = serde_json::from_slice(&bytes).ok()?;
    let same = container.record.get().as_bytes() == record.record
        && URL_SAFE_NO_PAD.decode(&container.payload).ok()? == record.payload;
    same.then_some(bytes)
}

pub(super) fn check_containers_size(
    containers: &[GrantContainerInput],
) -> Result<(), HandlerError> {
    let size = serde_json::to_vec(containers).map_or(usize::MAX, |bytes| bytes.len());
    if size > MAX_GRANT_BYTES {
        return Err(HandlerError {
            code: "invalid_params".into(),
            message: format!("grant_containers exceed {MAX_GRANT_BYTES} bytes"),
            detail: Some(json!({"field":"grant_containers"})),
        });
    }
    Ok(())
}

/// Matches the containers of an apply to the records behind its selections:
/// one container for each record and no other. They are returned in the order
/// of the records.
pub(super) fn match_containers(
    review: &StoredReview,
    selections: Option<&Value>,
    containers: &[GrantContainerInput],
) -> Result<Vec<SignedGrant>, HandlerError> {
    let expected = picked(review, selections)?;
    let sent: BTreeMap<_, _> = containers
        .iter()
        .map(|sent| ((sent.section.as_str(), sent.grant_id.as_str()), sent))
        .collect();
    if sent.len() != containers.len() || sent.len() != expected.len() {
        return Err(mismatch());
    }
    expected
        .iter()
        .map(|picked| {
            let key = (picked.offer.section, picked.record.grant_id.as_str());
            let sent = sent.get(&key).ok_or_else(mismatch)?;
            let bytes =
                container_bytes(&picked.record, &sent.container_b64url).ok_or_else(mismatch)?;
            Ok(SignedGrant {
                container: GrantContainer {
                    grant_id: sent.grant_id.clone(),
                    section: Some(sent.section.clone()),
                    container_b64url: sent.container_b64url.clone(),
                },
                bytes,
                grant: picked.grant()?,
            })
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PickedGrants {
    review_id: String,
    review_digest: String,
    selections: Value,
}

impl ProjectsHandler {
    /// `catalog.review_picked_grants`: the permission records behind the ticked
    /// options, for the app to show and sign. Writes nothing, so an app can
    /// call it on every tick.
    pub(super) async fn review_picked_grants(
        &self,
        params: Value,
        paired: bool,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let read: PickedGrants = serde_json::from_value(params).map_err(invalid_params)?;
        let review = self.stored_review(&read.review_id, received).await?;
        check_review_route(&review, paired)?;
        review.check_current((self.clock)())?;
        if review.digest != read.review_digest {
            return Err(review_changed(&review));
        }
        // An app has to send selections, also for a review that offers no picks.
        let no_picks = review.internal.get("card_picks").is_none() && read.selections == json!({});
        check_selections(&review, (!no_picks).then_some(&read.selections))?;

        let picked = picked(&review, Some(&read.selections))?;
        let payloads = picked
            .iter()
            .map(Picked::payload)
            .collect::<Result<Vec<_>, _>>()?;
        let names = self.permission_names(&payloads, received).await?;
        let mut grants = Vec::new();
        for (picked, payload) in picked.iter().zip(&payloads) {
            let mut names = names.clone();
            names.subjects = subject_names(picked.offer.grant)
                .map(|(id, name)| (id.to_owned(), named(name, "guard")))
                .collect();
            grants.push(json!({
                "section":picked.offer.section,
                "grant_id":picked.record.grant_id,
                "record_b64url":URL_SAFE_NO_PAD.encode(&picked.record.record),
                "payload_b64url":URL_SAFE_NO_PAD.encode(&picked.record.payload),
                "card":cingulate_grant::render(payload, &names),
                "signing":"check",
            }));
        }
        // One signature over a list is of use only if everybody who checks
        // these permissions accepts it.
        let mut checkers: BTreeSet<_> = offers(&review)
            .filter_map(|offer| offer.grant["issuer"].as_str())
            .collect();
        checkers.insert("callosum");
        let signature_list = modules_declare(
            self.catalog_agent.consumers.as_ref(),
            &checkers,
            SIGNATURE_LIST,
        )
        .await;
        let selections_digest = jcs::to_string(&read.selections)
            .map(sha256_hex)
            .map_err(|_| {
                HandlerError::new("invalid_params", "selections are not canonical JSON")
            })?;
        let reply = encode_result(json!({
            "review_id":review.id,
            "review_digest":review.digest,
            "selections":read.selections,
            "selections_digest":selections_digest,
            "signatureList":signature_list,
            "grants":grants,
        }))?;
        if reply.len() > MAX_GRANT_BYTES {
            return Err(HandlerError::new(
                "reply_too_large",
                "the permissions of the ticked options exceed 1 MiB",
            ));
        }
        Ok(reply)
    }

    /// Names of the Fonsos and computers in `payloads`. An id without a saved
    /// name is left out, and the card then shows it as unknown.
    async fn permission_names(
        &self,
        payloads: &[GrantPayload],
        received: Instant,
    ) -> Result<Names, HandlerError> {
        let agents: BTreeSet<_> = payloads
            .iter()
            .flat_map(GrantPayload::rows)
            .filter_map(|row| match row.holder() {
                Holder::Agent { agent_id, .. } => Some(agent_id.clone()),
                _ => None,
            })
            .collect();
        let computers: BTreeSet<_> = payloads
            .iter()
            .flat_map(|payload| payload.computers().iter().cloned())
            .collect();
        if agents.is_empty() && computers.is_empty() {
            return Ok(Names::default());
        }
        self.install_work()
            .db_until(
                received + super::super::BUDGET,
                "read permission names",
                move |store| {
                    let mut names = Names::default();
                    for id in agents {
                        if let Some(agent) = store.agent_row(&id)? {
                            names.agents.insert(id, named(&agent.name, "directory"));
                        }
                    }
                    let computers: Vec<_> = computers.into_iter().collect();
                    let labels = store.member_names(&computers)?;
                    names.computers = computers
                        .into_iter()
                        .zip(labels)
                        .filter_map(|(id, label)| Some((id, named(&label?, "paired"))))
                        .collect();
                    Ok(names)
                },
            )
            .await
    }

    /// Whether the signatures already prove that the person approves this
    /// install, so that the app needs no second Verify it's you. Everything
    /// that can't be checked right now means no.
    pub(super) async fn signatures_approve(
        &self,
        review_id: &str,
        signed: &[SignedGrant],
        proposal: &Proposal,
    ) -> bool {
        // Only a prompt on this computer can approve another publisher's
        // package, and the signatures say nothing about that.
        if signed.is_empty() || proposal.adds_third_party() {
            return false;
        }
        let review_id = review_id.to_owned();
        let ids: Vec<_> = signed.iter().map(|s| s.grant.id.clone()).collect();
        let unused = self
            .install_work()
            .db_until(
                Instant::now() + PUBLISH_BUDGET,
                "check review permissions",
                move |store| {
                    let ids: Vec<_> = ids.iter().map(String::as_str).collect();
                    Ok(store.catalog_review_grant_ids_unused(&review_id, &ids)?)
                },
            )
            .await;
        if !unused.unwrap_or(false) {
            return false;
        }
        let Ok(now_ms) = u64::try_from((self.clock)()) else {
            return false;
        };
        let devices = match self.fleet_keybook.devices(now_ms).await {
            Ok(devices) => devices,
            Err(error) => {
                tracing::warn!(code = %error.code, "cannot read which devices may sign; asking instead");
                return false;
            }
        };
        signed.iter().all(|signed| {
            let Computers::Listed(computers) = &signed.grant.computers else {
                return false;
            };
            // The record is known to be the one this review offers. Its fleet
            // and computers are therefore taken from the record itself, which
            // need not name this computer.
            let context = Context {
                expected_kinds: &[Kind::Grant],
                fleet_id: &signed.grant.fleet_id,
                machine_id: computers.first().map_or("", String::as_str),
                now_ms,
                keys: &devices,
                first_apply: true,
            };
            cortexkit_fleet_records::verify(&signed.bytes, &context).is_ok()
        })
    }

    /// Hands the signed permissions of a committed apply to Approvals, unless it
    /// already has them. The install stands whatever happens here: after a
    /// failure `catalog.card_status` shows them as not published, and sending
    /// the same apply again tries once more.
    pub(super) async fn publish_grants(&self, review: &StoredReview, edit: &Change) {
        if offers(review).next().is_none() {
            return;
        }
        if let Err(error) = self.try_publish_grants(review, edit).await {
            tracing::warn!(code = %error.code, message = %error.message, "signed permissions were not published");
        }
    }

    async fn try_publish_grants(
        &self,
        review: &StoredReview,
        edit: &Change,
    ) -> Result<(), HandlerError> {
        let deadline = Instant::now() + PUBLISH_BUDGET;
        let work = self.install_work();
        let identity = edit.identity();
        let unpublished = work
            .db_until(deadline, "read signed permissions", move |store| {
                let Some(id) = store
                    .consent_request(&identity)?
                    .and_then(|request| request.elicitation_id)
                else {
                    return Ok(None);
                };
                let containers = store.catalog_approval_unpublished_grants(&id)?;
                Ok(Some((id, containers)).filter(|(_, containers)| !containers.is_empty()))
            })
            .await?;
        let Some((approval_id, mut containers)) = unpublished else {
            return Ok(());
        };
        let names = if approvals_declares(
            self.catalog_agent.consumers.as_ref(),
            APPROVALS_PUBLISH_NAMES,
        )
        .await
        {
            let signed: BTreeSet<_> = containers
                .iter()
                .filter_map(|container| container.section.as_deref())
                .collect();
            let names: BTreeMap<_, _> = offers(review)
                .filter(|offer| signed.contains(offer.section))
                .flat_map(|offer| subject_names(offer.grant))
                .map(|(id, name)| (id.to_owned(), name.to_owned()))
                .collect();
            Some(names)
        } else {
            None
        };
        let sent: Vec<_> = containers
            .iter()
            .map(|container| container.container_b64url.clone())
            .collect();
        let client = ConsentClient {
            connector: self.consent_connector.as_ref(),
            deadline,
        };
        let published = client
            .fleet_record_publish(&sent, names.as_ref())
            .await
            .map_err(|error| match error {
                ConsentError::Refused(code) => {
                    HandlerError::new(&code, "Approvals refused the signed permissions")
                }
                ConsentError::Ambiguous => {
                    HandlerError::new("consent_unavailable", "Approvals did not answer")
                }
                ConsentError::InvalidReply => {
                    HandlerError::new("invalid_reply", "Approvals sent an invalid reply")
                }
            })?;
        if published.len() != containers.len() {
            return Err(HandlerError::new(
                "invalid_reply",
                "Approvals answered for a different number of permissions",
            ));
        }
        for (container, record) in containers.iter_mut().zip(published) {
            if record.id != container.grant_id {
                return Err(HandlerError::new(
                    "invalid_reply",
                    "Approvals answered for other permissions",
                ));
            }
            if let Some(winner) = record.stays_b64url {
                container.container_b64url = winner;
            }
        }
        work.db_until(
            // The permissions are out, so saving that gets its own time.
            Instant::now() + PUBLISH_BUDGET,
            "record published permissions",
            move |store| {
                Ok(store.update_catalog_approval_grant_containers(&approval_id, &containers)?)
            },
        )
        .await
    }
}

fn named(name: &str, source: &str) -> Name {
    Name {
        name: name.into(),
        source: source.into(),
    }
}
