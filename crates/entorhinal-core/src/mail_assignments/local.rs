use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use super::{invalid, refusal, ChangeKind, RuleChange};
use crate::{RegistryError, RegistryStore};

pub const MAIL_REVIEW_TTL_MS: i64 = 5 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailReview {
    pub review_id: String,
    pub digest: String,
    pub agent_id: String,
    pub caller_app: String,
    pub change_kind: ChangeKind,
    pub change_json: String,
    pub snapshot_json: String,
    pub needs_presence: bool,
    pub rule_change: RuleChange,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    pub consumed_request_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MailReceiptStatus {
    Done,
    NotDone,
}

impl MailReceiptStatus {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::NotDone => "not_done",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailCommitReceipt {
    pub request_id: String,
    pub caller_app: String,
    pub review_id: String,
    pub digest: String,
    pub status: MailReceiptStatus,
    pub result_json: String,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailLocalProviderAck {
    pub agent_id: String,
    pub module_id: String,
    #[serde(serialize_with = "super::serialize_revision")]
    pub restriction_revision: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon_incarnation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spawn_generation: Option<u64>,
    pub acked_at_ms: i64,
}

fn review_ended() -> RegistryError {
    refusal(
        "review_ended",
        "The mail review is no longer available",
        None,
    )
}

fn request_key_reused() -> RegistryError {
    refusal(
        "request_key_reused",
        "The request ID is already bound",
        None,
    )
}

pub(super) fn receipt(
    conn: &Connection,
    request_id: &str,
) -> rusqlite::Result<Option<MailCommitReceipt>> {
    conn.query_row(
        "SELECT caller_app,review_id,digest,status,result_json,recorded_at_ms
         FROM mail_commit_receipt WHERE request_id=?1",
        [request_id],
        |r| {
            let status = match r.get_ref(3)?.as_str()? {
                "done" => MailReceiptStatus::Done,
                "not_done" => MailReceiptStatus::NotDone,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(MailCommitReceipt {
                request_id: request_id.into(),
                caller_app: r.get(0)?,
                review_id: r.get(1)?,
                digest: r.get(2)?,
                status,
                result_json: r.get(4)?,
                recorded_at_ms: r.get(5)?,
            })
        },
    )
    .optional()
}

pub(super) fn insert_receipt(conn: &Connection, saved: &MailCommitReceipt) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO mail_commit_receipt VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            saved.request_id,
            saved.caller_app,
            saved.review_id,
            saved.digest,
            saved.status.as_str(),
            saved.result_json,
            saved.recorded_at_ms
        ],
    )?;
    Ok(())
}

pub(super) fn consume_review(
    conn: &Connection,
    saved: &MailCommitReceipt,
) -> Result<(), RegistryError> {
    let updated = conn.execute(
        "UPDATE mail_review SET consumed_request_id=?4
         WHERE review_id=?1 AND caller_app=?2 AND digest=?3 AND expires_at_ms>?5
           AND consumed_request_id IS NULL",
        params![
            saved.review_id,
            saved.caller_app,
            saved.digest,
            saved.request_id,
            saved.recorded_at_ms
        ],
    )?;
    if updated != 1 {
        return Err(review_ended());
    }
    Ok(())
}

pub(crate) fn complete_review(
    conn: &Connection,
    receipt: &MailCommitReceipt,
) -> Result<(), RegistryError> {
    consume_review(conn, receipt)?;
    insert_receipt(conn, receipt)?;
    Ok(())
}

fn mark_review_finished(conn: &Connection, receipt: &MailCommitReceipt) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE mail_review SET consumed_request_id=?4
         WHERE review_id=?1 AND caller_app=?2 AND digest=?3 AND consumed_request_id IS NULL",
        params![
            receipt.review_id,
            receipt.caller_app,
            receipt.digest,
            receipt.request_id
        ],
    )?;
    Ok(())
}

/// A shared write authorized before it was sent can arrive after its review was pruned.
pub(crate) fn complete_landed_review(
    conn: &Connection,
    saved: &MailCommitReceipt,
) -> rusqlite::Result<()> {
    insert_receipt(conn, saved)?;
    mark_review_finished(conn, saved)
}

impl RegistryStore {
    pub fn save_mail_review(&self, review: &MailReview) -> Result<(), RegistryError> {
        if review.created_at_ms.checked_add(MAIL_REVIEW_TTL_MS) != Some(review.expires_at_ms)
            || review.consumed_request_id.is_some()
        {
            return Err(invalid("Invalid mail review lifetime or consumption state"));
        }
        self.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO mail_review VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,NULL)",
                    params![
                        review.review_id,
                        review.digest,
                        review.agent_id,
                        review.caller_app,
                        review.change_kind.as_str(),
                        review.change_json,
                        review.snapshot_json,
                        review.needs_presence,
                        review.rule_change.as_str(),
                        review.created_at_ms,
                        review.expires_at_ms
                    ],
                )?;
                Ok(())
            })
            .map_err(RegistryError::Store)?;
        Ok(())
    }

    pub fn load_mail_review(
        &self,
        review_id: &str,
        caller_app: &str,
        digest: &str,
        now_ms: i64,
    ) -> Result<MailReview, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT agent_id,change_kind,change_json,snapshot_json,needs_presence,
                        rule_change,created_at_ms,expires_at_ms
                 FROM mail_review WHERE review_id=?1 AND caller_app=?2 AND digest=?3
                   AND expires_at_ms>?4 AND consumed_request_id IS NULL",
                params![review_id, caller_app, digest, now_ms],
                |r| {
                    Ok(MailReview {
                        review_id: review_id.into(),
                        digest: digest.into(),
                        agent_id: r.get(0)?,
                        caller_app: caller_app.into(),
                        change_kind: super::rules::read_enum(r, 1)?,
                        change_json: r.get(2)?,
                        snapshot_json: r.get(3)?,
                        needs_presence: r.get(4)?,
                        rule_change: super::rules::read_enum(r, 5)?,
                        created_at_ms: r.get(6)?,
                        expires_at_ms: r.get(7)?,
                        consumed_request_id: None,
                    })
                },
            )
            .optional()
        })?
        .ok_or_else(review_ended)
    }

    pub fn mark_mail_review_consumed(
        &self,
        review_id: &str,
        caller_app: &str,
        digest: &str,
        request_id: &str,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        let changed = self
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE mail_review SET consumed_request_id=?4
                 WHERE review_id=?1 AND caller_app=?2 AND digest=?3 AND expires_at_ms>?5
                   AND (consumed_request_id IS NULL OR consumed_request_id=?4)",
                    params![review_id, caller_app, digest, request_id, now_ms],
                )
            })
            .map_err(RegistryError::Store)?;
        if changed != 1 {
            return Err(review_ended());
        }
        Ok(())
    }

    pub fn prune_expired_mail_reviews(&self, now_ms: i64) -> Result<usize, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                tx.execute("DELETE FROM mail_review WHERE expires_at_ms<=?1", [now_ms])
            })
            .map_err(RegistryError::Store)
    }

    /// Return the original result on retry without replacing its terminal status.
    pub fn save_mail_commit_receipt(
        &self,
        saved: &MailCommitReceipt,
    ) -> Result<MailCommitReceipt, RegistryError> {
        self.store_mail_commit_receipt(saved, false)
    }

    /// Save a terminal receipt and close its review together. The original
    /// review may already have expired when a committed hub reply is recovered.
    pub fn finish_mail_review(
        &self,
        saved: &MailCommitReceipt,
    ) -> Result<MailCommitReceipt, RegistryError> {
        self.store_mail_commit_receipt(saved, true)
    }

    fn store_mail_commit_receipt(
        &self,
        saved: &MailCommitReceipt,
        close_review: bool,
    ) -> Result<MailCommitReceipt, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if let Some(existing) = receipt(tx, &saved.request_id)? {
                    return Ok(
                        if existing.caller_app == saved.caller_app
                            && existing.review_id == saved.review_id
                            && existing.digest == saved.digest
                        {
                            Ok(existing)
                        } else {
                            Err(request_key_reused())
                        },
                    );
                }
                insert_receipt(tx, saved)?;
                if close_review {
                    mark_review_finished(tx, saved)?;
                }
                Ok(Ok(saved.clone()))
            })
            .map_err(RegistryError::Store)?
    }

    /// Result lookup needs no review key; commit retry binds both review and digest.
    pub fn load_mail_commit_receipt(
        &self,
        request_id: &str,
        caller_app: &str,
        review_key: Option<(&str, &str)>,
    ) -> Result<Option<MailCommitReceipt>, RegistryError> {
        let existing = self.read(|conn| receipt(conn, request_id))?;
        let existing = existing.filter(|r| r.caller_app == caller_app);
        if let (Some(row), Some((id, digest))) = (&existing, review_key) {
            if row.review_id != id || row.digest != digest {
                return Err(request_key_reused());
            }
        }
        Ok(existing)
    }

    /// Record one local provider confirmation. Returns `Ok(false)` without
    /// writing when the current provider process already holds a confirmation at
    /// or above this revision, or when an older spawn arrives after a newer one.
    pub fn record_mail_local_provider_ack(
        &self,
        ack: &MailLocalProviderAck,
        min_acked_after_ms: Option<u64>,
    ) -> Result<bool, RegistryError> {
        if ack.restriction_revision < 1 {
            return Err(invalid("Invalid restriction revision"));
        }
        let spawn = ack
            .spawn_generation
            .map(|value| i64::try_from(value).map_err(|_| invalid("Invalid spawn generation")))
            .transpose()?;
        self.db
            .with_conn_fenced(|tx| {
                let existing = tx
                    .query_row(
                        "SELECT restriction_revision,daemon_incarnation,spawn_generation,acked_at_ms
                         FROM mail_local_provider_ack WHERE agent_id=?1 AND module_id=?2",
                        params![ack.agent_id, ack.module_id],
                        |r| {
                            Ok((
                                r.get::<_, i64>(0)?,
                                r.get::<_, Option<String>>(1)?,
                                r.get::<_, Option<i64>>(2)?,
                                r.get::<_, i64>(3)?,
                            ))
                        },
                    )
                    .optional()?;
                if let Some((old_rev, old_inc, old_spawn, old_acked_at)) = existing {
                    let same_incarnation = old_inc == ack.daemon_incarnation;
                    if same_incarnation
                        && spawn.is_some()
                        && old_spawn.is_some_and(|live| live > spawn.unwrap())
                    {
                        return Ok(false);
                    }
                    if same_incarnation && old_spawn == spawn && old_rev >= ack.restriction_revision
                    {
                        if spawn.is_some() {
                            return Ok(false);
                        }
                        if min_acked_after_ms.is_none_or(|exited| {
                            u64::try_from(old_acked_at).is_ok_and(|at| at > exited)
                        }) {
                            return Ok(false);
                        }
                    }
                }
                tx.execute(
                    "INSERT INTO mail_local_provider_ack(
                        agent_id,module_id,restriction_revision,daemon_incarnation,spawn_generation,acked_at_ms
                     ) VALUES(?1,?2,?3,?4,?5,?6)
                     ON CONFLICT(agent_id,module_id) DO UPDATE SET
                        restriction_revision=excluded.restriction_revision,
                        daemon_incarnation=excluded.daemon_incarnation,
                        spawn_generation=excluded.spawn_generation,
                        acked_at_ms=excluded.acked_at_ms",
                    params![
                        ack.agent_id,
                        ack.module_id,
                        ack.restriction_revision,
                        ack.daemon_incarnation,
                        spawn,
                        ack.acked_at_ms
                    ],
                )?;
                Ok(true)
            })
            .map_err(RegistryError::Store)
    }

    pub fn list_mail_local_provider_acks(
        &self,
        agent_id: &str,
    ) -> Result<Vec<MailLocalProviderAck>, RegistryError> {
        self.read(|conn| {
            conn.prepare(
                "SELECT module_id,restriction_revision,daemon_incarnation,spawn_generation,acked_at_ms
                 FROM mail_local_provider_ack WHERE agent_id=?1 ORDER BY module_id",
            )?
            .query_map([agent_id], |r| {
                let spawn = r
                    .get::<_, Option<i64>>(3)?
                    .map(|value| {
                        u64::try_from(value)
                            .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(3, value))
                    })
                    .transpose()?;
                Ok(MailLocalProviderAck {
                    agent_id: agent_id.into(),
                    module_id: r.get(0)?,
                    restriction_revision: r.get(1)?,
                    daemon_incarnation: r.get(2)?,
                    spawn_generation: spawn,
                    acked_at_ms: r.get(4)?,
                })
            })?
            .collect()
        })
    }
}
