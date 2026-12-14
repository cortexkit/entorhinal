//! Machine-local install reviews (`catalog.review_prepare`) and the attempts
//! that apply them. Neither table is journaled or shared: a review belongs to
//! the computer that prepared it, and an attempt records one request key's
//! outcome so a lost reply can be checked with `catalog.review_status`.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::Value;

use crate::{mutations::domain, RegistryError, RegistryStore};

pub(crate) const V58_CATALOG_REVIEW_V2: &str = r#"
CREATE TABLE catalog_review_v2 (
    review_id TEXT PRIMARY KEY,
    digest TEXT NOT NULL,
    change_digest TEXT NOT NULL,
    requested_by TEXT,
    hire_key TEXT,
    args_digest TEXT,
    body_json TEXT NOT NULL,
    internal_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    replaced_by TEXT
);
CREATE INDEX catalog_review_v2_hire ON catalog_review_v2(hire_key, created_at_ms)
    WHERE hire_key IS NOT NULL;
CREATE TABLE catalog_review_v2_attempt (
    request_key TEXT PRIMARY KEY,
    review_id TEXT NOT NULL,
    review_digest TEXT NOT NULL,
    binding_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending', 'applied', 'refused')),
    code TEXT,
    reply_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX catalog_review_v2_attempt_review
    ON catalog_review_v2_attempt(review_id, updated_at_ms);
"#;

/// Attempts are kept this long after their last change, so a client that lost
/// a reply can still ask what happened.
pub const ATTEMPT_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// One stored review. `body` is the reply without `state`, `review_id`,
/// `review_digest` and `expires_at_ms`; `internal` holds what only this
/// module reads (archive members behind each `source_ref`, the connection
/// reference, a hire's binding).
#[derive(Clone, Debug, PartialEq)]
pub struct StoredReview {
    pub id: String,
    pub digest: String,
    pub change_digest: String,
    pub requested_by: Option<String>,
    pub hire_key: Option<String>,
    pub args_digest: Option<String>,
    pub body: Value,
    pub internal: Value,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    pub replaced_by: Option<String>,
}

impl StoredReview {
    /// The served review: the stored body plus its identity and expiry.
    pub fn reply(&self) -> Value {
        let mut reply = self.body.clone();
        reply["state"] = "review".into();
        reply["review_id"] = self.id.clone().into();
        reply["review_digest"] = self.digest.clone().into();
        reply["expires_at_ms"] = self.expires_at_ms.into();
        reply
    }

    /// Refuses a review that was replaced or has expired.
    pub fn check_current(&self, now: i64) -> Result<(), RegistryError> {
        if let Some(next) = &self.replaced_by {
            return Err(replaced(next));
        }
        if now >= self.expires_at_ms {
            return Err(domain(
                "review_expired",
                "the install review expired; prepare a new one",
            ));
        }
        Ok(())
    }
}

pub fn replaced(next: &str) -> RegistryError {
    RegistryError::Domain {
        code: "review_replaced".into(),
        message: "a newer install review replaced this one".into(),
        detail: Some(serde_json::json!({"review_id":next})),
    }
}

pub fn review_unknown() -> RegistryError {
    domain(
        "review_unknown",
        "no install review with this id was prepared on this computer",
    )
}

/// The outcome of one `catalog.review_apply` request key.
#[derive(Clone, Debug, PartialEq)]
pub struct ReviewAttempt {
    pub request_key: String,
    pub review_id: String,
    pub review_digest: String,
    pub binding_digest: String,
    pub state: String,
    pub code: Option<String>,
    pub reply: Option<Value>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

fn json_column(text: Option<String>) -> rusqlite::Result<Option<Value>> {
    text.map(|text| serde_json::from_str(&text).map_err(crate::shared_entry::decode_error))
        .transpose()
}

const REVIEW_COLUMNS: &str = "review_id, digest, change_digest, requested_by, hire_key, \
    args_digest, body_json, internal_json, created_at_ms, expires_at_ms, replaced_by";

fn review_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredReview> {
    let body: String = row.get(6)?;
    let internal: String = row.get(7)?;
    Ok(StoredReview {
        id: row.get(0)?,
        digest: row.get(1)?,
        change_digest: row.get(2)?,
        requested_by: row.get(3)?,
        hire_key: row.get(4)?,
        args_digest: row.get(5)?,
        body: json_column(Some(body))?.expect("review body"),
        internal: json_column(Some(internal))?.expect("review internals"),
        created_at_ms: row.get(8)?,
        expires_at_ms: row.get(9)?,
        replaced_by: row.get(10)?,
    })
}

fn read_review(conn: &Connection, id: &str) -> rusqlite::Result<Option<StoredReview>> {
    conn.query_row(
        &format!("SELECT {REVIEW_COLUMNS} FROM catalog_review_v2 WHERE review_id=?1"),
        [id],
        review_row,
    )
    .optional()
}

const ATTEMPT_COLUMNS: &str = "request_key, review_id, review_digest, binding_digest, state, \
    code, reply_json, created_at_ms, updated_at_ms";

fn attempt_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ReviewAttempt> {
    Ok(ReviewAttempt {
        request_key: row.get(0)?,
        review_id: row.get(1)?,
        review_digest: row.get(2)?,
        binding_digest: row.get(3)?,
        state: row.get(4)?,
        code: row.get(5)?,
        reply: json_column(row.get(6)?)?,
        created_at_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
    })
}

fn read_attempt(conn: &Connection, key: &str) -> rusqlite::Result<Option<ReviewAttempt>> {
    conn.query_row(
        &format!("SELECT {ATTEMPT_COLUMNS} FROM catalog_review_v2_attempt WHERE request_key=?1"),
        [key],
        attempt_row,
    )
    .optional()
}

/// Wraps a domain refusal so it survives the fenced transaction's error type.
struct Refused(RegistryError);

impl RegistryStore {
    fn review_transaction<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> Result<T, RegistryError>,
    ) -> Result<T, RegistryError> {
        let mut refusal = None;
        let result = self.db.with_conn_fenced(|tx| {
            action(tx).map_err(|error| {
                refusal = Some(Refused(error));
                rusqlite::Error::QueryReturnedNoRows
            })
        });
        result.map_err(|error| match refusal {
            Some(Refused(error)) => error,
            None => RegistryError::Store(error),
        })
    }

    /// Stores a new review. With `replaces`, the named review must still be
    /// current (not replaced, not expired) and prepared for the same change
    /// and requester; it is marked replaced in the same transaction.
    pub fn catalog_review_v2_save(
        &self,
        review: &StoredReview,
        replaces: Option<&str>,
        now: i64,
    ) -> Result<(), RegistryError> {
        self.review_transaction(|tx| {
            if let Some(old) = replaces {
                let current = read_review(tx, old)?.ok_or_else(review_unknown)?;
                current.check_current(now)?;
                if current.change_digest != review.change_digest
                    || current.requested_by != review.requested_by
                {
                    return Err(domain(
                        "replace_mismatch",
                        "a replacement must review the same change for the same requester",
                    ));
                }
                tx.execute(
                    "UPDATE catalog_review_v2 SET replaced_by=?2 WHERE review_id=?1",
                    params![old, review.id],
                )?;
            }
            // Reviews nobody can apply any more are dropped after the attempt
            // retention period; their attempts keep their own copy of the reply.
            tx.execute(
                "DELETE FROM catalog_review_v2 WHERE expires_at_ms < ?1",
                [now.saturating_sub(ATTEMPT_RETENTION_MS)],
            )?;
            tx.execute(
                &format!(
                    "INSERT INTO catalog_review_v2({REVIEW_COLUMNS}) \
                     VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,NULL)"
                ),
                params![
                    review.id,
                    review.digest,
                    review.change_digest,
                    review.requested_by,
                    review.hire_key,
                    review.args_digest,
                    review.body.to_string(),
                    review.internal.to_string(),
                    review.created_at_ms,
                    review.expires_at_ms,
                ],
            )?;
            Ok(())
        })
    }

    pub fn catalog_review_v2(&self, id: &str) -> Result<Option<StoredReview>, RegistryError> {
        self.read(|conn| read_review(conn, id))
    }

    /// The newest review a hire request key prepared.
    pub fn catalog_review_v2_for_hire(
        &self,
        hire_key: &str,
    ) -> Result<Option<StoredReview>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {REVIEW_COLUMNS} FROM catalog_review_v2 WHERE hire_key=?1 \
                     ORDER BY created_at_ms DESC, rowid DESC LIMIT 1"
                ),
                [hire_key],
                review_row,
            )
            .optional()
        })
    }

    pub fn catalog_review_v2_attempt(
        &self,
        request_key: &str,
    ) -> Result<Option<ReviewAttempt>, RegistryError> {
        self.read(|conn| read_attempt(conn, request_key))
    }

    /// The most recent attempt to apply a review.
    pub fn catalog_review_v2_attempt_for_review(
        &self,
        review_id: &str,
    ) -> Result<Option<ReviewAttempt>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {ATTEMPT_COLUMNS} FROM catalog_review_v2_attempt WHERE review_id=?1 \
                     ORDER BY updated_at_ms DESC, rowid DESC LIMIT 1"
                ),
                [review_id],
                attempt_row,
            )
            .optional()
        })
    }

    /// Binds a request key to one review, digest and selection set. A key
    /// already bound to the same values returns its attempt unchanged; a key
    /// bound to anything else refuses `request_key_conflict`.
    pub fn catalog_review_v2_bind(
        &self,
        attempt: &ReviewAttempt,
        now: i64,
    ) -> Result<ReviewAttempt, RegistryError> {
        self.review_transaction(|tx| {
            tx.execute(
                "DELETE FROM catalog_review_v2_attempt WHERE updated_at_ms < ?1",
                [now.saturating_sub(ATTEMPT_RETENTION_MS)],
            )?;
            if let Some(saved) = read_attempt(tx, &attempt.request_key)? {
                if saved.review_id != attempt.review_id
                    || saved.review_digest != attempt.review_digest
                    || saved.binding_digest != attempt.binding_digest
                {
                    return Err(domain(
                        "request_key_conflict",
                        "request key is bound to a different review, digest or selections",
                    ));
                }
                return Ok(saved);
            }
            tx.execute(
                &format!(
                    "INSERT INTO catalog_review_v2_attempt({ATTEMPT_COLUMNS}) \
                     VALUES(?1,?2,?3,?4,'pending',NULL,NULL,?5,?5)"
                ),
                params![
                    attempt.request_key,
                    attempt.review_id,
                    attempt.review_digest,
                    attempt.binding_digest,
                    now,
                ],
            )?;
            Ok(read_attempt(tx, &attempt.request_key)?.expect("attempt was inserted"))
        })
    }

    /// Records a pending attempt's final outcome. A finished attempt is never
    /// changed again, so the same key always answers the same way.
    pub fn catalog_review_v2_finish(
        &self,
        request_key: &str,
        state: &str,
        code: Option<&str>,
        reply: &Value,
        now: i64,
    ) -> Result<(), RegistryError> {
        self.review_transaction(|tx| {
            tx.execute(
                "UPDATE catalog_review_v2_attempt SET state=?2, code=?3, reply_json=?4, \
                 updated_at_ms=?5 WHERE request_key=?1 AND state='pending'",
                params![request_key, state, code, reply.to_string(), now],
            )?;
            Ok(())
        })
    }

    /// Test seam: overwrite a stored review's internal facts.
    #[doc(hidden)]
    pub fn catalog_review_v2_set_internal_for_test(
        &self,
        id: &str,
        internal: &Value,
    ) -> Result<(), RegistryError> {
        self.review_transaction(|tx| {
            tx.execute(
                "UPDATE catalog_review_v2 SET internal_json=?2 WHERE review_id=?1",
                params![id, internal.to_string()],
            )?;
            Ok(())
        })
    }
}
