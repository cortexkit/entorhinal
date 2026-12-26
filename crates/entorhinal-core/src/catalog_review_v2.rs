//! Machine-local install reviews (`catalog.review_prepare`) and the attempts
//! that apply them. Neither table is journaled or shared: a review belongs to
//! the computer that prepared it, and an attempt records one request key's
//! outcome so a lost reply can be checked with `catalog.review_status`.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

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

/// Every permission id an install review offered. An id serves one review and
/// one approval, so approving a review again always asks the person again.
/// The ids outlive their review: a consumer that reuses one is refused even
/// after the review itself was dropped.
pub(crate) const V71_CATALOG_REVIEW_GRANT_ID: &str = r#"
CREATE TABLE catalog_review_grant_id (
    grant_id TEXT PRIMARY KEY,
    review_id TEXT NOT NULL,
    consumed_at_ms INTEGER NULL,
    recorded_at_ms INTEGER NOT NULL
);
CREATE INDEX catalog_review_grant_id_review ON catalog_review_grant_id(review_id);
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

/// Small backward clock-step grace so a routine NTP adjustment does not expire
/// a just-prepared review, while a review created far in the future cannot
/// remain valid past its lifetime after a clock correction.
const CLOCK_SKEW_GRACE_MS: i64 = 60_000;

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
        if now >= self.expires_at_ms || self.created_at_ms.saturating_sub(now) > CLOCK_SKEW_GRACE_MS
        {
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

impl ReviewAttempt {
    pub fn check_binding(&self, attempt: &Self) -> Result<(), RegistryError> {
        if self.review_id != attempt.review_id
            || self.review_digest != attempt.review_digest
            || self.binding_digest != attempt.binding_digest
        {
            return Err(domain(
                "request_key_conflict",
                "request key is bound to a different review, digest or selections",
            ));
        }
        Ok(())
    }
}

/// Local authorization for exactly one reviewed fleet write. Before sending
/// to the hub, the computer saves it with the other state needed to finish
/// the same write after an interrupted send.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct ReviewFence {
    pub id: String,
    pub digest: String,
    pub attempt_key: Option<String>,
    /// The review's permission ids that the person signed. The write uses them
    /// up, and refuses if another approval did so first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grant_ids: Vec<String>,
}

/// A review and the wall clock sampled by the local write transaction.
pub type LocalReviewFence<'a> = (&'a ReviewFence, fn() -> i64);

impl ReviewFence {
    pub(crate) fn check(&self, tx: &Connection, now: i64) -> Result<(), RegistryError> {
        let review = read_review(tx, &self.id)?.ok_or_else(review_unknown)?;
        review.check_current(now)?;
        if review.digest != self.digest {
            return Err(domain(
                "review_changed",
                "the saved review no longer matches",
            ));
        }
        for grant_id in &self.grant_ids {
            if grant_id_unused(tx, &self.id, grant_id)? != Some(true) {
                return Err(grant_id_used());
            }
        }
        Ok(())
    }

    /// Records the applied review in the transaction that commits the install.
    /// None of the review's permission ids can serve another approval after
    /// this, including those of options that the person left out.
    pub(crate) fn finish(
        &self,
        tx: &Transaction<'_>,
        reply: &Value,
        now: i64,
    ) -> Result<(), RegistryError> {
        let signed: Vec<_> = self.grant_ids.iter().map(String::as_str).collect();
        RegistryStore::catalog_review_consume_grant_ids(tx, &self.id, &signed, now)?;
        tx.execute(
            "UPDATE catalog_review_grant_id SET consumed_at_ms=?2
             WHERE review_id=?1 AND consumed_at_ms IS NULL",
            params![self.id, now],
        )?;
        if let Some(key) = &self.attempt_key {
            let reply = json!({"state":"applied","generation":reply["generation"],
                "pin_digest":reply["pin_digest"]});
            tx.execute(
                "UPDATE catalog_review_v2_attempt SET state='applied',code=NULL,
                reply_json=?4,updated_at_ms=?5 WHERE request_key=?1 AND review_id=?2
                AND review_digest=?3 AND state='pending'",
                params![key, self.id, self.digest, reply.to_string(), now],
            )?;
        }
        Ok(())
    }

    pub(crate) fn refuse(
        &self,
        tx: &Connection,
        refusal: &Value,
        now: i64,
    ) -> rusqlite::Result<()> {
        if let (Some(key), Some(code)) = (&self.attempt_key, refusal["code"].as_str()) {
            let reply = json!({"message":refusal["message"],"detail":refusal["detail"]});
            tx.execute(
                "UPDATE catalog_review_v2_attempt SET state='refused',code=?4,
                reply_json=?5,updated_at_ms=?6 WHERE request_key=?1 AND review_id=?2
                AND review_digest=?3 AND state='pending'",
                params![key, self.id, self.digest, code, reply.to_string(), now],
            )?;
        }
        Ok(())
    }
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

fn grant_id_used() -> RegistryError {
    domain(
        "grant_id_used",
        "a permission of this review was already used or is unknown",
    )
}

/// The permission ids that a review offers, in order. `internal.grants` lists
/// each offer as `{section, grant}`.
fn offered_grant_ids(internal: &Value) -> Vec<&str> {
    let offers = internal["grants"].as_array().into_iter().flatten();
    offers
        .filter_map(|offer| offer["grant"]["records"].as_array())
        .flatten()
        .filter_map(|record| record["grant_id"].as_str())
        .collect()
}

/// Whether the review's permission id is still unused, or `None` when the
/// review did not offer it.
fn grant_id_unused(
    conn: &Connection,
    review_id: &str,
    grant_id: &str,
) -> rusqlite::Result<Option<bool>> {
    conn.query_row(
        "SELECT consumed_at_ms IS NULL FROM catalog_review_grant_id
         WHERE grant_id=?1 AND review_id=?2",
        [grant_id, review_id],
        |row| row.get(0),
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

fn check_replacement_pending(
    conn: &Connection,
    id: &str,
    replacing_attempt: Option<&str>,
    now: i64,
) -> Result<(), RegistryError> {
    let pending: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_review_v2_attempt
             WHERE review_id=?1 AND state='pending' AND updated_at_ms>=?2
             AND (?3 IS NULL OR request_key<>?3))
         OR EXISTS(SELECT 1 FROM hub_attempt WHERE (outcome IS NULL
             OR json_extract(outcome,'$.status')='unsettled')
             AND json_extract(continuation,'$.review_fence.id')=?1)",
        params![
            id,
            now.saturating_sub(ATTEMPT_RETENTION_MS),
            replacing_attempt
        ],
        |row| row.get(0),
    )?;
    if pending {
        return Err(domain(
            "review_applying",
            "an apply for this install review is pending",
        ));
    }
    Ok(())
}

/// Wraps a domain refusal so it survives the fenced transaction's error type.
struct Refused(RegistryError);

impl RegistryStore {
    pub(crate) fn review_transaction<T>(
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
    /// and requester; it is marked replaced in the same transaction. A review
    /// that offers permissions under ids of an earlier review is refused.
    pub fn catalog_review_v2_save(
        &self,
        review: &StoredReview,
        replaces: Option<&str>,
        replacing_attempt: Option<&str>,
        clock: fn() -> i64,
    ) -> Result<(), RegistryError> {
        self.review_transaction(|tx| {
            let now = clock();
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
                check_replacement_pending(tx, old, replacing_attempt, now)?;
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
            Self::catalog_review_record_grant_ids(
                tx,
                &review.id,
                &offered_grant_ids(&review.internal),
                now,
            )
        })
    }

    pub fn catalog_review_v2(&self, id: &str) -> Result<Option<StoredReview>, RegistryError> {
        self.read(|conn| read_review(conn, id))
    }

    /// Reject a pending replacement before spending time resolving it. Saving
    /// the replacement repeats the same checks in the write transaction.
    pub fn catalog_review_v2_for_replacement(
        &self,
        id: &str,
        now: i64,
    ) -> Result<StoredReview, RegistryError> {
        self.read(|conn| {
            Ok((|| -> Result<StoredReview, RegistryError> {
                let review = read_review(conn, id)?.ok_or_else(review_unknown)?;
                review.check_current(now)?;
                check_replacement_pending(conn, id, None, now)?;
                Ok(review)
            })())
        })?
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
        now: i64,
    ) -> Result<Option<ReviewAttempt>, RegistryError> {
        self.read(|conn| {
            Ok(read_attempt(conn, request_key)?
                .filter(|row| row.updated_at_ms >= now.saturating_sub(ATTEMPT_RETENTION_MS)))
        })
    }

    /// The most recent attempt to apply a review.
    pub fn catalog_review_v2_attempt_for_review(
        &self,
        review_id: &str,
        now: i64,
    ) -> Result<Option<ReviewAttempt>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!(
                        "SELECT {ATTEMPT_COLUMNS} FROM catalog_review_v2_attempt WHERE review_id=?1 AND updated_at_ms>=?2 \
                     ORDER BY updated_at_ms DESC, rowid DESC LIMIT 1"
                ),
                    params![review_id, now.saturating_sub(ATTEMPT_RETENTION_MS)],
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
                saved.check_binding(attempt)?;
                return Ok(saved);
            }
            read_review(tx, &attempt.review_id)?.ok_or_else(review_unknown)?;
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

    /// Records the permission ids a review offers, in the transaction that
    /// saves the review. An id that another review offered is refused.
    pub fn catalog_review_record_grant_ids(
        tx: &Transaction<'_>,
        review_id: &str,
        grant_ids: &[&str],
        now: i64,
    ) -> Result<(), RegistryError> {
        for grant_id in grant_ids {
            tx.execute(
                "INSERT INTO catalog_review_grant_id VALUES(?1,?2,NULL,?3)
                 ON CONFLICT(grant_id) DO NOTHING",
                params![grant_id, review_id, now],
            )?;
            if grant_id_unused(tx, review_id, grant_id)? != Some(true) {
                return Err(RegistryError::Domain {
                    code: "consumer_contract_violation".into(),
                    message: "a consumer offered a grant id from an earlier review".into(),
                    detail: Some(json!({"field":"grant"})),
                });
            }
        }
        Ok(())
    }

    /// Whether this review offered every one of the permission ids and none
    /// was used by an approval yet.
    pub fn catalog_review_grant_ids_unused(
        &self,
        review_id: &str,
        grant_ids: &[&str],
    ) -> Result<bool, RegistryError> {
        self.read(|conn| {
            for grant_id in grant_ids {
                if grant_id_unused(conn, review_id, grant_id)? != Some(true) {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    /// Marks permission ids as used, in the transaction that commits the
    /// approval. If any was already used or belongs to another review, this
    /// fails and the caller must roll the whole transaction back.
    pub fn catalog_review_consume_grant_ids(
        tx: &Transaction<'_>,
        review_id: &str,
        grant_ids: &[&str],
        now: i64,
    ) -> Result<(), RegistryError> {
        for grant_id in grant_ids {
            let changed = tx.execute(
                "UPDATE catalog_review_grant_id SET consumed_at_ms=?3
                 WHERE grant_id=?1 AND review_id=?2 AND consumed_at_ms IS NULL",
                params![grant_id, review_id, now],
            )?;
            if changed != 1 {
                return Err(grant_id_used());
            }
        }
        Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::Fixture;

    fn code<T: std::fmt::Debug>(result: Result<T, RegistryError>) -> String {
        match result {
            Err(RegistryError::Domain { code, .. }) => code,
            other => panic!("expected a domain refusal, got {other:?}"),
        }
    }

    #[test]
    fn catalog_review_grant_ids_serve_one_review_and_one_approval() {
        let f = Fixture::new("catalog-review-grant-id");
        let store = &f.store;
        let record = |review: &str, ids: &[&str]| {
            store.review_transaction(|tx| {
                RegistryStore::catalog_review_record_grant_ids(tx, review, ids, 1)
            })
        };
        let consume = |review: &str, ids: &[&str]| {
            store.review_transaction(|tx| {
                RegistryStore::catalog_review_consume_grant_ids(tx, review, ids, 2)
            })
        };
        let unused = |review: &str, ids: &[&str]| {
            store.catalog_review_grant_ids_unused(review, ids).unwrap()
        };
        record("first", &["a", "b"]).unwrap();
        assert!(unused("first", &["a", "b"]));
        assert!(!unused("second", &["a"]), "another review's id");
        assert!(!unused("first", &["a", "z"]), "an unknown id");

        // The refused review leaves nothing behind, not even its new id.
        assert_eq!(
            code(record("second", &["c", "b"])),
            "consumer_contract_violation"
        );
        assert!(!unused("second", &["c"]));

        consume("first", &["a"]).unwrap();
        assert!(!unused("first", &["a"]));
        assert_eq!(code(consume("first", &["b", "a"])), "grant_id_used");
        assert!(unused("first", &["b"]), "a failed approval uses no id");
        assert_eq!(code(consume("second", &["b"])), "grant_id_used");
        consume("first", &["b"]).unwrap();

        // An id stays taken after it was used.
        assert_eq!(code(record("third", &["a"])), "consumer_contract_violation");
    }

    #[test]
    fn catalog_review_v2_applying_uses_up_every_offered_grant_id_once() {
        let f = Fixture::new("catalog-review-grant-fence");
        let store = &f.store;
        let review = |id: &str, grant_ids: &[&str]| {
            let records: Vec<_> = grant_ids.iter().map(|id| json!({"grant_id":id})).collect();
            StoredReview {
                id: id.into(),
                digest: "digest".into(),
                change_digest: "change".into(),
                requested_by: None,
                hire_key: None,
                args_digest: None,
                body: json!({}),
                internal: json!({"grants":[{"section":"notes","grant":{"records":records}}]}),
                created_at_ms: 1,
                expires_at_ms: 1_000,
                replaced_by: None,
            }
        };
        let save = |review: &StoredReview| store.catalog_review_v2_save(review, None, None, || 1);
        save(&review("first", &["a", "b"])).unwrap();
        assert_eq!(
            code(save(&review("second", &["c", "b"]))),
            "consumer_contract_violation"
        );
        assert!(store.catalog_review_v2("second").unwrap().is_none());

        let fence = |grant_ids: &[&str]| ReviewFence {
            id: "first".into(),
            digest: "digest".into(),
            attempt_key: None,
            grant_ids: grant_ids.iter().map(|id| id.to_string()).collect(),
        };
        let write = |fence: &ReviewFence| {
            store.review_transaction(|tx| {
                fence.check(tx, 2)?;
                fence.finish(tx, &json!({}), 2)
            })
        };
        write(&fence(&["a"])).unwrap();
        for id in ["a", "b"] {
            assert_eq!(code(write(&fence(&[id]))), "grant_id_used", "{id}");
        }
        // The write itself refuses too, if a second approval passed the check first.
        assert_eq!(
            code(store.review_transaction(|tx| fence(&["a"]).finish(tx, &json!({}), 2))),
            "grant_id_used"
        );
        write(&fence(&[])).unwrap();
    }

    #[test]
    fn check_current_refuses_review_created_far_in_future_after_clock_step_back() {
        let review = StoredReview {
            id: "future".into(),
            digest: "digest".into(),
            change_digest: "change".into(),
            requested_by: None,
            hire_key: None,
            args_digest: None,
            body: json!({}),
            internal: json!({}),
            created_at_ms: 100_000_000,
            expires_at_ms: 100_600_000,
            replaced_by: None,
        };
        // Within 60 s NTP step-back grace: still accepted.
        assert!(review.check_current(100_000_000 - 30_000).is_ok());
        // Clock stepped back a full day: refused as expired instead of staying valid for a day.
        assert_eq!(
            code(review.check_current(100_000_000 - 86_400_000)),
            "review_expired"
        );
    }
}
