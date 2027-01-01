use super::{check_archive, check_publication, restore, row, scoped, CatalogError, FeedApply};
use entorhinal_catalog::{status, Refusal, RefusalCode};
use entorhinal_core::{catalog::CatalogRegistry, catalog_trust::CatalogStatus};
use std::collections::{BTreeMap, BTreeSet};

type Version = (String, String);

pub(super) struct Batch {
    seq: u64,
    mode: status::FeedMode,
    records: Vec<status::FeedRecord>,
    pins: BTreeMap<Version, status::Pin>,
}

#[derive(Default)]
struct Hold {
    tentative: Option<status::HeldStatus>,
    // Outer Some means the tentative status advanced without a durable write.
    accepted_before_split: Option<Option<status::HeldStatus>>,
}

impl Batch {
    pub(super) fn new(
        scope: &str,
        seq: u64,
        mode: status::FeedMode,
        records: Vec<status::FeedRecord>,
    ) -> Self {
        // The last entry supplies the pin for each version, even if an earlier
        // entry in the same reply proposes a different archive.
        let pins = records
            .iter()
            .filter_map(|record| {
                let s: status::StatusRecord = serde_json::from_str(&record.record_text).ok()?;
                scoped(scope, &s.name, &s.version).ok()?;
                Some((
                    version(&s),
                    status::Pin {
                        name: s.name,
                        version: s.version,
                        archive_sha256: s.archive_sha256,
                    },
                ))
            })
            .collect();
        Self {
            seq,
            mode,
            records,
            pins,
        }
    }

    pub(super) fn versions(&self) -> BTreeSet<Version> {
        self.pins.keys().cloned().collect()
    }

    pub(super) fn apply(
        &self,
        cursor: Option<u64>,
        rows: &[CatalogStatus],
        registry: &CatalogRegistry,
        root: Option<&str>,
    ) -> Result<(FeedApply, Vec<CatalogStatus>), CatalogError> {
        let keys = registry.status_keys();
        let mut holds = BTreeMap::<Version, Hold>::new();
        for r in rows {
            let held = status_check(|| restore(r, Some(registry), root))?;
            let key = version(held.record());
            holds.entry(key).or_default().tentative = Some(held);
        }
        let after = self.mode == status::FeedMode::After;
        let mut outcome = FeedApply {
            results: Vec::new(),
            refusal: None,
            fetch_full: false,
            cursor_advanced: false,
            changed_packages: BTreeSet::new(),
            full_feed: !after,
            from_seq: cursor,
            to_seq: cursor,
        };
        let mut writes = Vec::new();
        if cursor.is_some_and(|n| self.seq < n) {
            outcome.refusal = Some(Refusal::field(RefusalCode::FeedRollback, "feed_seq").into());
            outcome.fetch_full = after;
            return Ok((outcome, writes));
        }
        for record in &self.records {
            let result = status_check(|| {
                status::apply_feed_record(record, &keys, |s| {
                    let version = version(s);
                    let pin = self.pins.get(&version)?;
                    Some((holds.get(&version).and_then(|h| h.tentative.as_ref()), pin))
                })
            });
            let result = match result {
                Err(error) => {
                    if error.code == RefusalCode::FeedRollback {
                        outcome.refusal =
                            Some(Refusal::field(RefusalCode::FeedRollback, "record").into());
                    }
                    Err(error.into())
                }
                Ok(applied) => {
                    let key = version(applied.held.record());
                    let pin = &self.pins[&key];
                    holds
                        .entry(key)
                        .or_default()
                        .accept(applied, record, &keys, pin)
                        .map(|a| {
                            outcome.changed_packages.insert(pin.name.clone());
                            writes.push(row(&a.held, &record.signature, &registry.url));
                            a.result
                        })
                }
            };
            outcome.fetch_full |=
                after && result.as_ref().is_err_and(|e| e.code == "feed_rollback");
            outcome.results.push((record.id.clone(), result));
        }
        outcome.cursor_advanced = outcome.results.iter().all(|(_, r)| r.is_ok());
        if outcome.cursor_advanced {
            outcome.to_seq = Some(self.seq);
        }
        Ok((outcome, writes))
    }
}

impl Hold {
    fn accept(
        &mut self,
        applied: status::AppliedStatus,
        record: &status::FeedRecord,
        keys: &[status::StatusKey],
        pin: &status::Pin,
    ) -> Result<status::AppliedStatus, CatalogError> {
        let prior = self.tentative.replace(applied.held.clone());
        let result = (|| {
            let accepted = self
                .accepted_before_split
                .as_ref()
                .unwrap_or(&prior)
                .as_ref();
            check_archive(accepted, pin)?;
            // A signed record can move the tentative feed state even if it
            // cannot be stored because it changes the archive, publication
            // time, or publisher. Later records must pass against the last
            // accepted status as well as the tentative one. When those still
            // agree, reuse the authenticated result.
            let applied = if self.accepted_before_split.is_some() {
                status_check(|| {
                    status::apply_status(
                        accepted,
                        &record.record_text,
                        &record.signature,
                        keys,
                        pin,
                    )
                })?
            } else {
                applied
            };
            check_publication(accepted, &applied.held)?;
            Ok(applied)
        })();
        if result.is_ok() {
            self.accepted_before_split = None;
        } else if self.accepted_before_split.is_none() {
            self.accepted_before_split = Some(prior);
        }
        result
    }
}

fn version(s: &status::StatusRecord) -> Version {
    (s.name.clone(), s.version.clone())
}

pub(super) fn validate_effect_inputs(
    rows: &[CatalogStatus],
    registry: &CatalogRegistry,
    root: Option<&str>,
) -> Result<(), CatalogError> {
    for row in rows {
        #[cfg(test)]
        EFFECT_STATUS_CHECKS.set(EFFECT_STATUS_CHECKS.get() + 1);
        restore(row, Some(registry), root)?;
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static STATUS_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static EFFECT_STATUS_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn status_check<T>(check: impl FnOnce() -> T) -> T {
    #[cfg(test)]
    STATUS_CHECKS.set(STATUS_CHECKS.get() + 1);
    check()
}

#[cfg(test)]
pub(super) fn count_status_checks<T>(work: impl FnOnce() -> T) -> (T, (usize, usize)) {
    STATUS_CHECKS.set(0);
    EFFECT_STATUS_CHECKS.set(0);
    let result = work();
    (result, (STATUS_CHECKS.get(), EFFECT_STATUS_CHECKS.get()))
}
