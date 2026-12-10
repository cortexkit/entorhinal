use super::*;
use entorhinal_core::catalog_cutover::{Inputs, OP};

struct CutoverPlan {
    inputs: Inputs,
    selection: InstallSelection,
    converted: BTreeSet<String>,
}

impl DefaultWork {
    async fn legacy_count(&self, deadline: Instant) -> Result<u64, HandlerError> {
        let count = self
            .sql
            .run(deadline, "count legacy project packs", |store| {
                Ok(store.catalog_legacy_pack_count()?)
            })
            .await?;
        self.health
            .catalog
            .legacy_packs
            .store(count, std::sync::atomic::Ordering::Relaxed);
        Ok(count)
    }

    async fn plan_cutover(
        &self,
        now: i64,
        deadline: Instant,
    ) -> Result<Option<CutoverPlan>, HandlerError> {
        let inputs = self
            .sql
            .run(deadline, "read legacy project packs", |store| {
                Ok(store.catalog_cutover_inputs()?)
            })
            .await?;
        let mut selection = inputs.selection.clone();
        let mut converted = BTreeSet::new();
        // Continue after the last attempted name if slow registry lookups
        // consumed the previous budget. Otherwise the same early names could
        // prevent later projects from converting on every retry.
        let mut last = self.cutover_cursor.lock().unwrap().take();
        let mut packs: Vec<_> = inputs.candidates().collect();
        if let Some(cursor) = &last {
            let start = packs.partition_point(|pack| pack.name <= *cursor);
            packs.rotate_left(start);
        }
        for pack in packs {
            let remaining =
                (deadline - Duration::from_secs(3)).saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                *self.cutover_cursor.lock().unwrap() = last;
                break;
            }
            last = Some(pack.name.clone());
            if selection
                .closure
                .iter()
                .any(|pin| pin.name == pack.name && PackIdentity::from_pin(pin) != *pack)
            {
                continue;
            }
            let edit = InstallEdit {
                add: vec![InstallAdd {
                    name: pack.name.clone(),
                    version: Some(pack.version.clone()),
                    ..InstallAdd::default()
                }],
                ..InstallEdit::default()
            };
            // Resolve one name at a time: an unavailable or conflicting pack
            // must not prevent unrelated legacy assignments from converting.
            let lookup = remaining.min(Duration::from_secs(5));
            let fetch_deadline = Instant::now() + lookup;
            let Ok(Ok(candidate)) = timeout_at(
                fetch_deadline,
                self.work
                    .resolve_edit(&selection, &edit, now, fetch_deadline),
            )
            .await
            else {
                continue;
            };
            let verified = candidate
                .candidates
                .get(&(pack.name.clone(), pack.version.clone()));
            if !verified.is_some_and(|(package, _)| {
                PackIdentity::from_verified(package).is_ok_and(|id| id == *pack)
            }) {
                continue;
            }
            selection = candidate.selection;
            converted.insert(pack.name.clone());
        }
        Ok((!converted.is_empty()).then_some(CutoverPlan {
            inputs,
            selection,
            converted,
        }))
    }

    async fn preview_cutover(
        &self,
        id: String,
        now: i64,
        deadline: Instant,
    ) -> Result<HubPreview, HandlerError> {
        let Some(plan) = self.plan_cutover(now, deadline).await? else {
            return Ok(HubPreview::Local(encode_result(json!({"noop":true}))?));
        };
        self.sql
            .run(deadline, "catalog cutover after-image", move |store| {
                preview_local(store, &id, None, None, now, || {
                    write_cutover(store, plan, now)
                })
            })
            .await
    }

    pub(super) async fn cutover(&self, deadline: Instant) -> Result<(), HandlerError> {
        self.health.hub.require_not_seeding()?;
        let count = self.legacy_count(deadline).await?;
        let (hub, pending) = self
            .sql
            .run(deadline, "catalog cutover attempt", |store| {
                let hub = store.identity_log_status()?.state;
                let pending = store
                    .open_hub_attempts("local:catalog.cutover")?
                    .into_iter()
                    .next();
                Ok((hub, pending))
            })
            .await?;
        if count == 0 && pending.is_none() {
            return Ok(());
        }
        let now = (self.clock)();
        if hub == "disabled" {
            if let Some(plan) = self.plan_cutover(now, deadline).await? {
                let writer = timeout_at(deadline, self.writer.clone().lock_owned())
                    .await
                    .map_err(|_| catalog_sql::expired(OP))?;
                self.sql
                    .run(deadline, "commit catalog cutover", move |store| {
                        let _writer = writer;
                        if store.identity_log_status()?.state != "disabled" {
                            return Err(hub_not_ready());
                        }
                        write_cutover(store, plan, now)
                    })
                    .await?;
                self.work.commits.notify_waiters();
            }
        } else if hub == "enabled" {
            let log = self.log.lock().unwrap().clone().ok_or_else(hub_not_ready)?;
            let (key, digest, expected, body, local) = if let Some(pending) = pending {
                (
                    pending.write.request_key,
                    pending.write.params_digest,
                    pending.write.expected,
                    json!({"op":OP}),
                    None,
                )
            } else {
                log.catch_up(deadline).await?;
                let expected = log.applied(deadline).await?;
                let HubPreview::Shared(body, local) =
                    self.preview_cutover(new_op_id()?, now, deadline).await?
                else {
                    self.legacy_count(deadline).await?;
                    return Ok(());
                };
                (
                    new_op_id()?,
                    params_digest(OP, &json!({}))?,
                    expected,
                    body,
                    Some(local),
                )
            };
            let worker = self.clone();
            let reply = log
                .append_target(
                    TargetAppend {
                        key: &key,
                        digest: &digest,
                        expected,
                        body,
                        continuation: local.as_deref(),
                        replan: Arc::new(move |_, id, deadline| {
                            let worker = worker.clone();
                            Box::pin(async move {
                                Ok(match worker.preview_cutover(id, now, deadline).await {
                                    Ok(HubPreview::Shared(body, local)) => {
                                        Replanned::WithLocal(body, local)
                                    }
                                    Ok(HubPreview::Local(_)) => {
                                        Replanned::Refused(HandlerError::new(
                                            "already_applied",
                                            "no legacy project packs are convertible",
                                        ))
                                    }
                                    Err(error) => Replanned::Refused(error),
                                })
                            })
                        }),
                    },
                    deadline,
                )
                .await?;
            settled(reply)?;
            self.work.commits.notify_waiters();
        } else {
            return Err(hub_not_ready());
        }
        self.legacy_count(deadline).await?;
        Ok(())
    }
}

fn write_cutover(
    store: &RegistryStore,
    plan: CutoverPlan,
    now: i64,
) -> Result<Vec<u8>, HandlerError> {
    Ok(store.with_principal("entorhinal").write_catalog_cutover(
        &plan.inputs,
        plan.selection,
        &plan.converted,
        now,
    )?)
}
