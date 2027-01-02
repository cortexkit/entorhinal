use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use entorhinal_core::{
    claim_cache::AgentWhereSource,
    mail_assignments::{MailActiveCursor, MailAssignment, MailLocalProviderAck},
    IdentityLogStatus, RegistryStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    sync::watch,
    time::{timeout_at, Instant},
};

use super::{
    decode, hub_not_ready, revision, validate_id, watch_agent, ProjectsHandler, RouteAdmission,
};
use crate::{encode_result, hub_identity_log::SharedLog, HandlerError};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page<C> {
    cursor: Option<C>,
    limit: Option<usize>,
}

impl<C> Page<C> {
    fn limit(&self) -> Result<usize, HandlerError> {
        let limit = self.limit.unwrap_or(64);
        if !(1..=128).contains(&limit) {
            return Err(HandlerError::new(
                "invalid_params",
                "Mail page limit must be from 1 to 128",
            ));
        }
        Ok(limit)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Access {
    agent_id: String,
    #[serde(default)]
    fresh: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ack {
    agent_id: String,
    restriction_revision: String,
}

fn assignment_row(row: &MailAssignment) -> Value {
    json!({
        "agent_id":row.agent_id,"assignment_id":row.assignment_id,"revision":row.revision,
        "address":row.address,"source":row.source,"module_id":row.module_id,"computer_id":row.computer_id
    })
}

fn access_row(row: &MailAssignment) -> Value {
    let mut value = assignment_row(row);
    value["address_id"] = json!(row.address_id);
    value["state"] = json!(row.state);
    value["rule"] = json!(row.rule);
    value["history"] = json!(row.history);
    if let Some(time) = row.effective_ms {
        value["effective_ms"] = json!(time);
    }
    value
}

#[derive(Clone, Copy, PartialEq)]
enum Link {
    /// No hub log is installed.
    None,
    /// The hub cannot be reached, or its log has not caught up since the last
    /// connection.
    Down,
    Up,
}

fn sync_state(log: &IdentityLogStatus, link: Link, checked: bool) -> &'static str {
    if log.state == "disabled" && !checked && link == Link::None {
        // In local-only mode the local store is authoritative.
        "current"
    } else if log.state != "enabled" || link != Link::Up {
        "offline"
    } else if checked || log.last_applied_position >= log.last_seen_head {
        "current"
    } else {
        "stale"
    }
}

fn residence_state(
    store: &RegistryStore,
    residence: Option<&crate::hub_residence::Residence>,
    shared: bool,
    log: &IdentityLogStatus,
    agent_id: &str,
) -> Result<&'static str, HandlerError> {
    let local_only = residence.is_none() && !shared && log.state == "disabled";
    let location = match residence {
        Some(residence) => residence
            .with_context(|ctx| store.agent_where_from(agent_id, AgentWhereSource::Hub(ctx))),
        None if shared || log.state != "disabled" => {
            store.agent_where_from(agent_id, AgentWhereSource::HubStarting)
        }
        None => store.agent_where_from(agent_id, AgentWhereSource::Local),
    };
    let location = match location {
        Ok(location) => location,
        Err(error) if error.code == "unknown_agent" => return Ok("unknown"),
        Err(error) => return Err(error.into()),
    };
    if location.stale {
        Ok("unknown")
    } else if location.moving.is_some() {
        Ok("moving")
    } else if location.status == "held_here" || (local_only && location.status == "unclaimed") {
        Ok("here")
    } else {
        Ok("elsewhere")
    }
}

fn snapshot(
    store: &RegistryStore,
    link: Link,
    checked: bool,
    watches: Option<&crate::watches::Watches>,
    query: impl FnMut(&IdentityLogStatus) -> Result<Value, HandlerError>,
) -> Result<Vec<u8>, HandlerError> {
    encode_result(snapshot_value(store, link, checked, watches, query)?)
}

fn snapshot_value(
    store: &RegistryStore,
    link: Link,
    checked: bool,
    watches: Option<&crate::watches::Watches>,
    mut query: impl FnMut(&IdentityLogStatus) -> Result<Value, HandlerError>,
) -> Result<Value, HandlerError> {
    // The core projection, log cursor, and local residence cache have separate
    // reads. Never return a page with metadata from a different snapshot.
    for _ in 0..3 {
        let cursor = store.generation()?;
        let log = store.identity_log_status()?;
        let residence_before = watches.map(|watches| watches.where_seq());
        let mut value = query(&log)?;
        let residence_same = watches.map(|watches| watches.where_seq()) == residence_before;
        if cursor == store.generation()? && log == store.identity_log_status()? && residence_same {
            let state = sync_state(&log, link, checked);
            if checked && state != "current" {
                return Err(hub_not_ready());
            }
            value["sync_state"] = json!(state);
            let position = if log.state == "disabled" {
                cursor
            } else {
                log.last_applied_position
            };
            value["log_position"] = json!(position.to_string());
            if let Some(rev) = residence_before {
                value["residence_revision"] = json!(rev.to_string());
            }
            return Ok(value);
        }
    }
    Err(hub_not_ready())
}

/// The person's page tells two states apart. While entries are still being applied
/// it shows what it has, and the last of them wakes its watch for the next read.
fn page(
    store: &RegistryStore,
    link: Link,
    query: impl FnMut(&IdentityLogStatus) -> Result<Value, HandlerError>,
) -> Result<Vec<u8>, HandlerError> {
    let mut value = snapshot_value(store, link, false, None, query)?;
    if value["sync_state"] == "stale" {
        value["sync_state"] = json!("current");
    }
    encode_result(value)
}

/// One Fonso's rows for the person's page, and how far its mail limit is confirmed.
fn assignments_and_limit(
    store: &RegistryStore,
    agent: &str,
    local: &str,
    members: Option<&[(String, u64)]>,
) -> Result<(Vec<Value>, Value), HandlerError> {
    let rows = store.mail_assignments_for_agent(agent)?;
    let rev = rows
        .restriction
        .as_ref()
        .map_or("0", |r| r.restriction_revision.as_str());
    let mut active = Vec::new();
    let mut waiting = Vec::new();
    if rows.restriction.is_some() {
        for (computer, episode) in members.into_iter().flatten() {
            if super::sync::all_computers_confirmed(
                &[(computer.clone(), *episode)],
                &rows.computer_acks,
                rev,
            ) {
                active.push(json!({"computer_id":computer}));
                continue;
            }
            waiting.push(super::prepare::waiting(computer, rev, &rows.computer_acks));
        }
        if members.is_none() {
            waiting.push(json!({"computer_id":local,"reason":"not_confirmed"}));
        }
    }
    let assignments = rows
        .assignments
        .iter()
        .map(|row| {
            let mut value = access_row(row);
            value.as_object_mut().unwrap().remove("history");
            if row.state == entorhinal_core::mail_assignments::AssignmentState::Pending {
                value["waiting"] = json!(waiting);
            }
            value
        })
        .collect();
    let limit = json!({
        "restricted":rows.restriction.as_ref().is_some_and(|r| r.broad_access_restricted),
        "restriction_revision":rev,"active":active,"waiting":waiting
    });
    Ok((assignments, limit))
}

impl ProjectsHandler {
    async fn fresh_mail_head(
        &self,
        log: &Arc<dyn SharedLog>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let mut flight = {
            let mut slot = self.mail.fresh.lock().unwrap();
            if slot
                .as_ref()
                .is_none_or(|flight| !Arc::ptr_eq(&flight.log, log))
            {
                let (send, receive) = watch::channel(None);
                let flight = self.mail.fresh.clone();
                let reached = self.mail.reached.clone();
                let commits = self.commits.clone();
                let expected = log.clone();
                let ticket = receive.clone();
                *slot = Some(super::FreshFlight {
                    log: log.clone(),
                    ready: receive,
                });
                tokio::spawn(async move {
                    // This call reads one live head and waits for the tail to
                    // apply it. No result is kept for callers arriving later.
                    let caught_up = matches!(
                        timeout_at(deadline, expected.catch_up(deadline)).await,
                        Ok(Ok(()))
                    );
                    // A failure counts longer: the list stays usable as the last
                    // confirmed one, and the next check replaces it anyway.
                    let counts = Duration::from_secs(if caught_up { 5 } else { 10 });
                    let checked = Arc::downgrade(&expected);
                    let changed = reached.lock().unwrap().replace(super::Reached {
                        log: checked.clone(),
                        ok: caught_up,
                        until: Instant::now() + counts,
                    });
                    let differed = changed.is_none_or(|last| last.ok != caught_up);
                    if differed && expected.linked() != caught_up {
                        commits.notify_waiters();
                    }
                    drop(expected);
                    {
                        let mut slot = flight.lock().unwrap();
                        if slot
                            .as_ref()
                            .is_some_and(|flight| ticket.same_channel(&flight.ready))
                        {
                            *slot = None;
                        }
                        send.send_replace(Some(caught_up));
                    }
                    // Without this an idle page would keep showing the check's
                    // answer after it has stopped counting.
                    tokio::time::sleep(counts).await;
                    if checked
                        .upgrade()
                        .is_some_and(|log| log.linked() != caught_up)
                    {
                        commits.notify_waiters();
                    }
                });
            }
            slot.as_ref()
                .expect("created an in-flight check")
                .ready
                .clone()
        };
        #[cfg(test)]
        self.mail.fresh_joined.fetch_add(1, Ordering::Release);
        let ready = timeout_at(deadline, flight.wait_for(Option::is_some))
            .await
            .map_err(|_| hub_not_ready())?
            .map_err(|_| hub_not_ready())?;
        if *ready == Some(true) {
            Ok(())
        } else {
            Err(hub_not_ready())
        }
    }

    /// `checked` says that this request just read the live head and waited for
    /// it to be applied. That proves the hub even while the subscription is
    /// still reconnecting, but not once the tail has stopped for good.
    fn mail_link(&self, checked: bool) -> Link {
        let linked = |log: &Arc<dyn SharedLog>| {
            self.mail
                .reached
                .lock()
                .unwrap()
                .as_ref()
                .filter(|last| {
                    last.until > Instant::now()
                        && last
                            .log
                            .upgrade()
                            .is_some_and(|checked| Arc::ptr_eq(&checked, log))
                })
                .map_or_else(|| log.linked(), |last| last.ok)
        };
        match self.hub_shared_log.lock().unwrap().as_ref() {
            None => Link::None,
            Some(log)
                if (checked || linked(log))
                    && !matches!(self.health.log_state.load(Ordering::Acquire), 4..=6) =>
            {
                Link::Up
            }
            Some(_) => Link::Down,
        }
    }

    pub(super) async fn mail_access(
        &self,
        params: Value,
        admission: &RouteAdmission,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let request: Access = decode(params)?;
        validate_id(&request.agent_id)?;
        let module = self.mail_provider(admission, deadline).await?;
        let local = self.mail_box()?;
        let residence = self.residence();
        let watches = self.watches.clone();
        let shared = self.hub_backend_selected();
        let sql = self.mail_sql();
        let checked = request.fresh
            && (self.hub_backend_selected()
                || sql
                    .run(deadline, super::ACCESS, |s| {
                        Ok(s.identity_log_status()?.state != "disabled")
                    })
                    .await?);
        let checked_log = if checked {
            let log = self
                .hub_shared_log
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(hub_not_ready)?;
            self.fresh_mail_head(&log, deadline).await?;
            Some(log)
        } else {
            None
        };
        let link = self.mail_link(checked);
        let reply = sql
            .run(deadline, super::ACCESS, move |store| {
                snapshot(store, link, checked, Some(&watches), |log| {
                    if request.fresh && !checked && log.state != "disabled" {
                        return Err(hub_not_ready());
                    }
                    let result =
                        store.mail_access_for_provider(&request.agent_id, &local, &module)?;
                    let residence = residence_state(
                        store,
                        residence.as_deref(),
                        shared,
                        log,
                        &request.agent_id,
                    )?;
                    // Locations catch up a moment after the log. A provider keeps
                    // the last place it was told, so a fresh answer must not say
                    // "unknown" only because of that moment.
                    if checked
                        && residence == "unknown"
                        && store.agent_row(&request.agent_id)?.is_some()
                    {
                        return Err(hub_not_ready());
                    }
                    Ok(json!({
                        "residence":residence,
                        "restriction_revision":result.restriction_revision,
                        "broad_access_restricted":result.broad_access_restricted,
                        "assignments":result.assignments.iter().map(access_row).collect::<Vec<_>>(),
                    }))
                })
            })
            .await?;
        // A refresh of a previous hub cannot authorize the replacement's data.
        if checked_log.is_some_and(|expected| {
            self.hub_shared_log
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|current| !Arc::ptr_eq(current, &expected))
        }) {
            return Err(hub_not_ready());
        }
        Ok(reply)
    }

    pub(super) async fn mail_restriction_ack(
        &self,
        params: Value,
        admission: &RouteAdmission,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let request: Ack = decode(params)?;
        validate_id(&request.agent_id)?;
        let rev = revision(&request.restriction_revision)?;
        if admission.disconnected.is_cancelled() {
            return Err(HandlerError::new(
                "stale_caller",
                "The mail provider route closed before confirmation was recorded",
            ));
        }
        let module_id = Self::mail_provider_module(admission)?.to_owned();
        let mut providers = timeout_at(deadline, self.mail.client.fresh_providers())
            .await
            .map_err(|_| super::hub_not_ready())??;
        let caller_process = admission
            .caller_process()
            .map(|(inc, spawn)| (inc.to_owned(), spawn));
        let (live_incarnation, live_spawn, live_exit_ms) = match providers.remove(&module_id) {
            Some(super::provider_client::Availability::Ready {
                incarnation,
                spawn,
                last_exit_ms,
            }) => (incarnation, spawn, last_exit_ms),
            _ => return Err(super::forbidden()),
        };
        if let (Some((c_inc, c_spawn)), Some(live_inc), Some(live_sp)) = (
            caller_process.as_ref(),
            live_incarnation.as_deref(),
            live_spawn,
        ) {
            if c_inc != live_inc || *c_spawn != live_sp {
                return Err(HandlerError::new(
                    "stale_caller",
                    "A newer instance of this mail provider is running",
                ));
            }
        }
        let local = self.mail_box()?;
        let (daemon_incarnation, spawn_generation) = match caller_process {
            Some((inc, spawn)) => (Some(inc), Some(spawn)),
            None => (None, None),
        };
        let ack = MailLocalProviderAck {
            agent_id: request.agent_id,
            module_id,
            restriction_revision: rev,
            daemon_incarnation,
            spawn_generation,
            acked_at_ms: (self.clock)(),
        };
        let marker = self.mail.ack_revision.clone();
        let commits = self.commits.clone();
        let wake = self.mail.wake.clone();
        self.mail_sql()
            .run(deadline, super::ACK, move |store| {
                let access =
                    store.mail_access_for_provider(&ack.agent_id, &local, &ack.module_id)?;
                if request.restriction_revision != access.restriction_revision {
                    return Err(super::changed());
                }
                if store.record_mail_local_provider_ack(&ack, live_exit_ms)? {
                    marker.fetch_add(1, Ordering::Release);
                    commits.notify_waiters();
                    wake.notify_one();
                }
                encode_result(
                    json!({"acked":true,"restriction_revision":request.restriction_revision}),
                )
            })
            .await
    }

    pub(super) async fn mail_assignments_read(
        &self,
        params: Value,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let agent = watch_agent(params)?;
        let local = self.mail_box()?;
        let log = self.hub_shared_log.lock().unwrap().clone();
        let link = self.mail_link(false);
        self.mail_sql()
            .run(deadline, super::READ, move |store| {
                page(store, link, |_| {
                    let members = super::sync::members_at(store, log.as_deref(), &local).ok();
                    let members = members.as_deref();
                    let Some(agent) = &agent else {
                        let mut rows = Vec::new();
                        for agent in store.mail_assigned_agents()? {
                            rows.extend(assignments_and_limit(store, &agent, &local, members)?.0);
                        }
                        // A picker finds an address's owner by this spelling. An
                        // address is ASCII, and two that differ only in case are one.
                        for row in &mut rows {
                            let address = row["address"].as_str().unwrap_or_default();
                            row["normalized_address"] = json!(address.to_ascii_lowercase());
                        }
                        return Ok(json!({"assignments":rows}));
                    };
                    let (rows, limit) = assignments_and_limit(store, agent, &local, members)?;
                    Ok(json!({"agent_id":agent,"assignments":rows,"limit":limit}))
                })
            })
            .await
    }

    pub(super) async fn mail_restrictions(
        &self,
        params: Value,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let page: Page<String> = decode(params)?;
        let limit = page.limit()?;
        let link = self.mail_link(false);
        self.mail_sql().run(deadline, super::RESTRICTIONS, move |store| {
            snapshot(store, link, false, None, |_| {
                let rows = store.mail_restrictions_page(page.cursor.as_deref(), limit)?;
                let mut value = json!({"restrictions":rows.restrictions.iter().map(|row| json!({
                    "agent_id":row.agent_id,"restriction_revision":row.restriction_revision,"broad_access_restricted":row.broad_access_restricted
                })).collect::<Vec<_>>()});
                // A provider remembers that it read the limits of this group,
                // so it must be able to tell them from a former group's.
                if let Some(fleet) = store.mail_fleet_id()? {
                    value["fleet_id"] = json!(fleet);
                }
                if let Some(next) = rows.next {
                    value["next_cursor"] = json!(next);
                }
                Ok(value)
            })
        }).await
    }

    pub(crate) async fn mail_active(
        &self,
        params: Value,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let page: Page<MailActiveCursor> = decode(params)?;
        let limit = page.limit()?;
        let local = self.mail_box()?;
        let residence = self.residence();
        let watches = self.watches.clone();
        let link = self.mail_link(false);
        let shared = self.hub_backend_selected();
        self.mail_sql().run(deadline, super::ACTIVE, move |store| {
            snapshot(store, link, false, Some(&watches), |log| {
                let mut held = Vec::new();
                for id in store.mail_active_agents(&local)? {
                    if residence_state(store, residence.as_deref(), shared, log, &id)? == "here" {
                        held.push(id);
                    }
                }
                let page = store.mail_active_page(&local, &held, page.cursor.as_ref(), limit)?;
                let mut value = json!({"assignments":page.assignments.iter().map(assignment_row).collect::<Vec<_>>()});
                if let Some(next) = page.next {
                    value["next_cursor"] = json!(next);
                }
                Ok(value)
            })
        }).await
    }
}
