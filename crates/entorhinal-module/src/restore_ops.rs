//! Restore inventory and joined-fleet placement authorized by a confirmed run.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use cortexkit_restore::{
    answer::{codes, AnswerError, CountRow, HereNow},
    plan::{NotInPlan, Plan},
    run::{HereReply, Phase, RestoreRunReply},
    What,
};
use entorhinal_core::store_restore::{LiveFonso, LocalOriginCheck, RestoreFleet, RestoreInventory};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::Instant;

use crate::{
    encode_result, hub_residence::Residence, HandlerError, ProjectsHandler, RouteAdmission,
    RouteKey,
};

pub(super) const HERE: &str = "restore.here";
pub(super) const TAKE_CHECK: &str = "agent.restore_take_check";
pub(super) const TAKE_ALL: &str = "agent.restore_take_all";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RestoreRunFetchError {
    RunUnknown(String),
}

/// How long a module or offline restore command waits for the service's
/// `restore.run` answer before failing closed with `run_unknown`.
pub(crate) const RESTORE_RUN_TIMEOUT: Duration = Duration::from_secs(5);

#[async_trait::async_trait]
pub(crate) trait RestoreRunClient: Send + Sync {
    async fn fetch_restore_run(
        &self,
        run_id: &str,
    ) -> Result<RestoreRunReply, RestoreRunFetchError>;
}

/// Decodes a `SubcConsumer::restore_run` result, mapping any transport, old
/// service, or schema failure to `run_unknown` so callers never fall back to
/// manual restore mode.
pub(crate) fn decode_restore_run_reply(
    run_id: &str,
    response: Result<Value, subc_client_rs::CallError>,
) -> Result<RestoreRunReply, RestoreRunFetchError> {
    let value = response.map_err(|error| {
        tracing::warn!(%error, run = %run_id, "restore.run query failed");
        let message = if error.code() == Some("unknown_control_op") {
            "this CortexKit service version does not support restore.run".to_string()
        } else {
            format!("could not confirm restore run: {error}")
        };
        RestoreRunFetchError::RunUnknown(message)
    })?;
    RestoreRunReply::from_value(value).map_err(|error| {
        tracing::warn!(%error, run = %run_id, "restore.run reply was invalid");
        RestoreRunFetchError::RunUnknown(format!("restore.run reply was invalid: {error}"))
    })
}

/// Queries the supervised CortexKit service for the active restore run state.
pub(crate) struct SubcRestoreRunClient {
    connector: Arc<crate::log_client::SubcConnector>,
}

impl SubcRestoreRunClient {
    pub(crate) fn new(connector: Arc<crate::log_client::SubcConnector>) -> Self {
        Self { connector }
    }
}

#[async_trait::async_trait]
impl RestoreRunClient for SubcRestoreRunClient {
    async fn fetch_restore_run(
        &self,
        run_id: &str,
    ) -> Result<RestoreRunReply, RestoreRunFetchError> {
        let consumer = self.connector.consumer().await.map_err(|error| {
            tracing::warn!(?error, run = %run_id, "could not connect to service for restore.run");
            RestoreRunFetchError::RunUnknown("could not reach the CortexKit service".into())
        })?;
        decode_restore_run_reply(
            run_id,
            consumer.restore_run(run_id, RESTORE_RUN_TIMEOUT).await,
        )
    }
}

/// Stand-in restore-run client for tests that do not attach a service stand-in.
/// Fails closed with `run_unknown` instead of contacting a live host service.
#[cfg(test)]
pub(crate) struct UnavailableRestoreRunClient;

#[cfg(test)]
#[async_trait::async_trait]
impl RestoreRunClient for UnavailableRestoreRunClient {
    async fn fetch_restore_run(
        &self,
        _run_id: &str,
    ) -> Result<RestoreRunReply, RestoreRunFetchError> {
        Err(RestoreRunFetchError::RunUnknown(
            "service does not expose restore.run in this test harness".into(),
        ))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreTakeRequest {
    restore_run: String,
}

pub(super) fn admit_here(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.flow_id.is_some() {
        return Err(HandlerError::new(
            "flow_scope_not_admitted",
            "Restore is not accepted on flow-scoped routes.",
        ));
    }
    if admission.principal != Some(Principal::Direct) || !admission.is_unscoped_local() {
        return Err(HandlerError::new(
            "caller_forbidden",
            "Restore requires a direct local caller without a scope.",
        ));
    }
    Ok(())
}

fn not_ready() -> HandlerError {
    HandlerError::new(
        "hub_not_ready",
        "hub identity log and residence watch must be current",
    )
}

pub(super) fn identities(fonsos: &[LiveFonso]) -> BTreeMap<String, Value> {
    BTreeMap::from([
        (
            "ids".into(),
            json!(fonsos.iter().map(|f| &f.agent_id).collect::<Vec<_>>()),
        ),
        (
            "names".into(),
            json!(fonsos.iter().map(|f| &f.name).collect::<Vec<_>>()),
        ),
    ])
}

fn origin_refusal(fonsos: &[LiveFonso]) -> HandlerError {
    let mut error = HandlerError::new(
        "fonso_not_made_here",
        "one or more Fonsos were not made on this computer",
    );
    error.detail = Some(json!(identities(fonsos)));
    error
}

pub(super) fn here_now_rows(
    fonsos: &[LiveFonso],
    local_counts: Option<&RestoreInventory>,
) -> Result<Vec<HereNow>, AnswerError> {
    let mut rows = Vec::new();
    if !fonsos.is_empty() {
        let mut ordered: Vec<_> = fonsos.iter().collect();
        ordered.sort_unstable_by(|a, b| a.agent_id.cmp(&b.agent_id));
        let (ids, names) = ordered
            .into_iter()
            .map(|f| (f.agent_id.clone(), f.name.clone()))
            .unzip();
        rows.push(HereNow::from_all(What::FONSOS, ids, Some(names))?);
    }
    if let Some(inventory) = local_counts {
        for (what, count) in [
            (What::PROJECTS, inventory.projects),
            (What::WORKSPACES, inventory.workspaces),
            (What::PACKAGES, inventory.packages),
        ] {
            if count != 0 {
                rows.push(HereNow::counted(what, count));
            }
        }
    }
    Ok(rows)
}

pub(super) fn comes_back_fonsos(count: usize) -> Vec<CountRow> {
    (count != 0)
        .then(|| CountRow::new(What::FONSOS, count as u64))
        .into_iter()
        .collect()
}

fn invalid_inventory(error: AnswerError) -> HandlerError {
    HandlerError::new(codes::HERE_UNREADABLE, error.to_string())
}

impl ProjectsHandler {
    pub(super) async fn serve_restore_here(
        &self,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        admit_here(&self.admission_for(route))?;
        if !params
            .as_object()
            .is_some_and(|object| object.keys().all(|key| key == "facts"))
        {
            return Err(HandlerError::new(
                "invalid_request",
                "restore.here expects an object with optional facts",
            ));
        }
        if self.health.store_refusal.damaged() {
            return crate::store_damage::unreadable_here();
        }
        let facts = params.get("facts").and_then(crate::plan_facts::from_value);
        match self.restore_here_inventory(received, facts).await {
            Err(error)
                if error.code == crate::store_damage::CODE
                    || self.health.store_refusal.damaged() =>
            {
                crate::store_damage::unreadable_here()
            }
            result => result,
        }
    }

    async fn restore_here_inventory(
        &self,
        received: Instant,
        facts: Option<RestoreFleet>,
    ) -> Result<Vec<u8>, HandlerError> {
        let deadline = received + Duration::from_secs(5);
        let local = self
            .served_hub_sql()
            .run(deadline, "restore_here", move |store| {
                if let Some(backup) = facts {
                    let here = store.restore_fleet()?;
                    if let Some(refusal) = crate::restore_cli::fleet::placement(
                        &backup,
                        here.id.is_some().then_some(&here),
                        here.origin.as_deref(),
                        None,
                    )
                    .here_refusal()
                    {
                        return Ok(Err(refusal));
                    }
                }
                Ok(Ok(store.inspect_local_restore_inventory()?))
            })
            .await?;
        let local = match local {
            Ok(local) => local,
            Err(refusal) => return encode_result(refusal),
        };
        let outcome = if let Some((inventory, origin)) = local {
            match origin {
                LocalOriginCheck::MadeHere(fonsos) => Ok(HereReply::rows(
                    here_now_rows(&fonsos, Some(&inventory)).map_err(invalid_inventory)?,
                )),
                LocalOriginCheck::NotMadeHere(bad) => {
                    Ok(HereReply::refused("fonso_not_made_here", identities(&bad)))
                }
            }
        } else {
            let service = self.ready_restore_residence(deadline).await?;
            match self
                .scan_joined_restore(&service, None, None, None, None, deadline)
                .await
            {
                Ok(check) => Ok(HereReply::rows(
                    here_now_rows(&check.made_here, None).map_err(invalid_inventory)?,
                )),
                Err(error) if error.code == "fonso_not_made_here" => {
                    let values = error
                        .detail
                        .and_then(|detail| serde_json::from_value(detail).ok())
                        .unwrap_or_default();
                    Ok(HereReply::refused(error.code, values))
                }
                Err(error) => Err(error),
            }
        };
        encode_result(outcome?)
    }

    #[cfg(test)]
    pub(crate) fn with_restore_run_client(&mut self, client: Arc<dyn RestoreRunClient>) {
        self.restore_run_client = client;
    }

    pub(super) async fn serve_restore_take(
        &self,
        method: &str,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(method, route)?;
        if !params.is_object() {
            return Err(HandlerError::new(
                "invalid_request",
                "The restore request must be an object.",
            ));
        }
        let request: RestoreTakeRequest = serde_json::from_value(params)
            .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
        let run = request.restore_run;
        if run.trim().is_empty() {
            return Err(HandlerError::new(
                "invalid_request",
                "A restore run is required.",
            ));
        }
        let phase = if method == TAKE_CHECK {
            Phase::Check
        } else {
            Phase::Place
        };
        if phase == Phase::Place {
            self.require_not_replaced()?;
        }
        let deadline = received
            + if phase == Phase::Check {
                Duration::from_secs(5)
            } else {
                Duration::from_secs(120)
            };
        let reply =
            tokio::time::timeout_at(deadline, self.restore_run_client.fetch_restore_run(&run))
                .await
                .map_err(|_| {
                    HandlerError::new(
                        codes::RUN_UNKNOWN,
                        "The restore run could not be read in time.",
                    )
                })?
                .map_err(|RestoreRunFetchError::RunUnknown(message)| {
                    HandlerError::new(codes::RUN_UNKNOWN, message)
                })?;
        let (plan, step) = reply
            .verify_step_for(&run, crate::MODULE_ID)
            .map_err(|error| HandlerError::new(error.code(), error.to_string()))?;
        if step.phase != phase {
            return Err(HandlerError::new(
                codes::RUN_UNKNOWN,
                "The restore run is not at the requested joined step.",
            ));
        }
        let (backup, already_current) = self.admit_restore_fleet(plan, step, deadline).await?;
        if already_current {
            return encode_result(
                json!({"comes_back": [], "here_now": [], "skipped_archived": [], "already_current": true}),
            );
        }
        let lost = plan
            .lost
            .as_ref()
            .map(|lost| lost.machine_id.as_str())
            .or(backup.fleet.origin.as_deref());
        let Some(lost) = lost else {
            plan.may_delete(crate::MODULE_ID, &[])
                .map_err(|error| HandlerError::new(error.code(), error.to_string()))?;
            return if phase == Phase::Check {
                encode_result(json!({
                    "comes_back": [],
                    "here_now": [],
                    "skipped_archived": [],
                    "unknown_source": true,
                }))
            } else {
                encode_result(json!({
                    "retired": [],
                    "taken": [],
                    "already_here": [],
                    "skipped_archived": [],
                    "comes_back": [],
                    "here_now": [],
                    "unknown_source": true,
                }))
            };
        };
        if lost == plan.here.machine_id {
            return Err(HandlerError::new(
                codes::PLAN_CHANGED,
                "The lost computer is this computer.",
            ));
        }
        let check = self
            .check_joined_restore_take(&run, lost, None, None, deadline)
            .await?;
        let here_now = here_now_rows(&check.made_here, None).map_err(invalid_inventory)?;
        let confirmed = confirmed_retire_ids(plan, &here_now, &check.made_here)
            .map_err(|error| HandlerError::new(error.code(), error.to_string()))?;
        if phase == Phase::Check {
            return encode_result(json!({
                "comes_back": comes_back_fonsos(check.target_agent_ids.len()),
                "here_now": here_now,
                "skipped_archived": check.skipped_archived,
            }));
        }
        let result = self
            .execute_joined_restore_take(&run, lost, &confirmed, false, None, deadline)
            .await?;
        encode_result(json!({
            "retired": result.retired,
            "taken": result.taken,
            "already_here": result.already_here,
            "skipped_archived": result.skipped_archived,
            "comes_back": comes_back_fonsos(result.taken.len() + result.already_here.len()),
            "here_now": here_now,
        }))
    }

    async fn ready_restore_residence(
        &self,
        deadline: Instant,
    ) -> Result<Arc<Residence>, HandlerError> {
        let service = self
            .residence()
            .filter(|service| service.ready())
            .ok_or_else(not_ready)?;
        let log = self
            .hub_shared_log
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(not_ready)?;
        log.catch_up(deadline).await.map_err(|_| not_ready())?;
        if !service.ready() {
            return Err(not_ready());
        }
        Ok(service)
    }

    async fn restore_origin(
        &self,
        service: &Residence,
        agent: &str,
        run: Option<&str>,
        deadline: Instant,
    ) -> Result<RestoreOrigin, HandlerError> {
        // A Fonso only comes to this computer from one it is paired with, so a
        // record by a computer it never met can't place a Fonso here.
        if let Some(writer) = service.unmet_writer(agent) {
            return Ok(RestoreOrigin::Unmet(writer));
        }
        let claim = service.restore_claim(agent, deadline).await?;
        let Some((record, entry_id)) = claim else {
            return Ok(RestoreOrigin::Unclaimed);
        };
        if record.computer() == Some(service.box_id()) {
            if let Some(run) = run {
                let request = take_key(run, agent);
                let attempt = self.served_hub_sql().attempt(&request, deadline).await?;
                if attempt.is_some_and(|attempt| {
                    attempt.write.step == crate::hub_residence::TAKE
                        && attempt.op_ids.iter().any(|sent| sent.op_id == entry_id)
                }) {
                    return Ok(RestoreOrigin::TakenByRun);
                }
            }
            if record.is_unmoved_create()
                && service
                    .agent_creator(agent, i64::MAX, deadline)
                    .await?
                    .is_some_and(|(creator, _)| creator == service.box_id())
            {
                Ok(RestoreOrigin::MadeHere(entry_id))
            } else {
                Ok(RestoreOrigin::NotMadeHere)
            }
        } else if let Some(holder) = record.computer() {
            Ok(RestoreOrigin::Elsewhere(holder.into()))
        } else {
            Ok(RestoreOrigin::Archived(
                record.archive_writer().unwrap_or_default().into(),
            ))
        }
    }

    async fn scan_joined_restore(
        &self,
        service: &Residence,
        run: Option<&str>,
        lost_machine_id: Option<&str>,
        keep_foreign: Option<&BTreeSet<String>>,
        lived_there: Option<&BTreeSet<String>>,
        deadline: Instant,
    ) -> Result<JoinedRestoreTakeCheck, HandlerError> {
        let lost = lost_machine_id.map(str::to_owned);
        let (fonsos, lost_boxes) = self
            .served_hub_sql()
            .run(deadline, "restore_fleet_inventory", move |store| {
                if store.identity_log_status()?.state != "enabled" {
                    return Err(not_ready());
                }
                let mut boxes = BTreeSet::new();
                if let Some(lost) = lost {
                    boxes.extend(store.authors_for_box(&lost)?);
                    boxes.insert(lost);
                }
                Ok((store.restore_inventory()?.fonsos, boxes))
            })
            .await?;
        let mut check = JoinedRestoreTakeCheck {
            lost_boxes,
            ..Default::default()
        };
        let mut bad = Vec::new();
        for fonso in fonsos {
            let agent = &fonso.agent_id;
            match self.restore_origin(service, agent, run, deadline).await? {
                RestoreOrigin::MadeHere(_) => check.made_here.push(fonso),
                RestoreOrigin::NotMadeHere
                    if !keep_foreign.is_some_and(|ids| ids.contains(agent)) =>
                {
                    bad.push(fonso)
                }
                RestoreOrigin::TakenByRun => check.target_agent_ids.push(fonso.agent_id),
                RestoreOrigin::Elsewhere(holder) if check.lost_boxes.contains(&holder) => {
                    check.target_agent_ids.push(fonso.agent_id);
                }
                RestoreOrigin::Unclaimed
                    if !check.lost_boxes.is_empty()
                        && service
                            .agent_creator(agent, i64::MAX, deadline)
                            .await?
                            .is_some_and(|(creator, _)| check.lost_boxes.contains(&creator)) =>
                {
                    check.target_agent_ids.push(fonso.agent_id);
                }
                RestoreOrigin::Archived(writer)
                    if !check.lost_boxes.is_empty()
                        && (check.lost_boxes.contains(&writer)
                            || service
                                .agent_creator(agent, i64::MAX, deadline)
                                .await?
                                .is_some_and(|(creator, _)| {
                                    check.lost_boxes.contains(&creator)
                                })) =>
                {
                    check.skipped_archived.push(fonso.agent_id);
                }
                // The backup decides whether the lost computer may have been its
                // home. Without that list nobody knows, so keep waiting.
                RestoreOrigin::Unmet(writer)
                    if !check.lost_boxes.is_empty()
                        && lived_there.is_none_or(|ids| ids.contains(agent)) =>
                {
                    if check.lost_boxes.contains(&writer) {
                        return Err(not_ready());
                    }
                    check.unplaced.insert(agent.clone(), writer);
                }
                _ => {}
            }
        }
        if !service.ready() {
            return Err(not_ready());
        }
        if bad.is_empty() {
            Ok(check)
        } else {
            Err(origin_refusal(&bad))
        }
    }
}

enum RestoreOrigin {
    Unclaimed,
    MadeHere(String),
    NotMadeHere,
    TakenByRun,
    Elsewhere(String),
    Archived(String),
    Unmet(String),
}

pub(crate) fn confirmed_retire_ids(
    plan: &Plan,
    here_now: &[HereNow],
    made_here: &[LiveFonso],
) -> Result<BTreeSet<String>, NotInPlan> {
    plan.may_delete(crate::MODULE_ID, here_now)?;
    let mut confirmed = BTreeSet::new();
    for row in plan.modules.iter().flat_map(|module| &module.lost_here) {
        if row.what.as_str() != What::FONSOS {
            continue;
        }
        if row.ids_sha256.is_none() {
            confirmed.extend(row.ids.iter().cloned());
        } else if here_now.iter().any(|here| {
            here.what.as_str() == What::FONSOS
                && here.ids_sha256 == row.ids_sha256
                && here.count == row.count
        }) {
            // The digest match authorizes IDs beyond the displayed prefix.
            confirmed.extend(made_here.iter().map(|f| f.agent_id.clone()));
        }
    }
    Ok(confirmed)
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct JoinedRestoreTakeCheck {
    pub(super) target_agent_ids: Vec<String>,
    pub(super) made_here: Vec<LiveFonso>,
    pub(super) skipped_archived: Vec<String>,
    /// Fonsos that may have lived on the lost computer, each with the computer
    /// that knows. This one has to be paired with it before it can tell.
    unplaced: BTreeMap<String, String>,
    lost_boxes: BTreeSet<String>,
}

fn take_key(run: &str, agent: &str) -> String {
    format!("restore:{run}:take:{agent}")
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct JoinedRestoreTakeResult {
    pub(super) retired: Vec<String>,
    pub(super) taken: Vec<String>,
    pub(super) already_here: Vec<String>,
    pub(super) skipped_archived: Vec<String>,
}

impl ProjectsHandler {
    pub(super) async fn check_joined_restore_take(
        &self,
        restore_run: &str,
        lost_machine_id: &str,
        keep_foreign: Option<&BTreeSet<String>>,
        lived_there: Option<&BTreeSet<String>>,
        deadline: Instant,
    ) -> Result<JoinedRestoreTakeCheck, HandlerError> {
        let service = self.ready_restore_residence(deadline).await?;
        self.scan_joined_restore(
            &service,
            Some(restore_run),
            Some(lost_machine_id),
            keep_foreign,
            lived_there,
            deadline,
        )
        .await
    }

    pub(super) async fn execute_joined_restore_take(
        &self,
        restore_run: &str,
        lost_machine_id: &str,
        confirmed_retire_ids: &BTreeSet<String>,
        keep_confirmed_foreign: bool,
        lived_there: Option<&BTreeSet<String>>,
        deadline: Instant,
    ) -> Result<JoinedRestoreTakeResult, HandlerError> {
        self.require_not_replaced()?;
        let check = self
            .check_joined_restore_take(
                restore_run,
                lost_machine_id,
                keep_confirmed_foreign.then_some(confirmed_retire_ids),
                lived_there,
                deadline,
            )
            .await?;
        let retire_ids: BTreeSet<_> = check.made_here.iter().map(|f| f.agent_id.clone()).collect();
        if !retire_ids.is_subset(confirmed_retire_ids) {
            return Err(HandlerError::new(
                "plan_changed",
                "a Fonso made here was not confirmed for retirement",
            ));
        }
        let order = self
            .served_hub_sql()
            .run(deadline, "restore_retirement_order", move |store| {
                let mut reports = Vec::new();
                let mut remaining = BTreeSet::new();
                for fonso in store.restore_inventory()?.fonsos {
                    if let Some(row) = store
                        .agent_row(&fonso.agent_id)?
                        .filter(|row| row.gone().is_none())
                    {
                        if retire_ids.contains(&row.agent_id) {
                            remaining.insert(row.agent_id.clone());
                        }
                        if let Some(supervisor) = row.supervisor_agent_id {
                            reports.push((row.agent_id, supervisor));
                        }
                    }
                }
                retirement_order(remaining, reports)
            })
            .await?;
        let mut result = JoinedRestoreTakeResult {
            skipped_archived: check.skipped_archived,
            ..Default::default()
        };
        for agent in order {
            self.require_not_replaced()?;
            let service = self.ready_restore_residence(deadline).await?;
            let id = agent.clone();
            let row = self
                .served_hub_sql()
                .run(deadline, "restore_retirement_target", move |store| {
                    Ok(store.agent_row(&id)?.filter(|row| row.gone().is_none()))
                })
                .await?;
            let Some(row) = row else {
                continue;
            };
            match self
                .restore_origin(&service, &agent, Some(restore_run), deadline)
                .await?
            {
                RestoreOrigin::MadeHere(entry_id) => {
                    service
                        .fence_restore_retirement(&agent, &entry_id, deadline)
                        .await?;
                }
                RestoreOrigin::NotMadeHere if keep_confirmed_foreign => continue,
                RestoreOrigin::NotMadeHere => {
                    return Err(origin_refusal(&[LiveFonso {
                        agent_id: agent,
                        name: row.name,
                    }]))
                }
                _ => continue,
            }
            self.retire_for_restore(
                &agent,
                format!("restore:{restore_run}:retire:{agent}"),
                deadline,
            )
            .await?;
            result.retired.push(agent);
        }
        for agent in check.target_agent_ids {
            let mut waiting: Option<(Instant, HandlerError)> = None;
            loop {
                self.require_not_replaced()?;
                let service = self
                    .residence()
                    .filter(|service| service.ready())
                    .ok_or_else(not_ready)?;
                let bound = waiting.as_ref().map_or(deadline, |(bound, _)| *bound);
                let plan = async {
                    if service
                        .restore_claim(&agent, bound)
                        .await?
                        .is_some_and(|(record, _)| record.computer() == Some(service.box_id()))
                    {
                        return Ok(None);
                    }
                    service
                        .restore_take_plan(&agent, &check.lost_boxes, bound)
                        .await
                        .map(Some)
                };
                match tokio::time::timeout_at(bound, plan).await {
                    Ok(Ok(None)) => {
                        result.already_here.push(agent);
                        break;
                    }
                    Ok(Ok(Some(plan))) => {
                        service
                            .write_restore_take(
                                &agent,
                                take_key(restore_run, &agent),
                                plan,
                                &check.lost_boxes,
                                deadline,
                            )
                            .await?;
                        result.taken.push(agent);
                        break;
                    }
                    Ok(Err(error)) if error.code == "holder_is_member" => {
                        let (bound, refusal) = waiting.get_or_insert_with(|| {
                            (
                                (Instant::now() + Duration::from_secs(60)).min(deadline),
                                error,
                            )
                        });
                        if Instant::now() >= *bound {
                            return Err(refusal.clone());
                        }
                        tokio::select! {
                            _ = self.commits.notified() => {},
                            _ = tokio::time::sleep_until((Instant::now() + Duration::from_millis(100)).min(*bound)) => {},
                        }
                    }
                    Ok(Err(error)) => {
                        return Err(waiting
                            .filter(|_| Instant::now() >= bound)
                            .map_or(error, |(_, refusal)| refusal))
                    }
                    Err(_) => return Err(waiting.map_or_else(not_ready, |(_, refusal)| refusal)),
                }
            }
        }
        if check.unplaced.is_empty() {
            Ok(result)
        } else {
            Err(self.unplaced_refusal(check.unplaced, deadline).await)
        }
    }

    /// Retryable: the others have been taken over, and pairing with the named
    /// computers settles the rest without starting the restore again.
    async fn unplaced_refusal(
        &self,
        unplaced: BTreeMap<String, String>,
        deadline: Instant,
    ) -> HandlerError {
        let writers: BTreeSet<String> = unplaced.into_values().collect();
        let names = self
            .served_hub_sql()
            .run(deadline, "restore_unmet_names", move |store| {
                Ok(store.catalog_computer_names(writers.into_iter().collect())?)
            })
            .await
            .unwrap_or_default();
        let computers = if names.is_empty() {
            "its other computers".to_owned()
        } else {
            names.join(", ")
        };
        HandlerError::new(
            "hub_not_ready",
            format!("Connect this computer with {computers}, so that the remaining Fonsos can come back."),
        )
    }
}

fn retirement_order(
    mut pending: BTreeSet<String>,
    mut reports: Vec<(String, String)>,
) -> Result<Vec<String>, HandlerError> {
    let mut order = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let leaf = pending
            .iter()
            .find(|&id| !reports.iter().any(|(_, supervisor)| supervisor == id))
            .cloned()
            .ok_or_else(|| {
                HandlerError::new(
                    "has_reports",
                    "a Fonso to retire still has live reports outside the retirement set",
                )
            })?;
        pending.remove(&leaf);
        reports.retain(|(report, _)| report != &leaf);
        order.push(leaf);
    }
    Ok(order)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod fixtures {
    use super::*;
    use cortexkit_restore::{
        plan::{HereComputer, LostComputer, LostHere, Plan, PlanBackup, PlanModule},
        run::{RunState, Step},
    };

    pub(crate) struct TestRun(pub(crate) std::sync::Mutex<RestoreRunReply>);

    #[async_trait::async_trait]
    impl RestoreRunClient for TestRun {
        async fn fetch_restore_run(
            &self,
            _run_id: &str,
        ) -> Result<RestoreRunReply, RestoreRunFetchError> {
            Ok(self.0.lock().unwrap().clone())
        }
    }

    pub(crate) fn reply(
        run: &str,
        step: Step,
        lost: Option<LostComputer>,
        joined: bool,
        lost_here: Vec<LostHere>,
    ) -> RestoreRunReply {
        let mut plan = Plan::default();
        plan.here = HereComputer {
            machine_id: "synthetic-replacement".into(),
            ..Default::default()
        };
        plan.backup = PlanBackup {
            account_id: "synthetic-account".into(),
            device: "synthetic-backup-device".into(),
            manifest_id: "synthetic-manifest".into(),
            commit_hash: "0".repeat(64),
            ..Default::default()
        };
        plan.joined = joined;
        plan.lost = lost;
        plan.modules.push(PlanModule {
            module: crate::MODULE_ID.into(),
            version: "0.1.0".into(),
            lost_here,
            ..Default::default()
        });
        RestoreRunReply {
            op: RestoreRunReply::OP.into(),
            run: run.into(),
            state: RunState::Running,
            confirmed_at_ms: Some(100),
            plan_sha256: Some(plan.canonical_digest().unwrap()),
            plan: Some(plan),
            step: Some(step),
            extra: BTreeMap::new(),
        }
    }
}
