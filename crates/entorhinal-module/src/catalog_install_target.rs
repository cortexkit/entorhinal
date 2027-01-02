//! Computer-wide catalog selection, preparation and consumer activation.
use crate::catalog_agent::{LocalCapabilities, TrustFactory};
use crate::catalog_app_install::{operator_request, review_changed, Approve};
use crate::catalog_consumer::{
    self, Consumer, ConsumerDiscovery, InstalledCatalog, Replacements, ReviewChecks,
};
use crate::catalog_sql;
use crate::{encode_result, invalid_params, HandlerError, HealthGauges, ProjectsHandler, RouteKey};
use entorhinal_catalog::{
    key_fingerprint, names,
    record::{Manifest, MemoryRole, VerifiedPackage},
    resolver, semver,
    status::State,
    Kind,
};
use entorhinal_core::agent::consent::{ConsentRequest, RequestIdentity, RequestState};
use entorhinal_core::catalog_agent::{
    mint_connect_ref, review_expired, strip_minted_grant_fields, CatalogGeneration, CatalogPin,
    CatalogReviewApproval, PersonaReview, PreparedPackage, PreparedPlan,
};
use entorhinal_core::catalog_install_target::{
    InstallAdd, InstallApprovalSource, InstallApprovalWrite, InstallEdit, InstallGenerationFacts,
    InstallGenerationGraph, InstallPin, InstallSelection, InstallSkipReason, InstallUpdate,
    InstalledBy, SkipReasonReply, SkippedInstallPackage, LEGACY_INCARNATION,
};
use entorhinal_core::catalog_pin_source::PREFIX as GITHUB;
use entorhinal_core::RegistryStore;
use futures_util::{stream::FuturesOrdered, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{btree_map, BTreeMap, BTreeSet, VecDeque};
use std::sync::{atomic::Ordering, Arc, Mutex, Weak};
use std::time::Duration;
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(super) use entorhinal_core::catalog_install_target::SET_OP as SET;
pub(super) const GENERATION: &str = "catalog.install_generation";
pub(super) const INSTALL_STATUS: &str = "catalog.install_status";
const DEFAULT_CAPABILITY_MISSING: &str = "default_capability_missing";
const BUDGET: Duration = Duration::from_secs(60);
/// How many packages one resolution verifies at the same time. This also
/// limits how many downloaded archives it holds in memory.
const CONCURRENT_PACKAGES: usize = 8;
const MAX_CANDIDATES: usize = 1024;
/// How often a package whose publisher isn't trusted here is checked again when
/// nothing changed on this computer. Asking costs several registry requests and
/// nearly always gets the same answer, but a certificate that CortexKit issues
/// for the publisher later is only visible at the registry.
pub(super) const REFUSED_PUBLISHER_RETRY: Duration = Duration::from_secs(60 * 60);

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum InstallWorkerEvent {
    Waiting {
        error: Option<String>,
        missing_role: bool,
    },
    PeriodicTick {
        suppressed: bool,
    },
}

#[cfg(test)]
tokio::task_local! {
    pub(super) static INSTALL_WORKER_EVENTS: tokio::sync::mpsc::UnboundedSender<InstallWorkerEvent>;
}

mod automatic;
pub(super) mod defaults;
pub(super) mod github;
mod held;
mod persona_review;
mod propose_tool;
pub(super) mod remove;
mod replan;
pub(super) mod review_v2;
mod update;
#[cfg(test)]
pub(crate) use replan::batch_replan_for_test;
pub(super) use replan::HubInstall;

pub(super) enum ReviewUse {
    App,
    Hire,
    /// `picks_grant` lets consumers offer signed permissions with their picks,
    /// as long as Approvals can put them on the card.
    TextCard {
        picks_grant: bool,
        words: bool,
    },
    V2,
    V2Hire,
}

pub(super) fn admit_target_write(admission: &crate::RouteAdmission) -> Result<bool, HandlerError> {
    let phone = admission
        .paired_peer()
        .is_some_and(|peer| peer.peer_class == subc_protocol::scope::FederatedPeerClass::Phone);
    if admission.flow_id.is_some() {
        return Err(HandlerError::new(
            "flow_scope_not_admitted",
            "install target edits are not accepted on a flow-scoped route",
        ));
    }
    let local = matches!(admission.principal, Some(subc_protocol::Principal::Direct))
        && admission.is_unscoped_local();
    if local || phone && admission.claim_scope().is_none() {
        Ok(phone)
    } else {
        Err(HandlerError::new(
            "caller_forbidden",
            "computer install target changes require the operator's computer or paired phone",
        ))
    }
}
pub(super) use update::{admit as admit_preview, PREVIEW as UPDATE_PREVIEW};

pub(crate) const MAX_UPDATE_ROOTS: usize = 16;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExactUpdate {
    name: String,
    version: String,
}

enum ResolutionEdit<'a> {
    Single(&'a InstallEdit),
    SignedDefault(&'a InstallEdit),
    Roots(&'a [ExactUpdate]),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Change {
    pub request_key: String,
    #[serde(default)]
    add: Vec<InstallAdd>,
    #[serde(default)]
    remove: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    update: Option<InstallUpdate>,
    /// A batch of exact updates to installed packages, whether selected roots
    /// or dependencies.
    #[serde(skip)]
    update_roots: Vec<ExactUpdate>,
    #[serde(default, skip_serializing)]
    pub approve: Option<Approve>,
}

impl Change {
    pub(super) fn single(
        request_key: String,
        name: String,
        version: Option<String>,
    ) -> Result<Self, HandlerError> {
        Self::decode(json!({"request_key":request_key,"add":[{"name":name,"version":version}]}))
    }

    fn update_roots(request_key: &str, updates: &[ExactUpdate]) -> Result<Self, HandlerError> {
        let mut names = BTreeSet::new();
        if !(1..=MAX_UPDATE_ROOTS).contains(&updates.len())
            || updates.iter().any(|update| {
                !names::map_name(&update.name).is_ok_and(|name| name.canonical == update.name)
                    || update.version.parse::<semver::Version>().is_err()
                    || !names.insert(&update.name)
            })
        {
            return Err(HandlerError {
                code: "invalid_params".into(),
                message: format!("update requires 1 to {MAX_UPDATE_ROOTS} distinct canonical names with exact versions"),
                detail: Some(json!({"field":"change.update"})),
            });
        }
        Ok(Self {
            request_key: request_key.into(),
            add: vec![],
            remove: vec![],
            update: None,
            update_roots: updates.to_vec(),
            approve: None,
        })
    }

    fn review_subject(&self) -> Option<&str> {
        self.update_subject()
            .or_else(|| self.add.first().map(|add| add.name.as_str()))
    }

    fn update_subject(&self) -> Option<&str> {
        self.update
            .as_ref()
            .map(|update| update.name.as_str())
            .or_else(|| self.update_roots.first().map(|update| update.name.as_str()))
    }

    /// Whether this only moves installed packages to other versions, without an
    /// add or remove.
    fn is_update(&self) -> bool {
        self.add.is_empty()
            && self.remove.is_empty()
            && (self.update.is_some() || !self.update_roots.is_empty())
    }

    /// The confirmation question for a change that only updates packages.
    fn update_summary(&self, before: &InstallSelection, title: Option<&str>) -> String {
        use entorhinal_core::prompt_text::escape_prefix;
        if self.update_roots.len() > 1 {
            return format!("Update {} packages?", self.update_roots.len());
        }
        let name = self.update_subject().expect("an update has a subject");
        let from = &before
            .closure
            .iter()
            .find(|pin| pin.name == name)
            .expect("update subject was checked")
            .version;
        // A GitHub skill's version is a full commit id, so show only its start.
        let (to, limit) = match &self.update {
            Some(InstallUpdate {
                commit: Some(commit),
                ..
            }) => (commit, 12),
            Some(update) => (update.version.as_ref().expect("decoded update"), 24),
            None => (&self.update_roots[0].version, 24),
        };
        let display = title
            .filter(|title| !title.trim().is_empty())
            .unwrap_or(name);
        format!(
            "Update {} from {} to {}?",
            escape_prefix(display, 60),
            escape_prefix(from, limit),
            escape_prefix(to, limit)
        )
    }

    /// The confirmation text. `title` is the updated package's own title.
    fn summary(
        &self,
        before: &InstallSelection,
        title: Option<&str>,
        locked: usize,
        third_party: usize,
        digest: &str,
    ) -> String {
        use entorhinal_core::prompt_text::escape_prefix;
        if self.is_update() {
            return self.update_summary(before, title);
        }
        let subject = if let Some(update) = &self.update {
            format!(
                "{} add, {} remove, update {}",
                self.add.len(),
                self.remove.len(),
                escape_prefix(&update.name, 40)
            )
        } else {
            let name = self
                .add
                .first()
                .map(|a| a.name.as_str())
                .or_else(|| self.remove.first().map(String::as_str))
                .expect("decoded change");
            let name = escape_prefix(name, 45);
            format!(
                "{} add, {} remove ({name})",
                self.add.len(),
                self.remove.len()
            )
        };
        format!("Computer packages: {subject}; {locked} locked, {third_party} third-party; SHA-256 {digest}")
    }

    pub(super) fn edit(&self) -> InstallEdit {
        InstallEdit {
            add: self.add.clone(),
            remove: self.remove.clone(),
            update: self.update.clone(),
        }
    }

    pub(super) fn digest(&self) -> Result<String, HandlerError> {
        if !self.update_roots.is_empty() {
            return crate::hub_write::params_digest(
                SET,
                &json!({"request_key":self.request_key,"update":self.update_roots}),
            );
        }
        crate::hub_write::params_digest(SET, &json!(self))
    }

    fn identity(&self) -> RequestIdentity {
        RequestIdentity {
            agent_id: String::new(),
            tool: SET.into(),
            // Legacy computer install keys can exceed the consent key limit.
            request_key: entorhinal_catalog::sha256_hex(&self.request_key),
        }
    }

    pub(super) fn decode(value: Value) -> Result<Self, HandlerError> {
        for item in value["add"]
            .as_array()
            .into_iter()
            .flatten()
            .chain(value.get("update"))
        {
            github::validate_edit_members(item)?;
        }
        let change: Self = serde_json::from_value(value).map_err(invalid_params)?;
        if change.request_key.is_empty()
            || change.request_key.len() > 256
            || change.add.len() + change.remove.len() + usize::from(change.update.is_some()) > 128
            || (change.add.is_empty() && change.remove.is_empty() && change.update.is_none())
        {
            return Err(HandlerError::new(
                "invalid_params",
                "request_key and between 1 and 128 changes are required",
            ));
        }
        if let Some(update) = &change.update {
            if change.add.iter().any(|add| add.name == update.name)
                || change.remove.contains(&update.name)
            {
                return Err(HandlerError::new(
                    "invalid_request",
                    "cannot add or remove a root named in update",
                ));
            }
            if github::reference(
                &update.name,
                update.version.as_deref(),
                update.commit.as_deref(),
                update.content_sha256.as_deref(),
            )?
            .is_none()
                && (!names::map_name(&update.name)
                    .is_ok_and(|mapped| mapped.canonical == update.name)
                    || !update
                        .version
                        .as_ref()
                        .is_some_and(|v| v.parse::<semver::Version>().is_ok()))
            {
                return Err(HandlerError::new(
                    "invalid_params",
                    "update requires a canonical name and exact version",
                ));
            }
        }
        let mut seen = BTreeSet::new();
        for name in change.add.iter().map(|p| &p.name).chain(&change.remove) {
            let valid = if name.starts_with(GITHUB) {
                github::valid_name(name)?
            } else {
                names::map_name(name).is_ok_and(|mapped| &mapped.canonical == name)
            };
            if !valid || !seen.insert(name) {
                return Err(HandlerError::new(
                    "invalid_params",
                    "package names must be canonical and occur only once",
                ));
            }
        }
        for add in &change.add {
            if github::reference(
                &add.name,
                add.version.as_deref(),
                add.commit.as_deref(),
                add.content_sha256.as_deref(),
            )?
            .is_none()
                && add
                    .version
                    .as_ref()
                    .is_some_and(|version| version.parse::<semver::Version>().is_err())
            {
                return Err(HandlerError::new(
                    "invalid_params",
                    "version must be an exact catalog version",
                ));
            }
        }
        Ok(change)
    }

    pub(super) fn decode_operator(value: Value) -> Result<Self, HandlerError> {
        let change = Self::decode(value)?;
        if change.request_key.starts_with(review_v2::FLEET_KEY_PREFIX) {
            return Err(HandlerError::new(
                "invalid_params",
                "request_key uses a reserved install prefix",
            ));
        }
        Ok(change)
    }
}

#[test]
fn prompt_text_catalog_install_review_escapes_package_name() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        "Computer packages: 0 add, 1 remove (Sample Name); 0 locked, 0 third-party; SHA-256 digest",
        |name| {
            Change {
                request_key: "review".into(),
                add: vec![],
                remove: vec![name.into()],
                update: None,
                update_roots: vec![],
                approve: None,
            }
            .summary(&InstallSelection::default(), None, 0, 0, "digest")
        },
    );
}

#[cfg(test)]
fn update_prompt(name: &str, to: &str, title: Option<&str>, batch: bool) -> String {
    let held = CatalogPin {
        name: name.into(),
        version: "1.0.0".into(),
        kind: Kind::Plugin,
        role: None,
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: "01".repeat(32),
                archive_sha256: "02".repeat(32),
                publisher_fingerprint: "03".repeat(32),
            },
        ),
        root: true,
        range: None,
    };
    let before = InstallSelection {
        closure: vec![held],
        ..InstallSelection::default()
    };
    let mut change = Change {
        request_key: "review".into(),
        add: vec![],
        remove: vec![],
        update: None,
        update_roots: vec![],
        approve: None,
    };
    if batch {
        change.update_roots = vec![ExactUpdate {
            name: name.into(),
            version: to.into(),
        }];
    } else {
        change.update = Some(InstallUpdate {
            name: name.into(),
            version: Some(to.into()),
            commit: None,
            content_sha256: None,
        });
    }
    change.summary(&before, title, 28, 2, "digest")
}

#[test]
fn prompt_text_catalog_update_names_the_package_and_versions() {
    for batch in [false, true] {
        let prompt = |title| update_prompt("@cortexkit/plugin-sentry", "1.0.1", title, batch);
        assert_eq!(prompt(Some("Sentry")), "Update Sentry from 1.0.0 to 1.0.1?");
        for missing in [None, Some(""), Some("  ")] {
            assert_eq!(
                prompt(missing),
                "Update @cortexkit/plugin-sentry from 1.0.0 to 1.0.1?"
            );
        }
    }
    let long = update_prompt("@example/plugin", "1.0.1", Some(&"x".repeat(500)), false);
    assert_eq!(
        long,
        format!("Update {} from 1.0.0 to 1.0.1?", "x".repeat(60))
    );
}

#[test]
fn prompt_text_catalog_update_escapes_title_and_name() {
    use entorhinal_core::prompt_text::fixtures::assert_prompt;
    let plain = "Update Sample Name from 1.0.0 to 1.0.1?";
    for batch in [false, true] {
        assert_prompt(plain, |title| {
            update_prompt("@example/plugin", "1.0.1", Some(title), batch)
        });
        assert_prompt(plain, |name| update_prompt(name, "1.0.1", None, batch));
    }
}

#[test]
fn catalog_review_v2_batch_update_prompt_uses_count() {
    for count in [2, 5] {
        let updates: Vec<_> = (0..count)
            .map(|i| ExactUpdate {
                name: format!("@example/package-{i}"),
                version: "1.0.1".into(),
            })
            .collect();
        let change = Change::update_roots("review", &updates).unwrap();
        assert_eq!(
            change.summary(&InstallSelection::default(), None, 5, 0, "digest"),
            format!("Update {count} packages?")
        );
    }
}

#[derive(Clone)]
pub(super) struct Work {
    slot: Weak<Mutex<Option<RegistryStore>>>,
    sql: Arc<crate::move_driver::SqlOperations>,
    sources: Arc<TrustFactory>,
    install_records: crate::catalog_trust::InstallRecords,
    /// Set while one pass resolves packages, so it reads each registry's keys
    /// once.
    registry_pass: Option<crate::catalog_trust::RegistryPass>,
    read_only_trust: bool,
    daemon: Arc<dyn ConsumerDiscovery>,
    capabilities: Arc<dyn LocalCapabilities>,
    review_commit: Arc<tokio::sync::Mutex<()>>,
    commits: Arc<tokio::sync::Notify>,
    platform: &'static str,
    residence: Option<Arc<crate::hub_residence::Residence>>,
    hub_switch: Option<crate::hub_switch::Switch>,
    machine_id: Option<String>,
    shared_residence: Arc<Mutex<Option<crate::hub_residence::Running>>>,
    shared_log: Arc<Mutex<Option<Arc<dyn crate::hub_identity_log::SharedLog>>>>,
    hub_sql: crate::hub_write::HubSql,
    writer: Arc<tokio::sync::Mutex<()>>,
    health: Arc<crate::HealthGauges>,
    clock: fn() -> i64,
    failure_context: FailureContextSlot,
}

/// Attribution belongs to the failure code observed by the current worker.
/// A restarted worker fills it in on the next failed build.
pub(super) type FailureContextSlot = Arc<Mutex<Option<(String, FailureContext)>>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct FailureContext {
    pub(super) module_id: String,
    pub(super) package: Option<String>,
}

impl FailureContext {
    fn from_error(error: &HandlerError) -> Option<Self> {
        let detail = error.detail.as_ref()?;
        let module_id = failure_module(error)?;
        let package = detail["package"].as_str().map(str::to_owned).or_else(|| {
            let name = detail["name"].as_str()?;
            let version = detail["version"].as_str()?;
            Some(format!("{name}@{version}"))
        });
        Some(Self { module_id, package })
    }
}

/// The module a failed install build names, when it is a module that uses
/// these packages. A failure to read the daemon's module list names
/// "daemon", and a package kind no module checks names the writer as a
/// placeholder. Neither failure identifies a module that uses the package.
fn failure_module(error: &HandlerError) -> Option<String> {
    if catalog_consumer::names_no_consumer(error) {
        return None;
    }
    error
        .detail
        .as_ref()
        .and_then(|detail| detail["module_id"].as_str())
        .filter(|module| *module != "daemon")
        .map(str::to_owned)
}

fn log_build_failure(
    last_reported: &mut Option<(String, Option<FailureContext>)>,
    error: Option<&HandlerError>,
) {
    let reported = error.map(|e| (e.code.clone(), FailureContext::from_error(e)));
    if *last_reported == reported {
        return;
    }
    *last_reported = reported;
    if let Some((error, (_, context))) = error.zip(last_reported.as_ref()) {
        let module_id = context.as_ref().map(|c| c.module_id.as_str());
        let package = context.as_ref().and_then(|c| c.package.as_deref());
        tracing::warn!(code = %error.code, message = %error.message, detail = ?error.detail,
            module_id, package, "computer install generation not ready");
    }
}

#[cfg(test)]
#[test]
fn catalog_install_failure_logs_once_per_start() {
    #[derive(Clone, Default)]
    struct Output(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Output {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let output = Output::default();
    let writer = output.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let error = HandlerError {
        code: "consumer_refused".into(),
        message: "Package refused".into(),
        detail: Some(json!({"module_id":"example-worker","package":"@example/lesson@1.2.3"})),
    };
    crate::test_logs::with_default(subscriber, || {
        for _ in 0..2 {
            let mut last_reported = None;
            log_build_failure(&mut last_reported, Some(&error));
            log_build_failure(&mut last_reported, Some(&error));
        }
    });
    let bytes = output.0.lock().unwrap();
    let lines: Vec<_> = std::str::from_utf8(&bytes).unwrap().lines().collect();
    assert_eq!(lines.len(), 2);
    for line in lines {
        assert!(
            line.contains("computer install generation not ready"),
            "{line}"
        );
        assert!(line.contains("module_id=\"example-worker\""), "{line}");
        assert!(line.contains("package=\"@example/lesson@1.2.3\""), "{line}");
    }
}

#[derive(Clone)]
pub(super) struct InstallMembership {
    residence: Option<Arc<crate::hub_residence::Residence>>,
    local_box: Option<String>,
}

impl InstallMembership {
    pub(super) fn with<T>(
        &self,
        shared: bool,
        f: impl FnOnce(entorhinal_core::catalog_use::Membership<'_>) -> T,
    ) -> T {
        use entorhinal_core::catalog_use::Membership;
        let members = |position| {
            self.residence
                .as_ref()
                .map_or_else(BTreeSet::new, |r| r.use_member_ids(position))
        };
        f(if shared {
            Membership::Shared(&members)
        } else {
            Membership::Local(self.local_box.as_deref())
        })
    }
}

type Candidate = (VerifiedPackage, bool);
type Candidates = BTreeMap<(String, String), Candidate>;
/// One scope's registry trust, refreshed by the first package that needs it
/// and shared by the others.
type ScopeTrust =
    Arc<tokio::sync::OnceCell<Result<crate::catalog_trust::CatalogTrust, HandlerError>>>;
type Requirements = BTreeMap<String, Vec<String>>;

struct SelectionPlan {
    selection: InstallSelection,
    candidates: Candidates,
    requires: BTreeMap<String, Vec<String>>,
}

/// What this store contributes to a build of the computer's install generation.
/// Every commit in the registry wakes the install worker, but only a change
/// here, or in the daemon's catalog, can lead to a different result.
#[derive(PartialEq)]
struct InstallInputs {
    /// Also advances with a recorded failure, a new generation and an approval
    /// of a publisher on this computer.
    revision: i64,
    card: Option<String>,
    selection: InstallSelection,
    /// Whether the newest generation was prepared for this selection.
    prepared: bool,
}

impl Work {
    /// `None` when the store is closed or could not be read.
    async fn install_inputs(&self) -> Option<InstallInputs> {
        self.db(|store| {
            // Read the revision first: a write in between then looks like a
            // later change instead of being missed.
            let revision = store.catalog_install_revision()?;
            let card = store.catalog_pending_install_card()?;
            let selection = store.catalog_install_selection()?;
            let digest = selection
                .digest()
                .map_err(entorhinal_core::RegistryError::from)?;
            let incarnation = selection.incarnation_digest();
            let generations = store.catalog_install_generations()?;
            let prepared = generations
                .iter()
                .find(|(generation, _)| generation.state == "ready")
                .or_else(|| generations.first())
                .is_some_and(|(generation, facts)| {
                    generation.pin_digest == digest
                        && facts.incarnation_digest.as_deref() == Some(&incarnation)
                });
            Ok(InstallInputs {
                revision,
                card,
                prepared,
                selection,
            })
        })
        .await
        .ok()
    }

    /// Joins the pass this value already belongs to, or starts one.
    fn for_pass(&self) -> Self {
        let mut work = self.clone();
        work.registry_pass.get_or_insert_with(Default::default);
        work
    }

    pub(crate) fn without_trust_writes(mut self) -> Self {
        self.read_only_trust = true;
        self
    }

    /// Record the outcome of one install-set build: the failure `code` to
    /// store (None after a successful build) and its attribution. Returns
    /// whether either changed, so the caller can wake watchers.
    pub(super) async fn record_build_failure(
        &self,
        code: Option<String>,
        error: Option<&HandlerError>,
    ) -> bool {
        // Store attribution before the code, so readers can match them. A
        // content hash mismatch keeps its code in the source failure record.
        let held =
            error.and_then(|error| Some((error.code.clone(), FailureContext::from_error(error)?)));
        let context_changed = {
            let mut slot = self.failure_context.lock().unwrap();
            let changed = *slot != held;
            *slot = held;
            changed
        };
        let code_changed = self
            .db(move |store| Ok(store.catalog_set_install_error(code.as_deref(), None)?))
            .await
            .unwrap_or(false);
        code_changed || context_changed
    }

    async fn open_trust(
        &self,
        scope: String,
    ) -> Result<crate::catalog_trust::CatalogTrust, HandlerError> {
        let source = self.sources.clone();
        let slot = self.slot.clone();
        let sql = self.sql.clone();
        let mut trust = self
            .db(move |store| {
                let mut trust = source(store, &scope)?;
                trust.use_weak_store(slot);
                trust.use_tracked_sql(sql);
                Ok(trust)
            })
            .await?;
        if self.read_only_trust {
            trust.keep_observations_in_memory();
        }
        Ok(trust)
    }

    async fn trust(
        &self,
        scope: String,
    ) -> Result<crate::catalog_trust::CatalogTrust, HandlerError> {
        let mut trust = self.open_trust(scope).await?;
        match &self.registry_pass {
            Some(pass) => pass.refresh(&mut trust).await?,
            None => crate::catalog_agent::refresh(&mut trust).await?,
        }
        trust.use_install_records(self.install_records.clone());
        Ok(trust)
    }
    pub(super) async fn membership(&self, deadline: Instant) -> InstallMembership {
        let local_box = if self.residence.is_none() {
            if let Some(switch) = &self.hub_switch {
                timeout_at(deadline, switch.local_box(deadline))
                    .await
                    .ok()
                    .and_then(Result::ok)
            } else {
                None
            }
        } else {
            None
        };
        InstallMembership {
            residence: self.residence.clone(),
            local_box,
        }
    }

    pub(super) async fn db<T: Send + 'static>(
        &self,
        work: impl FnOnce(RegistryStore) -> Result<T, HandlerError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        let slot = self.slot.clone();
        catalog_sql::run(self.sql.tracked(move || {
            let store = slot
                .upgrade()
                .and_then(|slot| slot.lock().unwrap().clone())
                .filter(|store| !store.is_foreign())
                .ok_or_else(crate::hub_write::store_unavailable)?;
            work(store)
        }))
        .await
    }

    pub(super) async fn db_until<T: Send + 'static>(
        &self,
        deadline: Instant,
        operation: &'static str,
        work: impl FnOnce(RegistryStore) -> Result<T, HandlerError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        timeout_at(deadline, self.db(work))
            .await
            .map_err(|_| catalog_sql::expired(operation))?
    }

    /// Verifies the queued packages and everything they require. Packages are
    /// verified concurrently, but their results are taken in queue order, so
    /// the traversal, its limits and the error it returns are the same as when
    /// verifying one package at a time.
    pub(super) async fn candidates(
        &self,
        mut queue: VecDeque<String>,
        versions: &BTreeMap<String, String>,
        held: &BTreeMap<String, String>,
        locked: bool,
        review_recheck: bool,
    ) -> Result<Candidates, HandlerError> {
        let mut trusts = BTreeMap::<String, ScopeTrust>::new();
        let mut seen = BTreeSet::new();
        let mut candidates = Candidates::new();
        let mut verifying = FuturesOrdered::new();
        // A name that can't be verified ends the traversal, but only after
        // the packages queued before it, whose errors come first.
        let mut refused = None;
        loop {
            while refused.is_none() && verifying.len() < CONCURRENT_PACKAGES {
                let Some(name) = queue.pop_front() else {
                    break;
                };
                if !seen.insert(name.clone()) {
                    continue;
                }
                if seen.len() > 256 {
                    refused = Some(HandlerError::new("resolution_limit", "too many packages"));
                    break;
                }
                let Ok(mapped) = names::map_name(&name) else {
                    refused = Some(HandlerError::new("name_invalid", "invalid package name"));
                    break;
                };
                let trust = trusts
                    .entry(format!("@{}", mapped.scope))
                    .or_default()
                    .clone();
                let exact = versions.get(&name);
                let reuse_exact =
                    exact.is_some() && (locked || review_recheck || exact == held.get(&name));
                let room = MAX_CANDIDATES - candidates.len();
                verifying.push_back(async move {
                    let verified = self
                        .verify_package(&trust, &name, exact, locked, reuse_exact, room)
                        .await;
                    (name, verified)
                });
            }
            let Some((name, verified)) = verifying.next().await else {
                return refused.map_or(Ok(candidates), Err);
            };
            for (version, result) in verified? {
                if candidates.len() >= MAX_CANDIDATES {
                    return Err(too_many_candidates());
                }
                match result {
                    Ok(candidate) => {
                        queue.extend(candidate.0.manifest.requires.packages.keys().cloned());
                        candidates.insert((name.clone(), version), candidate);
                    }
                    Err(error) if versions.contains_key(&name) => return Err(error),
                    Err(_) => continue,
                }
            }
        }
    }

    /// Verifies the `exact` version of a package, or every version its
    /// registry lists, and returns each version's result. `room` is how many
    /// more candidates the resolution may take: verification stops once that
    /// many versions passed and another one follows.
    async fn verify_package(
        &self,
        trust: &ScopeTrust,
        name: &str,
        exact: Option<&String>,
        locked: bool,
        reuse_exact: bool,
        room: usize,
    ) -> Result<Vec<(String, Result<Candidate, HandlerError>)>, HandlerError> {
        let scope = name.split_once('/').expect("validated package name").0;
        let mut trust = trust
            .get_or_init(|| self.trust(scope.to_owned()))
            .await
            .clone()?;
        let (versions, listing) = if let Some(version) = exact {
            (vec![version.clone()], None)
        } else if locked {
            return Err(HandlerError::new(
                "install_lock_mismatch",
                format!("{name} is missing from the exact install lock"),
            ));
        } else {
            let (versions, listing) = trust.versions_with_listing(name).await?;
            (versions, Some(listing))
        };
        let mut results = Vec::new();
        let mut passed = 0;
        for version in versions {
            if passed >= room {
                return Err(too_many_candidates());
            }
            let result = trust
                .verify_install_version(name, &version, reuse_exact, listing.as_ref())
                .await
                .map_err(HandlerError::from);
            passed += usize::from(result.is_ok());
            results.push((version, result));
        }
        Ok(results)
    }

    async fn check_replacements(
        &self,
        consumers: &[Consumer],
        replaced: &[(Kind, &CatalogPin)],
        replacements: &mut Replacements,
    ) -> Result<(), HandlerError> {
        // Refreshing a scope takes several requests, so do it once per scope.
        let mut trusts = BTreeMap::new();
        for &(kind, pin) in replaced {
            if replacements.contains_key(&pin.name)
                || !consumers
                    .iter()
                    .any(|consumer| consumer.checks_replacements_for(kind))
            {
                continue;
            }
            let candidate = if pin.source.github().is_some() {
                None
            } else {
                let scope = pin.name.split_once('/').expect("verified pin name").0;
                let trust = match trusts.entry(scope) {
                    btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    btree_map::Entry::Vacant(entry) => {
                        entry.insert(self.trust(scope.into()).await?)
                    }
                };
                let candidate = trust
                    .verify_install_version(&pin.name, &pin.version, true, None)
                    .await?;
                if package_pin(&candidate.0, pin.root)? != *pin {
                    return Err(HandlerError::new(
                        "install_lock_mismatch",
                        format!(
                            "{}@{} no longer matches the held lock",
                            pin.name, pin.version
                        ),
                    ));
                }
                Some(candidate)
            };
            replacements.insert(pin.name.clone(), prepared_package(pin, candidate.as_ref()));
        }
        Ok(())
    }
}

fn too_many_candidates() -> HandlerError {
    HandlerError::new("resolution_limit", "too many candidate versions")
}

pub(super) fn package_pin(
    candidate: &VerifiedPackage,
    root: bool,
) -> Result<CatalogPin, HandlerError> {
    let record = &candidate.record;
    let manifest = &candidate.manifest;
    if manifest.kind == Kind::Theme {
        return Err(kind_refusal(&record.name, "add", Kind::Theme));
    }
    let role = package_memory_role(manifest)?;
    Ok(CatalogPin {
        name: record.name.clone(),
        version: record.version.clone(),
        kind: manifest.kind,
        role,
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: record.manifest_sha256.clone(),
                archive_sha256: record.archive_sha256.clone(),
                publisher_fingerprint: key_fingerprint(&record.public_key)
                    .expect("verified publisher key"),
            },
        ),
        root,
        range: root.then(|| format!("={}", record.version)),
    })
}

fn package_memory_role(manifest: &Manifest) -> Result<Option<MemoryRole>, HandlerError> {
    Ok(manifest
        .memory_profile()
        .map_err(crate::catalog_blob::CatalogError::from)?
        .map(|p| p.role))
}

fn kind_refusal(name: &str, field: &str, kind: Kind) -> HandlerError {
    let message = if kind == Kind::Theme {
        "themes cannot be installed in the catalog install target"
    } else {
        "base memory profiles and memory profiles for Fonsos can only be installed as dependencies"
    };
    HandlerError {
        code: "kind_not_allowed".into(),
        message: message.into(),
        detail: Some(json!({"field":field,"name":name})),
    }
}

#[test]
fn theme_install_target_refuses_the_sample_request_before_creating_a_pin() {
    use entorhinal_core::catalog_pin_source::{CatalogDigests, PinSource};

    let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/catalog-theme-v1");
    let sample: Value =
        serde_json::from_slice(&std::fs::read(vectors.join("install-target.json")).unwrap())
            .unwrap();
    assert_eq!(sample["op"], SET);
    let manifest = entorhinal_catalog::record::parse_manifest(
        &std::fs::read(
            vectors
                .join(sample["package"].as_str().unwrap())
                .join("ck.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let name = manifest.name.clone();
    let version = manifest.version.clone();
    assert_eq!(
        sample["request"]["add"][0],
        json!({"name": name, "version": version})
    );
    let record = entorhinal_catalog::record::Record {
        schema: "ck-record/v1".into(),
        name: name.clone(),
        version: version.clone(),
        manifest_sha256: "a".repeat(64),
        archive_sha256: "b".repeat(64),
        archive_bytes: 4096,
        public_key: String::new(),
        log_head: Value::Null,
        flow_version: None,
    };
    let verified = VerifiedPackage {
        record,
        manifest,
        canonical_record: String::new(),
        bundled_skills: Vec::new(),
    };
    let error = package_pin(&verified, true).unwrap_err();
    assert_eq!(
        json!({"code": error.code, "detail": error.detail}),
        sample["refusal"]
    );
    assert!(!entorhinal_core::catalog_install_target::is_root_kind(
        Kind::Theme,
        None
    ));

    let subject = "@fixture/persona-root";
    let mut persona = verified.clone();
    persona.record.name = subject.into();
    persona.manifest.name = subject.into();
    persona.manifest.kind = Kind::Persona;
    persona
        .manifest
        .requires
        .packages
        .insert(name.clone(), "^1".into());
    let candidates = BTreeMap::from([
        ((name.clone(), version.clone()), (verified, false)),
        ((subject.into(), version.clone()), (persona, false)),
    ]);
    let resolve_error = |root: &str| {
        resolve(
            &BTreeMap::from([(root.into(), "^1".into())]),
            &candidates,
            &[],
            &[],
            None,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            "macos",
            false,
        )
        .unwrap_err()
    };
    assert_eq!(resolve_error(&name).code, "kind_not_allowed");
    let dependency = resolve_error(subject);
    assert_eq!(dependency.code, "kind_mismatch");
    let detail = dependency.detail.unwrap();
    assert_eq!(detail["field"], "requires.packages");
    assert_eq!(detail["ref"], name);

    let mut pin = CatalogPin {
        name,
        version,
        kind: Kind::Theme,
        role: None,
        root: false,
        range: None,
        source: PinSource::Catalog(CatalogDigests {
            manifest_sha256: "a".repeat(64),
            archive_sha256: "b".repeat(64),
            publisher_fingerprint: "c".repeat(64),
        }),
    };
    assert!(entorhinal_core::catalog_agent::validate_pins(std::slice::from_ref(&pin)).is_err());
    pin.kind = Kind::Skill;
    assert!(entorhinal_core::catalog_agent::validate_pins(&[pin]).is_ok());
}

fn dependencies(
    selection: &InstallSelection,
    requires: &BTreeMap<String, Vec<String>>,
) -> BTreeMap<String, Vec<String>> {
    let mut of = BTreeMap::<String, Vec<String>>::new();
    for root in &selection.pins {
        let mut seen = BTreeSet::from([root.name.clone()]);
        let mut queue = VecDeque::from([root.name.clone()]);
        while let Some(name) = queue.pop_front() {
            for dependency in &requires[&name] {
                if seen.insert(dependency.clone()) {
                    queue.push_back(dependency.clone());
                    of.entry(dependency.clone())
                        .or_default()
                        .push(root.name.clone());
                }
            }
        }
    }
    of
}

fn requirements(
    closure: &[CatalogPin],
    candidates: &Candidates,
    github_edges: BTreeMap<String, Vec<String>>,
) -> BTreeMap<String, Vec<String>> {
    closure
        .iter()
        .map(|pin| {
            let mut list: Vec<_> = candidates
                .get(&(pin.name.clone(), pin.version.clone()))
                .into_iter()
                .flat_map(|(p, _)| p.manifest.requires.packages.keys().cloned())
                .chain(github_edges.get(&pin.name).into_iter().flatten().cloned())
                .collect();
            list.sort();
            (pin.name.clone(), list)
        })
        .collect()
}

/// Packages left out of this computer's install generation for reasons other
/// than their kind: `module_off` (a consumer check said they need a module
/// turned off here) and `capability_missing` (their locked release needs
/// capability tokens no enabled module here declares), keyed by package name.
pub(super) type LocalSkips = BTreeMap<String, InstallSkipReason>;

/// The `module_off` and `capability_missing` skips of a generation's facts.
fn local_skips(skipped: &BTreeMap<String, SkippedInstallPackage>) -> LocalSkips {
    skipped
        .iter()
        .filter(|(_, package)| {
            matches!(
                package.reason,
                InstallSkipReason::ModuleOff { .. } | InstallSkipReason::CapabilityMissing { .. }
            )
        })
        .map(|(name, package)| (name.clone(), package.reason.clone()))
        .collect()
}

/// Packages of the selection that this computer leaves out of its install
/// generation. A package whose kind no module here consumes is `no_consumer`;
/// otherwise `local` gives the reason, if any. Packages reached only through
/// left-out packages are `dependent_skipped`.
fn skipped_packages(
    selection: &InstallSelection,
    requires: &BTreeMap<String, Vec<String>>,
    catalog: &InstalledCatalog,
    local: &LocalSkips,
) -> BTreeMap<String, SkippedInstallPackage> {
    generation_skips(selection, requires, catalog, local, &BTreeMap::new())
}

fn generation_skips(
    selection: &InstallSelection,
    requires: &Requirements,
    catalog: &InstalledCatalog,
    local: &LocalSkips,
    held: &BTreeMap<String, Vec<String>>,
) -> BTreeMap<String, SkippedInstallPackage> {
    let kinds = catalog.kinds();
    let mut skipped: BTreeMap<_, _> = selection
        .closure
        .iter()
        .filter_map(|pin| {
            let reason = if !held.contains_key(&pin.name)
                && pin.kind != Kind::Skill
                && !kinds.contains(&pin.kind)
            {
                InstallSkipReason::NoConsumer
            } else {
                local.get(&pin.name)?.clone()
            };
            Some((
                pin.name.clone(),
                SkippedInstallPackage {
                    version: pin.version.clone(),
                    reason,
                },
            ))
        })
        .collect();
    // A dependency is used only if an applicable root reaches it without
    // passing through an inapplicable package.
    let mut used = BTreeSet::new();
    let mut queue: Vec<_> = selection
        .pins
        .iter()
        .map(|pin| &pin.name)
        .chain(held.keys())
        .collect();
    while let Some(name) = queue.pop() {
        // A skip on a held name refers to the named release, not to the
        // active release whose dependencies still need to be reached.
        if (held.contains_key(name) || !skipped.contains_key(name)) && used.insert(name) {
            queue.extend(requires.get(name).into_iter().flatten());
        }
    }
    for pin in &selection.closure {
        if !used.contains(&pin.name) {
            skipped
                .entry(pin.name.clone())
                .or_insert_with(|| SkippedInstallPackage {
                    version: pin.version.clone(),
                    reason: InstallSkipReason::DependentSkipped,
                });
        }
    }
    skipped
}

/// A declared token may not be running yet. Wait for its module instead of
/// treating the package as inapplicable while that module starts or updates.
fn capability_missing(
    required: &BTreeMap<String, Vec<String>>,
    caps: &[String],
    declared: &BTreeSet<String>,
) -> BTreeMap<String, Vec<String>> {
    required
        .iter()
        .filter_map(|(name, required)| {
            let tokens: BTreeSet<_> = required
                .iter()
                .filter(|token| !caps.contains(token) && !declared.contains(*token))
                .cloned()
                .collect();
            (!tokens.is_empty()).then(|| (name.clone(), tokens.into_iter().collect()))
        })
        .collect()
}

struct LockedResolution<'a> {
    selection: &'a InstallSelection,
    skipped: &'a BTreeMap<String, SkippedInstallPackage>,
    held: &'a BTreeMap<String, Vec<String>>,
}

#[allow(clippy::too_many_arguments)]
fn resolve(
    roots: &BTreeMap<String, String>,
    candidates: &Candidates,
    caps: &[String],
    statuses: &[Value],
    locked: Option<LockedResolution<'_>>,
    installed: &BTreeMap<String, String>,
    held_versions: &BTreeMap<String, String>,
    waived: &BTreeMap<String, String>,
    platform: &str,
    signed_default: bool,
) -> Result<Vec<CatalogPin>, HandlerError> {
    if roots.is_empty() {
        return Ok(vec![]);
    }
    let (subjects, held) = locked.as_ref().map_or_else(
        || (roots.keys().cloned().collect(), BTreeMap::new()),
        |locked| {
            (
                vec![],
                locked
                    .selection
                    .closure
                    .iter()
                    .filter(|p| p.source.catalog().is_some())
                    .map(|p| (p.name.clone(), p.version.clone()))
                    .collect(),
            )
        },
    );
    let mut registry = BTreeMap::<_, Vec<_>>::new();
    for ((name, version), (package, _)) in candidates {
        let manifest = &package.manifest;
        let mut requires = manifest.requires.clone();
        // Validate the shared graph even when a release won't run here. An
        // edit can likewise retain a named release for other computers.
        if locked.as_ref().is_some_and(|locked| {
            locked.skipped.contains_key(name) || locked.held.contains_key(name)
        }) || waived.get(name) == Some(version)
        {
            requires.capabilities.clear();
        }
        let state = match statuses
            .iter()
            .find(|r| r["name"] == *name && r["version"] == *version)
            .and_then(|r| r["state"].as_str())
        {
            // A withdrawn version can't be newly picked, but the install set
            // keeps one it already has while other packages change.
            Some("withdrawn")
                if installed.get(name) != Some(version) && held.get(name) != Some(version) =>
            {
                State::Withdrawn
            }
            Some("tombstoned") => State::Tombstoned,
            _ => State::Available,
        };
        registry
            .entry(name.clone())
            .or_default()
            .push(resolver::RegistryVersion {
                version: version.clone(),
                kind: manifest.kind,
                role: package_memory_role(manifest)?,
                status: state,
                requires,
                refs: entorhinal_core::catalog_resolution::persona_refs(manifest),
            });
    }
    let picks =
        resolve_install_roots(registry, roots, &subjects, &held, caps).map_err(|error| {
            let missing = signed_default
                && missing_local_capability(&error, candidates, statuses, caps, waived);
            let mut refusal = held_conflict(error, held_versions);
            if missing && refusal.code == "no_matching_version" {
                refusal.code = DEFAULT_CAPABILITY_MISSING.into();
            }
            refusal
        })?;
    picks
        .iter()
        .map(|(name, version)| {
            let package = &candidates[&(name.clone(), version.clone())].0;
            if package.manifest.kind == Kind::Ability
                && !locked.as_ref().is_some_and(|locked| {
                    locked.skipped.contains_key(name) || locked.held.contains_key(name)
                })
                && !package.manifest.body["ability"]["platforms"]
                    .as_array()
                    .expect("verified ability lists its platforms")
                    .iter()
                    .any(|supported| supported.as_str() == Some(platform))
            {
                return Err(HandlerError {
                    code: "platform_unsupported".into(),
                    message: "this ability does not support the computer's platform".into(),
                    detail: Some(json!({"field":"body.ability.platforms","platform":platform})),
                });
            }
            let pin = package_pin(package, roots.contains_key(name))?;
            if pin.root
                && !entorhinal_core::catalog_install_target::is_root_kind(pin.kind, pin.role)
            {
                return Err(kind_refusal(name, "add", pin.kind));
            }
            Ok(pin)
        })
        .collect()
}

fn missing_local_capability(
    error: &resolver::ResolveError,
    candidates: &Candidates,
    statuses: &[Value],
    caps: &[String],
    waived: &BTreeMap<String, String>,
) -> bool {
    let resolver::ResolveError::NoMatchingVersion { package, ranges } = error else {
        return false;
    };
    let Ok(ranges) = ranges
        .iter()
        .map(|asked| asked.range.parse::<semver::Range>())
        .collect::<Result<Vec<_>, _>>()
    else {
        return false;
    };
    let mut matched = false;
    for ((name, version), (candidate, _)) in candidates {
        // The store omits available statuses unless they carry freshness data.
        // An installed version may be kept after withdrawal, but a withdrawn
        // version cannot justify skipping a pending default.
        if name != package
            || statuses.iter().any(|status| {
                status["name"] == *name
                    && status["version"] == *version
                    && status["state"] != "available"
            })
            || !version
                .parse::<semver::Version>()
                .is_ok_and(|version| ranges.iter().all(|range| range.satisfies(&version)))
        {
            continue;
        }
        if waived.get(name) == Some(version)
            || candidate
                .manifest
                .requires
                .capabilities
                .iter()
                .all(|token| caps.contains(token))
        {
            return false;
        }
        matched = true;
    }
    matched
}

use entorhinal_core::catalog_resolution::resolve_install_roots;

pub(super) fn pin_conflict(
    package: &str,
    pinned_version: &str,
    range: String,
    requested_by: String,
) -> HandlerError {
    resolve_refusal(resolver::ResolveError::PinConflict {
        package: package.into(),
        pinned_version: pinned_version.into(),
        range,
        requested_by,
    })
}

fn resolve_refusal(error: resolver::ResolveError) -> HandlerError {
    entorhinal_core::catalog_resolution::CatalogResolveError::Refusal(json!(error)).into()
}

fn held_conflict(error: resolver::ResolveError, held: &BTreeMap<String, String>) -> HandlerError {
    if let resolver::ResolveError::RangeConflict { package, ranges }
    | resolver::ResolveError::NoMatchingVersion { package, ranges } = &error
    {
        if let Some(version) = held
            .get(package)
            .and_then(|v| v.parse::<semver::Version>().ok())
        {
            if let Some(clash) = ranges.iter().find(|r| {
                r.range
                    .parse::<semver::Range>()
                    .is_ok_and(|r| !r.satisfies(&version))
            }) {
                return pin_conflict(
                    package,
                    &held[package],
                    clash.range.clone(),
                    clash.requested_by.clone(),
                );
            }
        }
    }
    resolve_refusal(error)
}

fn prepared_packages(
    selection: &InstallSelection,
    candidates: &Candidates,
) -> Vec<PreparedPackage> {
    selection
        .closure
        .iter()
        .map(|pin| {
            prepared_package(
                pin,
                candidates.get(&(pin.name.clone(), pin.version.clone())),
            )
        })
        .collect()
}

fn prepared_package(
    pin: &CatalogPin,
    candidate: Option<&(VerifiedPackage, bool)>,
) -> PreparedPackage {
    if pin.source.github().is_some() {
        return PreparedPackage {
            pin: pin.clone(),
            trust: "first_contact".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        };
    }
    let (package, certified) = candidate.expect("verified catalog package");
    let manifest = &package.manifest;
    let scripts = &manifest.body["scripts"];
    PreparedPackage {
        pin: pin.clone(),
        trust: if *certified {
            "trusted"
        } else {
            "first_contact"
        }
        .into(),
        capabilities: manifest.requires.capabilities.clone(),
        has_scripts: scripts.as_array().is_some_and(|s| !s.is_empty())
            || scripts.as_object().is_some_and(|s| !s.is_empty())
            || (pin.kind == Kind::Flow && !manifest.body["script"].is_null()),
        root_certified: *certified,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Proposal {
    pub base_pin_digest: String,
    pub base_incarnation_digest: String,
    pub selection: InstallSelection,
    pub confirmation_stamp: String,
    pub stamp: String,
    pub summary: String,
    pub now: i64,
    pub(super) review_detail: Option<Box<PreparedPlan>>,
    pub(super) update_review: Option<Value>,
    pub(super) third_party: Vec<CatalogPin>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    added: Vec<PreparedPackage>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) approved_connect_refs: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) review_fence: Option<entorhinal_core::catalog_review_v2::ReviewFence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    automatic: Option<entorhinal_core::catalog_auto_updates::AutomaticInstall>,
    /// The consumers were asked for signed permissions. `stamp` covers what
    /// they offered, so a later check of this proposal must ask the same way.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) picks_grant: bool,
}

impl Proposal {
    pub(super) fn allows_desktop_press(&self, change: &Change) -> bool {
        // The resolver verifies the remaining closure, not the packages it removes.
        change.remove.is_empty()
            && self.added.iter().all(|package| package.root_certified)
            && !self.third_party.iter().any(|pin| {
                change.add.iter().any(|add| add.name == pin.name)
                    || change
                        .update
                        .as_ref()
                        .is_some_and(|update| update.name == pin.name)
            })
            && self
                .review_detail
                .as_ref()
                .is_none_or(|detail| detail.checks.iter().all(|check| check.picks.is_none()))
    }

    /// Whether this change brings in a package that the CortexKit root doesn't
    /// certify. Each such release needs an approval of its own on a computer.
    pub(super) fn adds_third_party(&self) -> bool {
        self.added.iter().any(|package| !package.root_certified)
    }

    pub(super) fn used_by_digest(&self) -> Option<&str> {
        self.update_review.as_ref()?.get("used_by_digest")?.as_str()
    }

    pub(super) fn stale() -> HandlerError {
        HandlerError::new(
            "operator_approval_stale",
            "computer install proposal changed during confirmation",
        )
    }

    pub(super) fn apply(
        &self,
        writer: &entorhinal_core::JournalWriter<'_>,
        change: Change,
        membership: entorhinal_core::catalog_use::Membership<'_>,
        now: i64,
    ) -> Result<Vec<u8>, entorhinal_core::RegistryError> {
        self.apply_approved(writer, change, membership, None, now)
    }

    pub(super) fn apply_approved(
        &self,
        writer: &entorhinal_core::JournalWriter<'_>,
        change: Change,
        membership: entorhinal_core::catalog_use::Membership<'_>,
        approval: Option<&InstallApprovalWrite>,
        now: i64,
    ) -> Result<Vec<u8>, entorhinal_core::RegistryError> {
        self.apply_with_review_fence(writer, change, membership, approval, now, None)
    }

    pub(super) fn apply_with_review_fence(
        &self,
        writer: &entorhinal_core::JournalWriter<'_>,
        change: Change,
        membership: entorhinal_core::catalog_use::Membership<'_>,
        approval: Option<&InstallApprovalWrite>,
        now: i64,
        clock: Option<fn() -> i64>,
    ) -> Result<Vec<u8>, entorhinal_core::RegistryError> {
        let digest = change
            .digest()
            .map_err(|error| entorhinal_core::RegistryError::Domain {
                code: error.code,
                message: error.message,
                detail: error.detail,
            })?;
        let edit = change.edit();
        let mut selection = self.selection.clone();
        selection
            .connect_refs
            .extend(self.approved_connect_refs.clone());
        let req = entorhinal_core::catalog_install_target::InstallPinRequest {
            request_digest: digest,
            request_key: change.request_key,
            selection,
            base_pin_digest: self.base_pin_digest.clone(),
            base_incarnation_digest: self.base_incarnation_digest.clone(),
            confirmation_stamp: self.confirmation_stamp.clone(),
        };
        let check = entorhinal_core::catalog_install_target::InstallEditCheck {
            // Other computers replay the resolved selection, not the local review's array.
            edit: change.update_roots.is_empty().then_some(edit),
            membership,
            used_by_digest: self.used_by_digest(),
        };
        if let Some(automatic) = &self.automatic {
            writer.catalog_set_install_pins_automatic(req, check, approval, now, automatic)
        } else {
            writer.catalog_set_install_pins_fenced(
                req,
                Some(check),
                approval,
                now,
                self.review_fence.as_ref().zip(clock),
            )
        }
    }
    pub(super) fn serializes_review(&self) -> bool {
        self.review_detail.as_ref().is_some_and(|detail| {
            detail
                .checks
                .iter()
                .any(|check| check.card_facts.is_some() || check.picks.is_some())
        })
    }
    pub(super) fn connect_ref(&self) -> Option<&str> {
        self.review_detail.as_ref()?.connect_ref.as_deref()
    }

    pub(super) fn omit_connection_needs(&mut self) {
        if let Some(detail) = &mut self.review_detail {
            for check in &mut detail.checks {
                check.needs.clear();
            }
        }
    }

    fn review_flows(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.review_detail
            .iter()
            .flat_map(|detail| &detail.checks)
            .filter_map(|check| {
                check
                    .review_flow
                    .as_ref()
                    .map(|flow| (check.module_id.as_str(), &flow.flow))
            })
    }

    fn persona_review(&self) -> Option<&PersonaReview> {
        self.review_detail.as_ref()?.persona_review.as_ref()
    }
}

/// The verified inputs behind a proposal: the selection before the edit, each
/// resolved package's verified record and manifest, the direct dependencies of
/// every package in the new closure, and which packages this computer applies.
pub(super) struct ProposeFacts {
    pub card_words: crate::consent_words::Consumers,
    pub old: InstallSelection,
    pub candidates: Candidates,
    pub requires: BTreeMap<String, Vec<String>>,
    pub packages: Vec<PreparedPackage>,
    pub applicable: BTreeSet<String>,
    pub flow_consumer: bool,
    pub discovery_unavailable: bool,
    /// Why each package left out of this computer's install generation
    /// could not be checked, keyed by package name.
    pub left_out: BTreeMap<String, Vec<review_v2::Unchecked>>,
    pub uses_by_package: BTreeMap<String, usize>,
}

pub(super) enum Precheck {
    Reply(Vec<u8>),
    Prompt(Box<Proposal>, Option<Box<ApprovedReview>>),
}

pub(super) fn pending_review_reply(approving: bool) -> Result<Vec<u8>, HandlerError> {
    if approving {
        encode_result(json!({"state":"waiting_for_approval"}))
    } else {
        Err(HandlerError::new(
            "install_review_pending",
            "another install review is waiting for activation",
        ))
    }
}

fn saved_install_reply(request: &ConsentRequest) -> Result<Precheck, HandlerError> {
    let outcome = request
        .outcome
        .as_ref()
        .ok_or_else(|| HandlerError::new("consent_lost", "terminal install has no outcome"))?;
    Ok(Precheck::Reply(
        serde_json::to_vec(outcome).map_err(invalid_params)?,
    ))
}

pub(super) struct ApprovedReview {
    request: ConsentRequest,
    proof: CatalogReviewApproval,
    expires_at_ms: i64,
    #[cfg(test)]
    pub(super) probe: Option<Arc<ReviewCommitProbe>>,
}

#[cfg(test)]
pub(super) struct ReviewCommitProbe {
    pub written: tokio::sync::Notify,
    pub resume: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl ApprovedReview {
    pub(super) fn local_write(
        &self,
        packages: Vec<CatalogPin>,
        source: InstallApprovalSource,
    ) -> InstallApprovalWrite {
        InstallApprovalWrite {
            source,
            packages,
            review: Some((self.request.clone(), self.proof.clone())),
            tool_request: None,
        }
    }
    pub(super) fn check_expiry(&self, now: i64) -> Result<(), HandlerError> {
        if now >= self.expires_at_ms {
            return Err(review_expired().into());
        }
        Ok(())
    }

    pub(super) fn record(
        self,
        store: &RegistryStore,
        digest: &str,
        local: InstallApprovalWrite,
        body: &[u8],
        now: i64,
    ) -> Result<(), HandlerError> {
        #[cfg(test)]
        if let Some(probe) = &self.probe {
            probe.written.notify_one();
            probe
                .resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
        let outcome = serde_json::from_slice(body).map_err(invalid_params)?;
        Ok(store.catalog_record_local_install_approval(&local, digest, &outcome, now)?)
    }
}

impl Work {
    pub(super) async fn update_settings(
        &self,
    ) -> Result<(Vec<String>, &'static str), HandlerError> {
        Ok((self.caps().await?, self.platform))
    }

    /// Packages of `next` that this computer's newest install generation for
    /// the `held` selection left out as `module_off` (a consumer check said
    /// they need a turned-off module) or `capability_missing` (this computer
    /// lacked a capability token they need), with the same version. Reviews
    /// show them like packages no consumer here can use. Review checks never
    /// ask consumers to skip packages, so a package with no recorded skip is
    /// still checked.
    pub(super) async fn recorded_skips(
        &self,
        held: &InstallSelection,
        next: &InstallSelection,
    ) -> Result<LocalSkips, HandlerError> {
        let Some(facts) = self.recorded_install_facts(held).await? else {
            return Ok(LocalSkips::new());
        };
        Ok(local_skips(&facts.skipped)
            .into_iter()
            .filter(|(name, _)| {
                let version = &facts.skipped[name].version;
                next.closure
                    .iter()
                    .any(|pin| pin.name == *name && pin.version == *version)
            })
            .collect())
    }

    async fn recorded_install_facts(
        &self,
        selection: &InstallSelection,
    ) -> Result<Option<InstallGenerationFacts>, HandlerError> {
        let digest = selection
            .digest()
            .map_err(entorhinal_core::RegistryError::from)?;
        let incarnation = selection.incarnation_digest();
        let generations = self
            .db(|store| Ok(store.catalog_install_generations()?))
            .await?;
        let mut matching = generations.iter().rev().filter(|(generation, facts)| {
            generation.pin_digest == digest
                && facts.incarnation_digest.as_deref() == Some(&incarnation)
        });
        let newest = matching
            .clone()
            .find(|(generation, _)| generation.state == "ready")
            .or_else(|| matching.next());
        Ok(newest.map(|(_, facts)| facts.clone()))
    }

    async fn caps(&self) -> Result<Vec<String>, HandlerError> {
        let catalog =
            self.daemon.catalog_list().await.map_err(|_| {
                HandlerError::new("consumer_unavailable", "daemon catalog unavailable")
            })?;
        Ok(self.capabilities.tokens(&catalog))
    }

    async fn statuses(&self, candidates: &Candidates) -> Result<Vec<Value>, HandlerError> {
        let pins = candidates
            .values()
            // Themes never become pins. Keep them in the resolver's input so
            // it can tell a forbidden dependency from a missing package.
            .filter(|(package, _)| package.manifest.kind != Kind::Theme)
            .map(|(package, _)| package_pin(package, false))
            .collect::<Result<Vec<_>, _>>()?;
        self.db(move |store| Ok(store.catalog_pin_statuses(&pins)?))
            .await
    }

    pub(super) async fn propose(
        &self,
        change: Change,
        now: i64,
        connect_ref: Option<&str>,
        deadline: Instant,
        review_use: ReviewUse,
    ) -> Result<Proposal, HandlerError> {
        Ok(self
            .propose_detailed(change, now, connect_ref, deadline, review_use)
            .await?
            .0)
    }

    /// Plans an edit like `propose`, and also returns the verified facts the
    /// v2 install review is built from.
    pub(super) async fn propose_detailed(
        &self,
        change: Change,
        now: i64,
        connect_ref: Option<&str>,
        deadline: Instant,
        review_use: ReviewUse,
    ) -> Result<(Proposal, ProposeFacts), HandlerError> {
        let work = self.for_pass();
        let resolved = work.resolve_change(&change, now, deadline).await?;
        work.propose_resolved(change, resolved, now, connect_ref, deadline, review_use)
            .await
    }

    /// The current selection, and the verified selection that `change` would
    /// produce from it. This doesn't open or check any package consumer.
    async fn resolve_change(
        &self,
        change: &Change,
        now: i64,
        deadline: Instant,
    ) -> Result<(InstallSelection, SelectionPlan), HandlerError> {
        let edit = change.edit();
        let resolution_edit = if change.update_roots.is_empty() {
            ResolutionEdit::Single(&edit)
        } else {
            ResolutionEdit::Roots(&change.update_roots)
        };
        self.resolve_selection(resolution_edit, now, deadline, change.approve.is_some())
            .await
    }

    async fn resolve_signed_default_change(
        &self,
        change: &Change,
        now: i64,
        deadline: Instant,
    ) -> Result<(InstallSelection, SelectionPlan), HandlerError> {
        self.resolve_selection(
            ResolutionEdit::SignedDefault(&change.edit()),
            now,
            deadline,
            false,
        )
        .await
    }

    async fn resolve_selection(
        &self,
        edit: ResolutionEdit<'_>,
        now: i64,
        deadline: Instant,
        review_recheck: bool,
    ) -> Result<(InstallSelection, SelectionPlan), HandlerError> {
        let old = self
            .db(|store| Ok(store.catalog_install_selection()?))
            .await?;
        let plan = self
            .resolve_edit_holding(&old, edit, None, now, deadline, review_recheck)
            .await?;
        Ok((old, plan))
    }

    /// Plans an edit already resolved by `resolve_change`, asking this
    /// computer's consumers to check its packages.
    async fn propose_resolved(
        &self,
        change: Change,
        (old, plan): (InstallSelection, SelectionPlan),
        now: i64,
        connect_ref: Option<&str>,
        deadline: Instant,
        review_use: ReviewUse,
    ) -> Result<(Proposal, ProposeFacts), HandlerError> {
        let base_pin_digest = old.digest().map_err(entorhinal_core::RegistryError::from)?;
        let SelectionPlan {
            selection,
            candidates,
            requires,
        } = plan;
        let v2 = matches!(review_use, ReviewUse::V2 | ReviewUse::V2Hire);
        if matches!(review_use, ReviewUse::Hire | ReviewUse::V2Hire) {
            let kind = Kind::Persona;
            let name = &change.add[0].name;
            if !selection
                .pins
                .iter()
                .any(|pin| pin.name == *name && pin.kind == kind)
            {
                return Err(HandlerError {
                    code: "kind_not_allowed".into(),
                    message: "a catalog hire requires a persona".into(),
                    detail: Some(json!({"name":name,"expected_kind":kind})),
                });
            }
        }
        self.refuse_leaving_uses(&old, &selection, deadline).await?;
        let (update_review, _, uses_by_package) = self
            .review_update(
                &old,
                &selection,
                change.update_subject(),
                change.add.first().map(|add| add.name.as_str()),
                deadline,
            )
            .await?;
        let digest = selection
            .digest()
            .map_err(entorhinal_core::RegistryError::from)?;
        let packages = prepared_packages(&selection, &candidates);
        let persona = if v2 || matches!(review_use, ReviewUse::TextCard { .. }) {
            None
        } else {
            persona_review::PersonaClosure::new(&change, &packages, &candidates, &requires, &old)
        };
        let mut flow_consumer = false;
        let mut discovery_unavailable = false;
        let mut left_out = BTreeMap::new();
        let (applicable, present_flows): (Vec<_>, _) = if packages.is_empty() {
            (vec![], vec![])
        } else {
            let catalog = match InstalledCatalog::read(self.daemon.as_ref()).await {
                Ok(catalog) => Some(catalog),
                Err(error) if v2 && error.code == "consumer_unavailable" => {
                    discovery_unavailable = true;
                    None
                }
                Err(error) => return Err(error),
            };
            if let Some(catalog) = catalog {
                flow_consumer = catalog.kinds().contains(&Kind::Flow);
                let recorded = self.recorded_skips(&old, &selection).await?;
                let skipped = skipped_packages(&selection, &requires, &catalog, &recorded);
                left_out = packages
                    .iter()
                    .filter_map(|pkg| {
                        let skip = skipped.get(&pkg.pin.name)?;
                        let reasons =
                            review_v2::Unchecked::skipped(&skip.reason, pkg.pin.kind, &catalog);
                        Some((pkg.pin.name.clone(), reasons))
                    })
                    .collect();
                let applicable = packages
                    .iter()
                    .filter(|pkg| !skipped.contains_key(&pkg.pin.name))
                    .cloned()
                    .collect();
                let present = persona
                    .as_ref()
                    .filter(|_| flow_consumer)
                    .map_or_else(Vec::new, persona_review::PersonaClosure::present_flows);
                (applicable, present)
            } else {
                (vec![], vec![])
            }
        };
        // Check the whole generation, but offer consumer facts and picks only
        // for the packages that this edit actually changes.
        let added: Vec<_> = applicable
            .iter()
            .filter(|pkg| {
                (!change.add.is_empty() || change.update_subject().is_some())
                    && !old.closure.iter().any(|pin| {
                        pin.name == pkg.pin.name
                            && pin.same_content(&pkg.pin)
                            && (pin.source.github().is_none() || pin.root == pkg.pin.root)
                    })
            })
            .cloned()
            .collect();
        let share_checks = added.len() == applicable.len() && present_flows.is_empty();
        let mut replacements = Replacements::new();
        let replaced: Vec<_> = added
            .iter()
            .filter_map(|package| {
                let pin = &package.pin;
                old.closure
                    .iter()
                    .find(|before| {
                        before.name == pin.name
                            && (before.version != pin.version || !before.same_content(pin))
                    })
                    .map(|before| (pin.kind, before))
            })
            .collect();
        let picks_grant = matches!(
            review_use,
            ReviewUse::TextCard {
                picks_grant: true,
                ..
            }
        ) && catalog_consumer::approvals_declares(
            self.daemon.as_ref(),
            catalog_consumer::APPROVALS_OPTION_GRANT,
        )
        .await;
        let card_words = matches!(review_use, ReviewUse::TextCard { words: true, .. });
        let whole_check = if v2 || applicable.is_empty() {
            ReviewChecks::default()
        } else {
            let consumers = catalog_consumer::discover(self.daemon.as_ref(), &applicable).await?;
            self.check_replacements(&consumers, &replaced, &mut replacements)
                .await?;
            let plan = format!("install-preview:{digest}");
            catalog_consumer::check_review(
                &consumers,
                &plan,
                &applicable,
                &catalog_consumer::ReviewContext {
                    installed: &[],
                    replacements: &replacements,
                    requires: &requires,
                    persona_flows: (share_checks && persona.is_some()).then_some(&[]),
                    picks_grant,
                    card_words: share_checks && card_words,
                },
                if share_checks { connect_ref } else { None },
            )
            .await?
        };
        let trust = self
            .db({
                let closure = selection.closure.clone();
                move |store| Ok(store.catalog_install_confirmation_stamp(&closure)?)
            })
            .await?;
        let mut proof_checks = json!(whole_check.checks);
        // A provider can connect while the operator prompt is open.
        for check in proof_checks.as_array_mut().expect("checks are an array") {
            let check = check.as_object_mut().expect("check is an object");
            check.remove("needs");
            // The whole-generation check can cover a different subset than the review.
            check.remove("review_flow");
            // Every check mints fresh grant ids and times for the same offer.
            for grant in check
                .get_mut("picks")
                .and_then(|picks| picks.get_mut("section_grants"))
                .and_then(Value::as_object_mut)
                .into_iter()
                .flat_map(|grants| grants.values_mut())
            {
                strip_minted_grant_fields(grant);
            }
        }
        let stamp =
            entorhinal_catalog::sha256_hex(json!([trust, packages, proof_checks]).to_string());
        let mut words = Default::default();
        let review_detail = if let Some(subject) = change.review_subject().filter(|_| !v2) {
            let ReviewChecks {
                mut checks,
                flows,
                card_words: review_words,
                ..
            } = if share_checks {
                whole_check
            } else if added.is_empty() && present_flows.is_empty() {
                ReviewChecks::default()
            } else {
                let plan = format!("install-review-preview:{digest}");
                // Installed packages are context for review checks only. Open
                // routes for added kinds and for existing present-flow views.
                let requested: Vec<_> = added.iter().chain(&present_flows).cloned().collect();
                let consumers =
                    catalog_consumer::discover(self.daemon.as_ref(), &requested).await?;
                self.check_replacements(&consumers, &replaced, &mut replacements)
                    .await?;
                let added_names: BTreeSet<_> =
                    added.iter().map(|pkg| pkg.pin.name.as_str()).collect();
                let installed: Vec<_> = applicable
                    .iter()
                    .filter(|pkg| !added_names.contains(pkg.pin.name.as_str()))
                    .collect();
                catalog_consumer::check_review(
                    &consumers,
                    &plan,
                    &added,
                    &catalog_consumer::ReviewContext {
                        installed: &installed,
                        replacements: &replacements,
                        requires: &requires,
                        persona_flows: persona.is_some().then_some(&present_flows),
                        picks_grant,
                        card_words,
                    },
                    connect_ref,
                )
                .await?
            };
            words = review_words;
            let subject = packages.iter().find(|package| package.pin.name == subject);
            for check in &mut checks {
                if subject
                    .and_then(|subject| check.flow_for(&subject.pin))
                    .is_none()
                {
                    check.review_flow = None;
                }
            }
            Some(Box::new(PreparedPlan {
                packages: packages.clone(),
                checks,
                moves: Value::Null,
                connect_ref: connect_ref.map(str::to_owned),
                persona_review: persona.map(|persona| persona.review(flows)),
            }))
        } else {
            None
        };
        let third_party: Vec<_> = packages
            .iter()
            .filter(|p| !p.root_certified)
            .map(|p| p.pin.clone())
            .collect();
        let title = change
            .update_subject()
            .and_then(|name| selection.closure.iter().find(|pin| pin.name == name))
            .and_then(|pin| candidates.get(&(pin.name.clone(), pin.version.clone())))
            .and_then(|(package, _)| package.manifest.title.as_deref());
        let summary = change.summary(&old, title, packages.len(), third_party.len(), &digest);
        let applicable = applicable.into_iter().map(|p| p.pin.name).collect();
        let proposal = Proposal {
            base_pin_digest,
            review_fence: None,
            automatic: None,
            base_incarnation_digest: old.incarnation_digest(),
            selection,
            confirmation_stamp: trust,
            stamp,
            summary,
            now,
            review_detail,
            update_review,
            third_party,
            added,
            approved_connect_refs: BTreeMap::new(),
            picks_grant,
        };
        Ok((
            proposal,
            ProposeFacts {
                card_words: words,
                old,
                candidates,
                requires,
                packages,
                applicable,
                flow_consumer,
                discovery_unavailable,
                left_out,
                uses_by_package,
            },
        ))
    }

    async fn resolve_edit(
        &self,
        old: &InstallSelection,
        change: &InstallEdit,
        now: i64,
        deadline: Instant,
    ) -> Result<SelectionPlan, HandlerError> {
        self.resolve_edit_holding(
            old,
            ResolutionEdit::Single(change),
            None,
            now,
            deadline,
            false,
        )
        .await
    }

    async fn resolve_edit_holding(
        &self,
        old: &InstallSelection,
        edit: ResolutionEdit<'_>,
        before_remove: Option<&InstallSelection>,
        now: i64,
        deadline: Instant,
        review_recheck: bool,
    ) -> Result<SelectionPlan, HandlerError> {
        let empty = InstallEdit::default();
        let signed_default = matches!(edit, ResolutionEdit::SignedDefault(_));
        let (change, batch) = match edit {
            ResolutionEdit::Single(change) | ResolutionEdit::SignedDefault(change) => {
                (change, &[][..])
            }
            ResolutionEdit::Roots(updates) => (&empty, updates),
        };
        let held_pins = before_remove
            .into_iter()
            .flat_map(|before| &before.closure)
            .filter(|pin| !old.closure.iter().any(|current| current.name == pin.name))
            .chain(&old.closure)
            .filter(|p| p.source.catalog().is_some());
        let mut github = github::GithubPins::from_selection(old);
        github.apply(change, old)?;
        let mut held: BTreeMap<_, _> = held_pins
            .clone()
            .map(|p| (p.name.clone(), p.version.clone()))
            .collect();
        // An update stops holding the updated package and dependencies only it
        // uses, but their installed versions remain installed until it applies.
        let installed = held.clone();
        let mut roots: BTreeMap<_, _> = old
            .pins
            .iter()
            .filter(|p| p.source.catalog().is_some())
            .map(|p| (p.name.clone(), format!("={}", p.version)))
            .collect();
        for remove in &change.remove {
            if let Some(pin) = old.closure.iter().find(|pin| {
                pin.name == *remove
                    && !entorhinal_core::catalog_install_target::is_root_kind(pin.kind, pin.role)
            }) {
                return Err(kind_refusal(remove, "remove", pin.kind));
            }
            roots.remove(remove);
        }
        let catalog_update = change
            .update
            .as_ref()
            .filter(|update| !update.name.starts_with(GITHUB));
        // The exact catalog versions asked for, from a single update or a batch.
        let requested: Vec<(&str, &str)> = catalog_update
            .map(|update| {
                let version = update.version.as_deref().expect("decoded catalog update");
                (update.name.as_str(), version)
            })
            .into_iter()
            .chain(
                batch
                    .iter()
                    .map(|update| (update.name.as_str(), update.version.as_str())),
            )
            .collect();
        // The requested packages that are installed only as dependencies. They
        // must not become selected roots.
        let mut dependency_updates = BTreeMap::new();
        for (name, version) in &requested {
            if !update::installed(old, name)?.root {
                let version: semver::Version = version.parse().expect("decoded catalog update");
                dependency_updates.insert(*name, version);
            }
        }
        if !requested.is_empty() {
            let updated = requested.iter().map(|(name, _)| *name).collect();
            let kept = self
                .held_by_other_roots(old, &roots, &updated, &dependency_updates, deadline)
                .await?;
            held.retain(|name, _| kept.contains(name));
        }
        let mut versions = held.clone();
        for (name, version) in &requested {
            versions.insert((*name).to_owned(), (*version).to_owned());
            if !dependency_updates.contains_key(name) {
                roots.insert((*name).to_owned(), format!("={version}"));
            }
        }
        for add in change
            .add
            .iter()
            .filter(|add| !add.name.starts_with(GITHUB))
        {
            if let (Some(locked), Some(requested)) = (held.get(&add.name), &add.version) {
                if locked != requested {
                    return Err(pin_conflict(
                        &add.name,
                        locked,
                        format!("={requested}"),
                        "(root)".into(),
                    ));
                }
            }
            if let Some(version) = add.version.as_ref().or_else(|| held.get(&add.name)) {
                versions.insert(add.name.clone(), version.clone());
                roots.insert(add.name.clone(), format!("={version}"));
            } else {
                roots.insert(add.name.clone(), "*".into());
            }
        }
        let caps = if roots.is_empty() {
            vec![]
        } else {
            self.caps().await?
        };
        // Keep the shared version when an edit leaves it alone, including
        // after a module downgrade that held the named version itself.
        let waived: BTreeMap<_, _> =
            self.recorded_install_facts(old)
                .await?
                .into_iter()
                .flat_map(|facts| {
                    facts.held.into_keys().chain(
                        facts.skipped.into_iter().filter_map(|(name, skip)| {
                            skip.reason.tokens().is_some().then_some(name)
                        }),
                    )
                })
                .filter_map(|name| {
                    let version = held.get(&name)?.clone();
                    Some((name, version))
                })
                .collect();
        // An add or update keeps the other selected roots exact, and dependencies
        // stay at their held versions while they still fit. When the new release
        // needs a different version of a dependency that is not a selected root,
        // that dependency is released to resolve to the highest compatible version.
        // Each pass releases a different held package, so the loop ends within
        // the closure size.
        let mut released: BTreeMap<String, HandlerError> = BTreeMap::new();
        let (candidates, mut closure) = loop {
            let mut fixed: BTreeMap<_, _> = held
                .iter()
                .filter(|(name, _)| !released.contains_key(*name))
                .map(|(name, version)| (name.clone(), version.clone()))
                .collect();
            let mut exact = versions.clone();
            exact.retain(|name, _| !released.contains_key(name));
            let candidates = self
                .candidates(
                    roots.keys().cloned().collect(),
                    &exact,
                    &fixed,
                    false,
                    review_recheck,
                )
                .await?;
            for pin in held_pins.clone() {
                if let Some((candidate, _)) =
                    candidates.get(&(pin.name.clone(), pin.version.clone()))
                {
                    if package_pin(candidate, pin.root)? != *pin {
                        return Err(HandlerError::new(
                            "install_lock_mismatch",
                            format!(
                                "{}@{} no longer matches the held lock",
                                pin.name, pin.version
                            ),
                        ));
                    }
                }
            }
            // A requested dependency release is exact without becoming a root.
            // Report a range conflict against it as a pin conflict, but never
            // release it. The selected roots of a batch are reported the same way.
            fixed.extend(
                requested
                    .iter()
                    .filter(|(name, _)| !batch.is_empty() || dependency_updates.contains_key(name))
                    .map(|(name, version)| ((*name).to_owned(), (*version).to_owned())),
            );
            let error = match resolve(
                &roots,
                &candidates,
                &caps,
                &self.statuses(&candidates).await?,
                None,
                &installed,
                &fixed,
                &waived,
                self.platform,
                signed_default,
            ) {
                Ok(closure) => break (candidates, closure),
                Err(error) => error,
            };
            let package = error
                .detail
                .as_ref()
                .and_then(|detail| detail["package"].as_str())
                .map(str::to_owned);
            match package {
                Some(package)
                    if (!requested.is_empty() || !change.add.is_empty())
                        && error.code == "pin_conflict"
                        && fixed.contains_key(&package)
                        && !dependency_updates.contains_key(package.as_str())
                        && !roots.contains_key(&package) =>
                {
                    released.insert(package, error);
                }
                // A released dependency that no version fits reports the
                // conflict with its held version that released it.
                Some(package)
                    if error.code != "pin_conflict" && released.contains_key(&package) =>
                {
                    return Err(released.remove(&package).expect("released package"));
                }
                _ => return Err(error),
            }
        };
        // Ordinary adds cannot downgrade a dependency. Signed defaults check
        // resolved changes separately and leave any downgrade for review.
        if requested.is_empty() && !signed_default {
            for pin in &closure {
                if let Some(conflict) = released.remove(&pin.name) {
                    let resolved: semver::Version =
                        pin.version.parse().expect("resolved catalog version");
                    let held: semver::Version =
                        held[&pin.name].parse().expect("held catalog version");
                    if resolved < held {
                        return Err(conflict);
                    }
                }
            }
        }
        if requested.iter().any(|(name, version)| {
            dependency_updates.contains_key(name)
                && !closure
                    .iter()
                    .any(|pin| pin.name == *name && pin.version == *version)
        }) {
            return Err(HandlerError::new(
                "install_lock_mismatch",
                "the requested dependency would not be part of the resolved install set",
            ));
        }
        let github_edges = github.extend_closure(&mut closure, &candidates)?;
        let requires = requirements(&closure, &candidates, github_edges);
        if let Some(update) = change
            .update
            .as_ref()
            .filter(|update| update.name.starts_with(GITHUB))
        {
            if !closure.iter().any(|pin| pin.name == update.name) {
                return Err(HandlerError::new(
                    "not_installed",
                    "GitHub skill would leave the install set",
                ));
            }
        }
        let pins = closure
            .iter()
            .filter(|p| p.root)
            .map(|p| {
                old.pins
                    .iter()
                    .find(|old| old.exact_pin() == *p)
                    .cloned()
                    .unwrap_or_else(|| InstallPin {
                        name: p.name.clone(),
                        version: p.version.clone(),
                        kind: p.kind,
                        role: p.role,
                        source: p.source.clone(),
                        installed_by: InstalledBy::Person,
                        card_id: None,
                        set_at_ms: now,
                    })
            })
            .collect();
        let mut selection = InstallSelection {
            pins,
            closure,
            ..InstallSelection::default()
        };
        selection.carry_incarnations(old);
        Ok(SelectionPlan {
            selection,
            candidates,
            requires,
        })
    }

    pub(super) async fn reconcile(
        &self,
        generation: impl FnOnce() -> Result<String, HandlerError>,
        now: i64,
    ) -> Result<bool, HandlerError> {
        // A reviewed write can expose the shared pins before recording the
        // local proof. Don't snapshot those pins until the proof is settled.
        let deadline = Instant::now() + BUDGET;
        let snapshot = timeout_at(deadline, self.review_commit.lock())
            .await
            .map_err(|_| catalog_sql::expired("read computer install proof"))?;
        let (selection, recent, digest, card) = self
            .db_until(deadline, "read computer install selection", |store| {
                let selection = store.catalog_install_selection()?;
                let digest = selection
                    .digest()
                    .map_err(entorhinal_core::RegistryError::from)?;
                let card = store.catalog_pending_install_card()?;
                Ok((
                    selection,
                    store.catalog_install_generations()?,
                    digest,
                    card,
                ))
            })
            .await?;
        drop(snapshot);
        if selection.pins.is_empty() && recent.is_empty() {
            return Ok(false);
        }
        let incarnation_digest = selection.incarnation_digest();
        let result = timeout_at(deadline, async {
            let catalog = InstalledCatalog::read(self.daemon.as_ref()).await?;
            catalog.require_known_kinds()?;
            let active = recent
                .iter()
                .rev()
                .find(|(g, _)| matches!(g.state.as_str(), "active" | "degraded"));
            let newest = recent
                .iter()
                .rev()
                .find(|(g, _)| g.state == "ready")
                .or(active);
            let local =
                newest.map_or_else(LocalSkips::new, |(_, facts)| local_skips(&facts.skipped));
            let declared = catalog.capability_tokens();
            let mut caps = None;
            let mut missing = BTreeMap::new();
            if let Some((g, facts)) = newest.filter(|(g, _)| g.pin_digest == digest) {
                let legacy;
                let required = if let Some(required) = &facts.named_capabilities {
                    required
                } else {
                    // Generations written before holds recorded only the
                    // skips, not tokens that were available at the time.
                    legacy = self
                        .active_inputs(&g.closure)
                        .await?
                        .manifests
                        .into_iter()
                        .filter_map(|(name, m)| {
                            (!m.requires.capabilities.is_empty())
                                .then_some((name, m.requires.capabilities))
                        })
                        .collect();
                    &legacy
                };
                if !required.is_empty()
                    || local.values().any(|reason| reason.tokens().is_some())
                    || !facts.held.is_empty()
                {
                    let tokens = self.caps().await?;
                    missing = capability_missing(required, &tokens, &declared);
                    caps = Some(tokens);
                }
            }
            // A module_off skip came from a consumer check, so carry it over
            // until the daemon stops listing that module as turned off. A
            // capability_missing skip stands until a module here declares one
            // of its tokens. Then rebuild, so the package is evaluated again.
            let still_missing = |tokens: &[String]| {
                !tokens.iter().any(|token| {
                    caps.as_ref().is_some_and(|caps| caps.contains(token))
                        || declared.contains(token)
                })
            };
            let stands = |reason: &InstallSkipReason| match reason {
                InstallSkipReason::ModuleOff { module } => !catalog.lists_enabled(module),
                InstallSkipReason::CapabilityMissing { tokens } => still_missing(tokens),
                InstallSkipReason::NoConsumer | InstallSkipReason::DependentSkipped => true,
            };
            if newest.is_some_and(|(g, facts)| {
                g.pin_digest == digest
                    && facts.incarnation_digest.as_deref() == Some(&incarnation_digest)
                    && facts.connect_refs == selection.connect_refs
                    && local.values().all(stands)
                    && facts.held.values().all(|tokens| still_missing(tokens))
                    && missing.iter().all(|(name, tokens)| {
                        facts.held.get(name) == Some(tokens)
                            || local.get(name).and_then(InstallSkipReason::tokens) == Some(tokens)
                    })
                    && generation_skips(&selection, &facts.requires, &catalog, &local, &facts.held)
                        == facts.skipped
            }) {
                // Nothing will be built, so no activation will free the slot of
                // a review whose package this generation already settled.
                if card.is_some()
                    && newest.is_some_and(|(g, _)| g.state != "ready")
                    && self
                        .db(|store| Ok(store.catalog_clear_active_pending_proof()?))
                        .await?
                {
                    tracing::info!(
                        "cleared a pending install review whose package is already active"
                    );
                    self.commits.notify_waiters();
                }
                return Ok(false);
            }
            self.prepare_generation(
                selection,
                (digest.clone(), incarnation_digest.clone()),
                card.clone(),
                generation,
                now,
                (catalog, active),
            )
            .await
        })
        .await
        .unwrap_or_else(|_| Err(catalog_sql::expired("prepare computer install target")));
        if let Err(error) = &result {
            if let Err(marker_error) = self
                .record_automatic_activation_failure(
                    (digest.clone(), incarnation_digest.clone()),
                    error,
                )
                .await
            {
                tracing::warn!(code = %marker_error.code, "automatic activation failure could not be shared");
            }
            if error.code == "source_hash_mismatch" {
                let detail = error
                    .detail
                    .clone()
                    .expect("hash mismatch reports both hashes");
                let changed = self
                    .db(move |store| {
                        Ok(store.catalog_record_source_failure(
                            &digest,
                            &incarnation_digest,
                            &detail,
                        )?)
                    })
                    .await?;
                if changed {
                    tracing::warn!(detail = %error.detail.as_ref().unwrap(), "GitHub skill content hash differs from the install set");
                    self.commits.notify_waiters();
                }
                return result;
            }
            if error.code == "source_hash_pending" {
                return Ok(false);
            }
        }
        if let (Err(error), Some(card)) = (&result, card) {
            let code = error.code.clone();
            let changed = self
                .db(move |store| Ok(store.catalog_set_install_error(Some(&code), Some(&card))?))
                .await?;
            if changed {
                self.commits.notify_waiters();
            }
        }
        result
    }

    async fn prepare_generation(
        &self,
        selection: InstallSelection,
        (digest, incarnation_digest): (String, String),
        card: Option<String>,
        generation: impl FnOnce() -> Result<String, HandlerError>,
        now: i64,
        (catalog, active): (
            InstalledCatalog,
            Option<&(CatalogGeneration, InstallGenerationFacts)>,
        ),
    ) -> Result<bool, HandlerError> {
        let card = self
            .db(move |store| {
                card.map(|id| {
                    let proof = store
                        .catalog_install_card(&id)?
                        .ok_or_else(|| HandlerError::new("consent_lost", "missing saved review"))?;
                    let mut modules: BTreeSet<_> = proof.facts.keys().cloned().collect();
                    if let Some((module, _)) = proof.picks {
                        modules.insert(module);
                    }
                    Ok::<_, HandlerError>(catalog_consumer::PrefetchCard { id, modules })
                })
                .transpose()
            })
            .await?;
        let roots = Self::locked_roots(&selection);
        let active_pins = active.map_or(&[][..], |(g, _)| g.closure.as_slice());
        // Snapshot the local bytes before verifying the named versions. If a
        // held archive has disappeared, fetching a named release cannot make
        // that hold valid again inside this build.
        let active_inputs = self.active_inputs(active_pins).await?;
        let active_names = active_pins
            .iter()
            .map(|pin| pin.name.clone())
            .collect::<BTreeSet<_>>();
        let (mut candidates, mut requires) = self.verify_locked_selection(&selection).await?;
        let no_consumer = skipped_packages(&selection, &requires, &catalog, &LocalSkips::new());
        // Running modules' tokens matter only for a release that requires one;
        // resolution and the capability_missing pre-pass ignore them otherwise.
        // Skip the daemon read when nothing here needs it, so a pass refused
        // later (for example by consumer discovery) costs one catalog read.
        let named_capabilities: BTreeMap<_, _> = selection
            .closure
            .iter()
            .filter_map(|pin| {
                // A package with no consumer here cannot be checked or kept,
                // but an active dependency may still be needed by a hold.
                if no_consumer.get(&pin.name).is_some_and(|skip| {
                    skip.reason == InstallSkipReason::NoConsumer
                        || !active_names.contains(&pin.name)
                }) {
                    return None;
                }
                let tokens = &candidates
                    .get(&(pin.name.clone(), pin.version.clone()))?
                    .0
                    .manifest
                    .requires
                    .capabilities;
                (!tokens.is_empty()).then(|| (pin.name.clone(), tokens.clone()))
            })
            .collect();
        let caps = if !named_capabilities.is_empty() {
            self.caps().await?
        } else {
            vec![]
        };
        let missing = capability_missing(&named_capabilities, &caps, &catalog.capability_tokens());
        let holds = if let Some((_, active_facts)) =
            active.filter(|_| missing.keys().any(|name| active_names.contains(name)))
        {
            let kinds = catalog.kinds();
            let usable_active: Vec<_> = active_pins
                .iter()
                .filter(|pin| pin.kind == Kind::Skill || kinds.contains(&pin.kind))
                .cloned()
                .collect();
            held::plan(
                &selection,
                &candidates,
                &mut requires,
                &usable_active,
                &active_facts.requires,
                &active_inputs,
                &missing,
            )?
        } else {
            held::Holds {
                kept: BTreeMap::new(),
                omitted: missing,
            }
        };
        let mut local: LocalSkips = holds
            .omitted
            .into_iter()
            .chain(holds.kept.iter().filter_map(|(name, tokens)| {
                let named = selection.closure.iter().find(|pin| &pin.name == name)?;
                let old = active_pins
                    .iter()
                    .find(|pin| &pin.name == name)
                    .expect("active hold");
                (named.version != old.version || named.source != old.source)
                    .then(|| (name.clone(), tokens.clone()))
            }))
            .map(|(name, tokens)| (name, InstallSkipReason::CapabilityMissing { tokens }))
            .collect();
        let kept = holds.kept;
        let skipped = generation_skips(&selection, &requires, &catalog, &local, &kept);
        let mut packages = prepared_packages(&selection, &candidates);
        packages.retain(|package| {
            !skipped.contains_key(&package.pin.name) && !kept.contains_key(&package.pin.name)
        });
        if let Some((active, _)) = active.filter(|_| !kept.is_empty()) {
            packages.extend(
                self.verify_held(active, &active_inputs, &kept, &mut candidates)
                    .await?,
            );
            packages.sort_by(|a, b| a.pin.name.cmp(&b.pin.name));
        }
        held::require_dependencies(&kept, &requires, &packages)?;
        let consumers = catalog
            .discover(self.daemon.as_ref(), &packages)
            .await
            .map_err(|error| catalog.attribute_install_failure(error, &packages))?;
        let resolved = resolve(
            &roots,
            &candidates,
            &caps,
            &self.statuses(&candidates).await?,
            Some(LockedResolution {
                selection: &selection,
                skipped: &skipped,
                held: &kept,
            }),
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            self.platform,
            false,
        )?;
        if !selection
            .closure
            .iter()
            .filter(|pin| pin.source.catalog().is_some())
            .eq(&resolved)
        {
            return Err(HandlerError::new(
                "install_lock_mismatch",
                "resolved dependencies do not match the shared install lock",
            ));
        }
        for package in packages.iter_mut().filter(|p| {
            !kept.contains_key(&p.pin.name) && !p.root_certified && p.pin.source.catalog().is_some()
        }) {
            let lookup = package.pin.clone();
            if self
                .db(move |store| Ok(store.catalog_install_local_approval_needed(&lookup, false)?))
                .await?
            {
                return Err(HandlerError {
                    code: "publisher_trust_required".into(),
                    message: "this computer has not approved the locked third-party packages"
                        .into(),
                    detail: Some(
                        json!({"name":package.pin.name,"publisher_fingerprint":package.pin.source.catalog().expect("catalog publisher").publisher_fingerprint}),
                    ),
                });
            }
            package.trust = "trusted".into();
        }
        let generation = generation()?;
        let mut skipped = skipped;
        let (checks, consumers) = if packages.is_empty() {
            (vec![], BTreeSet::new())
        } else {
            let (mut checks, module_off) = catalog_consumer::check_install_target(
                &consumers,
                &generation,
                &packages,
                &active_names,
            )
            .await
            .map_err(|error| catalog.attribute_install_failure(error, &packages))?;
            if !module_off.is_empty() {
                // Leave out what a consumer skipped for a turned-off module,
                // and every package reached only through those. A consumer
                // left with no packages of a kind no longer checks that kind.
                local.extend(
                    module_off
                        .into_iter()
                        .map(|(name, module)| (name, InstallSkipReason::ModuleOff { module })),
                );
                skipped = generation_skips(&selection, &requires, &catalog, &local, &kept);
                packages.retain(|package| {
                    kept.contains_key(&package.pin.name) || !skipped.contains_key(&package.pin.name)
                });
                held::require_dependencies(&kept, &requires, &packages)?;
                for check in &mut checks {
                    check
                        .kinds
                        .retain(|kind| packages.iter().any(|p| p.pin.kind == *kind));
                }
                checks.retain(|check| !check.kinds.is_empty());
            }
            let prefetched = catalog_consumer::prefetch_consumers(
                self.daemon.as_ref(),
                &generation,
                None,
                card.as_ref(),
                &packages,
                &checks,
                Instant::now() + BUDGET,
            )
            .await?;
            (checks, prefetched)
        };
        let graph = InstallGenerationGraph {
            dependency_of: dependencies(&selection, &requires),
            requires,
            skipped,
            held: kept,
            named_capabilities: Some(named_capabilities),
            installed_consumers: Some(catalog.consumer_ids()),
        };
        self.db(move |store| {
            store.catalog_ready_install_generation(
                &generation,
                (
                    &digest,
                    &incarnation_digest,
                    card.as_ref().map(|card| card.id.as_str()),
                ),
                graph,
                &PreparedPlan {
                    packages,
                    checks,
                    moves: Value::Null,
                    connect_ref: None,
                    persona_review: None,
                },
                consumers,
                now,
            )?;
            Ok(true)
        })
        .await
    }

    fn locked_roots(selection: &InstallSelection) -> BTreeMap<String, String> {
        selection
            .pins
            .iter()
            .filter(|p| p.source.catalog().is_some())
            .map(|p| (p.name.clone(), format!("={}", p.version)))
            .collect()
    }

    async fn verify_locked_selection(
        &self,
        selection: &InstallSelection,
    ) -> Result<(Candidates, Requirements), HandlerError> {
        let versions: BTreeMap<_, _> = selection
            .closure
            .iter()
            .filter(|p| p.source.catalog().is_some())
            .map(|p| (p.name.clone(), p.version.clone()))
            .collect();
        let roots = Self::locked_roots(selection);
        let candidates = self
            .candidates(
                roots.keys().cloned().collect(),
                &versions,
                &versions,
                true,
                false,
            )
            .await?;
        // Verify the exact named packages and reconstruct their graph before
        // deciding which local runtime requirements need to be satisfied.
        let mut closure = candidates
            .values()
            .map(|(package, _)| package_pin(package, roots.contains_key(&package.record.name)))
            .collect::<Result<Vec<_>, _>>()?;
        let github_edges = github::GithubPins::from_selection(selection)
            .extend_closure(&mut closure, &candidates)?;
        if closure != selection.closure {
            return Err(HandlerError::new(
                "install_lock_mismatch",
                "locally verified closure does not match the shared install lock",
            ));
        }
        let requires = requirements(&closure, &candidates, github_edges);
        Ok((candidates, requires))
    }
}

fn install_reply(
    generation: &CatalogGeneration,
    facts: &InstallGenerationFacts,
    kinds: &[Kind],
    generation_read: bool,
) -> Value {
    let mut reply = crate::catalog_agent::generation_reply(generation);
    let object = reply.as_object_mut().expect("generation is an object");
    object.remove("agent_id");
    object.remove("plan_id");
    object.insert("target".into(), json!("install"));
    if let Some(card_id) = &generation.card_id {
        object.insert("card_id".into(), json!(card_id));
    }
    if let Some(consumers) = facts.consumers.as_ref().filter(|_| generation_read) {
        object.insert("consumers".into(), json!(consumers));
    }
    let visible: BTreeSet<_> = generation
        .closure
        .iter()
        .filter(|pin| kinds.contains(&pin.kind))
        .map(|pin| pin.name.as_str())
        .collect();
    let closure = object
        .get_mut("closure")
        .and_then(Value::as_array_mut)
        .expect("generation has a closure");
    closure.retain(|p| {
        p["name"]
            .as_str()
            .is_some_and(|name| visible.contains(name))
    });
    for package in closure {
        let name = package["name"].as_str().expect("a pin has a name");
        let incarnation = facts
            .incarnations
            .get(name)
            .map_or(LEGACY_INCARNATION, String::as_str);
        let roots = facts.dependency_of.get(name);
        let own = facts.pins.iter().find(|pin| pin.name == name);
        let connect_ref = facts.connect_refs.get(name).filter(|_| generation_read);
        let proofs: Vec<_> = own.map_or_else(
            || {
                facts
                    .pins
                    .iter()
                    .filter(|pin| roots.is_some_and(|roots| roots.contains(&pin.name)))
                    .collect()
            },
            |pin| vec![pin],
        );
        package["incarnation"] = json!(incarnation);
        if let Some(connect_ref) = connect_ref {
            package["connect_ref"] = json!(connect_ref);
        }
        if let Some(roots) = roots {
            package["dependency_of"] = json!(roots);
        }
        if let Some(proof) = proofs.first() {
            if proofs
                .iter()
                .all(|other| other.installed_by == proof.installed_by)
            {
                package["installed_by"] = json!(proof.installed_by);
            }
            if let Some(card_id) = proof.card_id.as_ref().filter(|id| {
                proofs
                    .iter()
                    .all(|other| other.card_id.as_ref() == Some(id))
            }) {
                package["card_id"] = json!(card_id);
            }
        }
    }
    if let Some(statuses) = object
        .get_mut("pinned_status")
        .and_then(Value::as_array_mut)
    {
        statuses.retain(|p| {
            p["name"]
                .as_str()
                .is_some_and(|name| visible.contains(name))
        });
        if statuses.is_empty() {
            object.remove("pinned_status");
        }
    }
    if object
        .get("error")
        .and_then(|error| error["name"].as_str())
        .is_some_and(|name| !visible.contains(name))
    {
        object.insert("error".into(), Value::Null);
    }
    reply
}

fn consumer_locked_packages(
    selection: &InstallSelection,
    active: Option<&(CatalogGeneration, InstallGenerationFacts)>,
    ready: &[&(CatalogGeneration, InstallGenerationFacts)],
    kinds: &[Kind],
) -> Vec<Value> {
    let mut locked: BTreeMap<_, _> = selection
        .closure
        .iter()
        .filter(|pin| kinds.contains(&pin.kind))
        .map(|pin| (pin.name.as_str(), selection.incarnation(&pin.name)))
        .collect();
    // Consumers remove permissions for identities not in `locked`. Staging
    // a hold protects that identity; the active hold wins until replacement.
    for ((generation, facts), is_active) in ready
        .iter()
        .copied()
        .map(|g| (g, false))
        .chain(active.map(|g| (g, true)))
    {
        if facts.held.is_empty() {
            continue;
        }
        let still_needed = is_active.then(|| {
            // A subsequent edit may remove a held package. Keep it only if
            // another hold that survives the edit still needs it.
            let selected_holds = facts
                .held
                .keys()
                .filter(|name| {
                    selection
                        .closure
                        .binary_search_by(|pin| pin.name.cmp(name))
                        .is_ok()
                })
                .map(String::as_str);
            catalog_consumer::dependency_closure(selected_holds, &facts.requires)
        });
        for pin in &generation.closure {
            if facts.held.contains_key(&pin.name)
                && kinds.contains(&pin.kind)
                && still_needed
                    .as_ref()
                    .is_none_or(|names| names.contains(pin.name.as_str()))
            {
                let incarnation = facts
                    .incarnations
                    .get(&pin.name)
                    .map_or(LEGACY_INCARNATION, String::as_str);
                locked.insert(pin.name.as_str(), incarnation);
            }
        }
    }
    locked
        .into_iter()
        .map(|(name, incarnation)| json!({"name":name,"incarnation":incarnation}))
        .collect()
}

impl ProjectsHandler {
    pub(super) fn catalog_install_status(
        &self,
        params: Value,
        principal: Option<&Principal>,
    ) -> Result<Vec<u8>, HandlerError> {
        if !matches!(principal, Some(Principal::Direct)) {
            return Err(HandlerError::new(
                "caller_forbidden",
                "computer install status requires Direct",
            ));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Read {}
        let _: Read = serde_json::from_value(params).map_err(invalid_params)?;
        let snapshot = self.with_store(RegistryStore::catalog_install_generation_snapshot)?;
        let selected_digest = snapshot
            .selection
            .digest()
            .map_err(entorhinal_core::RegistryError::from)?;
        let selected_incarnation = snapshot.selection.incarnation_digest();
        let mut pending_error = snapshot.pending_error();
        if let (Some(error), Some((code, context))) = (
            &mut pending_error,
            self.catalog_agent
                .install_failure_context
                .lock()
                .unwrap()
                .as_ref(),
        ) {
            error.set_build_context(code, &context.module_id, context.package.as_deref());
        }
        let mut active = Value::Null;
        let mut ready = Vec::new();
        for (generation, facts) in snapshot.generations {
            let skipped: Vec<_> = facts
                .skipped
                .iter()
                .map(|(name, package)| {
                    let mut row = json!(SkipReasonReply::from(&package.reason));
                    row["name"] = json!(name);
                    row["version"] = json!(package.version);
                    row
                })
                .collect();
            let summary = json!({"generation_id":generation.generation_id,"state":generation.state,"skipped":skipped});
            if matches!(generation.state.as_str(), "active" | "degraded") {
                active = summary;
            } else if generation.state == "ready"
                && generation.pin_digest == selected_digest
                && facts.incarnation_digest.as_deref() == Some(&selected_incarnation)
                && facts.connect_refs == snapshot.selection.connect_refs
            {
                ready.push(summary);
            }
        }
        let mut reply = json!({"active":active,"ready":ready});
        if let Some(error) = pending_error {
            reply["pending_error"] = json!(error);
        }
        if !snapshot.default_errors.is_empty() {
            reply["default_install_errors"] = json!(snapshot.default_errors);
        }
        encode_result(reply)
    }

    pub(super) fn take_install_review_lease(
        &self,
        change: &Change,
    ) -> Result<crate::consent::RequestLease, HandlerError> {
        self.consent_coordinator
            .try_lease(&change.identity())
            .ok_or_else(|| crate::tool_provider::writes::pending(None))
    }

    pub(super) async fn precheck_install_target(
        &self,
        change: Change,
        hub: bool,
    ) -> Result<Precheck, HandlerError> {
        let review_required = || {
            HandlerError::new(
                "review_required",
                "prepare a v2 install review with catalog.review_prepare",
            )
        };
        if self.legacy_review_retired && change.approve.is_some() {
            return Err(review_required());
        }
        let work = self.install_work();
        let now = (self.clock)();
        let request = operator_request(change.identity(), change.digest()?, now);
        let approving = change.approve.is_some();
        let (offered, cached) = work
            .db({
                let request = request.clone();
                let key = change.request_key.clone();
                move |store| {
                    if let Some(row) = store.consent_request(&request.identity)? {
                        if row.args_digest != request.args_digest {
                            return Err(HandlerError::new(
                                "request_key_conflict",
                                "request key has different arguments",
                            ));
                        }
                        if let Some(id) = &row.elicitation_id {
                            let review = store.catalog_review(id)?.ok_or_else(|| {
                                HandlerError::new("consent_lost", "missing saved review")
                            })?;
                            return Ok((Some((row, review)), None));
                        }
                    }
                    if approving {
                        return Err(review_expired().into());
                    }
                    let cached = if hub {
                        None
                    } else {
                        store.catalog_cached_install_request(&key, &request.args_digest)?
                    };
                    Ok((None, cached))
                }
            })
            .await?;
        if let Some(cached) = cached {
            return Ok(Precheck::Reply(cached));
        }
        if let Some((row, review)) = &offered {
            if row.state == RequestState::Applied {
                if change
                    .approve
                    .as_ref()
                    .is_some_and(|a| a.review_digest != review.digest)
                {
                    return Err(review_changed(review));
                }
                return saved_install_reply(row);
            }
            if self.legacy_review_retired {
                return Err(review_required());
            }
            review.check_expiry(now)?;
            if !approving {
                return Ok(Precheck::Reply(encode_result(review.reply())?));
            }
        }
        let connect_ref = if change.add.is_empty() && change.update.is_none() {
            None
        } else {
            Some(
                offered
                    .as_ref()
                    .and_then(|(_, review)| review.connect_ref.clone())
                    .map_or_else(mint_connect_ref, Ok)?,
            )
        };
        let (proposal, facts) = work
            .propose_detailed(
                change.clone(),
                now,
                connect_ref.as_deref(),
                Instant::now() + BUDGET,
                ReviewUse::App,
            )
            .await?;
        let mut proposal = Box::new(proposal);
        let _offer_guard = if proposal.serializes_review() {
            let guard = self.install_review_commit.clone().lock_owned().await;
            if work
                .db(|store| Ok(store.catalog_pending_install_card()?.is_some()))
                .await?
            {
                return pending_review_reply(approving).map(Precheck::Reply);
            }
            Some(guard)
        } else {
            None
        };
        let approval = if let Some(detail) = &proposal.review_detail {
            if offered.is_some()
                || change.update_subject().is_some()
                || proposal
                    .added
                    .iter()
                    .any(|p| p.pin.source.github().is_some())
                || !detail.card_modules().is_empty()
            {
                if self.legacy_review_retired {
                    return Err(review_required());
                }
                let _offer_lease = (!approving)
                    .then(|| self.take_install_review_lease(&change))
                    .transpose()?;
                let previous = offered.map(|(_, review)| review);
                let subject = change
                    .review_subject()
                    .expect("review has a subject")
                    .to_owned();
                let title = proposal
                    .selection
                    .closure
                    .iter()
                    .find(|pin| pin.name == subject)
                    .and_then(|pin| {
                        facts
                            .candidates
                            .get(&(subject.clone(), pin.version.clone()))
                    })
                    .and_then(|(verified, _)| verified.manifest.title.clone());
                let update = proposal.update_review.clone();
                let detail = detail.clone();
                let clock = self.clock;
                let (request, review, previous, detail) = work
                    .db(move |store| {
                        let now = clock();
                        let request = store.consent_transaction(|tx| tx.begin_request(&request))?;
                        // Another preview may have offered a review during the
                        // consumer checks, before the first offer took its lease.
                        if let (false, Some(id)) = (approving, &request.elicitation_id) {
                            let review = store.catalog_review(id)?.ok_or_else(|| {
                                HandlerError::new("consent_lost", "missing saved review")
                            })?;
                            return Ok((request, review, previous, detail));
                        }
                        let review = store.catalog_prepare_target_review(
                            &request,
                            previous.as_ref(),
                            &subject,
                            &detail,
                            update,
                            title,
                            now,
                            crate::consent::CARD_LIFETIME_MS,
                        )?;
                        Ok((request, review, previous, detail))
                    })
                    .await?;
                let Some(approve) = change.approve else {
                    if request.state == RequestState::Applied {
                        return saved_install_reply(&request);
                    }
                    review.check_expiry((self.clock)())?;
                    return Ok(Precheck::Reply(encode_result(review.reply())?));
                };
                let proof = approve.for_review(&review, previous.as_ref(), &detail)?;
                if let Some(connect_ref) = &review.connect_ref {
                    // Needs belong to the offered review. A recheck can stop
                    // reporting them once the operator connects the provider.
                    let consumers: BTreeSet<_> = review.connection_consumers().collect();
                    let kinds: Vec<_> = detail
                        .checks
                        .iter()
                        .filter(|check| consumers.contains(check.module_id.as_str()))
                        .flat_map(|check| check.kinds.iter().copied())
                        .collect();
                    proposal.approved_connect_refs.extend(
                        proposal
                            .added
                            .iter()
                            .filter(|package| kinds.contains(&package.pin.kind))
                            .map(|package| (package.pin.name.clone(), connect_ref.clone())),
                    );
                }
                let mut request = request;
                request.elicitation_id = Some(review.id);
                Some(Box::new(ApprovedReview {
                    request,
                    proof,
                    expires_at_ms: review.expires_at_ms,
                    #[cfg(test)]
                    probe: self.install_review_commit_probe.clone(),
                }))
            } else {
                None
            }
        } else {
            None
        };
        proposal.omit_connection_needs();
        Ok(Precheck::Prompt(proposal, approval))
    }

    pub(super) fn install_work(&self) -> Work {
        // Rust uses the catalog's platform names for macOS, Linux, and Windows.
        let platform = std::env::consts::OS;
        #[cfg(test)]
        let platform = self.install_platform_override.unwrap_or(platform);
        Work {
            slot: Arc::downgrade(&self.store),
            sql: self.catalog_sql.clone(),
            sources: self.catalog_agent.sources.clone(),
            install_records: self.catalog_agent.install_records.clone(),
            registry_pass: None,
            read_only_trust: false,
            daemon: self.catalog_agent.consumers.clone(),
            capabilities: self.catalog_agent.capabilities.clone(),
            review_commit: self.install_review_commit.clone(),
            commits: self.commits.clone(),
            platform,
            residence: self.residence(),
            hub_switch: self.hub_switch.clone(),
            machine_id: self.health.origin.daemon_id().map(str::to_owned),
            shared_residence: self.hub_residence.clone(),
            shared_log: self.hub_shared_log.clone(),
            hub_sql: self.served_hub_sql(),
            writer: self.writer.clone(),
            health: self.health.clone(),
            clock: self.clock,
            failure_context: self.catalog_agent.install_failure_context.clone(),
        }
    }

    pub(super) fn start_catalog_install_target(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut tasks = self.catalog_agent.tasks.lock().unwrap();
        if tasks.install.is_some() {
            return;
        }
        let work = self.install_work();
        let commits = self.commits.clone();
        let clock = self.clock;
        let mut catalog_changes = self.provider_resolver.catalog_changes();
        let resolver = Arc::downgrade(&self.provider_resolver);
        #[cfg(test)]
        let observe = {
            let events = INSTALL_WORKER_EVENTS.try_with(Clone::clone).ok();
            move |event| {
                if let Some(events) = &events {
                    let _ = events.send(event);
                }
            }
        };
        tasks.install = Some(tokio::spawn(async move {
            let retry = Duration::from_secs(15);
            let mut tick = tokio::time::interval_at(Instant::now() + retry, retry);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // The stored failure may already have this code after a restart.
            // Log the first failed attempt anyway, then only log changes.
            let mut last_reported = None;
            loop {
                if let Some(changes) = &mut catalog_changes {
                    changes.mark_unchanged();
                }
                // Register before reading the pins so a commit during package
                // verification schedules another pass as soon as it finishes.
                let wake = commits.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                if work.slot.strong_count() == 0 {
                    return;
                }
                let inputs = work.install_inputs().await;
                let result = work
                    .reconcile(
                        || {
                            Ok(format!(
                                "generation:install:{}",
                                crate::hub_write::new_op_id()?
                            ))
                        },
                        clock(),
                    )
                    .await;
                let ready_changed = matches!(result, Ok(true));
                let error = result.err();
                let missing_role = error
                    .as_ref()
                    .is_some_and(catalog_consumer::is_missing_role);
                let publisher_refused = error
                    .as_ref()
                    .is_some_and(|error| error.code == "publisher_trust_required");
                // A pass that has nothing left to do, or that waits for a person
                // to approve a publisher, repeats itself until something changes.
                let settled = match &error {
                    None => inputs
                        .as_ref()
                        .is_some_and(|inputs| inputs.prepared || inputs.selection.pins.is_empty()),
                    Some(_) => missing_role || publisher_refused,
                };
                let code = error
                    .as_ref()
                    .filter(|e| e.code != "source_hash_mismatch")
                    .map(|e| e.code.clone());
                let failure_changed = work.record_build_failure(code, error.as_ref()).await;
                if ready_changed || failure_changed {
                    commits.notify_waiters();
                }
                let recheck_at =
                    publisher_refused.then(|| Instant::now() + REFUSED_PUBLISHER_RETRY);
                #[cfg(test)]
                observe(InstallWorkerEvent::Waiting {
                    error: error.as_ref().map(|error| error.code.clone()),
                    missing_role,
                });
                log_build_failure(&mut last_reported, error.as_ref());
                loop {
                    tokio::select! {
                        _ = tick.tick() => {
                            if work.slot.strong_count() == 0 {
                                return;
                            }
                            // A settled pass cannot change without a new input or a
                            // catalog change, for example one that adds a missing role.
                            // Keep periodic retries as a fallback if the watch goes down,
                            // and look for a new publisher certificate now and then.
                            let suppressed = settled
                                && recheck_at.is_none_or(|at| Instant::now() < at)
                                && catalog_changes.is_some()
                                && resolver.upgrade().is_some_and(|r| r.cache_health().watch_live)
                                && inputs.is_some()
                                && work.install_inputs().await == inputs;
                            #[cfg(test)]
                            observe(InstallWorkerEvent::PeriodicTick { suppressed });
                            if suppressed {
                                continue;
                            }
                        }
                        _ = &mut wake => {
                            // Register again before the read, so that a commit
                            // during it is checked too.
                            wake.set(commits.notified());
                            wake.as_mut().enable();
                            if inputs.is_some() && work.install_inputs().await == inputs {
                                continue;
                            }
                        }
                        _ = async {
                            match &mut catalog_changes {
                                Some(changes) => { if changes.changed().await.is_err() { catalog_changes = None; } }
                                None => std::future::pending().await,
                            }
                        } => {},
                    }
                    break;
                }
            }
        }));
    }

    pub(super) async fn stop_catalog_install_target(&self) {
        let task = self.catalog_agent.tasks.lock().unwrap().install.take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.catalog_sql.wait().await;
    }

    pub(super) async fn catalog_install_activation(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_method(method)?;
        let admission = self.admission_for(key);
        let Some(subc_protocol::Principal::Reserved { module_id }) =
            admission.principal.filter(|_| admission.flow_id.is_none())
        else {
            return Err(HandlerError::new(
                "catalog_consumer_required",
                "computer install generations require a catalog consumer module",
            ));
        };
        let deadline = received + Duration::from_secs(25);
        let catalog = timeout_at(deadline, self.catalog_agent.consumers.catalog_list())
            .await
            .map_err(|_| catalog_sql::expired(method))?
            .map_err(|_| {
                HandlerError::new("catalog_consumer_required", "daemon catalog unavailable")
            })?;
        let kinds: Vec<_> = catalog
            .modules
            .iter()
            .find(|entry| entry.module_id == module_id)
            .and_then(|entry| entry.capabilities.as_ref())
            .into_iter()
            .flat_map(|caps| caps.provides.iter())
            .filter_map(|name| catalog_consumer::parse_kind(name))
            .collect();
        if kinds.is_empty() {
            return Err(HandlerError::new(
                "catalog_consumer_required",
                "module declares no catalog consumer kind capability",
            ));
        }
        let ack = if method == crate::catalog_agent::ACK_ACTIVATION {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Ack {
                target: String,
                generation: String,
            }
            let ack: Ack = serde_json::from_value(params).map_err(invalid_params)?;
            if ack.target != "install" {
                return Err(HandlerError::new(
                    "invalid_params",
                    "unknown catalog activation target",
                ));
            }
            Some(ack.generation)
        } else {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Read {}
            let _: Read = serde_json::from_value(params).map_err(invalid_params)?;
            None
        };
        let now = (self.clock)();
        let attempted = ack.clone();
        let work = self.install_work();
        let health = self.health.clone();
        let result = timeout_at(deadline, work.db(move |store| {
            if let Some(ack) = &ack {
                store.catalog_ack_install_generation(ack, &module_id, now)?;
                let generations = store.catalog_install_generations()?;
                let (generation, facts) = generations.iter().find(|(g, _)| &g.generation_id == ack)
                    .ok_or_else(|| HandlerError::new("invalid_transition", "generation is no longer current"))?;
                return encode_result(json!({"generation":install_reply(generation,facts,&kinds,false)}));
            }
            let snapshot = store.catalog_install_generation_snapshot()?;
            // A consumer treats missing locked packages as uninstalled and removes
            // their permissions, so never answer from an install set that hub sync
            // has not finished restoring on this computer.
            if health.hub.movement.join_applying.load(Ordering::Acquire)
                || snapshot.hub.pending_join
            {
                return Err(HandlerError::new(
                    "store_unavailable",
                    "catalog install set is unavailable while joining another hub",
                ));
            }
            if snapshot.hub.hub_enable_plan || snapshot.hub.log_state == "enabling" {
                return Err(HandlerError::new(
                    "store_unavailable",
                    "catalog install set is unavailable while enabling hub sharing",
                ));
            }
            if snapshot.hub.log_state == "enabled" && !snapshot.hub.hub_ready {
                return Err(HandlerError::new(
                    "store_unavailable",
                    "catalog install set is unavailable until initial hub catch-up finishes",
                ));
            }
            if snapshot.hub.log_state == "disabled"
                && snapshot.hub.registry_empty
                && matches!(
                    health.hub_setup_state.load(Ordering::Relaxed),
                    HealthGauges::HUB_SETUP_PROBING | HealthGauges::HUB_SETUP_CONFIGURED
                )
                && health.hub_switch_state.load(Ordering::Relaxed) != 1
            {
                return Err(HandlerError::new(
                    "store_unavailable",
                    "catalog install set is unavailable until initial hub discovery finishes",
                ));
            }
            let generations = &snapshot.generations;
            let active = generations.iter().find(|(g, _)| matches!(g.state.as_str(), "active" | "degraded"));
            let selection = snapshot.selection;
            let selected = selection.digest().map_err(entorhinal_core::RegistryError::from)?;
            let incarnations = selection.incarnation_digest();
            let ready: Vec<_> = generations.iter().filter(|(g, facts)| g.state == "ready" && g.pin_digest == selected && facts.incarnation_digest.as_deref() == Some(&incarnations) && facts.connect_refs == selection.connect_refs).collect();
            let locked = consumer_locked_packages(&selection, active, &ready, &kinds);
            let mut result = json!({"generation":snapshot.generation,"active":active.map(|(g,f)| install_reply(g,f,&kinds,true)), "ready":ready.into_iter().map(|(g,f)| install_reply(g,f,&kinds,true)).collect::<Vec<_>>(), "locked":locked});
            if let Some(code) = snapshot.error { result["pending_error"] = json!({"code":code}); }
            encode_result(result)
        })).await.map_err(|_| catalog_sql::expired(method))?;
        if let Some(attempted) = attempted {
            match &result {
                Ok(_) => self.commits.notify_waiters(),
                Err(error) if error.code == "activation_blocked" => {
                    // The release may have been blocked after preparation, just
                    // before the consumer tried to acknowledge activation.
                    let failed = work
                        .db_until(
                            deadline,
                            crate::catalog_agent::ACK_ACTIVATION,
                            move |store| {
                                Ok(store
                                    .catalog_install_generations()?
                                    .into_iter()
                                    .find(|(generation, _)| generation.generation_id == attempted)
                                    .and_then(|(generation, facts)| {
                                        facts
                                            .incarnation_digest
                                            .map(|incarnation| (generation.pin_digest, incarnation))
                                    }))
                            },
                        )
                        .await;
                    if let Ok(Some(failed)) = failed {
                        if let Err(marker_error) = work
                            .record_automatic_activation_failure(failed, error)
                            .await
                        {
                            tracing::warn!(code = %marker_error.code, "automatic activation failure could not be shared");
                        }
                    }
                }
                Err(_) => (),
            }
        }
        result
    }
}
