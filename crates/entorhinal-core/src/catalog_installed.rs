//! Fleet package inventory and this computer's committed generation state.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    path::Path,
    time::Instant,
};

use entorhinal_catalog::{archive::MANIFEST_MAX, record};
use rusqlite::{params, types::ValueRef, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::{
    catalog_agent::CatalogPin,
    catalog_blob::read_verified,
    catalog_install_target::approval::{local_approval_needed, selected_requires_root},
    catalog_install_target::{
        root_kind_name, InstallPin, InstallSelection, InstallSkipReason, SkipReasonReply,
        SkippedInstallPackage,
    },
    catalog_updates::{read_updates, InstalledUpdate, UpdateCheckStatus},
    catalog_use::Membership,
    project_pack::PackIdentity,
    RegistryError, RegistryStore,
};

#[derive(Debug, PartialEq, Serialize)]
pub struct CatalogInstalled {
    packages: Vec<InstalledPackage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    updates: Option<UpdateCheckStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auto_updates: Option<crate::catalog_auto_updates::Setting>,
    /// Present only while this computer's last install-set build failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pending_error: Option<PendingError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uses_behind: Option<bool>,
}

/// Why this computer's install set is not ready, with the same code
/// `catalog.install_status` reports.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PendingError {
    code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    module_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    package: Option<String>,
    #[serde(skip)]
    from_build: bool,
}

impl PendingError {
    pub(crate) fn build(code: String) -> Self {
        Self {
            code,
            module_id: None,
            package: None,
            from_build: true,
        }
    }

    pub(crate) fn signed_default(failure: &crate::catalog_default_install::Failure) -> Self {
        Self {
            code: failure.code.clone(),
            module_id: failure.module_id.clone(),
            package: failure
                .module_id
                .as_ref()
                .map(|_| format!("{}@{}", failure.name, failure.version)),
            from_build: false,
        }
    }

    /// Build attribution is not durable, and must not be paired with a
    /// different code or with a signed default that happened to fail too.
    pub fn set_build_context(&mut self, code: &str, module_id: &str, package: Option<&str>) {
        if self.from_build && self.code == code {
            self.module_id = Some(module_id.to_owned());
            self.package = package.map(str::to_owned);
        }
    }
}

impl CatalogInstalled {
    /// Compare inventory across watch wakes without retaining the last reply.
    /// Include non-wire fields that still participate in snapshot equality.
    pub fn watch_digest(&self, revision: i64) -> Result<[u8; 16], serde_json::Error> {
        let hidden = self
            .packages
            .iter()
            .map(|p| p.manifest_sha256.as_deref())
            .collect::<Vec<_>>();
        let from_build = self.pending_error.as_ref().map(|error| error.from_build);
        let mut digest = blake3::Hasher::new();
        serde_json::to_writer(&mut digest, &(revision, self, hidden, from_build))?;
        Ok(digest.finalize().as_bytes()[..16]
            .try_into()
            .expect("digest prefix"))
    }

    pub fn mark_uses_behind(&mut self) {
        self.uses_behind = Some(true);
    }

    /// Name the module behind the failure, only when `code` is the code this
    /// inventory was read with. A module recorded for another code is stale
    /// and is left out.
    pub fn name_pending_error_module(
        &mut self,
        code: &str,
        module_id: &str,
        package: Option<&str>,
    ) {
        if let Some(error) = &mut self.pending_error {
            error.set_build_context(code, module_id, package);
        }
    }
}

#[derive(Debug, PartialEq, Serialize)]
struct InstalledPackage {
    name: String,
    version: String,
    kind: String,
    #[serde(skip)]
    manifest_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    memory_profile: Option<InstalledMemoryProfile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    publisher: Option<Publisher>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    github: Option<crate::catalog_pin_source::GithubSource>,
    used_by: UsedBy,
    pinned: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    selected: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    required_by: Option<BTreeSet<String>>,
    here: Here,
    /// Only on a skipped row.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    skipped: Option<SkipReasonReply>,
    /// The missing capabilities that keep this release here although the
    /// install set names another one, or none. Without it, an active release
    /// that isn't pinned is on its way out, or a change is still being prepared.
    #[serde(skip_serializing_if = "Option::is_none")]
    held_for: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    approval_here: Option<ApprovalHere>,
    #[serde(skip_serializing_if = "Option::is_none")]
    update: Option<InstalledUpdate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    updated_automatically: Option<crate::catalog_auto_updates::UpdatedAutomatically>,
    #[serde(skip_serializing_if = "Option::is_none")]
    waiting_for: Option<Vec<String>>,
}

#[derive(Debug, PartialEq, Serialize)]
struct InstalledMemoryProfile {
    role: record::MemoryRole,
    serves: Vec<String>,
    default_for: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<String>,
}

impl CatalogInstalled {
    /// Resolve only the manifest address captured for each inventory row. No
    /// registry store is needed while the local blobs are being read. Stop
    /// opening blobs once the caller's deadline expires.
    pub fn with_held_manifests(mut self, folder: &Path, deadline: Instant) -> Option<Self> {
        for row in &mut self.packages {
            if Instant::now() >= deadline {
                return None;
            }
            if let Some(manifest) = row.held_manifest(folder) {
                row.memory_profile = memory_profile(&manifest);
                row.title = manifest.title;
            }
        }
        Some(self)
    }
}

impl InstalledPackage {
    fn held_manifest(&self, folder: &Path) -> Option<record::Manifest> {
        held_manifest(
            folder,
            self.manifest_sha256.as_deref()?,
            &self.name,
            &self.version,
            &self.kind,
        )
    }
}

pub(crate) fn held_manifest(
    folder: &Path,
    digest: &str,
    name: &str,
    version: &str,
    kind: &str,
) -> Option<record::Manifest> {
    let bytes = read_verified(folder, digest).ok()?;
    if bytes.len() > MANIFEST_MAX {
        return None;
    }
    let manifest = record::parse_manifest(&bytes).ok()?;
    (manifest.name == name && manifest.version == version && root_kind_name(manifest.kind) == kind)
        .then_some(manifest)
}

fn memory_profile(manifest: &record::Manifest) -> Option<InstalledMemoryProfile> {
    let profile = manifest.memory_profile().ok()??;
    let serves = manifest.body["serves"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .filter(|domain| crate::project_kind::validate_domain(domain).is_ok())
        .map(str::to_owned)
        .collect();
    Some(InstalledMemoryProfile {
        role: profile.role,
        serves,
        default_for: profile
            .default_for
            .unwrap_or_default()
            .into_iter()
            .map(str::to_owned)
            .collect(),
        summary: (!manifest.summary.is_empty()).then(|| manifest.summary.clone()),
    })
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Here {
    Active,
    Waiting,
    Skipped,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ApprovalHere {
    Needed,
}

#[derive(Debug, PartialEq, Serialize)]
pub(crate) struct Publisher {
    scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_party: Option<bool>,
}

impl Publisher {
    fn new(name: &str, certified: bool) -> Self {
        Self {
            scope: name.split_once('/').map_or("", |(scope, _)| scope).into(),
            first_party: certified.then_some(true),
        }
    }
}

// Install generations and local project-pack verification both supply evidence
// for an exact package, not all versions or contents signed by the same key.
//
// Each install generation's facts and closure are expanded once (`facts`,
// `pins`) and then joined, so the JSON work grows with the number of facts
// plus pins, not their product. Only generations with a first-party fact
// expand their closure. The `=` joins never match NULL, as before.
const CERTIFIED: &str = "facts(generation, name, fingerprint) AS MATERIALIZED (
     SELECT g.rowid, json_extract(f.value, '$.name'), json_extract(f.value, '$.fingerprint')
       FROM catalog_generation g, json_each(g.publisher_facts) f
      WHERE g.target = 'install' AND json_type(f.value, '$.first_party') = 'true'
),
pins(generation, name, version, kind, manifest_sha256, archive_sha256,
     publisher_fingerprint) AS MATERIALIZED (
     SELECT g.rowid, json_extract(p.value, '$.name'), json_extract(p.value, '$.version'),
            json_extract(p.value, '$.kind'), json_extract(p.value, '$.manifest_sha256'),
            json_extract(p.value, '$.archive_sha256'),
            json_extract(p.value, '$.publisher_fingerprint')
       FROM catalog_generation g, json_each(g.closure) p
      WHERE g.target = 'install' AND g.rowid IN (SELECT generation FROM facts)
),
certified(name, version, kind, manifest_sha256, archive_sha256,
          publisher_fingerprint) AS (
     SELECT p.name, p.version, p.kind, p.manifest_sha256, p.archive_sha256, f.fingerprint
       FROM pins p JOIN facts f
         ON f.generation = p.generation AND f.name = p.name
        AND f.fingerprint = p.publisher_fingerprint
     UNION ALL
     SELECT name, version, kind, manifest_sha256, archive_sha256, publisher_fingerprint
       FROM project_pack_certification
)";

/// name, version, kind, manifest_sha256, archive_sha256, publisher_fingerprint
type CertifiedIdentity = (String, String, String, String, String, String);

/// Every exact package identity with first-party evidence on this computer,
/// read in one query so a caller that labels many packages expands the
/// install generations' JSON once rather than once per package.
pub(crate) struct Certified(HashSet<CertifiedIdentity>);

#[cfg(test)]
thread_local! {
    /// How many times this thread read the certified set, so tests can prove
    /// one inventory read expands the install generations once.
    pub(crate) static CERTIFIED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Certified {
    pub(crate) fn read(conn: &Connection) -> rusqlite::Result<Self> {
        #[cfg(test)]
        CERTIFIED_READS.with(|reads| reads.set(reads.get() + 1));
        let mut statement = conn.prepare_cached(&format!(
            "WITH {CERTIFIED}
             SELECT name, version, kind, manifest_sha256, archive_sha256, publisher_fingerprint
               FROM certified"
        ))?;
        let mut rows = statement.query([])?;
        let mut set = HashSet::new();
        while let Some(row) = rows.next()? {
            // Packages are looked up by text identity. A NULL or non-text
            // value (say, a number in a JSON fact) never equalled a text
            // identity in SQL either, so such rows certify nothing.
            let text = |index| -> rusqlite::Result<Option<String>> {
                Ok(match row.get_ref(index)? {
                    ValueRef::Text(text) => std::str::from_utf8(text).ok().map(str::to_owned),
                    _ => None,
                })
            };
            if let (Some(a), Some(b), Some(c), Some(d), Some(e), Some(f)) =
                (text(0)?, text(1)?, text(2)?, text(3)?, text(4)?, text(5)?)
            {
                set.insert((a, b, c, d, e, f));
            }
        }
        Ok(Self(set))
    }

    pub(crate) fn publisher(&self, id: &PackIdentity, kind: &str) -> Publisher {
        let certified = self.0.contains(&(
            id.name.clone(),
            id.version.clone(),
            kind.to_owned(),
            id.manifest_sha256.clone(),
            id.archive_sha256.clone(),
            id.publisher_fingerprint.clone(),
        ));
        Publisher::new(&id.name, certified)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct UsedBy {
    agents: BTreeSet<String>,
    projects: BTreeSet<String>,
    computer: BTreeSet<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct GenerationFacts {
    pins: Vec<InstallPin>,
    requires: BTreeMap<String, Vec<String>>,
    connect_refs: BTreeMap<String, String>,
    skipped: BTreeMap<String, SkippedInstallPackage>,
    skipped_pins: Vec<CatalogPin>,
    held: BTreeMap<String, Vec<String>>,
}

struct Generation {
    id: String,
    state: String,
    closure: Vec<CatalogPin>,
    digest: String,
    incarnation: Option<String>,
    facts: GenerationFacts,
}

impl Generation {
    fn read(conn: &Connection) -> rusqlite::Result<Vec<Self>> {
        conn.prepare(
            "SELECT generation_id,state,closure,pin_digest,incarnation_digest,install_pins
             FROM catalog_generation WHERE target='install' AND state<>'superseded'
             ORDER BY created_at_ms DESC,generation_id DESC",
        )?
        .query_map([], |row| {
            let decode = crate::shared_entry::decode_error;
            Ok(Self {
                id: row.get(0)?,
                state: row.get(1)?,
                closure: serde_json::from_str(&row.get::<_, String>(2)?).map_err(decode)?,
                digest: row.get(3)?,
                incarnation: row.get(4)?,
                facts: serde_json::from_str(&row.get::<_, String>(5)?).map_err(decode)?,
            })
        })?
        .collect()
    }

    fn includes(&self, pin: &CatalogPin) -> bool {
        has_archive(&self.closure, pin)
    }

    fn skips(&self, pin: &CatalogPin, selection_digest: &str) -> bool {
        self.facts
            .skipped
            .get(&pin.name)
            .is_some_and(|skipped| skipped.version == pin.version)
            && (self.digest == selection_digest
                || has_archive(&self.facts.skipped_pins, pin)
                // Older generations recorded exact root pins but only names
                // and versions for skipped dependencies.
                || self
                    .facts
                    .pins
                    .binary_search_by(|root| root.name.cmp(&pin.name))
                    .ok()
                    .is_some_and(|index| same_archive(&self.facts.pins[index].exact_pin(), pin)))
    }
}

fn same_archive(a: &CatalogPin, b: &CatalogPin) -> bool {
    key(a) == key(b)
        && match (a.source.catalog(), b.source.catalog()) {
            (Some(a), Some(b)) => a.archive_sha256 == b.archive_sha256,
            _ => a.source == b.source,
        }
}

fn has_archive(pins: &[CatalogPin], pin: &CatalogPin) -> bool {
    pins.binary_search_by(|candidate| candidate.name.cmp(&pin.name))
        .ok()
        .is_some_and(|index| same_archive(&pins[index], pin))
}

fn key(pin: &CatalogPin) -> (&str, &str, &'static str) {
    (&pin.name, &pin.version, root_kind_name(pin.kind))
}

struct Readiness<'a> {
    active: Option<&'a Generation>,
    ready: Option<&'a Generation>,
    required_by: BTreeMap<&'a str, BTreeSet<String>>,
    generations: &'a [Generation],
    selection_digest: String,
    waiting_for: Vec<String>,
    source_failure: Option<(String, String, String)>,
}

impl<'a> Readiness<'a> {
    fn read(
        conn: &Connection,
        selection: &InstallSelection,
        generations: &'a [Generation],
    ) -> rusqlite::Result<Self> {
        let selection_digest = selection.digest()?;
        let incarnation = selection.incarnation_digest();
        let active = generations
            .iter()
            .find(|g| matches!(g.state.as_str(), "active" | "degraded"));
        // A superseded selection can still have a ready row, but its acks
        // cannot activate it. Don't tell clients they are waiting for those acks.
        let mut matching = generations.iter().filter(|g| {
            g.digest == selection_digest
                && g.incarnation.as_deref() == Some(&incarnation)
                && g.facts.connect_refs == selection.connect_refs
        });
        let ready = matching.clone().find(|g| g.state == "ready");
        // The lock has exact roots and pins but no edges. An older or still
        // active generation for a different selection cannot supply parents.
        let mut required_by = BTreeMap::<_, BTreeSet<_>>::new();
        if let Some(graph) = matching.find(|g| !g.facts.requires.is_empty()) {
            for (parent, dependencies) in &graph.facts.requires {
                for dependency in dependencies {
                    required_by
                        .entry(dependency.as_str())
                        .or_default()
                        .insert(parent.clone());
                }
            }
        }
        let waiting_for = match ready {
            Some(g) => conn
                .prepare(
                    "SELECT module_id FROM catalog_install_ack
                     WHERE generation_id=?1 AND acknowledged=0 ORDER BY module_id",
                )?
                .query_map([&g.id], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?,
            None => Vec::new(),
        };
        let source_failure = conn
            .query_row(
                "SELECT detail->>'name',detail->>'version',detail->>'expected'
                 FROM catalog_install_source_failure
                 WHERE pin_digest=?1 AND incarnation_digest=?2",
                params![selection_digest, incarnation],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        Ok(Self {
            active,
            ready,
            required_by,
            generations,
            selection_digest,
            waiting_for,
            source_failure,
        })
    }

    fn here(&self, pin: &CatalogPin) -> (Here, Option<Vec<String>>) {
        if self.active.is_some_and(|g| g.includes(pin)) {
            return (Here::Active, None);
        }
        if self
            .source_failure
            .as_ref()
            .is_some_and(|(name, version, hash)| {
                name == &pin.name
                    && version == &pin.version
                    && pin
                        .source
                        .github()
                        .is_some_and(|source| &source.content_sha256 == hash)
            })
        {
            return (Here::Unknown, None);
        }
        if self.ready.is_some_and(|g| g.includes(pin)) {
            return (Here::Waiting, Some(self.waiting_for.clone()));
        }
        if self.skip_reason(pin).is_some() {
            return (Here::Skipped, None);
        }
        if self
            .generations
            .iter()
            .any(|g| matches!(g.state.as_str(), "active" | "degraded" | "ready") || g.includes(pin))
        {
            return (Here::Waiting, Some(Vec::new()));
        }
        (Here::Unknown, None)
    }

    /// Why this release is left out here. The generation that waits to take
    /// effect knows better than the active one.
    fn skip_reason(&self, pin: &CatalogPin) -> Option<&'a InstallSkipReason> {
        self.ready
            .into_iter()
            .chain(self.active)
            .filter(|g| g.skips(pin, &self.selection_digest))
            .find_map(|g| g.facts.skipped.get(&pin.name))
            .map(|skip| &skip.reason)
    }

    /// Only the generation made for the current selection can say that a release
    /// stays. An older one may hold what has been removed since.
    fn held_for(&self, pin: &CatalogPin) -> Option<Vec<String>> {
        self.ready
            .or(self.active)
            .filter(|g| g.digest == self.selection_digest && g.includes(pin))
            .and_then(|g| g.facts.held.get(&pin.name).cloned())
    }

    fn waits_for_capability(&self, pin: &CatalogPin) -> bool {
        self.skip_reason(pin)
            .is_some_and(|reason| reason.tokens().is_some())
    }
}

impl RegistryStore {
    pub fn catalog_installed(
        &self,
        membership: Membership<'_>,
    ) -> Result<CatalogInstalled, RegistryError> {
        self.read(|conn| read_installed(conn, membership, self.store_folder(), false))
    }

    pub fn catalog_installed_snapshot(
        &self,
        membership: Membership<'_>,
        hub_ready: bool,
    ) -> Result<(i64, CatalogInstalled), RegistryError> {
        self.read(|conn| {
            let revision = crate::catalog_install_target::read_install_revision(conn)?;
            let inventory = read_installed(conn, membership, self.store_folder(), hub_ready)?;
            Ok((revision, inventory))
        })
    }
}

fn read_installed(
    conn: &Connection,
    membership: Membership<'_>,
    folder: &Path,
    hub_ready: bool,
) -> rusqlite::Result<CatalogInstalled> {
    let members = membership.at(conn)?;
    let mut uses = BTreeMap::<String, UsedBy>::new();
    let mut statement =
        conn.prepare("SELECT package,user_kind,user_id FROM catalog_use WHERE user_kind<>'kind'")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let package = uses.entry(row.get(0)?).or_default();
        let id: String = row.get(2)?;
        match row.get_ref(1)?.as_str()? {
            "agent" => {
                package.agents.insert(id);
            }
            "project" => {
                package.projects.insert(id);
            }
            "computer" if members.contains(&id) => {
                package.computer.insert(id);
            }
            _ => (),
        }
    }
    let selection = crate::catalog_install_target::read(conn)?;
    let (mut offers, updates) = read_updates(conn, folder, &selection)?;
    let roots: BTreeSet<_> = selection.pins.iter().map(|pin| pin.name.as_str()).collect();
    let generations = Generation::read(conn)?;
    let readiness = Readiness::read(conn, &selection, &generations)?;
    let certified_set = Certified::read(conn)?;
    let mut rows = BTreeMap::new();
    if let Some(active) = readiness.active {
        for pin in &active.closure {
            rows.insert(key(pin), (pin, false));
        }
    }
    for pin in &selection.closure {
        rows.insert(key(pin), (pin, true));
    }
    let packages = rows
        .into_iter()
        .map(|((_, _, kind), (pin, pinned))| {
            let (here, waiting_for) = readiness.here(pin);
            let skipped = (here == Here::Skipped)
                .then(|| readiness.skip_reason(pin).map(SkipReasonReply::from))
                .flatten();
            let held_for = (here == Here::Active && !pinned)
                .then(|| readiness.held_for(pin))
                .flatten();
            let source = pin.source.catalog();
            let publisher =
                source.map(|_| certified_set.publisher(&PackIdentity::from_pin(pin), kind));
            // A selected CortexKit release must verify against the pinned
            // root even before this computer has staged a generation for it.
            let certified = selected_requires_root(pin)
                || publisher
                    .as_ref()
                    .is_some_and(|p| p.first_party == Some(true));
            // The named release doesn't need permission while capability
            // checks leave it out, even when an older release is active here.
            let approval_here = (pinned
                && !readiness.waits_for_capability(pin)
                && local_approval_needed(conn, pin, certified)?)
            .then_some(ApprovalHere::Needed);
            let selected = pinned && roots.contains(pin.name.as_str());
            Ok(InstalledPackage {
                publisher,
                manifest_sha256: source.map(|digests| digests.manifest_sha256.clone()),
                title: None,
                memory_profile: None,
                github: pin.source.github().cloned(),
                used_by: uses.get(&pin.name).cloned().unwrap_or_default(),
                name: pin.name.clone(),
                version: pin.version.clone(),
                kind: kind.into(),
                pinned,
                selected: selected.then_some(true),
                required_by: if pinned {
                    readiness.required_by.get(pin.name.as_str()).cloned()
                } else {
                    None
                },
                here,
                skipped,
                held_for,
                approval_here,
                update: pinned.then(|| offers.remove(&pin.name)).flatten(),
                updated_automatically: if pinned {
                    crate::catalog_auto_updates::updated_automatically(
                        conn,
                        pin,
                        selection.incarnation(&pin.name),
                    )?
                } else {
                    None
                },
                waiting_for,
            })
        })
        .collect::<rusqlite::Result<_>>()?;
    Ok(CatalogInstalled {
        packages,
        updates,
        auto_updates: crate::catalog_auto_updates::read_current(conn, hub_ready),
        pending_error: crate::catalog_install_target::reported_pending_error(conn, &selection)?,
        uses_behind: None,
    })
}

#[cfg(test)]
mod tests;
