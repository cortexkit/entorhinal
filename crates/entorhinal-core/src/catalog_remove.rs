//! Durable plan and after-image for a confirmed removal from the fleet.
use crate::catalog_install_target::{self as target, InstallPinSet, InstallSelection};
use crate::catalog_use::{self, Changes, Detach, Membership, Row, RowKey, User, UserKind};
use crate::mutations::{append, Action};
use crate::shared_entry::decode_error;
use crate::{JournalWriter, RegistryError, RegistryStore};
use entorhinal_catalog::{defaults::held_defaults, jcs, sha256_hex};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub const OP: &str = "catalog.remove_from_all";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub package: String,
    pub plan_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reset {
    pub project: String,
    pub package: Option<String>,
    pub version: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Inputs {
    pub before: InstallSelection,
    pub uses: Vec<Value>,
    pub defaults: BTreeMap<String, Option<ProjectDefault>>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ProjectDefault {
    pub package: String,
    pub held: bool,
}

#[derive(Serialize)]
pub struct Plan {
    pub uses: Vec<Value>,
    pub project_resets: Vec<Reset>,
    pub leaving: Vec<Value>,
    pub plan_digest: String,
}

pub fn require_root(selection: &InstallSelection, name: &str) -> Result<(), RegistryError> {
    if selection.pins.iter().any(|pin| pin.name == name) {
        return Ok(());
    }
    Err(RegistryError::Domain {
        code: "not_a_root".into(),
        message: "only an installed root can be removed from all".into(),
        detail: Some(json!({"package":name})),
    })
}

impl Plan {
    pub fn new(
        package: &str,
        inputs: &Inputs,
        next: &InstallSelection,
        project_resets: Vec<Reset>,
    ) -> Self {
        let names = inputs.before.leaving(next);
        let leaving: Vec<_> = inputs.before.closure.iter().filter(|pin| names.contains(pin.name.as_str()))
            .map(|pin| json!({"name":pin.name,"version":pin.version,"incarnation":inputs.before.incarnation(&pin.name)}))
            .collect();
        let plan_digest = sha256_hex(jcs::to_string(&json!({
            "package":package,"leaving":leaving,"uses":inputs.uses,"project_resets":project_resets,
        })).expect("remove plan uses canonical JSON fields"));
        Self {
            uses: inputs.uses.clone(),
            project_resets,
            leaving,
            plan_digest,
        }
    }

    pub fn check(&self, expected: Option<&str>) -> Result<(), RegistryError> {
        if expected.is_some_and(|expected| self.plan_digest != expected) {
            return Err(target::stale_confirmation());
        }
        let refuse: Vec<_> = self
            .uses
            .iter()
            .filter(|row| row["detach"] == "refuse")
            .cloned()
            .collect();
        if refuse.is_empty() {
            Ok(())
        } else {
            Err(target::pack_in_use(refuse))
        }
    }
}

fn inputs(
    conn: &Connection,
    before: InstallSelection,
    next: &InstallSelection,
    membership: Membership<'_>,
) -> rusqlite::Result<Inputs> {
    let leaving = before.leaving(next);
    let uses = catalog_use::counted_uses(conn, &leaving, membership)?;
    let mut defaults = BTreeMap::new();
    if uses.iter().any(project_use) {
        let held = crate::catalog_defaults::selected_registry(conn)?
            .map(|url| crate::catalog_defaults::held(conn, &url))
            .transpose()?
            .flatten()
            .map(|held| held_defaults(&held.canonical).map(|statement| statement.defaults))
            .transpose()
            .map_err(decode_error)?
            .unwrap_or_default();
        let applied = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM catalog_kind_default_statement)",
            [],
            |row| row.get::<_, bool>(0),
        )?;
        for row in uses.iter().filter(|row| project_use(row)) {
            let project = row["user"]["id"]
                .as_str()
                .expect("counted use id is a string");
            let domain: Option<String> = conn
                .query_row(
                    "SELECT domain FROM project WHERE project_id=?1",
                    [project],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            let mut default = None;
            if let Some(domain) = domain {
                let signed = held.get(&domain);
                let package: Option<String> = if applied {
                    conn.query_row(
                        "SELECT package FROM catalog_kind_default WHERE domain=?1",
                        [&domain],
                        |row| row.get(0),
                    )
                    .optional()?
                } else {
                    signed.cloned()
                };
                default = package.map(|package| ProjectDefault {
                    held: signed == Some(&package),
                    package,
                });
            }
            defaults.insert(project.to_owned(), default);
        }
    }
    Ok(Inputs {
        before,
        uses,
        defaults,
    })
}

fn project_use(row: &Value) -> bool {
    row["owner"] == "entorhinal" && row["user"]["kind"] == "project"
}

impl RegistryStore {
    pub fn catalog_remove_inputs(
        &self,
        next: &InstallSelection,
        membership: Membership<'_>,
    ) -> Result<Inputs, RegistryError> {
        self.read(|conn| inputs(conn, target::read(conn)?, next, membership))
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    op: String,
    request: Request,
    selection: InstallSelection,
    resets: Vec<Reset>,
    uses: Changes,
    set_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_install: Option<crate::catalog_default_install::History>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) automatic_tried: Vec<crate::catalog_auto_updates::Tried>,
}

impl Entry {
    pub(crate) fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        if self.op != OP
            || self.set_at_ms < 0
            || !entorhinal_catalog::is_hex(&self.request.plan_digest, 64)
            || self
                .selection
                .closure
                .iter()
                .any(|pin| pin.name == self.request.package)
            || self
                .resets
                .windows(2)
                .any(|rows| rows[0].project >= rows[1].project)
        {
            return Err(decode_error(serde_json::Error::io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid catalog remove after-image",
            ))));
        }
        InstallPinSet {
            op: target::SET_OP.into(),
            selection: self.selection.clone(),
            edit: None,
            base_pin_digest: None,
            default_install: self.default_install.clone(),
            automatic_audit: vec![],
            automatic_tried: self.automatic_tried.clone(),
        }
        .apply(tx)?;
        for reset in &self.resets {
            if match (&reset.package, &reset.version) {
                (Some(name), Some(version)) => !self.selection.closure.iter().any(|pin| {
                    &pin.name == name
                        && &pin.version == version
                        && pin.role == Some(entorhinal_catalog::record::MemoryRole::Project)
                }),
                (None, None) => false,
                _ => true,
            } {
                return Err(decode_error(serde_json::Error::io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "project reset does not match the install lock",
                ))));
            }
            crate::project_pack::apply_name(
                tx,
                &reset.project,
                reset.package.as_deref(),
                false,
                self.set_at_ms,
                "entorhinal",
            )?;
        }
        self.uses.apply(tx)
    }
}

pub(crate) fn replay(tx: &Transaction<'_>, payload: Value) -> rusqlite::Result<()> {
    // A local journal payload wraps the entry; bytes from the shared log are the bare entry.
    let entry: Entry = serde_json::from_value(payload.get("entry").cloned().unwrap_or(payload))
        .map_err(decode_error)?;
    entry.apply(tx)
}

fn reset_uses(
    conn: &Connection,
    before: &InstallSelection,
    next: &InstallSelection,
    resets: &[Reset],
) -> rusqlite::Result<Changes> {
    let mut changes = Changes::default();
    let mut insert = |package: &str, kind, id: &str, detach| {
        changes.write.push(Row {
            key: RowKey {
                package: package.into(),
                user: User {
                    kind,
                    id: id.into(),
                },
                owner: "entorhinal".into(),
            },
            incarnation: next.incarnation(package).to_owned(),
            detach,
        });
    };
    for reset in resets {
        if let Some(package) = &reset.package {
            insert(package, UserKind::Project, &reset.project, Detach::Auto);
        }
    }
    let mut stmt =
        conn.prepare("SELECT domain, package FROM catalog_kind_default ORDER BY domain")?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    for row in rows {
        let (domain, package) = row?;
        if !before.incarnations.contains_key(&package) && next.incarnations.contains_key(&package) {
            insert(&package, UserKind::Kind, &domain, Detach::Refuse);
        }
    }
    Ok(changes)
}

pub struct Checked<'a> {
    pub request: Request,
    pub key: &'a str,
    pub request_digest: &'a str,
    pub inputs: Inputs,
    pub plan: Plan,
    pub selection: InstallSelection,
    pub membership: Membership<'a>,
}

impl JournalWriter<'_> {
    pub fn catalog_remove_from_all(
        &self,
        checked: Checked<'_>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let mut cached = None;
        let bytes = self.mutation(OP, None, |tx| {
            let mut action = Action {
                seq: None,
                changed: false,
                value: json!({}),
                payload: json!({}),
            };
            cached = crate::hub_store::hub_local_reply(tx, checked.key, checked.request_digest)?;
            if cached.is_some() {
                return Ok(action);
            }
            let old = target::read(tx)?;
            require_root(&old, &checked.request.package)?;
            let mut selection = checked.selection;
            let current = inputs(tx, old, &selection, checked.membership)?;
            if current != checked.inputs {
                return Err(target::stale_confirmation());
            }
            checked.plan.check(Some(&checked.request.plan_digest))?;
            selection.validate_version_lengths()?;
            let op_id = target::stamp_install(&mut selection, &current.before)?;
            let uses = reset_uses(
                tx,
                &current.before,
                &selection,
                &checked.plan.project_resets,
            )?;
            let default_install = crate::catalog_default_install::History::new(
                tx,
                &current.before,
                &selection,
                None,
            )?;
            let automatic_tried =
                crate::catalog_auto_updates::disengaged(tx, &current.before, &selection, now)?;
            let entry = Entry {
                op: OP.into(),
                request: checked.request,
                selection,
                resets: checked.plan.project_resets,
                uses,
                set_at_ms: now,
                default_install,
                automatic_tried,
            };
            let pin_digest = entry.selection.digest()?;
            action.payload = json!({"entry":entry,"op_id":op_id});
            let seq = append(
                tx,
                OP,
                &action.payload,
                "catalog",
                Some(checked.key),
                now,
                self.principal,
            )?;
            entry.apply(tx)?;
            action.changed = true;
            action.seq = Some(seq);
            action.value = json!({"pin_digest":pin_digest});
            let reply = json!({"result":{"generation":seq,"noop":false,"pin_digest":pin_digest}});
            tx.execute(
                "INSERT INTO hub_local_reply(request_key,params_digest,reply) VALUES(?1,?2,?3)",
                params![checked.key, checked.request_digest, reply.to_string()],
            )?;
            Ok(action)
        })?;
        Ok(cached.unwrap_or(bytes))
    }
}
