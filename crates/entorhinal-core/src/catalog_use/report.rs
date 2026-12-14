use std::collections::{BTreeMap, BTreeSet};

use entorhinal_catalog::Kind;
use rusqlite::{params, Connection};
use serde_json::{json, Value};

use super::{
    Changes, Detach, Entry, ReportedUse, Request, Row, RowKey, Stamp, User, UserKind, ENTRY_OP,
};
use crate::{claim_cache::HubClaimContext, JournalWriter, RegistryError, RegistryStore};

#[derive(Clone, Copy)]
pub enum Membership<'a> {
    Local(Option<&'a str>),
    Shared(&'a dyn Fn(i64) -> BTreeSet<String>),
}

impl Membership<'_> {
    pub(crate) fn at(self, conn: &Connection) -> rusqlite::Result<BTreeSet<String>> {
        Ok(match self {
            Self::Local(id) => id.into_iter().map(str::to_owned).collect(),
            Self::Shared(members) => members(conn.query_row(
                "SELECT last_applied_position FROM identity_log_state WHERE id=1",
                [],
                |row| row.get(0),
            )?),
        })
    }
}

pub struct WriteContext<'a> {
    pub membership: Membership<'a>,
    pub claim: Option<&'a HubClaimContext<'a>>,
    pub incarnation: &'a str,
}

fn refusal(code: &str, message: &str, detail: Value) -> RegistryError {
    RegistryError::Domain {
        code: code.into(),
        message: message.into(),
        detail: Some(detail),
    }
}

fn exists(conn: &Connection, user: &User, members: &BTreeSet<String>) -> rusqlite::Result<bool> {
    match user.kind {
        UserKind::Agent => conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
            [&user.id],
            |r| r.get(0),
        ),
        UserKind::Project => conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM project WHERE project_id=?1)",
            [&user.id],
            |r| r.get(0),
        ),
        UserKind::Computer => Ok(members.contains(&user.id)),
        UserKind::Kind => Ok(false),
    }
}

fn resident(conn: &Connection, user: &User, context: &WriteContext<'_>) -> rusqlite::Result<bool> {
    match user.kind {
        UserKind::Agent => {
            if crate::move_store::where_moves(conn, &user.id)?.0.is_some() {
                return Ok(false);
            }
            if let Some(context) = context.claim {
                let view = crate::claim_cache::hub_claim_view(conn, &user.id, context)?;
                return Ok(view.known
                    && !view.claim.stale
                    && !view.claim.integrity_failed
                    && view.status() == "held_here");
            }
            Ok(true)
        }
        UserKind::Computer => Ok(match context.membership {
            Membership::Local(id) => id == Some(user.id.as_str()),
            Membership::Shared(_) => context.claim.is_some_and(|c| c.local_box == user.id),
        }),
        UserKind::Project | UserKind::Kind => Ok(true),
    }
}

/// Only inspect the reporting owner's rows for the users this call can change.
fn held_rows(
    conn: &Connection,
    owner: &str,
    users: &BTreeSet<&User>,
) -> rusqlite::Result<BTreeMap<RowKey, Row>> {
    let mut query = conn.prepare(
        "SELECT package,incarnation,detach FROM catalog_use WHERE user_kind=?1 AND user_id=?2 AND owner=?3",
    )?;
    let mut held = BTreeMap::new();
    for user in users {
        for row in query.query_map(params![user.kind.as_str(), user.id, owner], |r| {
            let detach = serde_json::from_value(json!(r.get::<_, String>(2)?))
                .map_err(super::decode_error)?;
            Ok(Row {
                key: RowKey {
                    package: r.get(0)?,
                    user: (*user).clone(),
                    owner: owner.to_owned(),
                },
                incarnation: r.get(1)?,
                detach,
            })
        })? {
            let row = row?;
            held.insert(row.key.clone(), row);
        }
    }
    Ok(held)
}

fn plan(
    conn: &Connection,
    request: &Request,
    context: &WriteContext<'_>,
) -> Result<Changes, RegistryError> {
    let lock = crate::catalog_install_target::read(conn)?;
    let listed = match request {
        Request::Set { user, .. } | Request::Clear { user, .. } => BTreeSet::from([user]),
        Request::Sync { users, .. } => users.iter().collect(),
    };
    let owner = request.owner();
    let key = |package: &str, user: &User| RowKey {
        package: package.to_owned(),
        user: user.clone(),
        owner: owner.to_owned(),
    };
    let held = held_rows(conn, owner, &listed)?;
    let single;
    let uses = match request {
        Request::Set {
            package,
            incarnation,
            user,
            ..
        }
        | Request::Clear {
            package,
            incarnation,
            user,
            ..
        } => {
            let row = held.get(&key(package, user));
            if matches!(request, Request::Clear { .. })
                && (!lock.incarnations.contains_key(package)
                    || row.is_none_or(|r| r.incarnation != *incarnation))
            {
                return Ok(Changes::default());
            }
            single = [ReportedUse {
                package: package.clone(),
                incarnation: incarnation.clone(),
                user: user.clone(),
            }];
            single.as_slice()
        }
        Request::Sync { uses, .. } => uses.as_slice(),
    };
    let missing: BTreeSet<_> = uses
        .iter()
        .filter(|row| !lock.incarnations.contains_key(&row.package))
        .map(|row| &row.package)
        .collect();
    if !missing.is_empty() {
        return Err(refusal(
            "package_not_installed",
            "some packages are not installed",
            json!({"packages": missing}),
        ));
    }
    let stale: BTreeSet<_> = uses
        .iter()
        .filter_map(|row| {
            let current = &lock.incarnations[&row.package];
            (current != &row.incarnation).then(|| Stamp {
                package: row.package.clone(),
                incarnation: current.clone(),
            })
        })
        .collect();
    if !stale.is_empty() {
        return Err(refusal(
            "use_stale",
            "some uses name an earlier package incarnation",
            json!({"packages": stale}),
        ));
    }

    let users: BTreeSet<_> = request.users().collect();
    let members = context.membership.at(conn)?;
    let mut unknown = Vec::new();
    for user in &users {
        if !exists(conn, user, &members)? {
            unknown.push(*user);
        }
    }
    if !unknown.is_empty() {
        return Err(refusal(
            "user_not_found",
            "some users are not live registry users",
            json!({"users": unknown}),
        ));
    }
    let mut elsewhere = Vec::new();
    for user in &users {
        if (user.kind != UserKind::Agent || request.follows_agent())
            && !resident(conn, user, context)?
        {
            elsewhere.push(*user);
        }
    }
    if !elsewhere.is_empty() {
        return Err(refusal(
            "use_user_not_resident",
            "some users are not resident on this computer",
            json!({"users": elsewhere}),
        ));
    }
    if let Request::Sync { .. } = request {
        let unlisted: BTreeSet<_> = uses
            .iter()
            .map(|row| &row.user)
            .filter(|user| !listed.contains(user))
            .collect();
        if !unlisted.is_empty() {
            return Err(refusal(
                "use_user_unlisted",
                "some uses name a user not listed in the sync",
                json!({"users": unlisted}),
            ));
        }
        if uses.len() > 256 {
            return Err(crate::mutations::domain(
                "use_sync_too_large",
                "a use sync can report at most 256 uses",
            ));
        }
    }

    let personas: BTreeSet<_> = lock
        .closure
        .iter()
        .filter(|p| p.kind == Kind::Persona)
        .map(|p| p.name.as_str())
        .collect();
    let mut persona_users = BTreeMap::new();
    let mut conflicts = BTreeSet::new();
    for row in uses {
        if row.user.kind == UserKind::Agent
            && personas.contains(row.package.as_str())
            && persona_users
                .insert(&row.user, row.package.as_str())
                .is_some_and(|prior| prior != row.package)
        {
            conflicts.insert(&row.user);
        }
    }
    if !conflicts.is_empty() {
        return Err(refusal(
            "use_conflict",
            "some agents name more than one persona",
            json!({"users": conflicts}),
        ));
    }

    if let Request::Clear { package, user, .. } = request {
        return Ok(Changes {
            delete: vec![key(package, user)],
            write: Vec::new(),
        });
    }
    let desired: BTreeMap<_, _> = uses
        .iter()
        .map(|row| {
            let key = key(&row.package, &row.user);
            (
                key.clone(),
                Row {
                    key,
                    incarnation: row.incarnation.clone(),
                    detach: Detach::Auto,
                },
            )
        })
        .collect();
    let seen: BTreeSet<_> = match request {
        Request::Sync { seen, .. } => seen
            .iter()
            .map(|row| (row.package.as_str(), row.incarnation.as_str()))
            .collect(),
        _ => BTreeSet::new(),
    };
    let delete = held
        .iter()
        .filter(|(k, row)| {
            !desired.contains_key(*k)
                && ((owner == "prefrontal"
                    && persona_users.contains_key(&k.user)
                    && personas.contains(k.package.as_str()))
                    || (matches!(request, Request::Sync { .. })
                        && (!lock.incarnations.contains_key(&k.package)
                            || seen.contains(&(k.package.as_str(), row.incarnation.as_str())))))
        })
        .map(|(key, _)| key.clone())
        .collect();
    let write = desired
        .into_iter()
        .filter(|(key, row)| held.get(key) != Some(row))
        .map(|(_, row)| row)
        .collect();
    Ok(Changes { delete, write })
}

impl RegistryStore {
    pub fn catalog_summarize_uses(
        &self,
        packages: &BTreeSet<&str>,
        membership: Membership<'_>,
        limit: usize,
    ) -> Result<UseSummary, RegistryError> {
        self.read(|conn| summarize_uses(conn, packages, membership, limit))
    }

    pub fn catalog_uses_for(
        &self,
        packages: &BTreeSet<&str>,
        membership: Membership<'_>,
    ) -> Result<Vec<Value>, RegistryError> {
        self.read(|conn| counted_uses(conn, packages, membership))
    }

    pub fn catalog_used_by(
        &self,
        package: &str,
        membership: Membership<'_>,
    ) -> Result<Value, RegistryError> {
        let mut users = self.catalog_uses_for(&BTreeSet::from([package]), membership)?;
        for row in &mut users {
            row.as_object_mut()
                .expect("counted use is an object")
                .remove("package");
        }
        Ok(json!({"package":package,"users":users}))
    }
}

pub(crate) fn counted_uses(
    conn: &Connection,
    packages: &BTreeSet<&str>,
    membership: Membership<'_>,
) -> rusqlite::Result<Vec<Value>> {
    let mut users = Vec::new();
    visit_counted_uses(conn, packages, membership, |row| {
        users.push(row);
        Ok(())
    })?;
    Ok(users)
}

pub struct UseSummary {
    pub users: Vec<Value>,
    pub total: usize,
    pub digest: String,
    pub by_package: BTreeMap<String, usize>,
}

pub(crate) fn summarize_uses(
    conn: &Connection,
    packages: &BTreeSet<&str>,
    membership: Membership<'_>,
    limit: usize,
) -> rusqlite::Result<UseSummary> {
    let mut users = Vec::new();
    let mut digest = entorhinal_catalog::jcs::ArrayDigest::default();
    let mut total = 0;
    let mut by_package = BTreeMap::new();
    visit_counted_uses(conn, packages, membership, |row| {
        digest
            .push(&row)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        total += 1;
        let package = row["package"].as_str().expect("counted package");
        *by_package.entry(package.to_owned()).or_default() += 1;
        if users.len() < limit {
            users.push(row);
        }
        Ok(())
    })?;
    Ok(UseSummary {
        users,
        total,
        digest: digest.finish(),
        by_package,
    })
}

fn visit_counted_uses(
    conn: &Connection,
    packages: &BTreeSet<&str>,
    membership: Membership<'_>,
    mut visit: impl FnMut(Value) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    if packages.is_empty() {
        return Ok(());
    }
    let members = membership.at(conn)?;
    let mut query = conn.prepare(
        "SELECT user_kind,user_id,owner,detach FROM catalog_use WHERE package=?1 ORDER BY user_kind,user_id,owner",
    )?;
    for package in packages {
        let rows = query.query_map([package], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
        for row in rows {
            let (kind, id, owner, detach) = row?;
            if kind != "computer" || members.contains(&id) {
                visit(
                    json!({"package":package,"user":{"kind":kind,"id":id},"owner":owner,"detach":detach}),
                )?;
            }
        }
    }
    Ok(())
}

impl JournalWriter<'_> {
    pub fn catalog_report_uses(
        &self,
        request: Request,
        request_key: &str,
        digest: &str,
        context: WriteContext<'_>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let mut cached = None;
        let body = self.mutation(ENTRY_OP, None, |tx| {
            let value = json!({"incarnation":context.incarnation});
            let mut action = crate::mutations::Action { changed: false, seq: None, value, payload: json!({}) };
            cached = crate::hub_store::hub_local_reply(tx, request_key, digest)?;
            if cached.is_some() {
                return Ok(action);
            }

            let entry = Entry { op: ENTRY_OP.into(), changes: plan(tx, &request, &context)?, request };
            if !entry.changes.is_empty() {
                action.payload = json!({"entry":entry});
                action.seq = Some(crate::mutations::append(tx, ENTRY_OP, &action.payload, "catalog", None, now, self.principal)?);
                entry.apply(tx)?;
                action.changed = true;
            }

            // Planning a shared write rolls back row changes and this receipt.
            // Applying the appended entry saves the final reply instead. A
            // noop never appends, so the receipt must commit here.
            let generation: i64 = tx.query_row("SELECT COALESCE(MAX(seq),0) FROM registry_journal", [], |r| r.get(0))?;
            let reply = json!({"result":{"generation":generation,"incarnation":context.incarnation,"noop":!action.changed}});
            tx.execute("INSERT INTO hub_local_reply(request_key,params_digest,reply) VALUES(?1,?2,?3)", params![request_key, digest, reply.to_string()])?;
            Ok(action)
        })?;
        Ok(cached.unwrap_or(body))
    }
}
