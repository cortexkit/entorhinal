use std::collections::BTreeMap;

use super::*;

pub(super) const HUB_ADDED_LIMIT: usize = 50;

type Names = BTreeMap<String, String>;

pub(super) fn combined_names(fallback: &Names, branch: &Names) -> Names {
    let mut names = fallback.clone();
    names.extend(branch.iter().map(|(id, name)| (id.clone(), name.clone())));
    names
}

pub(super) fn hub_added(
    target: &[RetainedEntry],
    prefix: usize,
    names: &Names,
) -> Result<(States, Value), HandlerError> {
    let mut state = States::default();
    let mut before_split = None;
    let mut items = Vec::new();
    // The verified journal holds the plaintext used during replay, including
    // entries encrypted with fleet keys that may have since been rotated out.
    for (index, entry) in target
        .iter()
        .take(prefix.saturating_add(HUB_ADDED_LIMIT))
        .enumerate()
    {
        if index == prefix {
            before_split = Some(state.clone());
        }
        let parsed = UnverifiedRecord::parse(LOG_KEY, &entry.bytes)?;
        let header = parsed.header();
        let body = entry
            .body
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(crate::invalid_params)?;
        let body = body
            .as_ref()
            .or_else(|| parsed.unsealed())
            .unwrap_or(&Value::Null);
        let mut item = state.observe(&header.kind, &header.writer, body, names);
        if index >= prefix {
            item["position"] = json!(index as u64 + 1);
            item["entry_id"] = json!(header.entry_id);
            item["op"] = json!(header.kind);
            item["writer"] = json!(header.writer);
            item["writer_name"] = json!(names.get(&header.writer));
            items.push(item);
        }
    }
    let total = target.len().saturating_sub(prefix) as u64;
    let more = total.saturating_sub(items.len() as u64);
    Ok((
        before_split.unwrap_or(state),
        json!({"total":total,"more":more,"items":items}),
    ))
}

#[derive(Clone, Default)]
pub(super) struct States {
    projects: BTreeMap<String, Option<String>>,
    workspaces: BTreeMap<String, Option<String>>,
    fonsos: BTreeMap<String, Option<String>>,
    computers: Names,
}

fn rows(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

fn description(kind: &str, id: &str, name: Option<&str>, action: &str) -> Value {
    json!({"subject":{"kind":kind,"id":id,"name":name},"action":action})
}

fn upsert(
    state: &mut BTreeMap<String, Option<String>>,
    kind: &str,
    id: &str,
    name: Option<&str>,
    action: Option<&str>,
) -> Value {
    let before = state.insert(id.to_owned(), name.map(str::to_owned));
    let action = action.unwrap_or(match before {
        None => "added",
        Some(ref old) if old.as_deref() != name => "renamed",
        Some(_) => "changed",
    });
    description(kind, id, name, action)
}

fn table(
    state: &mut BTreeMap<String, Option<String>>,
    kind: &str,
    column: &str,
    change: &Value,
) -> Option<Value> {
    let mut first = None;
    for row in rows(&change["delete"]) {
        if let Some(id) = row[column].as_str() {
            let name = state.remove(id).flatten();
            first.get_or_insert_with(|| description(kind, id, name.as_deref(), "removed"));
        }
    }
    // Older snapshot parts carry table changes; newer snapshots carry whole rows.
    for row in rows(change).chain(rows(&change["upsert"])) {
        if let Some(id) = row[column].as_str() {
            let item = upsert(state, kind, id, row["name"].as_str(), None);
            first.get_or_insert(item);
        }
    }
    first
}

impl States {
    pub(super) fn observe(
        &mut self,
        kind: &str,
        writer: &str,
        body: &Value,
        names: &Names,
    ) -> Value {
        let project = table(
            &mut self.projects,
            "project",
            "project_id",
            &body["tables"]["project"],
        );
        let workspace = table(
            &mut self.workspaces,
            "workspace",
            "workspace_id",
            &body["tables"]["workspace"],
        );
        let mut fonso = None;
        for agent in rows(&body["agents"])
            .chain(rows(&body["tables"]["agent"]))
            .chain(std::iter::once(body).filter(|_| kind.starts_with("agent.")))
        {
            if let Some(id) = agent["agent_id"].as_str() {
                let action = match agent["op"].as_str() {
                    Some("agent.dispose") => Some("retired"),
                    Some("agent.merge") => Some("merged"),
                    Some("agent.rename") => Some("renamed"),
                    _ => None,
                };
                let name = agent["row"]["name"]
                    .as_str()
                    .or_else(|| agent["name"].as_str());
                let item = upsert(&mut self.fonsos, "fonso", id, name, action);
                fonso.get_or_insert(item);
            }
        }

        let name_row = body.get("member_name").unwrap_or(body);
        if let Some(display) = name_row["display_name"]
            .as_str()
            .filter(|_| kind == "member.set_name" || body.get("member_name").is_some())
        {
            let before = self.computers.insert(writer.to_owned(), display.to_owned());
            if kind == "member.set_name" {
                let action = if before.is_some_and(|prior| prior != display) {
                    "renamed"
                } else {
                    "changed"
                };
                return description("computer", writer, Some(display), action);
            }
        }
        if kind.starts_with("member.")
            || matches!(
                kind,
                "member_box" | "folder_presence" | "folder_presence.set"
            )
        {
            let id = body["box_id"]
                .as_str()
                .or_else(|| body["machine"].as_str())
                .unwrap_or(writer);
            let action = match kind {
                "member.admitted" => "added",
                "member.removed" => "removed",
                _ => "changed",
            };
            let name = self
                .computers
                .get(id)
                .or_else(|| names.get(id))
                .map(String::as_str);
            return description("computer", id, name, action);
        }

        let (primary, secondary) = if kind.starts_with("workspace.") {
            (workspace, project)
        } else {
            (project, workspace)
        };
        primary
            .or(secondary)
            .or(fonso)
            .unwrap_or_else(|| self.related(kind, body))
    }

    fn related(&self, kind: &str, body: &Value) -> Value {
        // An install edit can affect more than one package. Show the first
        // removal, addition or update recorded by the operator's edit.
        for (pointer, action) in [
            ("/edit/remove/0", "removed"),
            ("/edit/add/0/name", "added"),
            ("/edit/update/name", "changed"),
        ] {
            if let Some(package) = body.pointer(pointer).and_then(Value::as_str) {
                return description("package", package, Some(package), action);
            }
        }
        if let Some(package) = body
            .pointer("/request/package")
            .and_then(Value::as_str)
            .or_else(|| body["package"].as_str())
        {
            let action = if matches!(kind, "catalog.remove" | "catalog.remove_from_all") {
                "removed"
            } else {
                "changed"
            };
            return description("package", package, Some(package), action);
        }
        let related = body["tables"]
            .as_object()
            .into_iter()
            .flat_map(|tables| tables.values())
            .flat_map(|table| rows(&table["upsert"]).chain(rows(&table["delete"])));
        for row in std::iter::once(body).chain(related) {
            for (kind, column, names) in [
                ("project", "project_id", &self.projects),
                ("workspace", "workspace_id", &self.workspaces),
                ("fonso", "agent_id", &self.fonsos),
            ] {
                if let Some(id) = row[column].as_str() {
                    return description(
                        kind,
                        id,
                        names.get(id).and_then(Option::as_deref),
                        "changed",
                    );
                }
            }
        }
        description("setting", kind, None, "changed")
    }
}
