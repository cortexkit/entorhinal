//! Request checks, prompt text and saved replies for registering many projects
//! after one confirmation.
//!
//! The batch has no journal operation of its own. Each workspace and project is
//! an ordinary `create_workspace` or `register` write with a request key derived
//! here, so a retry of an interrupted batch finds the entries it already wrote.

use std::collections::BTreeSet;

use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    agent::OPERATOR_SUMMARY_LIMIT,
    mutations::{domain, validate_workspace_id},
    prompt_text::{escape_prefix, quote_path, quote_verbatim},
    shared_entry, CreateWorkspaceRequest, RegisterRequest, RegistryError, RegistryStore,
};

pub const OP: &str = "project.register_many";
/// Largest number of projects, and separately of new workspaces, in one batch.
pub const ENTRY_LIMIT: usize = 200;
pub const REQUEST_KEY_LIMIT: usize = 200;
/// Longest name shown in the prompt before it is cut, so one long name cannot
/// hide the others.
const PROMPT_NAME_LIMIT: usize = 40;

/// Replies of finished batches. Folder results describe this computer, so the
/// table is neither rebuilt from the journal nor sent to other computers.
pub(crate) const V70_REGISTER_MANY_RECEIPTS: &str = "
    CREATE TABLE register_many_receipt (
        request_key TEXT PRIMARY KEY,
        request_digest TEXT NOT NULL,
        response_json TEXT NOT NULL,
        created_at INTEGER NOT NULL
    );
";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewWorkspace {
    pub workspace_id: String,
    pub name: String,
}

/// The fields of [`RegisterRequest`] except `requestKey`, which the batch
/// derives for each entry.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectEntry {
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub domain: Option<String>,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default)]
    pub derived_root_parents: Vec<String>,
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegisterManyRequest {
    pub request_key: String,
    #[serde(default)]
    pub new_workspaces: Vec<NewWorkspace>,
    pub projects: Vec<ProjectEntry>,
}

/// A request that passed the checks made before prompting.
#[derive(Clone, Debug)]
pub struct RegisterMany {
    request: RegisterManyRequest,
    digest: String,
    entry_prefix: String,
}

/// The ID the registry would store. An unusable ID keeps its trimmed text, and
/// the entry's own write refuses it.
fn normal_workspace_id(raw: &str) -> String {
    validate_workspace_id(raw).unwrap_or_else(|_| raw.trim().to_owned())
}

fn count(n: usize, noun: &str) -> String {
    format!("{n} {noun}{}", if n == 1 { "" } else { "s" })
}

fn listed(labels: &[String], kept: usize) -> String {
    let kept = kept.min(labels.len());
    if kept == 0 {
        return String::new();
    }
    let more = match labels.len() - kept {
        0 => String::new(),
        rest => format!(" and {rest} more"),
    };
    format!(" ({}{more})", labels[..kept].join(", "))
}

fn short_name(name: &str) -> String {
    if name.chars().count() <= PROMPT_NAME_LIMIT {
        quote_verbatim(name)
    } else {
        // Cut before quoting, so an escape is never split.
        let cut = escape_prefix(name, PROMPT_NAME_LIMIT - 1);
        format!("\"{}…\"", cut.replace('"', "\\\""))
    }
}

impl RegisterMany {
    pub fn check(mut request: RegisterManyRequest) -> Result<Self, RegistryError> {
        let invalid = |message: String| Err(domain("invalid_params", message));
        request.request_key = request.request_key.trim().to_owned();
        if request.request_key.is_empty() {
            return invalid("requestKey must not be empty".into());
        }
        if request.request_key.chars().count() > REQUEST_KEY_LIMIT {
            return invalid(format!(
                "requestKey must be at most {REQUEST_KEY_LIMIT} characters"
            ));
        }
        if request.projects.is_empty() {
            return invalid("projects must not be empty".into());
        }
        for (field, len) in [
            ("projects", request.projects.len()),
            ("newWorkspaces", request.new_workspaces.len()),
        ] {
            if len > ENTRY_LIMIT {
                return invalid(format!("{field} must have at most {ENTRY_LIMIT} entries"));
            }
        }
        let mut ids = BTreeSet::new();
        for workspace in &mut request.new_workspaces {
            workspace.workspace_id = normal_workspace_id(&workspace.workspace_id);
            workspace.name = workspace.name.trim().to_owned();
            if !ids.insert(workspace.workspace_id.clone()) {
                return invalid(format!(
                    "newWorkspaces names {} more than once",
                    quote_verbatim(&workspace.workspace_id)
                ));
            }
        }
        for project in &mut request.projects {
            project.workspace_id = project.workspace_id.as_deref().map(normal_workspace_id);
        }
        let digest = blake3::hash(&shared_entry::canonical_bytes(&request))
            .to_hex()
            .to_string();
        // Include the arguments: after an interrupted batch, the same key with
        // different entries must not receive the replies of the earlier entries.
        let prefix = blake3::hash(&shared_entry::canonical_bytes(&json!([
            request.request_key,
            digest
        ])))
        .to_hex();
        Ok(Self {
            entry_prefix: format!("register_many:{}", &prefix[..16]),
            request,
            digest,
        })
    }

    pub fn request_key(&self) -> &str {
        &self.request.request_key
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// New workspaces in request order, each with its derived request key.
    pub fn workspaces(&self) -> impl Iterator<Item = (CreateWorkspaceRequest, String)> + '_ {
        self.request
            .new_workspaces
            .iter()
            .enumerate()
            .map(|(i, workspace)| {
                (
                    CreateWorkspaceRequest {
                        workspace_id: workspace.workspace_id.clone(),
                        name: workspace.name.clone(),
                    },
                    format!("{}:ws:{i:03}", self.entry_prefix),
                )
            })
    }

    /// Registrations in request order, each with its derived request key.
    pub fn projects(&self) -> impl Iterator<Item = RegisterRequest> + '_ {
        self.request.projects.iter().enumerate().map(|(i, entry)| {
            let ProjectEntry {
                label,
                project_id,
                name,
                domain,
                workspace_id,
                roots,
                derived_root_parents,
                actor,
            } = entry.clone();
            RegisterRequest {
                label,
                project_id,
                name,
                domain,
                workspace_id,
                roots,
                derived_root_parents,
                request_key: Some(format!("{}:pj:{i:03}", self.entry_prefix)),
                actor,
            }
        })
    }

    /// One prompt for the whole batch. Name every project with its folders if
    /// that fits, otherwise as many names as fit, otherwise only the counts.
    pub fn summary(&self, suffix: &str) -> Result<String, RegistryError> {
        let projects = &self.request.projects;
        let workspaces: Vec<_> = self
            .request
            .new_workspaces
            .iter()
            .map(|workspace| short_name(&workspace.name))
            .collect();
        // Registration also approves folders, so the prompt says so, as it does
        // for a single project.
        let action = if projects.iter().any(|project| !project.roots.is_empty()) {
            "Register and approve"
        } else {
            "Register"
        };
        let render = |labels: &[String], kept: usize| {
            let mut text = format!(
                "{action} {}{}",
                count(projects.len(), "project"),
                listed(labels, kept)
            );
            if !workspaces.is_empty() {
                text.push_str(&format!(
                    " and create {}{}",
                    count(workspaces.len(), "workspace"),
                    listed(&workspaces, kept)
                ));
            }
            text.push_str(suffix);
            text
        };
        let fits = |text: &String| text.chars().count() <= OPERATOR_SUMMARY_LIMIT;
        let names: Vec<_> = projects.iter().map(|p| short_name(&p.name)).collect();
        let with_folders: Vec<_> = projects
            .iter()
            .zip(&names)
            .map(|(project, name)| {
                let folders: Vec<_> = project.roots.iter().map(|root| quote_path(root)).collect();
                if folders.is_empty() {
                    name.clone()
                } else {
                    format!("{name} at {}", folders.join(", "))
                }
            })
            .collect();
        let most = names.len().max(workspaces.len());
        std::iter::once(render(&with_folders, most))
            .chain((0..=most).rev().map(|kept| render(&names, kept)))
            .find(fits)
            .ok_or_else(|| {
                domain(
                    "operator_summary_too_long",
                    "the batch does not fit in one presence prompt",
                )
            })
    }
}

impl RegistryStore {
    /// The saved reply of a finished batch, byte for byte. The same key with
    /// different arguments refuses.
    pub fn register_many_receipt(
        &self,
        request: &RegisterMany,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let saved = self.read(|conn| {
            conn.query_row(
                "SELECT request_digest,response_json FROM register_many_receipt WHERE request_key=?1",
                [request.request_key()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
        })?;
        match saved {
            Some((digest, _)) if digest != request.digest => Err(domain(
                "request_key_reused",
                "requestKey was already used for a different batch",
            )),
            Some((_, response)) => Ok(Some(response.into_bytes())),
            None => Ok(None),
        }
    }

    pub fn save_register_many_receipt(
        &self,
        request: &RegisterMany,
        response: &str,
        now: i64,
    ) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO register_many_receipt(request_key,request_digest,response_json,created_at)
                     VALUES(?1,?2,?3,?4)",
                    params![request.request_key(), request.digest, response, now],
                )?;
                Ok(())
            })
            .map_err(RegistryError::Store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::Fixture;
    use serde_json::Value;

    fn check(value: Value) -> Result<RegisterMany, RegistryError> {
        RegisterMany::check(serde_json::from_value(value).unwrap())
    }

    fn code(result: Result<impl Sized, RegistryError>) -> String {
        match result.err().expect("a refusal") {
            RegistryError::Domain { code, .. } => code,
            error => panic!("{error}"),
        }
    }

    #[test]
    fn register_many_bounds_refuse_before_any_write() {
        let project = json!({"name":"alpha"});
        let workspace = |id: String| json!({"workspaceId":id,"name":"Work"});
        for (label, value) in [
            (
                "blank key",
                json!({"requestKey":" \t","projects":[project]}),
            ),
            (
                "long key",
                json!({"requestKey":"k".repeat(201),"projects":[project]}),
            ),
            ("no projects", json!({"requestKey":"k","projects":[]})),
            (
                "too many projects",
                json!({"requestKey":"k","projects":vec![project.clone();201]}),
            ),
            (
                "too many workspaces",
                json!({"requestKey":"k","projects":[project],"newWorkspaces":(0..201).map(|i| workspace(format!("w{i}"))).collect::<Vec<_>>()}),
            ),
            (
                "duplicate workspace after trimming",
                json!({"requestKey":"k","projects":[project],"newWorkspaces":[workspace("w".into()),workspace(" w ".into())]}),
            ),
        ] {
            assert_eq!(code(check(value)), "invalid_params", "{label}");
        }
        let largest = json!({"requestKey":"k".repeat(200),"projects":vec![project;200],
            "newWorkspaces":(0..200).map(|i| workspace(format!("w{i}"))).collect::<Vec<_>>()});
        check(largest).unwrap();
        for unknown in [
            json!({"requestKey":"k","projects":[{"name":"a","requestKey":"inner"}]}),
            json!({"requestKey":"k","projects":[{"name":"a"}],"extra":1}),
        ] {
            assert!(serde_json::from_value::<RegisterManyRequest>(unknown).is_err());
        }
    }

    #[test]
    fn register_many_keys_and_digest_follow_the_normalized_request() {
        let request = json!({"requestKey":" import ","newWorkspaces":[{"workspaceId":" w ","name":" Work "}],"projects":[{"name":"a"},{"name":"b","workspaceId":"w "}]});
        let first = check(request).unwrap();
        let same = check(json!({"projects":[{"name":"a","roots":[]},{"workspaceId":"w","name":"b"}],"newWorkspaces":[{"name":"Work","workspaceId":"w"}],"requestKey":"import"})).unwrap();
        assert_eq!(first.request_key(), "import");
        assert_eq!(first.digest(), same.digest());
        let keys = |batch: &RegisterMany| -> Vec<String> {
            batch
                .workspaces()
                .map(|(_, key)| key)
                .chain(batch.projects().map(|project| project.request_key.unwrap()))
                .collect()
        };
        assert_eq!(keys(&first), keys(&same));
        assert_eq!(keys(&first).iter().collect::<BTreeSet<_>>().len(), 3);
        assert!(keys(&first)[0].starts_with("register_many:"));
        assert!(keys(&first)[0].ends_with(":ws:000"));
        assert!(keys(&first)[2].ends_with(":pj:001"));

        let changed =
            check(json!({"requestKey":"import","projects":[{"name":"other"},{"name":"b"}]}))
                .unwrap();
        assert_ne!(first.digest(), changed.digest());
        assert_ne!(keys(&first)[1], keys(&changed)[0]);
    }

    #[test]
    fn register_many_summary_shows_folders_then_names_then_counts() {
        let batch = check(
            json!({"requestKey":"k","newWorkspaces":[{"workspaceId":"w","name":"work"}],
            "projects":[{"name":"alpha","roots":["/w/alpha"]},{"name":"beta"}]}),
        )
        .unwrap();
        assert_eq!(
            batch.summary("").unwrap(),
            r#"Register and approve 2 projects ("alpha" at "/w/alpha", "beta") and create 1 workspace ("work")"#
        );
        let long = format!("/{}", "x".repeat(200));
        let batch = check(json!({"requestKey":"k","projects":[{"name":"alpha","roots":[long]}]}));
        assert_eq!(
            batch.unwrap().summary("; on ‹A›").unwrap(),
            r#"Register and approve 1 project ("alpha"); on ‹A›"#
        );
        let many = check(json!({"requestKey":"k","projects":(0..200).map(|i| json!({"name":format!("project-{i:03}")})).collect::<Vec<_>>()})).unwrap();
        let summary = many.summary("").unwrap();
        assert!(summary.chars().count() <= OPERATOR_SUMMARY_LIMIT);
        assert!(summary.starts_with(r#"Register 200 projects ("project-000", "#));
        assert!(summary.ends_with(" more)"), "{summary}");
        let suffix = "s".repeat(OPERATOR_SUMMARY_LIMIT - "Register 200 projects".len());
        assert_eq!(
            many.summary(&suffix).unwrap(),
            format!("Register 200 projects{suffix}")
        );
        assert_eq!(
            code(many.summary(&format!("{suffix}s"))),
            "operator_summary_too_long"
        );
        let cut = check(json!({"requestKey":"k","projects":[{"name":"n\"".repeat(100)}]})).unwrap();
        assert!(cut.summary("").unwrap().ends_with("…\")"));
    }

    #[test]
    fn prompt_text_register_many_escapes_names() {
        crate::prompt_text::fixtures::assert_prompt(
            r#"Register 1 project ("Sample Name") and create 1 workspace ("Sample Name")"#,
            |name| {
                // The trimmed names keep their inner invisible characters.
                check(json!({"requestKey":"k","newWorkspaces":[{"workspaceId":"w","name":name}],"projects":[{"name":name}]}))
                    .unwrap()
                    .summary("")
                    .unwrap()
            },
        );
    }

    #[test]
    fn register_many_receipt_returns_exact_bytes_and_refuses_reuse() {
        let f = Fixture::new("register-many-receipt");
        let batch = check(json!({"requestKey":"k","projects":[{"name":"a"}]})).unwrap();
        assert_eq!(f.store.register_many_receipt(&batch).unwrap(), None);
        let body = "{\"result\": {\"z\":1,\"a\":2}}";
        f.store.save_register_many_receipt(&batch, body, 7).unwrap();
        assert_eq!(
            f.store.register_many_receipt(&batch).unwrap().unwrap(),
            body.as_bytes()
        );
        let other = check(json!({"requestKey":"k","projects":[{"name":"b"}]})).unwrap();
        assert_eq!(
            code(f.store.register_many_receipt(&other)),
            "request_key_reused"
        );
        // Receipts describe this computer and survive a rebuild from the journal.
        f.store.rebuild().unwrap();
        assert!(f.store.register_many_receipt(&batch).unwrap().is_some());
        assert!(!crate::derived_tables::DERIVED_TABLES.contains(&"register_many_receipt"));
    }

    #[test]
    fn create_workspace_keyed_replays_its_reply() {
        let f = Fixture::new("create-workspace-keyed");
        let create = |key: Option<&str>| {
            f.store.with_principal("direct").create_workspace_keyed_at(
                CreateWorkspaceRequest {
                    workspace_id: "w".into(),
                    name: "Work".into(),
                },
                key,
                7,
            )
        };
        let first = create(Some("k")).unwrap();
        let generation = f.store.generation().unwrap();
        assert_eq!(create(Some("k")).unwrap(), first);
        assert_eq!(f.store.generation().unwrap(), generation);
        assert_eq!(code(create(Some("other"))), "workspace_exists");
        assert_eq!(code(create(None)), "workspace_exists");
        assert!(f.store.verify().unwrap().ok);
    }
}
