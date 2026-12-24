//! The operator-confirmed project domain used to select memory defaults.
use crate::{
    agent::{AgentPrecheck, PlacementConfirmation},
    mutations::{append, domain, Action},
    JournalWriter, RegistryError, RegistryStore,
};
use entorhinal_catalog::names;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) const V13_MEMORY_CONTEXT: &str = r#"
ALTER TABLE project ADD COLUMN domain TEXT NULL;
CREATE TABLE workspace_document (
 workspace_id TEXT NOT NULL REFERENCES workspace(workspace_id) ON DELETE CASCADE,
 revision INTEGER NOT NULL CHECK(revision > 0),
 charter TEXT NOT NULL, document TEXT NOT NULL, sha256 TEXT NOT NULL,
 accepted_at_ms INTEGER NOT NULL, accepted_via TEXT NOT NULL,
 PRIMARY KEY(workspace_id,revision)
);
"#;
pub(crate) const V60_DROP_WORKSPACE_DOCUMENT: &str = "DROP TABLE workspace_document;";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SetProjectDomainRequest {
    pub project_id: String,
    #[serde(deserialize_with = "required_domain")]
    pub domain: Option<String>,
    pub request_key: String,
}

fn required_domain<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(de)
}

pub(crate) fn validate_domain(value: Option<&str>) -> Result<(), RegistryError> {
    if value.is_some_and(|value| !names::map_name(value).is_ok_and(|name| name.canonical == value))
    {
        return Err(domain(
            "invalid_domain",
            "domain must be a canonical catalog package name (@scope/name)",
        ));
    }
    Ok(())
}
fn key(value: &str) -> Result<(), RegistryError> {
    if value.is_empty() {
        return Err(domain(
            "request_key_required",
            "request_key must not be empty",
        ));
    }
    Ok(())
}
fn summary(text: String) -> Result<String, RegistryError> {
    if text.chars().count() > crate::agent::OPERATOR_SUMMARY_LIMIT {
        return Err(domain(
            "operator_summary_too_long",
            "shorten the project or workspace name to fit the operator prompt",
        ));
    }
    Ok(text)
}
pub(crate) fn domain_summary(name: &str, value: Option<&str>) -> Result<String, RegistryError> {
    use crate::prompt_text::escape_untrusted as escape;
    summary(format!(
        "set domain of project {} to {}",
        escape(name),
        escape(value.unwrap_or("unset"))
    ))
}

#[test]
fn prompt_text_project_domain_escapes_project_name() {
    crate::prompt_text::fixtures::assert_prompt(
        "set domain of project Sample Name to unset",
        |name| domain_summary(name, None).unwrap(),
    );
}
/// Return the prompt text for a domain write and the project's current domain.
fn plan_domain(
    conn: &Connection,
    req: &SetProjectDomainRequest,
) -> Result<(String, Option<String>), RegistryError> {
    key(&req.request_key)?;
    validate_domain(req.domain.as_deref())?;
    let (name, current): (String, Option<String>) = conn
        .query_row(
            "SELECT name,domain FROM project WHERE project_id=?1",
            [&req.project_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| domain("project_unknown", &req.project_id))?;
    Ok((domain_summary(&name, req.domain.as_deref())?, current))
}

impl RegistryStore {
    pub(crate) fn precheck_domain_confirmation(
        &self,
        params: Value,
    ) -> Result<AgentPrecheck, RegistryError> {
        let req: SetProjectDomainRequest =
            serde_json::from_value(params).map_err(|e| domain("invalid_request", e.to_string()))?;
        if let Some(bytes) =
            self.shared_request_cache("project.set_domain", Some(&req.request_key))?
        {
            return Ok(AgentPrecheck::Cached(bytes));
        }
        let (summary, prior_domain) = self.read(|c| Ok(plan_domain(c, &req)))??;
        Ok(AgentPrecheck::Domain {
            summary,
            prior_domain,
        })
    }
}
impl JournalWriter<'_> {
    /// Writes from the operator, on this computer or a paired phone, need an
    /// approval of this exact text, given while the project still had the
    /// domain now stored.
    fn approve_domain(&self, text: &str, current: Option<&str>) -> Result<(), RegistryError> {
        if !matches!(self.principal, "direct" | "reserved:callosum") {
            return Ok(());
        }
        let message = match &self.confirmation {
            PlacementConfirmation::Approved(a) if a.approves_domain(text, current) => return Ok(()),
            PlacementConfirmation::Approved(a) if a.approves(text) => {
                "the project's domain changed while the prompt was open"
            }
            _ => "operator approval is missing or the approved summary changed",
        };
        Err(domain("operator_approval_stale", message))
    }
    pub fn set_project_domain_at(
        &self,
        req: SetProjectDomainRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.write_project_domain(req, now, false)
    }

    /// Record one row of a presence-confirmed kind seed. An intervening kind
    /// change must win, including when it lands after the batch was approved.
    pub fn seed_project_domain_at(
        &self,
        req: SetProjectDomainRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        if self.principal != "direct" || req.domain.is_none() {
            return Err(domain(
                "write_not_permitted",
                "kind seed requires a Direct set",
            ));
        }
        self.write_project_domain(req, now, true)
    }

    fn write_project_domain(
        &self,
        req: SetProjectDomainRequest,
        now: i64,
        seed: bool,
    ) -> Result<Vec<u8>, RegistryError> {
        self.mutation("project.set_domain", Some(&req.request_key), |tx| {
            if seed {
                key(&req.request_key)?;
                validate_domain(req.domain.as_deref())?;
                let current: Option<String> = tx
                    .query_row(
                        "SELECT domain FROM project WHERE project_id=?1",
                        [&req.project_id],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or_else(|| domain("project_unknown", &req.project_id))?;
                if current.is_some() {
                    return Err(domain("domain_already_set", "project already has a kind"));
                }
            } else {
                let (text, current) = plan_domain(tx, &req)?;
                self.approve_domain(&text, current.as_deref())?;
            }
            let seq = append(
                tx,
                "project.set_domain",
                &json!(req),
                "operator",
                Some(&req.request_key),
                now,
                self.principal,
            )?;
            tx.execute(
                "UPDATE project SET domain=?1,updated_at=?2 WHERE project_id=?3",
                params![req.domain, now, req.project_id],
            )?;
            Ok(Action {
                changed: true,
                seq: Some(seq),
                value: json!({"project_id":req.project_id,"domain":req.domain}),
                payload: json!(req),
            })
        })
    }
}

#[cfg(test)]
#[path = "memory_tests.rs"]
mod tests;
