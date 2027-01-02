use entorhinal_core::{
    agent::AgentPrecheck, record_creation::Creation, RegisterRequest, RegistryStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use subc_protocol::{scope::FederatedPeerClass, Principal};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::{timeout_at, Instant};

use crate::{
    invalid_params, phone_question::PhoneQuestion, HandlerError, ProjectsHandler, RouteAdmission,
};

pub(super) use entorhinal_core::record_creation::WORKSPACE;
pub(super) const ASSIGN: &str = "assign_workspace";
pub(super) const MOVE_PREVIEW: &str = "project.move_preview";

pub(super) fn phone(admission: &RouteAdmission) -> bool {
    admission
        .paired_peer()
        .is_some_and(|peer| peer.peer_class == FederatedPeerClass::Phone)
}

pub(super) fn admit_workspace(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if (admission.principal == Some(Principal::Direct) && admission.is_unscoped_local())
        || (admission.flow_id.is_none()
            && admission.claim_scope().is_none()
            && (phone(admission) || admission.paired_app_device().is_some()))
    {
        return Ok(());
    }
    Err(HandlerError::new(
        "write_not_permitted",
        "creating a workspace requires a local operator or paired desktop or phone",
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NewWorkspace {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WorkspaceRequest {
    name: String,
    request_key: String,
}

#[derive(Default)]
pub(super) struct PhoneCreationKeys(Mutex<HashMap<String, Weak<AsyncMutex<()>>>>);

impl PhoneCreationKeys {
    async fn acquire(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<OwnedMutexGuard<()>, HandlerError> {
        let lock = {
            let mut active = self.0.lock().unwrap();
            active.retain(|_, lock| lock.strong_count() > 0);
            if let Some(lock) = active.get(key).and_then(Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(AsyncMutex::new(()));
                active.insert(key.to_owned(), Arc::downgrade(&lock));
                lock
            }
        };
        timeout_at(deadline, lock.lock_owned()).await.map_err(|_| {
            HandlerError::new("operator_declined", "the earlier request has not finished")
        })
    }
}

fn normalize_phone(method: &str, params: &mut Value) -> Result<(), HandlerError> {
    fn trim(params: &mut Value, field: &str) {
        if let Some(value) = params[field].as_str() {
            params[field] = json!(value.trim());
        }
    }
    if method == ASSIGN {
        if params["requestKey"]
            .as_str()
            .is_none_or(|key| key.trim().is_empty())
        {
            return Err(HandlerError::new(
                "invalid_params",
                "requestKey must not be empty",
            ));
        }
        return Ok(());
    }
    trim(params, "name");
    if method == WORKSPACE {
        return Ok(());
    }
    if ["roots", "derivedRootParents"].iter().any(|field| {
        params[*field]
            .as_array()
            .is_some_and(|roots| !roots.is_empty())
    }) {
        return Err(HandlerError::new(
            "write_not_permitted",
            "a phone can only register a project without folders",
        ));
    }
    trim(params, "workspaceId");
    let workspace = params
        .as_object_mut()
        .and_then(|object| object.remove("workspace"));
    let domain = params.get("domain").cloned();
    // Include the defaults in well-formed register input. A malformed field
    // must not mask a conflict with an already used key; decode it after replay.
    if let Ok(request) = serde_json::from_value::<RegisterRequest>(params.clone()) {
        *params = json!(request);
    }
    if let Some(domain) = domain {
        params["domain"] = domain;
    }
    if let Some(mut workspace) = workspace {
        trim(&mut workspace, "name");
        params["workspace"] = workspace;
    }
    Ok(())
}

pub(super) fn assignment_question(name: &str, workspace: &str, computer: &str) -> PhoneQuestion {
    PhoneQuestion::new(
        "ask_move_project_to_workspace",
        "Move project {name} into the workspace {workspace} on {computer}?",
        &[
            ("name", name),
            ("workspace", workspace),
            ("computer", computer),
        ],
    )
}

pub(super) fn assignment_phone_question(
    plan: &entorhinal_core::WorkspaceAssignmentPlan,
    computer: &str,
) -> PhoneQuestion {
    let (name, workspace) = plan
        .named_destination()
        .expect("phone placement names an existing workspace");
    if plan.links().is_empty() {
        assignment_question(name, workspace, computer)
    } else {
        PhoneQuestion::end_links(name, workspace, Some(computer), plan.links())
    }
}

pub(super) fn assignment_prompt(
    plan: &entorhinal_core::WorkspaceAssignmentPlan,
    computer: Option<&str>,
    phone: bool,
    suffix: Option<&str>,
) -> AgentPrecheck {
    let summary = if phone {
        assignment_phone_question(plan, computer.expect("phone placement names the computer"))
            .summary()
    } else if !plan.links().is_empty() {
        let (name, workspace) = plan
            .named_destination()
            .expect("ending links requires a destination");
        PhoneQuestion::end_links(name, workspace, computer, plan.links()).summary()
    } else if suffix.is_some() {
        plan.summary().to_owned()
    } else if let Some(summary) = plan.carry_summary() {
        summary.to_owned()
    } else {
        return AgentPrecheck::NoPrompt;
    };
    AgentPrecheck::Ready(summary)
}

impl ProjectsHandler {
    pub(super) fn project_move_preview(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        #[derive(serde::Deserialize)]
        struct Request {
            project_id: String,
            workspace_id: String,
        }
        let request: Request = serde_json::from_value(params).map_err(invalid_params)?;
        let preview = self.with_store(|store| {
            store.project_move_preview(&request.project_id, &request.workspace_id)
        })?;
        crate::encode_result(preview)
    }
}

pub(super) struct PhoneReplay {
    pub guard: OwnedMutexGuard<()>,
    pub digest: String,
    pub reply: Option<Vec<u8>>,
}

impl ProjectsHandler {
    pub(super) async fn prepare_phone_creation(
        &self,
        method: &str,
        params: &mut Value,
        deadline: Instant,
    ) -> Result<Option<PhoneReplay>, HandlerError> {
        normalize_phone(method, params)?;
        let Some(key) = params["requestKey"].as_str().map(str::to_owned) else {
            return Ok(None);
        };
        let guard = self.phone_creation_keys.acquire(&key, deadline).await?;
        // Check the saved request before validating new names or allocating
        // IDs. Both the shared and standalone paths use the normalized input.
        let digest = crate::hub_write::params_digest(method, &json!([params, null]))?;
        let proof = digest.clone();
        let op = method.to_owned();
        let reply = self
            .read_blocking(method, move |store| {
                if let Some(reply) = store.hub_local_reply(&key, &proof)? {
                    return crate::shared_write::hub_reply(reply).map(Some);
                }
                Ok(store.phone_creation_cache(&op, &key, &proof)?)
            })
            .await?;
        Ok(Some(PhoneReplay {
            guard,
            digest,
            reply,
        }))
    }
}

pub(super) fn decode(
    method: &str,
    mut params: Value,
    phone: bool,
) -> Result<Creation, HandlerError> {
    if method == WORKSPACE {
        let req: WorkspaceRequest = serde_json::from_value(params).map_err(invalid_params)?;
        if req.request_key.trim().is_empty() {
            return Err(HandlerError::new(
                "invalid_params",
                "requestKey must not be empty",
            ));
        }
        return Ok(Creation::workspace(
            workspace_id()?,
            &req.name,
            req.request_key,
            phone,
        )?);
    }

    let workspace = params
        .as_object_mut()
        .and_then(|object| object.remove("workspace"));
    let has_domain = params.get("domain").is_some();
    let mut request: RegisterRequest = serde_json::from_value(params).map_err(invalid_params)?;
    if !request.roots.is_empty() || !request.derived_root_parents.is_empty() {
        return Err(HandlerError::new(
            "write_not_permitted",
            "a phone can only register a project without folders",
        ));
    }
    if has_domain {
        return Err(HandlerError::new(
            "invalid_params",
            "domain is not supported when creating a project from a phone",
        ));
    }
    let workspace = workspace
        .map(serde_json::from_value::<NewWorkspace>)
        .transpose()
        .map_err(invalid_params)?;
    if workspace.is_some() && request.workspace_id.is_some() {
        return Err(HandlerError::new(
            "invalid_params",
            "send workspaceId or workspace, not both",
        ));
    }
    if workspace.is_some() {
        request.workspace_id = Some(workspace_id()?);
    }
    if request.project_id.is_none() {
        request.project_id = Some(format!("pj-{}", &crate::hub_write::new_op_id()?[..16]));
    }
    Ok(Creation::project(
        request,
        workspace.map(|workspace| workspace.name),
    )?)
}

fn workspace_id() -> Result<String, HandlerError> {
    // Workspace IDs are opaque and must not depend on the name.
    let mut bytes = [0; 16];
    getrandom::getrandom(&mut bytes)
        .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
    bytes[6] = (bytes[6] & 15) | 64;
    bytes[8] = (bytes[8] & 63) | 128;
    let hex = crate::log_client::encode_hex(&bytes);
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}

/// The question, with the name of an existing workspace as it was checked.
pub(super) fn question(
    creation: &Creation,
    existing: Option<&str>,
    computer: &str,
) -> PhoneQuestion {
    let (code, sentence, name, workspace) = match creation {
        Creation::Workspace { name, .. } => (
            "ask_create_workspace",
            "Create workspace {name} on {computer}?",
            name,
            None,
        ),
        Creation::Project {
            request,
            new_workspace: Some(workspace),
        } => (
            "ask_create_project_and_workspace",
            "Create project {name} in the new workspace {workspace} on {computer}?",
            &request.name,
            Some(workspace.as_str()),
        ),
        Creation::Project { request, .. } if existing.is_some() => (
            "ask_create_project_in",
            "Create project {name} in the workspace {workspace} on {computer}?",
            &request.name,
            existing,
        ),
        Creation::Project { request, .. } => (
            "ask_create_project",
            "Create project {name} on {computer}?",
            &request.name,
            None,
        ),
    };
    let mut names = vec![("name", name.as_str())];
    names.extend(workspace.map(|workspace| ("workspace", workspace)));
    names.push(("computer", computer));
    PhoneQuestion::new(code, sentence, &names)
}

pub(super) fn precheck(
    creation: &Creation,
    store: &RegistryStore,
    computer: &str,
    digest: Option<&str>,
) -> Result<(AgentPrecheck, Option<String>), HandlerError> {
    if let Some(reply) = creation.cached(store, digest)? {
        return Ok((AgentPrecheck::Cached(reply), None));
    }
    let existing = creation.existing_workspace_name(store)?;
    let summary = question(creation, existing.as_deref(), computer).summary();
    Ok((AgentPrecheck::Ready(summary), existing))
}

/// One question of each kind, for the published list.
#[cfg(test)]
pub(super) fn sample_questions(name: &str, workspace: &str, computer: &str) -> Vec<PhoneQuestion> {
    let project = |new_workspace: Option<&str>| Creation::Project {
        request: serde_json::from_value(json!({"name": name})).unwrap(),
        new_workspace: new_workspace.map(str::to_owned),
    };
    let alone = Creation::Workspace {
        id: "wk-sample".into(),
        name: name.into(),
        key: "sample".into(),
        phone: true,
    };
    vec![
        question(&alone, None, computer),
        question(&project(None), None, computer),
        question(&project(None), Some(workspace), computer),
        question(&project(Some(workspace)), None, computer),
        assignment_question(name, workspace, computer),
    ]
}
