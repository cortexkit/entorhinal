use std::sync::Arc;

use entorhinal_core::project_remove::{Computers, RemovalsRequest, Request, Target};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::{scope::FederatedPeerClass, Principal};

use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler, RouteAdmission};

pub(super) const PROJECT_PREVIEW: &str = "project.remove_preview";
pub(super) const WORKSPACE_PREVIEW: &str = "workspace.remove_preview";
pub(super) const PROJECT: &str = "project.remove";
pub(super) const WORKSPACE: &str = "workspace.remove";
pub(super) const MERGE_PREVIEW: &str = "project.merge_preview";
pub(super) const MERGE: &str = "project.merge";
pub(super) const REMOVALS: &str = "project.removals";

pub(super) fn write(method: &str) -> bool {
    matches!(method, PROJECT | WORKSPACE | MERGE)
}

pub(super) fn admit_write(method: &str, admission: &RouteAdmission) -> Result<(), HandlerError> {
    crate::refuse_flow_write(method, admission.flow_id.as_deref())?;
    if admission.claim_scope().is_none()
        && ((matches!(admission.principal, Some(Principal::Direct))
            && admission.is_unscoped_local())
            || admission.paired_peer().is_some_and(|peer| {
                matches!(
                    peer.peer_class,
                    FederatedPeerClass::App | FederatedPeerClass::Phone
                )
            }))
    {
        Ok(())
    } else {
        Err(HandlerError::new(
            "caller_forbidden",
            "removal requires an unclaimed local operator or paired desktop or phone",
        ))
    }
}

pub(super) fn admit_removals(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.is_unscoped_local()
        && (matches!(admission.principal, Some(Principal::Direct))
            || matches!(&admission.principal, Some(Principal::Reserved { module_id }) if module_id == "magic-context"))
    {
        Ok(())
    } else {
        Err(HandlerError::new(
            "caller_forbidden",
            "project.removals requires Direct or reserved:magic-context",
        ))
    }
}

pub(super) fn decode(method: &str, params: Value) -> Result<Request, HandlerError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Project {
        project_id: String,
        plan_digest: String,
        request_key: String,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Workspace {
        workspace_id: String,
        plan_digest: String,
        request_key: String,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Merge {
        project_id: String,
        into_project_id: String,
        plan_digest: String,
        request_key: String,
    }
    let request = if method == MERGE {
        let Merge {
            project_id,
            into_project_id,
            plan_digest,
            request_key,
        } = serde_json::from_value(params).map_err(invalid_params)?;
        Request {
            target: Target::Merge {
                project_id,
                into_project_id,
            },
            plan_digest,
            request_key,
        }
    } else if method == PROJECT {
        let Project {
            project_id,
            plan_digest,
            request_key,
        } = serde_json::from_value(params).map_err(invalid_params)?;
        Request {
            target: Target::Project(project_id),
            plan_digest,
            request_key,
        }
    } else {
        let Workspace {
            workspace_id,
            plan_digest,
            request_key,
        } = serde_json::from_value(params).map_err(invalid_params)?;
        Request {
            target: Target::Workspace(workspace_id),
            plan_digest,
            request_key,
        }
    };
    request.validate()?;
    Ok(request)
}

impl ProjectsHandler {
    pub(super) fn removal_computers(&self) -> Computers {
        Computers {
            local: self.health.origin.daemon_id().map(str::to_owned),
            members: Arc::new(self.project_computer_members()),
        }
    }

    pub(super) fn removal_preview(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Project {
            project_id: String,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Workspace {
            workspace_id: String,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Merge {
            project_id: String,
            into_project_id: String,
        }
        let target = if method == MERGE_PREVIEW {
            let Merge {
                project_id,
                into_project_id,
            } = serde_json::from_value(params).map_err(invalid_params)?;
            Target::Merge {
                project_id,
                into_project_id,
            }
        } else if method == PROJECT_PREVIEW {
            let project: Project = serde_json::from_value(params).map_err(invalid_params)?;
            Target::Project(project.project_id)
        } else {
            let workspace: Workspace = serde_json::from_value(params).map_err(invalid_params)?;
            Target::Workspace(workspace.workspace_id)
        };
        let store = self.with_store(|store| Ok(store.clone()))?;
        encode_result(
            store
                .removal_plan(&target, &self.removal_computers())?
                .into_preview(),
        )
    }

    pub(super) fn project_removals(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: RemovalsRequest = serde_json::from_value(params).map_err(invalid_params)?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        encode_result(store.project_removals(request)?)
    }
}
