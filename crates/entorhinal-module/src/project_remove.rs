use std::sync::Arc;

use entorhinal_core::{
    project_removal_receipt::{present, valid_id, Owner},
    project_remove::{Computers, OwnerComputer, OwnerContext, RemovalsRequest, Request, Target},
    RegistryStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::{scope::FederatedPeerClass, Principal};

use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler, RouteAdmission};

pub(super) const PROJECT_PREVIEW: &str = "project.remove_preview";
pub(super) const WORKSPACE_PREVIEW: &str = "workspace.remove_preview";
pub(super) const PROJECT: &str = "project.remove";
pub(super) const WORKSPACE: &str = "workspace.remove";
pub(super) const MERGE_PREVIEW: &str = "project.merge_preview";
pub(super) const MERGE: &str = "project.merge";
pub(super) const REMOVALS: &str = "project.removals";
pub(super) const REMOVED: &str = "project.removed";
pub(super) const RECEIPT: &str = "project.removal_receipt";
pub(super) const RECEIPTS: &str = "project.removal_receipts";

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

pub(super) fn admit_removed(admission: &RouteAdmission) -> Result<(), HandlerError> {
    let local_direct = matches!(admission.principal, Some(Principal::Direct))
        && admission.is_unscoped_local()
        && admission.flow_id.is_none()
        && admission.claim_scope().is_none();
    let paired_device = admission.flow_id.is_none()
        && admission.claim_scope().is_none()
        && admission.paired_peer().is_some_and(|peer| {
            matches!(
                peer.peer_class,
                FederatedPeerClass::App | FederatedPeerClass::Phone
            )
        });
    if local_direct || paired_device {
        Ok(())
    } else {
        Err(HandlerError::new(
            "caller_forbidden",
            "project.removed requires an unclaimed local operator or paired desktop or phone",
        ))
    }
}

fn receipt_scope(admission: &RouteAdmission) -> Result<Option<&str>, HandlerError> {
    match admission.principal.as_ref() {
        Some(Principal::Direct) if admission.is_unscoped_local() => Ok(None),
        Some(Principal::Reserved { module_id }) if admission.is_unscoped_local() => {
            Ok(Some(module_id))
        }
        _ if admission.flow_id.is_none()
            && admission.claim_scope().is_none()
            && admission.paired_app_device().is_some() =>
        {
            Ok(None)
        }
        _ => Err(HandlerError::new(
            "caller_forbidden",
            "removal receipts require a local module, local operator or paired desktop",
        )),
    }
}

pub(super) fn admit_receipts(admission: &RouteAdmission) -> Result<(), HandlerError> {
    receipt_scope(admission).map(|_| ())
}

fn take_owners(params: &mut Value) -> Result<Option<Vec<Owner>>, HandlerError> {
    // Decode the new member separately so the original strict decoder still
    // returns the same unknown-field errors for registration-only requests.
    params
        .as_object_mut()
        .and_then(|object| object.remove("owners"))
        .map(serde_json::from_value)
        .transpose()
        .map_err(invalid_params)
}

pub(super) fn decode(method: &str, mut params: Value) -> Result<Request, HandlerError> {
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
            owners: None,
        }
    } else if method == PROJECT {
        let owners = take_owners(&mut params)?;
        let Project {
            project_id,
            plan_digest,
            request_key,
        } = serde_json::from_value(params).map_err(invalid_params)?;
        Request {
            target: Target::Project(project_id),
            plan_digest,
            request_key,
            owners,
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
            owners: None,
        }
    };
    request.validate()?;
    Ok(request)
}

impl ProjectsHandler {
    pub(super) fn removal_computers(&self, owners: bool, admission: &RouteAdmission) -> Computers {
        Computers {
            local: self.health.origin.daemon_id().map(str::to_owned),
            members: Arc::new(self.project_computer_members()),
            owner_context: owners.then(|| {
                let local = self.health.origin.daemon_id().map(str::to_owned);
                let device = admission.paired_peer().map(|peer| peer.peer_name.clone());
                let read: Arc<entorhinal_core::project_remove::OwnerContextRead> =
                    Arc::new(move |conn, ids| {
                        let mut names = RegistryStore::fleet_computer_labels_on(conn)?;
                        let local_name = RegistryStore::node_self_on(conn)?.display_name;
                        if let Some(id) = local.as_ref().filter(|id| ids.contains(*id)) {
                            if let Some((_, name)) = names.iter_mut().find(|(other, _)| other == id)
                            {
                                if name.is_none() {
                                    name.clone_from(&local_name);
                                }
                            } else {
                                names.push((id.clone(), local_name.clone()));
                            }
                        }
                        let suffix = device.as_ref().map_or_else(String::new, |device| {
                            crate::paired_app::paired_suffix_for_members(
                                device,
                                local_name.as_deref(),
                                local.as_deref(),
                                &names,
                            )
                        });
                        names.retain(|(id, _)| ids.contains(id));
                        let fleet = names
                            .iter()
                            .map(|(id, name)| {
                                let name = name.as_ref().filter(|name| !name.trim().is_empty());
                                let label = name.map(|name| {
                                    crate::paired_app::computer_label(name, id, &names)
                                });
                                (
                                    id.clone(),
                                    OwnerComputer {
                                        name: name.cloned(),
                                        label,
                                    },
                                )
                            })
                            .collect();
                        Ok(OwnerContext { fleet, suffix })
                    });
                read
            }),
        }
    }

    pub(super) fn removal_preview(
        &self,
        method: &str,
        mut params: Value,
        admission: &RouteAdmission,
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
        let (target, owners) = if method == MERGE_PREVIEW {
            let Merge {
                project_id,
                into_project_id,
            } = serde_json::from_value(params).map_err(invalid_params)?;
            (
                Target::Merge {
                    project_id,
                    into_project_id,
                },
                None,
            )
        } else if method == PROJECT_PREVIEW {
            let owners = take_owners(&mut params)?;
            let project: Project = serde_json::from_value(params).map_err(invalid_params)?;
            (Target::Project(project.project_id), owners)
        } else {
            let workspace: Workspace = serde_json::from_value(params).map_err(invalid_params)?;
            (Target::Workspace(workspace.workspace_id), None)
        };
        let store = self.with_store(|store| Ok(store.clone()))?;
        encode_result(
            store
                .removal_plan(
                    &target,
                    &self.removal_computers(owners.is_some(), admission),
                    owners.as_deref(),
                )?
                .into_preview(),
        )
    }

    pub(super) fn project_removals(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: RemovalsRequest = serde_json::from_value(params).map_err(invalid_params)?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        encode_result(store.project_removals(request)?)
    }

    pub(super) fn project_removed(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Empty {}
        let _: Empty = serde_json::from_value(params).map_err(invalid_params)?;
        let rows = self.with_store(|store| store.removed_projects())?;
        let projects: Vec<_> = rows
            .into_iter()
            .map(|row| {
                let mut item = json!({"project_id":row.project_id,"name":row.name});
                // The registry did not exist before 2000. A timestamp that small
                // (including old zero sentinels or seconds) is not a removal time.
                if row.removed_at_ms >= 946_684_800_000 {
                    item["removed_at_ms"] = json!(row.removed_at_ms);
                }
                item
            })
            .collect();
        encode_result(json!({"projects": projects}))
    }

    pub(super) fn project_removal_receipts(
        &self,
        method: &str,
        params: Value,
        admission: &RouteAdmission,
    ) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Get {
            removal_id: String,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct List {
            #[serde(default, deserialize_with = "present")]
            project_id: Option<String>,
        }
        let module = receipt_scope(admission)?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        if method == RECEIPT {
            let request: Get = serde_json::from_value(params).map_err(invalid_params)?;
            if !valid_id(&request.removal_id) {
                return Err(HandlerError::new(
                    "invalid_params",
                    "removal_id must be 32 lowercase hex characters",
                ));
            }
            encode_result(store.project_removal_receipt(&request.removal_id, module)?)
        } else {
            let request: List = serde_json::from_value(params).map_err(invalid_params)?;
            encode_result(
                json!({"receipts":store.project_removal_receipts(request.project_id.as_deref(), module)?}),
            )
        }
    }
}
