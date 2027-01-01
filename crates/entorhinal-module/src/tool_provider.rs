//! Agent tools are a separate surface from the operator and executive's
//! management methods. When a route opens, the daemon supplies a scope stamp
//! that attests the agent's identity and authority. Save that stamp and use it
//! to identify the caller; tool arguments and BindIdentity are caller-supplied
//! and cannot establish authority for a different agent.

use std::collections::{BTreeMap, BTreeSet};

use crate::{HandlerError, ProjectsHandler, RouteAdmission, RouteKey};
use cortexkit_role_tool_provider::{
    call::{check_versioned_call, ToolCallRequest, ToolMajorPin, VersionedSchemaPin},
    catalog::{
        check_direct_param, composition_digest, schema_digest, select_direct, select_tools,
        CapabilityGuide, CatalogAnswer, CatalogRequest, CatalogTool, Reply, ToolVersion,
    },
    describe::{Major, RoleDescribe},
    errors, ops,
    result::{legacy_model_visible_bytes, MAX_MODEL_VISIBLE_BYTES},
    CallMode, CATALOG_DIRECT, CATALOG_TOOLS, PROVIDES, REQUIRED_OPS,
};
use entorhinal_core::agent::AgentRow;
use serde_json::{json, Map, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{Concurrency, ExecutionMode, ProviderRole, Tool},
    scope::ScopeKind,
};

const REPLY_MAX_MS: u64 = 120_000;
const ASSISTANT_CAPABILITY_TAG: &str = "entorhinal:agents.create/v1";
const CATALOG_INSTALL_CAPABILITY_TAG: &str = "entorhinal:catalog.install/v1";

#[derive(Clone, Copy, Debug)]
pub(super) struct AgentTool {
    pub name: &'static str,
    pub role: &'static str,
    pub writes: bool,
    version: ToolVersion,
    description: &'static str,
    fields: &'static [&'static str],
    modes: &'static [CallMode],
}

const CLASSIC_AND_CODEMODE: &[CallMode] = &[CallMode::Classic, CallMode::Codemode];
const TOOLS: &[AgentTool] = &[
    AgentTool { name: "projects_create_workspace", role: "assistant", writes: true, version: ToolVersion::new(1, 0, 0),
        description: "Ask the user to create a workspace. Workspace creation always requires consent.",
        fields: &["workspace_id", "name"], modes: CLASSIC_AND_CODEMODE },
    AgentTool { name: "projects_register", role: "assistant", writes: true, version: ToolVersion::new(1, 0, 0),
        description: "Register a new project in an existing workspace, with user consent or a workspace grant.",
        fields: &["name", "dir", "workspace_id"], modes: CLASSIC_AND_CODEMODE },
    AgentTool { name: "catalog_install", role: "*", writes: true, version: ToolVersion::new(1, 0, 0),
        description: "Propose installing a package for the fleet. For a catalog package give its name and, optionally, an exact version. For a GitHub skill give package as github:owner/repo#skill, the full commit, and content_sha256 instead of version. A new GitHub skill always needs the person's approval. Installing does not select the package for a Fonso or project. If the reply says preparing or waiting for approval, call again with the same arguments later.",
        fields: &["package"], modes: CLASSIC_AND_CODEMODE },
];

impl AgentTool {
    fn allows_codemode(self) -> bool {
        self.modes.contains(&CallMode::Codemode)
    }

    fn schema(self) -> Value {
        let mut properties = Map::new();
        let mut required = Vec::new();
        for field in self.fields {
            properties.insert((*field).into(), json!({"type":"string"}));
            required.push(*field);
        }
        if self.name == "projects_register" {
            properties.insert("domain".into(),json!({"type":"string","description":"Optional canonical memory domain (@scope/name), included in consent."}));
        }
        if self.name == "catalog_install" {
            properties.insert("version".into(), json!({"type":"string"}));
            properties.insert("commit".into(), json!({"type":"string"}));
            properties.insert("content_sha256".into(), json!({"type":"string"}));
        }
        if self.writes && self.name != "catalog_install" {
            // Some regex engines let `$` precede a final newline. The negative
            // character check rejects controls there as well as inside the key.
            properties.insert("request_key".into(), json!({"type":"string", "minLength":1,
                "maxLength":128, "pattern":"^[ -~]+$", "not":{"pattern":"[^ -~]"},
                "description":"A caller-chosen key for this write. Reuse it only with the same arguments."}));
            required.push("request_key");
        }
        json!({"type":"object", "properties":properties, "required":required, "additionalProperties":false})
    }

    fn catalog(self) -> CatalogTool {
        let schema = self.schema();
        let mut tool = CatalogTool::new(
            self.name,
            schema_digest(&schema).expect("tool schema canonicalizes"),
            1,
            schema,
        )
        .with_reply(Reply::new(REPLY_MAX_MS))
        .with_version(self.version);
        tool.description = Some(self.description.into());
        tool.modes = Some(self.modes.to_vec());
        // Catalog tags control which tools core exposes; route admission still
        // checks the caller's role from the daemon's scope stamp.
        let capability = match self.name {
            "projects_create_workspace" | "projects_register" => Some(ASSISTANT_CAPABILITY_TAG),
            "catalog_install" => Some(CATALOG_INSTALL_CAPABILITY_TAG),
            _ => None,
        };
        if let Some(capability) = capability {
            tool = tool.with_capabilities(vec![capability.into()]);
        }
        tool
    }
}

pub(super) fn provider_role() -> ProviderRole {
    ProviderRole::ToolProvider {
        tools: TOOLS
            .iter()
            .map(|tool| Tool {
                name: tool.name.into(),
                description: Some(tool.description.into()),
                execution_mode: if tool.writes {
                    ExecutionMode::Mutating
                } else {
                    ExecutionMode::Pure
                },
                schema: tool.schema(),
            })
            .collect(),
        // The scope stamp saved when the daemon opened this route attests project
        // and caller identity. BindIdentity is supplied by the caller instead,
        // so trusting it would let callers impersonate a different agent.
        identity_scope: Vec::new(),
        concurrency: Concurrency::ModuleManaged,
        emits_push: false,
        sub_supervises: false,
    }
}

fn role_describe(arguments: &Map<String, Value>) -> Result<Value, HandlerError> {
    if !arguments.is_empty() {
        return Err(HandlerError::new(
            "invalid_request",
            "role.describe takes no arguments",
        ));
    }
    Ok(serde_json::to_value(
        RoleDescribe::new(
            vec![Major {
                version: PROVIDES.into(),
                ops: REQUIRED_OPS.iter().map(|op| (*op).into()).collect(),
                stability: "alpha".into(),
            }],
            env!("CARGO_PKG_VERSION"),
        )
        .with_capabilities(vec![CATALOG_TOOLS.into(), CATALOG_DIRECT.into()]),
    )
    .expect("role description serializes"))
}

// Catalog readers title a module-namespaced capability tag from the `title`
// and `summary` in that tag's entry under `capability_guides` in the
// `tool.catalog` reply, so configured requests carry titled entries for both
// module tags. Unconfigured requests omit the map entirely and stay
// byte-identical to before. A configured reply carries a guide only for a
// tag one of its tools claims, so a filtered selection never names a
// capability it does not return.
fn capability_guides() -> BTreeMap<String, CapabilityGuide> {
    BTreeMap::from([
        (
            ASSISTANT_CAPABILITY_TAG.into(),
            CapabilityGuide::titled(
                "Projects and workspaces",
                "Ask the person to create a workspace or register a project folder.",
            ),
        ),
        (
            CATALOG_INSTALL_CAPABILITY_TAG.into(),
            CapabilityGuide::titled(
                "Package installs",
                "Prepare, check and install catalog packages for this Fonso, with the person's approval.",
            ),
        ),
    ])
}

fn catalog(arguments: Map<String, Value>) -> Result<Value, HandlerError> {
    for (field, value) in &arguments {
        let valid = match field.as_str() {
            "params" | "composition" => value.is_object(),
            "digest_only" => value.is_boolean(),
            _ => false,
        };
        if !valid {
            return Err(HandlerError::new(
                "invalid_request",
                format!("unsupported catalog member or type: {field}"),
            ));
        }
    }
    let request: CatalogRequest = serde_json::from_value(Value::Object(arguments))
        .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
    if request
        .params
        .keys()
        .any(|param| !matches!(param.as_str(), "tools" | "direct"))
    {
        return Err(HandlerError::new(
            "invalid_request",
            "unsupported catalog params member",
        ));
    }
    let tools: Vec<_> = TOOLS.iter().map(|tool| tool.catalog()).collect();
    let selected = select_tools(&request.params, &tools).map_err(provider_error)?;
    check_direct_param(&request.params).map_err(provider_error)?;
    let direct = select_direct(&request.params, &selected).map_err(provider_error)?;
    let mut answer = CatalogAnswer::new("", "").with_tools(direct.into_iter().cloned().collect());
    if request.params.contains_key("tools") {
        let claimed: BTreeSet<&str> = answer
            .tools
            .iter()
            .flat_map(|tool| tool.capabilities.iter().map(String::as_str))
            .collect();
        let guides: BTreeMap<String, CapabilityGuide> = capability_guides()
            .into_iter()
            .filter(|(tag, _)| claimed.contains(tag.as_str()))
            .collect();
        if !guides.is_empty() {
            answer = answer.with_capability_guides(guides);
        }
    }
    if let Some(composition) = request.composition {
        answer.composition_digest = Some(
            composition_digest(&Value::Object(composition))
                .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?,
        );
    }
    // Hash canonical content before filling the digest fields, so the digest
    // never includes itself. The same inputs yield the same generation.
    let digest = composition_digest(&serde_json::to_value(&answer).expect("catalog serializes"))
        .map_err(|error| HandlerError::new("encode_failed", error.to_string()))?;
    answer.generation = digest.clone();
    answer.catalog_digest = digest;
    if request.digest_only == Some(true) {
        Ok(json!({"generation":answer.generation, "catalog_digest":answer.catalog_digest}))
    } else {
        Ok(serde_json::to_value(answer).expect("catalog serializes"))
    }
}

pub(crate) fn encode_tool_reply(value: Value) -> Result<Vec<u8>, HandlerError> {
    if legacy_model_visible_bytes(&value) > MAX_MODEL_VISIBLE_BYTES {
        return Err(tool_result_too_large());
    }
    serde_json::to_vec(&value)
        .map_err(|error| HandlerError::new("encode_failed", error.to_string()))
}

fn tool_result_too_large() -> HandlerError {
    HandlerError::new(
        "tool_result_too_large",
        "The complete reply exceeds 65,536 model-visible bytes. For catalog reads, prepare a smaller package dependency set (fewer packages, checks and moves). No partial reply is returned.",
    )
}

fn validate_request_key(arguments: &Value) -> Result<(), HandlerError> {
    let valid = arguments
        .get("request_key")
        .and_then(Value::as_str)
        .is_some_and(|key| {
            (1..=128).contains(&key.len()) && key.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
        });
    if !valid {
        return Err(HandlerError::new(
            "invalid_request_key",
            "request_key must be 1–128 printable ASCII bytes",
        ));
    }
    Ok(())
}

fn validate_arguments(tool: AgentTool, arguments: &Map<String, Value>) -> Result<(), HandlerError> {
    let schema = tool.schema();
    let properties = schema["properties"].as_object().expect("object properties");
    for field in schema["required"].as_array().expect("required fields") {
        let field = field.as_str().expect("field name");
        if !arguments.contains_key(field) {
            return Err(HandlerError::new(
                "invalid_request",
                format!("missing argument: {field}"),
            ));
        }
    }
    for (field, value) in arguments {
        let valid = properties
            .get(field)
            .is_some_and(|property| match property["type"].as_str() {
                Some("string") => value.is_string(),
                Some("object") => value.is_object(),
                Some("array") => value
                    .as_array()
                    .is_some_and(|values| values.iter().all(Value::is_string)),
                _ => false,
            });
        if !valid {
            return Err(HandlerError::new(
                "invalid_request",
                format!("unknown argument or wrong type: {field}"),
            ));
        }
    }
    Ok(())
}

impl ProjectsHandler {
    /// Re-read liveness and role on every call, including retries. A route bound
    /// before an agent's retirement must not preserve that agent's authority.
    pub(super) async fn admit_agent_tool(
        &self,
        tool: AgentTool,
        key: RouteKey,
    ) -> Result<(RouteAdmission, AgentRow), HandlerError> {
        if tool.writes {
            self.admit_store_write()?;
        }
        let admission = self.admission_for(key);
        let scope = admission.claim_scope().ok_or_else(|| {
            HandlerError::new("caller_forbidden", "a Fonso scope stamp is required")
        })?;
        // A Fonso program running over a codemode route can call codemode tools
        // as its stamped Fonso without being allowed to delegate that identity
        // to another actor. Non-codemode runs without delegation stay refused.
        let codemode_call =
            matches!(admission.call_mode, Some(CallMode::Codemode)) && tool.allows_codemode();
        if scope.attributes.federated.is_some()
            || !scope.owner_authorized
            || scope.kind == ScopeKind::Worker
            || scope.attributes.flow_id.is_some()
            || (scope.attributes.run_id.is_some() && !scope.attributes.delegates && !codemode_call)
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "this scope cannot act as a Fonso",
            ));
        }
        let id = scope
            .attributes
            .agent_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                HandlerError::new("caller_forbidden", "the daemon stamp has no Fonso")
            })?;
        let caller = self
            .with_store(|store| store.agent_row(id))?
            .ok_or_else(|| HandlerError::new("unknown_agent", "the stamped Fonso is unknown"))?;
        if caller.status != "live" {
            return Err(HandlerError::new(
                "gone",
                "the stamped Fonso is no longer live",
            ));
        }
        if tool.role != "*" && caller.role != tool.role {
            return Err(HandlerError::new(
                "role_forbidden",
                "the stored Fonso role cannot use this tool",
            ));
        }
        if let Some(residence) = self.residence() {
            let id = id.to_owned();
            let location = self
                .read_blocking(tool.name, move |store| {
                    residence
                        .with_context(|context| store.hub_agent_where(&id, context))
                        .map_err(|error| {
                            if error.code == "claim_integrity_failed" {
                                HandlerError::new(
                                    "claim_integrity_failed",
                                    "cached Fonso claim failed verification",
                                )
                            } else {
                                error.into()
                            }
                        })
                })
                .await?;
            if location.archive_id.is_some() {
                return Err(HandlerError::new("agent_archived", "the Fonso is archived"));
            }
            if location.known
                && !location.stale
                && location.status == "held_elsewhere"
                && location.holder.is_some()
                && location.epoch >= 1
            {
                return Err(HandlerError::new(
                    "held_elsewhere",
                    "the stamped Fonso is held by another machine",
                ));
            }
        }
        Ok((admission, caller))
    }

    async fn execute_tool_request(
        &self,
        value: Value,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        let name = value
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| HandlerError::new("invalid_request", "tool name must be a string"))?;
        let deadline = tokio::time::Instant::now()
            + if name == "catalog_install" {
                std::time::Duration::from_secs(110)
            } else {
                crate::consent_client::CALL_BUDGET
            };
        let tool = TOOLS.iter().find(|tool| tool.name == name).copied();
        let admission = if let Some(tool) = tool {
            if self.health.store_refusal.damaged() {
                return Err(crate::store_damage::refusal());
            }
            let (admission, _caller) = self.admit_agent_tool(tool, key).await?;
            if tool.writes && tool.name != "catalog_install" {
                validate_request_key(&value["arguments"])?;
            }
            Some(admission)
        } else {
            None
        };
        let request: ToolCallRequest = serde_json::from_value(value)
            .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
        let pin = check_versioned_call(&request).map_err(provider_error)?;
        let arguments = request
            .arguments
            .as_object()
            .ok_or_else(|| HandlerError::new("invalid_request", "arguments must be an object"))?;
        if request.name == ops::ROLE_DESCRIBE {
            return encode_tool_reply(role_describe(arguments)?);
        }
        if request.name == ops::TOOL_CATALOG {
            return encode_tool_reply(catalog(arguments.clone())?);
        }
        let tool = tool.ok_or_else(|| provider_error(errors::unknown_tool(&request.name)))?;
        let admission = admission.expect("model tools passed caller admission");
        let definition = tool.catalog();
        let mode = admission.call_mode.as_ref().unwrap_or(&CallMode::Classic);
        if !cortexkit_role_tool_provider::catalog::serves_call_mode(&definition, mode) {
            return Err(HandlerError::new(
                errors::CALL_MODE_UNSUPPORTED,
                "this tool does not serve the route's call mode",
            ));
        }
        if let Some(pin) = pin {
            let (schema_digest, semantics) = match &pin {
                VersionedSchemaPin::Tp1(pin) => (&pin.schema_digest, Some(pin.semantics)),
                VersionedSchemaPin::Tp2(pin) => {
                    // A tp2 pin names the advertised tool major, so compatibility
                    // must follow the version of this particular tool.
                    if pin.major != tool.version.major {
                        let current = ToolMajorPin::new(
                            tool.name,
                            &definition.schema_digest,
                            tool.version.major,
                        )
                        .encode()
                        .expect("catalog tool and digest form a canonical pin");
                        return Err(provider_error(errors::tool_major_changed(
                            tool.name,
                            request.schema_pin.as_deref().expect("pin was parsed"),
                            &current,
                        )));
                    }
                    (&pin.schema_digest, None)
                }
                _ => {
                    return Err(provider_error(errors::invalid_request(
                        "schema_pin",
                        "unsupported schema pin scheme",
                    )));
                }
            };
            if schema_digest != &definition.schema_digest {
                return Err(HandlerError::new(
                    "tool_schema_changed",
                    "the tool schema no longer matches the pin",
                ));
            }
            if semantics.is_some_and(|semantics| semantics != definition.semantics) {
                return Err(HandlerError::new(
                    "tool_semantics_changed",
                    "the tool semantics no longer match the pin",
                ));
            }
        }
        if tool.name == "catalog_install" {
            validate_arguments(tool, arguments)?;
            // The preparation and consent waits do not belong on the shared dispatcher stack.
            return Box::pin(self.execute_catalog_install(arguments, admission, deadline)).await;
        }
        self.execute_agent_tool(tool, arguments.clone(), admission, deadline)
            .await
    }

    pub(super) async fn handle_tool_request(&self, value: Value, key: RouteKey) -> HandlerOutcome {
        let write_tool = TOOLS
            .iter()
            .find(|tool| tool.writes && value["name"].as_str() == Some(tool.name))
            .map(|tool| tool.name);
        match self.execute_tool_request(value, key).await {
            Ok(body) => HandlerOutcome::Response(body),
            Err(error) => {
                if error.code == "tool_result_too_large" {
                    if let Some(tool) = write_tool {
                        tracing::warn!(tool, "write tool exceeded its model-visible reply bound; input validation must prevent this");
                    }
                }
                // Refusals can echo unbounded input or downstream diagnostics too.
                if error.message.len() > MAX_MODEL_VISIBLE_BYTES {
                    tool_result_too_large().into_outcome()
                } else {
                    error.into_outcome()
                }
            }
        }
    }
}

fn provider_error(error: subc_protocol::ErrorBody) -> HandlerError {
    HandlerError {
        code: error.code,
        message: error.message,
        detail: error.detail,
    }
}

#[cfg(test)]
#[path = "tool_provider_tests.rs"]
pub(crate) mod tests;

#[path = "tool_writes.rs"]
pub(crate) mod writes;
