use std::time::Duration;

use async_trait::async_trait;
use entorhinal_core::project_pack::ClearDefault;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};

use crate::log_client::{service_call_error, SubcConnector, TransportError};
use crate::sessions::{ProviderResolution, ProviderResolver};

pub(super) const BOUND: Duration = Duration::from_secs(5);
pub(super) const CAPABILITY: &str = "memory-pack/v1";
const MODULE: &str = "magic-context";
const METHOD: &str = "memory.pack_change_preview";
const SCHEMA: u32 = 1;

#[async_trait]
pub(crate) trait PreviewTransport: Send + Sync {
    async fn call(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError>;
}

#[async_trait]
impl PreviewTransport for SubcConnector {
    async fn call(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        // The supervisor's launch secret authenticates this consumer call as
        // reserved:entorhinal. No operator or session identity is sent.
        self.consumer()
            .await?
            .call(
                RouteTarget::ManagementSurface {
                    module_id: MODULE.into(),
                },
                BindIdentity::new("ck-entorhinal", "memory-pack-preview"),
                body,
                CallOptions::default(),
            )
            .await
            .map_err(service_call_error)
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    result: Reply,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    schema: u32,
    op: String,
    project_id: String,
    as_of_ms: i64,
    unmaintained: Unmaintained,
    #[serde(
        default,
        deserialize_with = "deserialize_clear_default",
        skip_serializing_if = "Option::is_none"
    )]
    default: Option<ClearDefault>,
}

fn deserialize_clear_default<'de, D>(deserializer: D) -> Result<Option<ClearDefault>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    ClearDefault::deserialize(deserializer).map(Some)
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Unmaintained {
    by_category: Vec<Category>,
    memories: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Category {
    id: String,
    memories: u64,
}

#[derive(Debug)]
enum PreviewError {
    Transport(TransportError),
    InvalidReply,
}

async fn call(transport: &dyn PreviewTransport, params: Value) -> Result<Envelope, PreviewError> {
    let body = json!({"method": METHOD, "params": params});
    let bytes = transport
        .call(serde_json::to_vec(&body).expect("JSON values serialize"))
        .await
        .map_err(PreviewError::Transport)?;
    let reply: Envelope = serde_json::from_slice(&bytes).map_err(|_| PreviewError::InvalidReply)?;
    if reply.result.schema != SCHEMA
        || reply.result.op != METHOD
        || reply.result.project_id != params["project_id"]
        || reply.result.default.is_some() != params.get("clear").is_some()
    {
        return Err(PreviewError::InvalidReply);
    }
    Ok(reply)
}

pub(super) async fn check_capability(resolver: &dyn ProviderResolver) -> Result<(), &'static str> {
    match resolver.resolve_provider(CAPABILITY).await {
        ProviderResolution::Provider(module) if module == MODULE => Ok(()),
        ProviderResolution::Transport(_) => Err("transport_failure"),
        _ => Err("capability_absent"),
    }
}

pub(super) enum Target<'a> {
    Set(Vec<Value>),
    Clear(Option<&'a str>),
}

pub(super) struct Affected {
    pub(super) count: u64,
    pub(super) default: Option<ClearDefault>,
}

pub(super) async fn affected_count(
    transport: &dyn PreviewTransport,
    project_id: &str,
    target: Target<'_>,
) -> Result<Affected, crate::HandlerError> {
    let params = match target {
        Target::Set(manifests) => {
            json!({"schema":SCHEMA,"project_id":project_id,"manifests":manifests})
        }
        Target::Clear(domain) => {
            json!({"schema":SCHEMA,"project_id":project_id,"clear":{ "domain":domain }})
        }
    };
    let result = call(transport, params).await;
    match result {
        Ok(reply) => Ok(Affected {
            count: reply.result.unmaintained.memories,
            default: reply.result.default,
        }),
        Err(PreviewError::Transport(TransportError::Refusal {
            code,
            detail,
            message,
        })) => {
            tracing::warn!(%code, method = METHOD, "Magic Context refused the memory pack preview");
            Err(crate::HandlerError {
                code,
                detail,
                message: message
                    .unwrap_or_else(|| "Magic Context refused the memory pack preview".into()),
            })
        }
        Err(PreviewError::Transport(TransportError::NoReply | TransportError::Unavailable)) => {
            Err(crate::HandlerError::new(
                "transport_failure",
                "Magic Context did not answer the memory pack preview",
            ))
        }
        Err(PreviewError::InvalidReply) => Err(crate::HandlerError::new(
            "invalid_reply",
            "Magic Context returned an invalid memory pack preview",
        )),
    }
}

#[cfg(test)]
#[path = "preview_client_tests.rs"]
mod tests;
