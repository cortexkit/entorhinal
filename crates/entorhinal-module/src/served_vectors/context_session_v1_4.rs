use cortexkit_agent_identity as aid;
use serde::{Deserialize, Serialize};

// Test-only adapter until cortexkit-agent-identity carries the v1.4 members.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Reply {
    agent: aid::CoreAgentResolution,
    catalog_generations: Vec<aid::CatalogGeneration>,
    pins: Vec<Pin>,
    #[serde(rename = "where")]
    whereabouts: aid::AgentWhere,
    stamp: aid::ContextStamp,
    #[serde(default, skip_serializing_if = "aid::Presence::is_missing")]
    project_pack: aid::Presence<ProjectPack>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Pin {
    name: String,
    version: String,
    kind: aid::PinKind,
    manifest_sha256: String,
    archive_sha256: String,
    publisher_fingerprint: String,
    #[serde(deserialize_with = "Option::deserialize")]
    status: Option<aid::PinStatus>,
    #[serde(default, skip_serializing_if = "aid::Presence::is_missing")]
    role: aid::Presence<aid::MemoryProfileRole>,
    // Only memory-profile and persona pins carry a publisher in this reply.
    #[serde(default, skip_serializing_if = "aid::Presence::is_missing")]
    publisher: aid::Presence<Publisher>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Publisher {
    scope: String,
    #[serde(default, skip_serializing_if = "aid::Presence::is_missing")]
    first_party: aid::Presence<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "lowercase", deny_unknown_fields)]
enum ProjectPack {
    Unset {
        project_id: String,
    },
    Set {
        project_id: String,
        pack: Box<Pack>,
        local: bool,
        #[serde(deserialize_with = "Option::deserialize")]
        status: Option<aid::ProjectPackStatus>,
        #[serde(default, skip_serializing_if = "aid::Presence::is_missing")]
        dependencies: aid::Presence<Vec<Dependency>>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Pack {
    name: String,
    version: String,
    manifest_sha256: String,
    archive_sha256: String,
    publisher_fingerprint: String,
    publisher: Publisher,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Dependency {
    name: String,
    version: String,
    manifest_sha256: String,
    archive_sha256: String,
    publisher_fingerprint: String,
    publisher: Publisher,
    #[serde(default, skip_serializing_if = "aid::Presence::is_missing")]
    role: aid::Presence<aid::MemoryProfileRole>,
    local: bool,
}
