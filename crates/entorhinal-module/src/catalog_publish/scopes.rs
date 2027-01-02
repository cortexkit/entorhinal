use super::*;
use crate::{
    catalog_network::{Limits, RegistryClient},
    catalog_trust::{scope_has_current_publisher, CORTEXKIT_ROOT},
};
use cortexkit_claustrum_client::PublicKeyAlgorithm;
use std::collections::BTreeMap;

pub(crate) const PUBLISHABLE_SCOPES: &str = "catalog.publishable_scopes";

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum Reply {
    Ok {
        scopes: Vec<Scope>,
        other: Vec<Other>,
    },
    Unavailable {
        reason: Unavailable,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Unavailable {
    VaultUnavailable,
    RegistryUnreachable,
}

#[derive(Serialize)]
pub(crate) struct Scope {
    pub scope: String,
    pub registry: String,
}

#[derive(Serialize)]
struct Other {
    scope: String,
    reason: OtherReason,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum OtherReason {
    NotMapped,
    ScopeUnknown,
    KeyNotListed,
}

fn scope_for_id(id: &str) -> Option<String> {
    if id == CREDENTIAL_ID {
        return Some("@cortexkit".into());
    }
    let scope = format!("@{}", id.strip_prefix(SCOPE_CREDENTIAL_PREFIX)?);
    (SigningCredential::for_scope(&scope).ok()?.id() == id).then_some(scope)
}

async fn vault_publishers(
    resolver: &dyn CredentialResolver,
) -> Result<BTreeMap<String, String>, Unavailable> {
    // A grant can disappear between the list and the key read. Re-list once,
    // never reading a key id that the latest list did not include.
    'listing: for _ in 0..2 {
        let listing = resolver
            .list_scoped()
            .await
            .map_err(|_| Unavailable::VaultUnavailable)?;
        let mut keys = BTreeMap::new();
        for row in listing.credentials {
            if !row.operations.iter().any(|op| op == "sign") {
                continue;
            }
            let Some(scope) = scope_for_id(&row.id) else {
                continue;
            };
            let Ok(key) = resolver.public_key(&row.id).await else {
                continue 'listing;
            };
            if key.algorithm != PublicKeyAlgorithm::Ed25519 {
                continue 'listing;
            }
            keys.insert(scope, key.public_key_hex);
        }
        return Ok(keys);
    }
    Err(Unavailable::VaultUnavailable)
}

impl ProjectsHandler {
    pub(crate) async fn theme_publishable_scopes(
        &self,
        received: Instant,
    ) -> Result<Vec<Scope>, HandlerError> {
        match self.publishable_scopes(received).await {
            Ok(Reply::Ok { scopes, .. }) => Ok(scopes),
            Err(Unavailable::VaultUnavailable) => Err(error(
                "theme_service_unreachable",
                "The computer could not check its publishing keys.",
            )),
            Err(Unavailable::RegistryUnreachable) => Err(error(
                "theme_service_unreachable",
                "The theme catalog could not be reached.",
            )),
            Ok(Reply::Unavailable { .. }) => unreachable!("unavailability returns an error"),
        }
    }

    pub(crate) async fn catalog_publishable_scopes(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(PUBLISHABLE_SCOPES, key)?;
        if !params.as_object().is_some_and(serde_json::Map::is_empty) {
            return Err(error("invalid_params", "params must be an empty object"));
        }
        crate::encode_result(match self.publishable_scopes(received).await {
            Ok(reply) => reply,
            Err(reason) => Reply::Unavailable { reason },
        })
    }

    async fn publishable_scopes(&self, received: Instant) -> Result<Reply, Unavailable> {
        let vault = self
            .catalog_publish
            .resolver()
            .await
            .map_err(|_| Unavailable::VaultUnavailable)?;
        let keys = vault_publishers(vault.as_ref()).await?;
        let (mut scopes, mut other) = (Vec::new(), Vec::new());
        if keys.is_empty() {
            return Ok(Reply::Ok { scopes, other });
        }

        let store = self
            .with_store(|store| Ok(store.clone()))
            .map_err(|_| Unavailable::RegistryUnreachable)?;
        let (mapped, allowlist) = crate::catalog_sql::until(
            received + APPROVAL_BUDGET,
            "catalog publisher scope mappings",
            self.catalog_sql.tracked(move || {
                let allowlist = store
                    .catalog_registries()?
                    .into_iter()
                    .map(|r| r.url)
                    .collect::<Vec<_>>();
                let mut mapped = Vec::with_capacity(keys.len());
                for (scope, public_key) in keys {
                    let registry = store.catalog_registry_for_scope(&scope)?;
                    mapped.push((scope, public_key, registry));
                }
                Ok((mapped, allowlist))
            }),
        )
        .await
        .map_err(|_| Unavailable::RegistryUnreachable)?;

        let root = CORTEXKIT_ROOT;
        #[cfg(test)]
        let root = self.catalog_publish.cortexkit_root.as_deref().or(root);
        for (scope, public_key, registry) in mapped {
            let Some(registry) = registry else {
                other.push(Other {
                    scope,
                    reason: OtherReason::NotMapped,
                });
                continue;
            };
            let client = RegistryClient::new(&registry, &allowlist, Limits::MODULE)
                .map_err(|_| Unavailable::RegistryUnreachable)?;
            #[cfg(test)]
            let client = self.catalog_publish.client.as_deref().unwrap_or(&client);
            let name = &scope[1..];
            let reason = match client
                .fetch_scope_keys(name)
                .await
                .map_err(|_| Unavailable::RegistryUnreachable)?
            {
                None => OtherReason::ScopeUnknown,
                Some(body) => {
                    let reply = serde_json::from_slice(&body)
                        .map_err(|_| Unavailable::RegistryUnreachable)?;
                    let now = chrono::DateTime::from_timestamp_millis((self.clock)())
                        .ok_or(Unavailable::RegistryUnreachable)?
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                    if scope_has_current_publisher(&reply, name, &public_key, &now, root)
                        .map_err(|_| Unavailable::RegistryUnreachable)?
                    {
                        scopes.push(Scope { scope, registry });
                        continue;
                    }
                    OtherReason::KeyNotListed
                }
            };
            other.push(Other { scope, reason });
        }
        Ok(Reply::Ok { scopes, other })
    }
}
