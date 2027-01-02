use super::*;
use crate::catalog_network::Limits;
use futures_util::{stream, StreamExt, TryStreamExt};

impl ProjectsHandler {
    pub(super) async fn theme_published(&self, received: Instant) -> Result<Vec<u8>, HandlerError> {
        let scopes = self.theme_publishable_scopes(received).await?;
        if scopes.is_empty() {
            return encode_result(json!({"themes": []}));
        }
        let (names, allowlist) = self
            .theme_sql(|store| {
                let names = crate::catalog_publish::theme_publish_names(store.store_folder())?;
                let allowlist = store
                    .catalog_registries()
                    .map_err(|_| unreachable())?
                    .into_iter()
                    .map(|r| r.url)
                    .collect::<Vec<_>>();
                Ok((names, allowlist))
            })
            .await?;
        let mut clients = BTreeMap::new();
        for scope in scopes {
            let client = self
                .catalog_publish
                .theme_client(&scope.registry, &allowlist, Limits::MODULE)
                .map_err(proof_error)?;
            clients.insert(scope.scope, client);
        }
        let candidates: Vec<_> = names
            .into_iter()
            .filter_map(|name| {
                let mapped = wire::name(&name).ok()?;
                let client = clients.get(&format!("@{}", mapped.scope))?.clone();
                Some((name, mapped, client))
            })
            .collect();
        let replies = stream::iter(candidates)
            .map(|(name, mapped, client)| async move {
                let versions = wire::looks(&client, &mapped).await?;
                Ok::<_, HandlerError>(
                    (!versions.is_empty()).then(|| json!({"name": name, "versions": versions})),
                )
            })
            .buffered(4)
            .try_filter_map(|row| async move { Ok(row) })
            .try_collect::<Vec<_>>();
        let themes =
            tokio::time::timeout_at(received + std::time::Duration::from_secs(110), replies)
                .await
                .map_err(|_| unreachable())??;
        encode_result(json!({"themes": themes}))
    }
}
