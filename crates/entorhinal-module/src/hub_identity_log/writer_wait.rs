use super::*;

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Tail<T, U> {
    pub(super) async fn report_log_hold(&self, error: &HandlerError) {
        let writer = error
            .detail
            .as_ref()
            .and_then(|detail| detail["writer"].as_str());
        let name = match (error.code.as_str(), writer) {
            ("writer_unknown", Some(writer)) => self.writer_display_name(writer).await,
            _ => None,
        };
        self.health.hub.set_named_log_hold(Some(error), name);
    }

    async fn writer_display_name(&self, writer: &str) -> Option<String> {
        let deadline = Instant::now() + Duration::from_secs(2);
        let id = String::from(writer);
        let stored = self
            .sql
            .run(deadline, "hub_log_hold_writer", move |store| {
                Ok(store.member_names(&[id])?.into_iter().next().flatten())
            })
            .await
            .ok()
            .flatten();
        if let Some(name) = stored
            .as_deref()
            .and_then(|name| display_name(name, writer))
        {
            return Some(name);
        }
        // Health never asks another module or reads SQLite. Resolve the name
        // when the tail reports the hold, not on each health request.
        let from_roster = timeout_at(deadline, self.link.peers.computer_display_name(writer))
            .await
            .ok()
            .flatten()?;
        display_name(&from_roster, writer)
    }
}

fn display_name(name: &str, writer: &str) -> Option<String> {
    let name = crate::member::valid_name(name)?;
    (!name.to_ascii_lowercase().contains(writer)
        && !name.chars().any(char::is_control)
        && !(name.len() == 32 && name.bytes().all(|byte| byte.is_ascii_hexdigit())))
    .then_some(name)
}
