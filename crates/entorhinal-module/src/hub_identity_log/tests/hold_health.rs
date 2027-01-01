use super::*;
use crate::ProjectsHandler;
use subc_client_rs::ModuleHandler;

struct Names(Option<&'static str>);

#[async_trait::async_trait]
impl PeerKeysRead for Names {
    async fn peer_keys_read(&self) -> Result<Vec<PeerAnchor>, HandlerError> {
        Ok(Vec::new())
    }

    async fn own_fingerprint(&self) -> Result<String, HandlerError> {
        Ok("self-fingerprint".into())
    }

    async fn computer_display_name(&self, writer: &str) -> Option<String> {
        assert_eq!(writer, C);
        self.0.map(str::to_owned)
    }
}

async fn hold_for_unknown_writer(
    stored: Option<&str>,
    roster: Option<&'static str>,
) -> subc_client_rs::HealthReport {
    let (_scratch, mut tail) = tail_with(0, A, Vec::new());
    let c = Arc::new(TestKeys::with_seed(41));
    let signer = ClaustrumCredentialResolver::with_target(c.clone(), 0);
    let entry = signed_with(
        &signer,
        tail.link.vault.as_ref(),
        1,
        (C, 0),
        "member.key",
        key_body(C, &c, &[&c]),
        1,
    )
    .await;
    put(&tail, &entry);
    Arc::get_mut(&mut tail.link).unwrap().peers = Arc::new(Names(roster));
    if let Some(name) = stored {
        tail.sql
            .test_store()
            .apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO member_name(author,display_name) VALUES(?1,?2)",
                    rusqlite::params![C, name],
                )?;
                Ok(())
            })
            .unwrap();
    }
    let health = tail.health.clone();
    let feed = crate::hub_transport::test_tail_feed(health.clone(), 0, move |_| {
        futures_util::stream::iter([Some(LogDelivery {
            sequence: 1,
            bytes: entry.bytes.clone(),
        })])
        .chain(futures_util::stream::pending())
    });
    let mut handler = ProjectsHandler::with_runtime("writer-hold".into(), || 7);
    handler.health = health.clone();
    health.store_ready.store(true, Ordering::Relaxed);
    let task = tokio::spawn(tail.run(feed));
    wait_until(|| health.log_state.load(Ordering::Acquire) == 9).await;
    let report = handler.health().await;
    task.abort();
    let _ = task.await;
    report
}

#[tokio::test]
async fn hub_writer_unknown_health_prefers_store_then_roster_name() {
    for (stored, roster, expected) in [
        (Some("Studio"), Some("Old name"), "Studio"),
        (None, Some("Laptop"), "Laptop"),
    ] {
        let report = hold_for_unknown_writer(stored, roster).await;
        assert_eq!(report.detail.as_deref(), Some("writer_unknown"));
        assert_eq!(
            report.summary.as_deref(),
            Some(
                format!("Waits for {expected}: switch it on once, or remove it from your account.")
                    .as_str()
            )
        );
    }
}

#[tokio::test]
async fn hub_writer_unknown_health_never_uses_the_writer_id_as_a_name() {
    for (stored, roster) in [(None, None), (Some(C), Some(C))] {
        let report = hold_for_unknown_writer(stored, roster).await;
        assert_eq!(report.detail.as_deref(), Some("writer_unknown"));
        assert_eq!(report.summary.as_deref(), Some("Waits for a computer that hasn't answered yet: switch on your other computers once."));
    }
}
