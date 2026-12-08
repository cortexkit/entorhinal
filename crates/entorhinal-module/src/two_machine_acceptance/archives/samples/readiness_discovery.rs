use super::*;
use crate::{
    log_client::{LogTransport, TransportError},
    participant_discovery::ParticipantDiscovery,
};
use subc_client_rs::{CatalogList, SupervisorListResponse};

struct DiscoveryUnavailable;

#[async_trait]
impl ParticipantDiscovery for DiscoveryUnavailable {
    async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
        Err(TransportError::Unavailable)
    }

    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        Err(TransportError::Unavailable)
    }

    async fn open_participant(&self, _: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        Err(TransportError::Unavailable)
    }
}

#[tokio::test(start_paused = true)]
async fn install_readiness_refresh_survives_discovery_failure() {
    drive(async {
        let world = World::new().await;
        world
            .peers
            .0
            .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        let a = world.machine(A, &[]);
        let b = world.machine(B, TARGET);
        claim_ready(&a, "held_here").await;
        b.residence_caught_up().await;
        let mut worker = b.worker();
        worker.discovery = Arc::new(DiscoveryUnavailable);
        let mut invalid_formats = Default::default();
        let refresh = crate::move_driver::refresh_node;
        refresh(&worker, &mut invalid_formats).await.unwrap();
        assert!(a.watched_node(B).await.is_none());

        a.publish_node().await;
        install_readiness::stage(&b, "empty", None);
        b.publish_node().await;
        let key = hub_moves::node_key(B);
        let body = || {
            a.machine
                .store()
                .hub_kv_cached(&key)
                .unwrap()
                .unwrap()
                .body
                .unwrap()
        };
        a.residence_caught_up().await;
        assert!(a.watched_node(B).await.is_some());
        let before = body();
        assert!(before["install_pin_digest"].is_string());
        assert_eq!(before["install_trust_waiting"], json!([]));

        b.append_catalog_fixture(
            "waiting-for-trust",
            install_readiness::selection(Some("first")),
        )
        .await;
        refresh(&worker, &mut invalid_formats).await.unwrap();
        a.residence_caught_up().await;
        assert!(a.watched_node(B).await.is_some());
        let after = body();
        assert_eq!(
            after["install_trust_waiting"],
            json!(["@example/alpha@1.0.0", "@example/zulu@1.0.0"])
        );
        for field in ["participants", "engram_hub_cuts"] {
            assert_eq!(
                entorhinal_catalog::jcs::to_string(&after[field]).unwrap(),
                entorhinal_catalog::jcs::to_string(&before[field]).unwrap()
            );
        }
        install_readiness::refused(&a).await;
        ArchiveMachine::close_all([a, b]).await;
    })
    .await;
}
