use super::Unpaired;
use entorhinal_core::{catalog_agent::CatalogPin, catalog_install_target::InstalledBy};
use serde_json::json;
use std::sync::atomic::Ordering;

#[tokio::test(start_paused = true)]
async fn catch_up_does_not_replace_an_install_set_without_review() {
    let computer = Unpaired::start();
    let store = &computer.hub.store;
    let pin: CatalogPin = serde_json::from_value(json!({
        "name":"@example/assistant","version":"1.0.0","kind":"skill","root":true,
        "range":"=1.0.0","manifest_sha256":"11".repeat(32),
        "archive_sha256":"22".repeat(32),"publisher_fingerprint":"33".repeat(32),
    }))
    .unwrap();
    crate::catalog_agent::tests::install_target::replace_pins(
        store,
        vec![pin.clone()],
        "only-package",
    );
    computer.hub.reachable.store(true, Ordering::SeqCst);
    computer.handler.wake_uninstalled_catch_up();
    computer.at(7).await;
    assert_eq!(store.hub_log_base().unwrap(), None);
    assert_eq!(store.identity_log_status().unwrap().state, "disabled");
    assert!(!store.enable_registry_is_empty().unwrap());
    assert!(store.hub_join_result().unwrap().is_none());
    assert_eq!(
        store.catalog_install_selection().unwrap().pins[0].name,
        "@example/assistant"
    );

    // A starter package comes to every new computer by itself, so a computer
    // that has nothing else still joins without a review.
    crate::catalog_agent::tests::install_target::replace_pins_installed_by(
        store,
        vec![pin],
        InstalledBy::Default,
        "starter-package",
    );
    assert!(store.enable_registry_is_empty().unwrap());
    computer.handler.wake_uninstalled_catch_up();
    computer.at(14).await;
    computer.assert_joined();
    computer.stop().await;
}
