use std::{cell::Cell, task::Poll};

use futures_util::pin_mut;
use serde_json::json;
use tokio::sync::Notify;

use super::*;

fn table(generation: u64) -> Arc<ModuleTable> {
    Arc::new(ModuleTable::new(generation, Vec::new()))
}

#[tokio::test(start_paused = true)]
async fn keeps_a_table_until_the_next_notice() {
    let cache = Arc::new(ModuleTableCache::default());
    let calls = Cell::new(0);
    let generation = Cell::new(7);
    let fetch = || {
        calls.set(calls.get() + 1);
        futures_util::future::ready(Ok(table(generation.get()))).boxed()
    };

    cache.watch_generation(Some(7));
    let first = cache.read(false, fetch).await.unwrap();
    assert!(Arc::ptr_eq(
        &first,
        &cache.read(false, fetch).await.unwrap()
    ));
    assert_eq!(calls.get(), 1);

    cache.watch_generation(Some(8));
    generation.set(8);
    let second = cache.read(false, fetch).await.unwrap();
    assert_eq!(second.generation, 8);
    assert!(Arc::ptr_eq(
        &second,
        &cache.read(false, fetch).await.unwrap()
    ));
    assert_eq!(calls.get(), 2);
}

#[tokio::test(start_paused = true)]
async fn no_cache_before_the_first_notice_or_after_watch_loss() {
    let cache = Arc::new(ModuleTableCache::default());
    let calls = Cell::new(0);
    let fetch = || {
        calls.set(calls.get() + 1);
        futures_util::future::ready(Ok(table(7))).boxed()
    };
    cache.read(false, fetch).await.unwrap();
    cache.read(false, fetch).await.unwrap();
    assert_eq!(calls.get(), 2);

    cache.watch_generation(Some(7));
    cache.read(false, fetch).await.unwrap();
    cache.read(false, fetch).await.unwrap();
    assert_eq!(calls.get(), 3);

    cache.watch_generation(None);
    cache.read(false, fetch).await.unwrap();
    cache.read(false, fetch).await.unwrap();
    assert_eq!(calls.get(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_notice_during_fetch_leaves_the_result_uncached() {
    let cache = Arc::new(ModuleTableCache::default());
    let reply = Arc::new(Notify::new());
    let calls = Cell::new(0);
    let fetch = || {
        let call = calls.get() + 1;
        calls.set(call);
        let reply = reply.clone();
        async move {
            if call == 1 {
                reply.notified().await;
            }
            Ok(table(8))
        }
        .boxed()
    };

    cache.watch_generation(Some(7));
    let first = cache.read(false, fetch);
    pin_mut!(first);
    assert!(matches!(futures_util::poll!(&mut first), Poll::Pending));
    cache.watch_generation(Some(8));
    let after_notice = cache.read(false, fetch);
    pin_mut!(after_notice);
    assert!(matches!(
        futures_util::poll!(&mut after_notice),
        Poll::Pending
    ));
    assert_eq!(calls.get(), 1);

    reply.notify_one();
    let first = first.await.unwrap();
    let after_notice = after_notice.await.unwrap();
    assert_eq!(first.generation, 8);
    assert!(!Arc::ptr_eq(&first, &after_notice));
    assert!(Arc::ptr_eq(
        &after_notice,
        &cache.read(false, fetch).await.unwrap()
    ));
    assert_eq!(calls.get(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_fresh_read_never_joins_a_fetch_that_began_before_it() {
    let cache = Arc::new(ModuleTableCache::default());
    cache.watch_generation(Some(7));
    let replies = Arc::new(tokio::sync::Semaphore::new(0));
    let fetch = || {
        let replies = replies.clone();
        async move {
            replies.acquire().await.unwrap().forget();
            Ok(table(7))
        }
        .boxed()
    };
    let ordinary = cache.read(false, fetch);
    let fresh = cache.read(true, fetch);
    let joining = cache.read(false, fetch);
    let sharing = cache.read(false, fetch);
    pin_mut!(ordinary, fresh, joining, sharing);
    assert!(futures_util::poll!(&mut ordinary).is_pending());
    assert!(futures_util::poll!(&mut fresh).is_pending());
    assert!(futures_util::poll!(&mut joining).is_pending());
    assert!(futures_util::poll!(&mut sharing).is_pending());
    assert_eq!(cache.fetches(), 2);

    replies.add_permits(1);
    let old = ordinary.await.unwrap();
    // The end of the older fetch must not make readers start a third one.
    let late = cache.read(false, fetch).await.unwrap();
    assert!(Arc::ptr_eq(&old, &late));
    assert_eq!(cache.fetches(), 2);

    replies.add_permits(1);
    let fresh = fresh.await.unwrap();
    assert!(!Arc::ptr_eq(&old, &fresh));
    assert!(Arc::ptr_eq(&fresh, &joining.await.unwrap()));
    assert!(Arc::ptr_eq(&fresh, &sharing.await.unwrap()));
    assert!(Arc::ptr_eq(
        &fresh,
        &cache.read(false, fetch).await.unwrap()
    ));
    assert_eq!(cache.fetches(), 2);
}

#[test]
fn projecting_catalog_rows_preserves_discovery_facts() {
    for (state, running, present) in [
        (None, true, true),
        (Some("running"), true, true),
        (Some("starting"), false, true),
        (Some("restarting"), false, true),
        (Some("disabled"), false, false),
        (Some("stopped"), false, false),
        (Some("failed"), false, false),
        (Some("future-state"), false, false),
    ] {
        let entry: CatalogEntry = serde_json::from_value(json!({
            "module_id": "consumer",
            "display_name": "Package Consumer",
            "module_version": "2.5.0",
            "incarnation": "daemon-1",
            "spawn": 42,
            "state": state,
            "configured_enabled": false,
            "ready": false,
            "not_ready": {"reason": "required_capability_unprovided", "capability": "dependency/v1"},
            "first_party": true,
            "roles": [{"role": "internal_service", "service_id": catalog_consumer::SERVICE,
                       "transport": "bulk", "agent_facing": false, "operations": ["check"]}],
            "control_ops": ["one", "two"],
            "operation_titles": {"one": "A description that discovery doesn't read"},
            "capabilities": {"provides": [catalog_consumer::SKILL, "mail-source/v1"]},
            "role_declarations": {"role-lease/v1": {"roles": ["example.*"]}},
        }))
        .unwrap();
        let facts = ModuleFacts::from(entry.clone());
        assert_eq!(facts.module_id.as_ref(), entry.module_id);
        assert_eq!(facts.display_name.as_deref(), entry.display_name.as_deref());
        assert_eq!(
            facts.module_version.as_deref(),
            entry.module_version.as_deref()
        );
        assert_eq!(facts.incarnation.as_deref(), entry.incarnation.as_deref());
        assert_eq!(facts.spawn, entry.spawn);
        assert_eq!(facts.state, entry.state);
        assert_eq!(facts.ready, entry.ready);
        assert_eq!(facts.not_ready, entry.not_ready);
        assert_eq!(facts.configured_enabled, entry.configured_enabled);
        assert_eq!(facts.first_party, entry.first_party);
        assert_eq!(facts.is_running(), running);
        assert_eq!(facts.is_present(), present);
        assert_eq!(
            facts.provided().collect::<Vec<_>>(),
            entry.capabilities.unwrap().provides
        );
        assert!(facts.catalog_consumer);
        assert!(facts.role_lease.unwrap().is_ok());
    }

    let undeclared = ModuleFacts::from(CatalogEntry::new("legacy", vec![], vec![]));
    assert!(undeclared.ready);
    assert!(undeclared.not_ready.is_none());
    assert!(undeclared.provides.is_none());
    assert!(!undeclared.catalog_consumer);
    assert!(undeclared.role_lease.is_none());
}
