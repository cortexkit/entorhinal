use super::{registration, Fixture, OTHER};
use crate::{NetworkStamp, RegistryStore, SessionEnd};
use rusqlite::types::Value;

fn session_tables(store: &RegistryStore) -> Vec<Vec<Vec<Value>>> {
    store
        .read(|conn| {
            [
                "SELECT * FROM session_binding ORDER BY ref_kind, ref",
                "SELECT * FROM session_network ORDER BY ref_kind, ref, since_ms",
                "SELECT * FROM session_registration_clock ORDER BY id",
            ]
            .into_iter()
            .map(|sql| {
                let mut stmt = conn.prepare(sql)?;
                let columns = stmt.column_count();
                let rows = stmt.query_map([], |row| {
                    (0..columns)
                        .map(|column| row.get::<_, Value>(column))
                        .collect()
                })?;
                rows.collect::<rusqlite::Result<_>>()
            })
            .collect()
        })
        .unwrap()
}

#[test]
fn session_registration_revision_refusal_leaves_every_binding_unchanged() {
    let f = Fixture::new();
    let old = f
        .store
        .register_session(&registration("before", Some("old-runner"), 100))
        .unwrap();
    let mut newest = registration("newest", Some("new-runner"), 200);
    newest.network = Some(NetworkStamp {
        network: "yes",
        clock: || 210,
    });
    let current = f.store.register_session(&newest).unwrap();
    assert!(old.registration_revision < current.registration_revision);
    assert_eq!(
        f.store
            .end_session("broca", "newest", Some("new-runner"), false, 250)
            .unwrap(),
        SessionEnd::Ended { ended_at_ms: 250 }
    );
    f.bind(
        OTHER,
        "another-fonsos-ref",
        140,
        Some("another-runner"),
        Some(150),
    );
    let before = session_tables(&f.store);
    assert_eq!(before[0].len(), 2);

    let mut stale = registration("before", Some("old-runner"), 300);
    stale.project_root = Some("/old-project");
    stale.network = Some(NetworkStamp {
        network: "no",
        clock: || 310,
    });
    let error = f
        .store
        .register_session_checked(&stale, None, Some(old.registration_revision))
        .unwrap_err();
    assert_eq!(error.code, "registration_changed");
    let detail = error.detail.unwrap();
    assert_eq!(detail["current"]["registered_at_ms"], 200);
    assert_eq!(detail["current"]["ended_at_ms"], 250);
    assert_eq!(detail["current"]["runner"], "new-runner");
    assert_eq!(session_tables(&f.store), before);
}
