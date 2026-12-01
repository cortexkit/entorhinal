use crate::mutations::tests::Fixture;
use serde_json::json;

#[test]
fn hub_join_history_reads_completed_rows_in_sequence_order() {
    let fixture = Fixture::new("hub-join-history");
    let store = &fixture.store;
    let first_hub = "ab".repeat(32);
    let second_hub = "cd".repeat(32);
    let changes = json!([
        {"kind":"project","old_id":"pj-0000000000000001","new_id":"pj-0000000000000002"}
    ]);
    store
        .db
        .with_conn_fenced(|conn| {
            // Sequence order must win even if the second join's clock is behind.
            conn.execute(
                "INSERT INTO hub_join_result VALUES(2,?1,'{}','[]',100)",
                [&second_hub],
            )?;
            conn.execute(
                "INSERT INTO hub_join_result VALUES(1,?1,'{}',?2,200)",
                [&first_hub, &changes.to_string()],
            )?;
            conn.execute(
                "INSERT INTO pending_join VALUES(1,?1,'new','old','{}',0)",
                ["ef".repeat(32)],
            )?;
            Ok(())
        })
        .unwrap();

    let joins = store.hub_join_history().unwrap();
    assert_eq!(joins.len(), 2);
    assert_eq!((joins[0].seq, joins[0].done_at_ms), (1, 200));
    assert_eq!(joins[0].hub_id, first_hub);
    assert_eq!(joins[0].id_changes, changes);
    assert_eq!((joins[1].seq, joins[1].done_at_ms), (2, 100));
    assert_eq!(joins[1].hub_id, second_hub);
    assert_eq!(joins[1].id_changes, json!([]));
}
