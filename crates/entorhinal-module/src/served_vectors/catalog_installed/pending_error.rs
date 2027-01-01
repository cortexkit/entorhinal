use super::readiness::{select, stage, WatchSink};
use super::*;
use entorhinal_core::catalog_pin_source::PinSource;

const MODULE: &str = "basal";
const CODE: &str = "consumer_unavailable";

/// The failure the install worker records when the module that uses these
/// packages doesn't answer its check, as `catalog_consumer` reports it.
fn unavailable() -> HandlerError {
    HandlerError {
        code: CODE.into(),
        message: format!("catalog consumer {MODULE} is unavailable"),
        detail: Some(
            json!({"module_id":MODULE,"reason":"NoReply","package":format!("{FLOW}@2.0.0")}),
        ),
    }
}

async fn install_status(f: &Fixture) -> Value {
    f.success(
        DIRECT,
        crate::catalog_install_target::INSTALL_STATUS,
        json!({}),
    )
    .await
}

/// A package update waits while the install worker's build fails on a module
/// that uses it, then the next build succeeds. Reads carry `pending_error`
/// only while the failure stands, and the watch sends a frame when it appears
/// and when it clears.
pub(super) async fn record_pending_error() {
    let f = Fixture::new("catalog-installed-pending-error").await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let flow = pin(FLOW, Kind::Flow, None, true);
    select(&store, "pending-base", vec![flow.clone()]);
    assert_eq!(
        stage(&store, "pending-base-ready", &[MODULE], false),
        "ready"
    );
    store
        .catalog_ack_install_generation("pending-base-ready", MODULE, 701)
        .unwrap();
    let mut update = flow;
    update.version = "2.0.0".into();
    update.range = Some("=2.0.0".into());
    let PinSource::Catalog(digests) = &mut update.source else {
        unreachable!()
    };
    digests.archive_sha256 = "d".repeat(64);
    select(&store, "pending-update", vec![update]);

    let watch = crate::watches::CATALOG_INSTALLED;
    let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sink = WatchSink {
        notices,
        cancel: Default::default(),
    };
    let request = json!({"method":watch,"params":{}}).to_string();
    let stream = f.handler.serve_watch(&sink, request.as_bytes(), READER);
    let work = f.handler.install_work();
    let client = async {
        let mut frames = vec![received.recv().await.unwrap()];
        assert!(
            work.record_build_failure(Some(CODE.into()), Some(&unavailable()))
                .await
        );
        f.handler.commits.notify_waiters();
        frames.push(received.recv().await.unwrap());
        let (failing, reply) = f.record(METHOD, json!({})).await;
        let expected = json!({"code":CODE,"module_id":MODULE,"package":format!("{FLOW}@2.0.0")});
        assert_eq!(reply["result"]["pending_error"], expected);
        let rows: Vec<_> = reply["result"]["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| json!([row["version"], row["here"], row["waiting_for"]]))
            .collect();
        assert_eq!(
            json!(rows),
            json!([["1.0.0", "active", null], ["2.0.0", "waiting", []]])
        );
        let op = crate::catalog_install_target::INSTALL_STATUS;
        let HandlerOutcome::Response(bytes) = f.outcome(DIRECT, op, json!({})).await else {
            panic!("expected a status reply");
        };
        let status = String::from_utf8(bytes).unwrap();
        let decoded: Value = serde_json::from_str(&status).unwrap();
        assert_eq!(decoded["result"]["pending_error"], expected);
        let status = format!("  {{\"op\":{op:?},\"request\":{{}},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{status}}}");

        // The next build succeeds: its generation waits for the module's
        // acknowledgement and the failure clears.
        assert_eq!(
            stage(&store, "pending-update-ready", &[MODULE], false),
            "ready"
        );
        assert!(work.record_build_failure(None, None).await);
        f.handler.commits.notify_waiters();
        frames.push(received.recv().await.unwrap());
        let (recovered, reply) = f.record(METHOD, json!({})).await;
        assert!(reply["result"].get("pending_error").is_none(), "{reply}");
        assert_eq!(
            reply["result"]["packages"][1]["waiting_for"],
            json!([MODULE])
        );
        assert!(install_status(&f).await.get("pending_error").is_none());
        sink.cancel.notify_one();
        (frames, failing, status, recovered)
    };
    let (outcome, (notices, failing, status, recovered)) =
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            tokio::join!(stream, client)
        })
        .await
        .expect("catalog.installed_watch must notice the install failure");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    // Frames stay bare resync notices: one when the failure appears and one
    // when it clears, each telling the reader to read catalog.installed again.
    let frames = notices
        .into_iter()
        .enumerate()
        .map(|(seq, bytes)| {
            let notice = String::from_utf8(bytes).unwrap();
            let expected = json!({
                "kind":"resync","cursor":{"incarnation":INCARNATION,"seq":seq}
            });
            assert_eq!(serde_json::from_str::<Value>(&notice).unwrap(), expected);
            format!("{{\"type\":\"StreamData\",\"body\":{notice}}}")
        })
        .collect::<Vec<_>>()
        .join(",");
    published_file(
        DIRECTORY,
        "pending-error.json",
        vec![
            failing,
            status,
            recovered,
            format!(
                "  {{\"op\":{watch:?},\"request\":{{}},\"principal\":{{\"kind\":\"reserved\",\"moduleId\":{READER_MODULE:?}}},\"frames\":[{frames}]}}"
            ),
        ],
    );
}
