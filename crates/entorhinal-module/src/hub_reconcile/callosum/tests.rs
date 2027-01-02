use super::*;

#[test]
fn hub_reconcile_capability_requires_running_callosum_and_exact_provides() {
    let catalog = |modules| {
        crate::module_table::ModuleTable::from_catalog(
            serde_json::from_value(json!({"generation":1,"modules":modules})).unwrap(),
        )
    };
    let module = |id, state, provides: &[&str]| {
        json!({
            "module_id":id,"state":state,"present":true,"roles":[],"control_ops":[],
            "capabilities":{"provides":provides,"requires":[]}
        })
    };
    assert!(!advertised(&catalog(vec![])));
    assert!(!advertised(&catalog(vec![module(
        "other",
        "running",
        &[CAPABILITY]
    )])));
    assert!(!advertised(&catalog(vec![module(
        MODULE,
        "stopped",
        &[CAPABILITY]
    )])));
    assert!(!advertised(&catalog(vec![module(
        MODULE,
        "running",
        &["permission-recovery/v2"]
    )])));
    assert!(advertised(&catalog(vec![module(
        MODULE,
        "running",
        &[CAPABILITY]
    )])));
}

fn fixture(cases: &str, checksum: &str) -> Vec<Value> {
    assert_eq!(
        checksum,
        format!(
            "{}  cases.json\n",
            entorhinal_catalog::sha256_hex(cases.as_bytes())
        )
    );
    serde_json::from_str::<Value>(cases).unwrap()["cases"]
        .as_array()
        .unwrap()
        .clone()
}

macro_rules! pretag {
    ($dir:literal) => {
        fixture(
            include_str!(concat!(
                "../../../tests/fixtures/callosum-permission-recovery/",
                $dir,
                "/cases.json"
            )),
            include_str!(concat!(
                "../../../tests/fixtures/callosum-permission-recovery/",
                $dir,
                "/SHA256SUMS"
            )),
        )
    };
}

fn text(value: &Value, key: &str) -> String {
    value[key].as_str().unwrap().into()
}

fn refusal(body: &Value) -> Result<Vec<u8>, TransportError> {
    Err(TransportError::Refusal {
        code: text(body, "code"),
        detail: body.get("detail").cloned(),
        message: body
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

#[test]
fn hub_reconcile_replays_callosum_reader_pretag() {
    let mut matched = Vec::new();
    for case in pretag!("reader-v1") {
        let body = &case["request"];
        let params = &body["params"];
        if case["error"]["code"] == "recovery_not_ready" {
            assert_eq!(
                decode_hold(refusal(&case["error"])).unwrap_err().code,
                "permission_recovery_unavailable"
            );
            matched.push(text(&case, "name"));
        }
        match body["method"].as_str().unwrap() {
            method @ (HOLD | START) => {
                let incident = IncidentIdentity {
                    incident_id: text(params, "incident_id"),
                    fleet_id: text(params, "fleet_id"),
                    hub_id: text(params, "hub_id"),
                    origin: text(params, "origin"),
                };
                if method == HOLD {
                    assert_eq!(&hold_request(&incident), body);
                } else {
                    let witnesses =
                        serde_json::from_value::<Vec<String>>(params["witnesses"].clone()).unwrap();
                    if case["name"] == "unsorted_witnesses" {
                        assert!(!valid_witnesses(&witnesses));
                    } else {
                        assert_eq!(
                            &start_request(&incident, &text(params, "recovery_id"), &witnesses),
                            body
                        );
                    }
                }
            }
            "callosum.permission_recovery_preview" | "callosum.permission_recovery_override" => (),
            method => panic!("unexpected fixture method: {method}"),
        }
    }
    assert_eq!(
        matched,
        ["hold", "start", "retried_hold", "preview", "override"]
    );
}

#[test]
fn hub_reconcile_replays_callosum_status_pretag() {
    status_cases(pretag!("status-v1"));
}

#[test]
fn recovery_replays_callosum_status_v2_missing_computers_and_terminal_phases() {
    let cases = pretag!("status-v2");
    status_cases(cases.clone());
    for case in cases.iter().filter(|case| case.get("reply").is_some()) {
        let reply = &case["reply"];
        let status = decode_status(Ok(serde_json::to_vec(reply).unwrap()))
            .unwrap()
            .unwrap();
        let expected = match case["name"].as_str().unwrap() {
            "completed_non_witness"
            | "done_pending_after_restart"
            | "done_pending_capacity"
            | "done_acknowledged" => Some("complete"),
            "overridden" => Some("overridden"),
            _ => None,
        };
        assert_eq!(status.terminal_phase().map(TerminalPhase::as_str), expected);
        if case["name"] == "started_unresolved_hub" || case["name"] == "non_witness_with_blockers" {
            assert_eq!(
                status.missing_witnesses(),
                [
                    "0000000000000000000000000000000b",
                    "0000000000000000000000000000000c",
                ]
            );
        } else {
            assert!(status.missing_witnesses().is_empty());
        }
    }
}

fn status_cases(cases: Vec<Value>) {
    let mut replies = 0;
    for case in cases {
        assert_eq!(
            status_request(&text(&case["request"]["params"], "incident_id")),
            case["request"]
        );
        if let Some(reply) = case.get("reply") {
            let status = decode_status(Ok(serde_json::to_vec(reply).unwrap()))
                .unwrap()
                .unwrap();
            assert_eq!(status.held.is_none(), reply.get("held").is_none());
            assert_eq!(
                status.blocked_modules.is_none(),
                reply.get("blocked_modules").is_none()
            );
            assert_eq!(
                status.missing_witnesses.is_none(),
                reply.get("missing_witnesses").is_none()
            );
            assert_eq!(&json!(status), reply);
            replies += 1;
        } else {
            let result = decode_status(refusal(&case["error"]));
            if case["error"]["code"] == "recovery_unknown" {
                assert!(result.unwrap().is_none());
            } else {
                assert_eq!(result.unwrap_err().code, "permission_recovery_unavailable");
            }
        }
    }
    assert_eq!(replies, 9);
}

#[test]
fn hub_reconcile_replays_all_callosum_intake_pretag_cases() {
    let cases = pretag!("intake-v1");
    assert_eq!(cases.len(), 19);
    for (case, expected) in cases.iter().zip([
        "fed_not_authorized",
        "fed_not_authorized",
        "fed_not_authorized",
        "fed_bad_request",
        "fed_bad_request",
        "fed_bad_request",
        "fed_not_ready",
        "guards_pending",
        "fed_not_ready",
        "held",
        "recovery_conflict",
        "recovery_conflict",
        "fed_not_ready",
        "fed_not_ready",
        "complete",
        "complete",
        "overridden",
        "overridden",
        "recovery_conflict",
    ]) {
        let name = text(case, "name");
        let request = &case["request"];
        let params = &request["params"];
        if expected != "fed_bad_request" {
            let id = IncidentIdentity {
                incident_id: text(params, "incident_id"),
                fleet_id: text(params, "fleet_id"),
                hub_id: text(params, "hub_id"),
                origin: text(params, "origin"),
            };
            let built = match request["method"].as_str().unwrap() {
                HOLD => Some(hold_request(&id)),
                START => {
                    let witnesses: Vec<String> =
                        serde_json::from_value(params["witnesses"].clone()).unwrap();
                    assert!(valid_witnesses(&witnesses), "{name}");
                    if witnesses.binary_search(&id.origin).is_ok() {
                        Some(start_request(&id, &text(params, "recovery_id"), &witnesses))
                    } else {
                        // Callosum detects these conflicts against an earlier start.
                        // Entorhinal also refuses to build a start omitting its origin.
                        assert_eq!(expected, "recovery_conflict", "{name}");
                        None
                    }
                }
                method => panic!("unexpected intake method: {method}"),
            };
            if let Some(built) = built {
                assert_eq!(&built, request, "{name}");
            }
        }
        let result = decode_hold(case.get("reply").map_or_else(
            || refusal(&case["error"]),
            |reply| Ok(serde_json::to_vec(reply).unwrap()),
        ));
        let outcome = match expected {
            "held" => HoldOutcome::Held,
            "complete" => HoldOutcome::Finished(TerminalPhase::Complete),
            "overridden" => HoldOutcome::Finished(TerminalPhase::Overridden),
            "guards_pending" => HoldOutcome::GuardsPending {
                modules: Some(vec!["claustrum".into()]),
            },
            "fed_not_ready" => HoldOutcome::GroupNotReady,
            code => {
                let error = result.unwrap_err();
                assert_eq!(error.code, code, "{name}");
                assert_eq!(error.message, text(&case["error"], "message"), "{name}");
                assert_eq!(error.detail, case["error"].get("detail").cloned(), "{name}");
                continue;
            }
        };
        assert_eq!(result.unwrap(), outcome, "{name}");
    }
}

#[test]
fn hub_reconcile_hold_and_start_fail_closed_except_for_exact_wire_replies() {
    for invalid in [
        r#"{"held":true,"extra":1}"#,
        r#"{"phase":"complete"}"#,
        r#"{"held":false,"phase":"waiting"}"#,
        r#"{"held":true,"phase":null}"#,
        r#"{"held":true,"phase":"complete"}"#,
        r#"{"held":false}"#,
        r#"{"held":false,"phase":"complete","extra":1}"#,
        r#"{"held":true,"held":true}"#,
        r#"{"held":true"#,
    ] {
        assert_eq!(
            decode_hold(Ok(invalid.as_bytes().into())).unwrap_err().code,
            "permission_recovery_unavailable",
            "{invalid}"
        );
    }
    assert_eq!(
        decode_hold(Ok(br#"{"held":true}"#.to_vec())).unwrap(),
        HoldOutcome::Held
    );
    for (phase, expected) in [
        ("complete", TerminalPhase::Complete),
        ("overridden", TerminalPhase::Overridden),
    ] {
        assert_eq!(
            decode_hold(Ok(
                serde_json::to_vec(&json!({"held":false,"phase":phase})).unwrap()
            ))
            .unwrap(),
            HoldOutcome::Finished(expected)
        );
    }
    assert_eq!(
        decode_hold(refusal(
            &json!({"code":"guards_pending","detail":{"modules":["test-guard"]}})
        ))
        .unwrap(),
        HoldOutcome::GuardsPending {
            modules: Some(vec!["test-guard".into()])
        }
    );
    assert_eq!(
        decode_hold(refusal(&json!({"code":"fed_not_ready"}))).unwrap(),
        HoldOutcome::GroupNotReady
    );
    for (code, expected) in [
        ("recovery_not_ready", "permission_recovery_unavailable"),
        ("recovery_conflict", "recovery_conflict"),
        ("future_error", "permission_recovery_unavailable"),
    ] {
        assert_eq!(
            decode_hold(refusal(&json!({"code":code})))
                .unwrap_err()
                .code,
            expected
        );
    }
}
