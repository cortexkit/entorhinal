use super::{
    cli_path, cli_usage, CallFailure, CliCaller, Command, Value, AGENT_WRITE_NOTICE, EXIT_REFUSED,
    EXIT_TRANSPORT,
};
use crate::catalog_consumer::review_v2::unchanged_plugin_sign_in;
use crate::catalog_install_target::remove::{PREVIEW as PREVIEW_ALL, REMOVE as REMOVE_ALL};
use crate::catalog_install_target::review_v2::{APPLY, PACKAGE_CHANGELOG, PREPARE, SOURCE};
use crate::catalog_install_target::SET;
use crate::catalog_network::{Limits, DEFAULT_RETRY_AFTER_SECONDS, MAX_RETRY_AFTER_SECONDS};
use crate::catalog_publish::{
    APPROVAL_BUDGET, PREVIEW_RELEASE, PUBLISH, PUBLISH_RELEASE, UNWITHDRAW, WITHDRAW,
};
use serde_json::json;
use std::{future::Future, time::Duration};

pub(super) async fn label_install_failure(
    consumer: &subc_client_rs::SubcConsumer,
    value: &mut Value,
) {
    let Some(id) = value["pending_error"]["module_id"].as_str() else {
        return;
    };
    // Display names are only for the human output. The JSON path keeps the
    // original reply, and a failed lookup must not hide the install status.
    let names = consumer
        .catalog_list()
        .await
        .ok()
        .into_iter()
        .flat_map(|list| list.modules)
        .filter_map(|entry| Some((entry.module_id, entry.display_name?)))
        .collect();
    value["pending_error"]["display_name"] =
        json!(crate::move_admission::module_display_name(id, &names));
}

pub(super) fn render_install_status(
    value: &Value,
    out: &mut impl std::io::Write,
) -> std::io::Result<()> {
    match value["active"]["state"].as_str() {
        Some("active") => writeln!(out, "This computer has packages ready to use.")?,
        Some("degraded") => writeln!(out, "Some installed packages cannot be used.")?,
        _ => writeln!(out, "No packages are ready to use on this computer.")?,
    }
    let ready = value["ready"].as_array().into_iter().flatten();
    if ready.clone().next().is_some() {
        writeln!(out, "A package change is ready and waiting to take effect.")?;
    }
    let skipped: std::collections::BTreeSet<_> = std::iter::once(&value["active"])
        .chain(ready)
        .flat_map(|generation| generation["skipped"].as_array().into_iter().flatten())
        .filter_map(|package| {
            Some((
                package["name"].as_str()?,
                package["version"].as_str()?,
                package["reason"].as_str()?,
            ))
        })
        .collect();
    for (name, version, reason) in skipped {
        let why = match reason {
            "module_off" => "a module it needs is turned off",
            "capability_missing" => "it needs a feature this computer does not have",
            "no_consumer" => "no module on this computer can use it",
            "dependent_skipped" => "no package that needs it was included",
            _ => "it cannot be used on this computer",
        };
        writeln!(out, "{name}@{version} was left out because {why}.")?;
    }
    let error = &value["pending_error"];
    if let Some(code) = error["code"].as_str() {
        let package = error["package"].as_str().unwrap_or("the packages");
        if let Some(id) = error["module_id"].as_str() {
            let module = error["display_name"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    crate::move_admission::module_display_name(id, &Default::default())
                });
            let why = match code {
                "consumer_refused" => "refused to prepare",
                "consumer_unavailable" => "is not available to prepare",
                "source_hash_mismatch" => "found unexpected contents in",
                "source_hash_pending" => "has not verified the contents of",
                _ => "could not prepare",
            };
            writeln!(out, "{module} {why} {package}.")?;
        } else {
            let why = match code {
                "publisher_trust_required" => "Waiting for approval of the publisher.",
                "consumer_refused" => "A module refused to prepare the packages.",
                "consumer_unavailable" => "Waiting for a module to prepare the packages.",
                "source_hash_mismatch" => "A package's contents did not match what was expected.",
                _ => "The package change could not be prepared.",
            };
            writeln!(out, "{why}")?;
        }
    }
    Ok(())
}

pub(super) fn build_publish(command: &Command, cwd: &str) -> Result<(String, Value), String> {
    let (method, directory, field) = if command.verb == "publish-release" {
        (PUBLISH_RELEASE, "release-dir", "release_dir")
    } else {
        (PUBLISH, "package dir", "package_dir")
    };
    let verb = &command.verb;
    if command.args.len() != 5 {
        return Err(format!(
            "{verb} needs <{directory}> --registry <url> --scope <name>"
        ));
    }
    let mut registry = None;
    let mut scope = None;
    for pair in command.args[1..].as_chunks::<2>().0 {
        match pair[0].as_str() {
            "--registry" if registry.is_none() => registry = Some(&pair[1]),
            "--scope" if scope.is_none() => scope = Some(&pair[1]),
            _ => {
                return Err(format!(
                    "{verb} accepts only --registry and --scope, once each"
                ))
            }
        }
    }
    let registry = registry.ok_or_else(|| format!("{verb} needs --registry"))?;
    let scope = scope.ok_or_else(|| format!("{verb} needs --scope <name>"))?;
    let scope = if scope.starts_with('@') {
        scope.clone()
    } else {
        format!("@{scope}")
    };
    Ok((
        method.into(),
        json!({
            (field): cli_path(&command.args[0], cwd, true)?,
            "registry": registry,
            "scope": scope,
        }),
    ))
}

pub(super) fn build_status_change(command: &Command) -> Result<(String, Value), String> {
    let verb = &command.verb;
    let (method, flags) = if verb == "withdraw" {
        (WITHDRAW, "--reason <text> [--registry <url>]")
    } else {
        (UNWITHDRAW, "[--reason <text>] [--registry <url>]")
    };
    let fail =
        || format!("{verb} needs <name>@<version> {flags}, for example @scope/plugin-tools@1.0.0");
    let mut subject = None;
    let mut reason = None;
    let mut registry = None;
    let mut args = command.args.iter();
    while let Some(arg) = args.next() {
        let (slot, value) = match arg.as_str() {
            "--reason" => (&mut reason, args.next()),
            "--registry" => (&mut registry, args.next()),
            flag if flag.starts_with('-') => return Err(fail()),
            _ => (&mut subject, Some(arg)),
        };
        if slot.is_some() {
            return Err(fail());
        }
        *slot = Some(value.ok_or_else(fail)?);
    }
    let (name, version) = split_subject(subject.ok_or_else(fail)?);
    let version = version.ok_or_else(fail)?;
    if !entorhinal_catalog::names::map_name(name).is_ok_and(|n| n.canonical == name)
        || version
            .parse::<entorhinal_catalog::semver::Version>()
            .is_err()
    {
        return Err(fail());
    }
    if verb == "withdraw" && reason.is_none() {
        return Err("withdraw needs --reason <text>".into());
    }
    let mut params = json!({"package": name, "version": version});
    if let Some(reason) = reason {
        if reason.trim().is_empty() {
            return Err("--reason needs a non-empty value".into());
        }
        params["reason"] = json!(reason);
    }
    if let Some(registry) = registry {
        params["registry"] = json!(registry);
    }
    Ok((method.into(), params))
}

pub(super) fn format_status_change(value: &Value) -> String {
    let version = super::text(&value["version"]);
    // An update always has a higher number, so a lower repaired version would
    // never reach these computers.
    let (verb, next) = if value["action"] == "withdraw" {
        (
            "Withdrawn",
            format!("\nComputers that have {version} keep it until a higher version is published."),
        )
    } else {
        ("Restored", String::new())
    };
    format!(
        "{verb} {}@{version} on {} (sequence {}){next}",
        super::text(&value["name"]),
        super::text(&value["registry"]),
        super::text(&value["sequence"]),
    )
}

pub(super) async fn execute_release(
    caller: &impl CliCaller,
    params: Value,
    output: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    execute_release_with(caller, params, output, tokio::time::sleep, |seconds| {
        (chrono::Local::now() + chrono::Duration::seconds(seconds as i64))
            .format("%H:%M")
            .to_string()
    })
    .await
}

async fn execute_release_with<F: Future<Output = ()>>(
    caller: &impl CliCaller,
    mut params: Value,
    output: &mut impl std::io::Write,
    mut sleep: impl FnMut(Duration) -> F,
    mut wake_time: impl FnMut(u64) -> String,
) -> Result<Value, (u8, String)> {
    let preview = caller
        .call(
            PREVIEW_RELEASE,
            json!({"release_dir": params["release_dir"], "scope": params["scope"]}),
            subc_client_rs::CallOptions {
                timeout: APPROVAL_BUDGET + Duration::from_secs(5),
                ..Default::default()
            },
        )
        .await
        .map_err(CallFailure::display)?;
    let invalid = || (EXIT_TRANSPORT, "invalid catalog release preview".into());
    let packages = preview["packages"].as_array().ok_or_else(invalid)?;
    let digest = preview["release_digest"]
        .as_str()
        .filter(|s| entorhinal_catalog::is_hex(s, 64))
        .ok_or_else(invalid)?;
    let print_error = |e| {
        (
            EXIT_TRANSPORT,
            format!("print catalog release preview: {e}"),
        )
    };
    for package in packages {
        let name = package["name"].as_str().ok_or_else(invalid)?;
        let version = package["version"].as_str().ok_or_else(invalid)?;
        let kind = package["kind"].as_str().ok_or_else(invalid)?;
        let sha = package["archive_sha256"].as_str().ok_or_else(invalid)?;
        writeln!(output, "{name} {version} ({kind}) SHA256 {sha}").map_err(print_error)?;
    }
    writeln!(output, "Release digest: {digest}\n{AGENT_WRITE_NOTICE}").map_err(print_error)?;
    output.flush().map_err(print_error)?;

    params["release_digest"] = json!(digest);
    // The command has no request-key flag. The same canonical directory and
    // preview can resume a partial release when the operator reruns the command.
    let bytes = serde_json::to_vec(&params).expect("CLI publish parameters serialize");
    params["request_key"] = json!(entorhinal_catalog::sha256_hex(&bytes));
    let total = packages.len();
    let timeout = APPROVAL_BUDGET
        + Duration::from_secs(total as u64)
        + Limits::MODULE.archive_timeout * total.max(1) as u32
        + Duration::from_secs(30);
    let mut previous_done = 0;
    let mut consecutive_stalls = 0;
    loop {
        let reply = caller
            .call(
                PUBLISH_RELEASE,
                params.clone(),
                subc_client_rs::CallOptions {
                    timeout,
                    ..Default::default()
                },
            )
            .await
            .map_err(CallFailure::display)?;
        let entries = reply["packages"].as_array().map_or(&[][..], Vec::as_slice);
        let Some(refusal) = entries
            .iter()
            .find(|entry| entry["status"] == "refused" && entry["code"] == "rate_limited")
        else {
            return Ok(reply);
        };
        let done = entries
            .iter()
            .filter(|entry| {
                matches!(
                    entry["status"].as_str(),
                    Some("published" | "already_published")
                )
            })
            .count();
        consecutive_stalls = if done > previous_done {
            0
        } else {
            consecutive_stalls + 1
        };
        if consecutive_stalls >= 120 {
            return Ok(reply);
        }
        previous_done = done;

        let wait_secs = refusal["detail"]["retry_after_seconds"]
            .as_u64()
            .unwrap_or(DEFAULT_RETRY_AFTER_SECONDS)
            .clamp(1, MAX_RETRY_AFTER_SECONDS);
        let next = wake_time(wait_secs);
        let print_error = |e| {
            (
                EXIT_TRANSPORT,
                format!("print catalog release progress: {e}"),
            )
        };
        writeln!(output, "{done} of {total} published, next at {next}").map_err(print_error)?;
        output.flush().map_err(print_error)?;
        sleep(Duration::from_secs(wait_secs)).await;
    }
}

pub(super) fn is_remove(method: &str) -> bool {
    method == REMOVE_ALL
}

pub(crate) async fn execute_computer_edit(
    caller: &impl CliCaller,
    command: &Command,
    method: &str,
    params: Value,
    output: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    let _ = writeln!(output, "{AGENT_WRITE_NOTICE}");
    let review_v2 = method == PREPARE;
    let review = caller
        .call(
            method,
            params.clone(),
            super::placement_call_options(method),
        )
        .await
        .map_err(CallFailure::display)?;
    if review["state"] != "review" {
        // A settled or no-op reply already finished (or had nothing to write)
        // and must be returned as-is rather than rejected or applied again.
        if !review_v2 || review.get("noop").is_some() || review["state"] == "applied" {
            return Ok(review);
        }
        return Err((EXIT_TRANSPORT, "invalid package review response".into()));
    }

    let print_error = |error| (EXIT_TRANSPORT, format!("print package review: {error}"));
    write_computer_review(output, &review, command.json).map_err(print_error)?;
    if command.show_source {
        write_review_sources(caller, output, &review).await?;
    }
    output.flush().map_err(print_error)?;
    let selections = if let Some(picks) = review.get("picks") {
        Some(empty_selections(picks).ok_or_else(|| {
            let message = if params["change"]["update"].is_array() {
                "this batch needs choices; the terminal cannot approve it"
            } else {
                "this package needs choices and must be approved in the Alfonso app"
            };
            (EXIT_REFUSED, message.into())
        })?)
    } else {
        None
    };
    if let Some(need) = blocking_needs(&review).next() {
        let mut connection = super::text(&need["provider"]);
        if let Some(resource) = need["resource"].as_str() {
            connection.push_str(&format!(" ({resource})"));
        }
        connection.retain(|c| !c.is_control());
        return Err((
            EXIT_REFUSED,
            format!("Connect {connection} in the Alfonso app before approving this change"),
        ));
    }
    let digest = review["review_digest"]
        .as_str()
        .filter(|value| entorhinal_catalog::is_hex(value, 64))
        .ok_or_else(|| (EXIT_TRANSPORT, "invalid package review digest".into()))?;

    let has_picks = selections.is_some();
    let mut approval = json!({"review_digest":digest});
    if let Some(selections) = selections {
        approval["selections"] = selections;
    }
    let (method, params) = if review_v2 {
        let id = review["review_id"]
            .as_str()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| (EXIT_TRANSPORT, "invalid package review id".into()))?;
        let key = super::project_request_key()
            .map_err(|error| (EXIT_TRANSPORT, format!("generate request key: {error}")))?;
        approval["request_key"] = json!(key);
        approval["review_id"] = json!(id);
        (APPLY, approval)
    } else {
        let mut params = params;
        params["approve"] = approval;
        (SET, params)
    };

    if has_picks {
        writeln!(
            output,
            "No new Fonsos get access. You can make choices later in the Alfonso app."
        )
        .map_err(print_error)?;
    }
    writeln!(
        output,
        "Verify it's you on this computer to confirm the package change."
    )
    .map_err(print_error)?;
    output.flush().map_err(print_error)?;
    // The digest identifies the review; the daemon still asks the operator to confirm.
    match caller
        .call(method, params, super::placement_call_options(method))
        .await
    {
        Err(CallFailure::ReviewChanged { message, review }) => {
            write_computer_review(output, &review, command.json).map_err(print_error)?;
            if command.show_source {
                write_review_sources(caller, output, &review).await?;
            }
            output.flush().map_err(print_error)?;
            Err((
                EXIT_REFUSED,
                format!("review_changed: {message}; rerun the command to continue"),
            ))
        }
        other => {
            let result = other.map_err(CallFailure::display)?;
            if result["state"] == "applied" {
                if let Some(plugin) = new_plugin(&review) {
                    writeln!(
                        output,
                        "No Fonso can use {plugin} yet. Open it in Alfonso under Connections and choose the Fonsos."
                    )
                    .map_err(print_error)?;
                }
            }
            Ok(result)
        }
    }
}

/// The plugin that this review brings to the computer for the first time. It
/// belongs to no Fonso until a person chooses some, which only the app offers.
/// After an update the Fonsos keep the access they had.
fn new_plugin(review: &Value) -> Option<String> {
    let subject = &review["subject"];
    if subject["kind"] != "plugin" {
        return None;
    }
    let row = review["packages"]
        .as_array()?
        .iter()
        .find(|row| row["name"] == subject["name"] && row["status"] == "added")?;
    let title = row
        .get("title")
        .or_else(|| subject.get("title"))
        .unwrap_or(&row["name"]);
    Some(single_line(&super::text(title)))
}

/// Reads each flow script a review names through `catalog.review_source` and
/// prints it only after its bytes match the review's SHA-256. Used by
/// `--show-source` so the compact summary can leave scripts out by default.
async fn write_review_sources(
    caller: &impl CliCaller,
    output: &mut impl std::io::Write,
    review: &Value,
) -> Result<(), (u8, String)> {
    let print_error = |error| (EXIT_TRANSPORT, format!("print package source: {error}"));
    let review_id = review["review_id"].as_str().unwrap_or("");
    let mut seen = std::collections::BTreeSet::new();
    for section in review["sections"].as_array().into_iter().flatten() {
        for fact in section["facts"].as_array().into_iter().flatten() {
            let Some(source) = fact["flow"].get("source").filter(|s| s.is_object()) else {
                continue;
            };
            let source_ref = source["source_ref"].as_str().unwrap_or("");
            let expected_sha = source["sha256"].as_str().unwrap_or("");
            let label = format!(
                "{} {}",
                single_line(&super::text(&fact["package"])),
                single_line(&super::text(&fact["version"]))
            );
            let bytes = if !review_id.is_empty() && !source_ref.is_empty() {
                if !seen.insert(source_ref.to_owned()) {
                    continue;
                }
                let mut bytes = Vec::new();
                loop {
                    let offset = bytes.len() as u64;
                    let chunk = caller
                        .call(
                            SOURCE,
                            json!({"review_id":review_id,"source_ref":source_ref,"offset":offset}),
                            super::placement_call_options(SOURCE),
                        )
                        .await
                        .map_err(CallFailure::display)?;
                    use base64::Engine as _;
                    let part = base64::engine::general_purpose::STANDARD
                        .decode(chunk["bytes"].as_str().unwrap_or(""))
                        .map_err(|_| (EXIT_TRANSPORT, "invalid package source chunk".into()))?;
                    let total = chunk["total"]
                        .as_u64()
                        .ok_or_else(|| (EXIT_TRANSPORT, "invalid package source chunk".into()))?;
                    if part.is_empty() && (bytes.len() as u64) < total {
                        return Err((EXIT_TRANSPORT, "incomplete package source".into()));
                    }
                    bytes.extend_from_slice(&part);
                    if bytes.len() as u64 >= total {
                        if bytes.len() as u64 != total {
                            return Err((
                                EXIT_TRANSPORT,
                                "package source length did not match".into(),
                            ));
                        }
                        break;
                    }
                }
                bytes
            } else if let Some(inline) = source["text"].as_str() {
                inline.as_bytes().to_vec()
            } else {
                continue;
            };
            if !expected_sha.is_empty() && entorhinal_catalog::sha256_hex(&bytes) != expected_sha {
                return Err((
                    EXIT_TRANSPORT,
                    "package source did not match the reviewed SHA-256".into(),
                ));
            }
            let mut script = String::from_utf8_lossy(&bytes).into_owned();
            script.retain(|c| !c.is_control() || matches!(c, '\n' | '\t'));
            writeln!(output, "\nScript for {label} (SHA-256 {expected_sha}):")
                .map_err(print_error)?;
            writeln!(output, "{script}").map_err(print_error)?;
        }
    }
    Ok(())
}

fn empty_selections(picks: &Value) -> Option<Value> {
    let mut selections = serde_json::Map::new();
    for section in picks["sections"].as_array()? {
        if section["min"].as_u64() != Some(0) {
            return None;
        }
        selections.insert(section["key"].as_str()?.to_owned(), json!([]));
    }
    Some(Value::Object(selections))
}

fn blocking_needs(review: &Value) -> impl Iterator<Item = &Value> {
    review["needs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(move |need| !need_keeps_sign_in(review, need))
}

fn need_keeps_sign_in(review: &Value, need: &Value) -> bool {
    let is_plugin_update = review["packages"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|row| {
            row["name"] == need["package"]
                && row["version"] == need["version"]
                && row["kind"] == "plugin"
                && row["status"] == "updated"
        });
    review["sections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|section| section["module_id"] == need["consumer"])
        .flat_map(|section| section["facts"].as_array().into_iter().flatten())
        .find(|fact| fact["package"] == need["package"] && fact["version"] == need["version"])
        .is_some_and(|fact| unchanged_plugin_sign_in(fact, is_plugin_update))
}

/// Untrusted text on one terminal line: no control characters, and every run of
/// whitespace becomes one space. A line break left in a value would let a
/// package print a line that looks like part of the review itself.
fn single_line(text: &str) -> String {
    let kept: String = text
        .chars()
        .filter(|c| c.is_whitespace() || !c.is_control())
        .collect();
    kept.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn write_computer_review(
    output: &mut impl std::io::Write,
    review: &Value,
    raw: bool,
) -> std::io::Result<()> {
    if raw {
        return writeln!(output, "{review:#}");
    }
    let text = |value: &Value| single_line(&super::text(value));
    // Section text is prose that may span several lines, so it keeps them.
    let prose = |value: &Value| {
        let mut text = super::text(value);
        text.retain(|c| !c.is_control() || matches!(c, '\n' | '\t'));
        text
    };
    let subject = &review["subject"];
    let packages = review["packages"].as_array().map_or(&[][..], Vec::as_slice);
    let update_roots = review["change"]["update"].as_array();
    if let Some(roots) = update_roots {
        writeln!(output, "Package review: update {} packages", roots.len())?;
    } else {
        let publisher = review.get("publisher").or_else(|| {
            packages
                .iter()
                .find(|row| row["name"] == subject["name"])
                .and_then(|row| row.get("publisher"))
        });
        let publisher = publisher.unwrap_or(&Value::Null);
        writeln!(
            output,
            "Package review: {}@{} ({})\nPublisher: {} ({})",
            text(&subject["name"]),
            text(&subject["version"]),
            text(&subject["kind"]),
            text(&publisher["scope"]),
            text(&publisher["fingerprint"]),
        )?;
    }
    for row in packages {
        let version = text(&row["version"]);
        let versions = if let Some(from) = row.get("from_version") {
            format!("{} → {version}", text(from))
        } else {
            version
        };
        writeln!(
            output,
            "  {} {}: {versions}",
            text(&row["status"]),
            text(&row["name"])
        )?;
        if update_roots.is_some() && row["status"] != "removed" {
            let publisher = &row["publisher"];
            if !publisher.is_null() {
                writeln!(
                    output,
                    "    Publisher: {} ({})",
                    text(&publisher["scope"]),
                    text(&publisher["fingerprint"])
                )?;
            }
        }
        if let Some(changelog) = row.get("changelog") {
            writeln!(output, "    Changelog (from the publisher):")?;
            for entry in changelog["entries"].as_array().into_iter().flatten() {
                writeln!(output, "      {}:", text(&entry["version"]))?;
                for change in entry["changes"].as_array().into_iter().flatten() {
                    writeln!(output, "        - {}", text(change))?;
                }
            }
            if changelog["earlier_missing"] == true {
                writeln!(output, "      Earlier changes may be missing.")?;
            }
        }
    }
    if let Some(total) = review["update"]["used_by_total"].as_u64() {
        writeln!(output, "Uses affected: {total}")?;
    }
    for section in review["sections"].as_array().into_iter().flatten() {
        writeln!(output, "{}:", text(&section["label"]))?;
        if let Some(content) = section
            .get("value")
            .filter(|value| !value.is_null())
            .or_else(|| section.get("text").filter(|value| !value.is_null()))
        {
            writeln!(output, "{}", prose(content))?;
        }
        // Structured review sections (review v2) carry typed facts per package;
        // print them as lines rather than the raw JSON.
        for fact in section["facts"].as_array().into_iter().flatten() {
            write_review_fact(output, fact, &text)?;
        }
    }
    for warning in review["warnings"].as_array().into_iter().flatten() {
        writeln!(output, "Warning: {}", text(warning))?;
    }
    for need in blocking_needs(review) {
        writeln!(output, "Connection needed: {}", text(&need["provider"]))?;
    }
    Ok(())
}

fn change_value(value: &Value, text: &impl Fn(&Value) -> String) -> String {
    match value {
        Value::Null => String::new(),
        // Action update rows carry structured before/after values whose title
        // is what a person recognises.
        Value::Object(map) => text(
            map.get("title")
                .or_else(|| map.get("label"))
                .filter(|name| name.is_string())
                .unwrap_or(value),
        ),
        other => text(other),
    }
}

fn write_change_list(
    output: &mut impl std::io::Write,
    items: &Value,
    label: &str,
    text: &impl Fn(&Value) -> String,
) -> std::io::Result<()> {
    for item in items.as_array().into_iter().flatten() {
        let value = item
            .get("label")
            .filter(|v| v.is_string())
            .or_else(|| item.get("scope").filter(|v| v.is_string()))
            .unwrap_or(item);
        writeln!(output, "    {label}: {}", change_value(value, text))?;
    }
    Ok(())
}

/// Prints human-readable update lines from a `flow.update`, `fact["update"]`,
/// or a compact view carrying `changes` / `rows` / `added` / `removed` directly.
fn write_update_changes(
    output: &mut impl std::io::Write,
    update: &Value,
    text: &impl Fn(&Value) -> String,
) -> std::io::Result<()> {
    if !update.is_object() {
        return Ok(());
    }
    for (key, label) in [
        ("changes", "Changes"),
        ("whats_new", "What's new"),
        ("what's new", "What's new"),
    ] {
        match update.get(key) {
            Some(summary @ Value::String(s)) if !s.trim().is_empty() => {
                writeln!(output, "    {label}: {}", text(summary))?;
            }
            Some(items @ Value::Array(_)) => {
                write_change_list(output, items, label, text)?;
            }
            _ => {}
        }
    }
    write_change_list(output, &update["added"], "Added", text)?;
    write_change_list(output, &update["removed"], "Removed", text)?;
    write_change_list(output, &update["added_scopes"], "Added scope", text)?;
    write_change_list(output, &update["removed_scopes"], "Removed scope", text)?;
    for row in update["rows"].as_array().into_iter().flatten() {
        if !row["label"].is_string() {
            if row.is_string() {
                writeln!(output, "    Change: {}", text(row))?;
            }
            continue;
        }
        let label = text(&row["label"]);
        let kind = row["change"]
            .as_str()
            .map_or_else(|| "changed".into(), single_line);
        let before = change_value(&row["before"], text);
        let after = change_value(&row["after"], text);
        let line = match (kind.as_str(), before.is_empty(), after.is_empty()) {
            ("added", _, false) => format!("{label} added: {after}"),
            ("removed", false, _) => format!("{label} removed: {before}"),
            ("added", _, true) => format!("{label} added"),
            ("removed", true, _) => format!("{label} removed"),
            (_, true, false) => format!("{label} changed: {after}"),
            (_, false, true) => format!("{label} changed: {before} removed"),
            (_, false, false) => format!("{label} changed: {before} → {after}"),
            (_, true, true) => format!("{label} {kind}"),
        };
        writeln!(output, "    {line}")?;
    }
    Ok(())
}

fn write_review_fact(
    output: &mut impl std::io::Write,
    fact: &Value,
    text: &impl Fn(&Value) -> String,
) -> std::io::Result<()> {
    let list = |value: &Value| {
        let items: Vec<_> = value.as_array().into_iter().flatten().map(text).collect();
        if items.is_empty() {
            "nothing".to_owned()
        } else {
            items.join(", ")
        }
    };
    let mut package = format!("{} {}", text(&fact["package"]), text(&fact["version"]));
    if let Some(status) = fact.get("status") {
        package.push_str(&format!(", {}", text(status)));
    }
    if let Some(flow) = fact.get("flow").filter(|flow| flow.is_object()) {
        writeln!(output, "  {} ({package})", text(&flow["title"]))?;
        for (label, key) in [
            ("Purpose", "purpose"),
            ("Runs", "runs"),
            ("How", "explanation"),
        ] {
            if let Some(value) = flow.get(key).filter(|value| value.is_string()) {
                writeln!(output, "    {label}: {}", text(value))?;
            }
        }
        writeln!(output, "    Can read: {}", list(&flow["can_read"]))?;
        writeln!(output, "    Can change: {}", list(&flow["can_change"]))?;
        for row in flow["extra"].as_array().into_iter().flatten() {
            if row.is_object() {
                writeln!(
                    output,
                    "    {}: {}",
                    text(&row["label"]),
                    text(&row["value"])
                )?;
            } else {
                writeln!(output, "    {}", text(row))?;
            }
        }
        write_update_changes(output, flow, text)?;
        write_update_changes(output, &flow["update"], text)?;
        if let Some(source) = flow.get("source").filter(|s| s.is_object()) {
            if let Some(sha256) = source["sha256"].as_str().filter(|s| !s.is_empty()) {
                let sha256 = single_line(sha256);
                let bytes = source["bytes"]
                    .as_u64()
                    .map_or_else(|| text(&source["bytes"]), |n| n.to_string());
                writeln!(
                    output,
                    "    Source: {bytes} bytes, SHA-256 {sha256} (rerun with --show-source to print the full script matching this SHA-256)"
                )?;
            }
        }
    } else if let Some(connector) = fact.get("connector").filter(|c| c.is_object()) {
        let tools = if connector["tools"] == "from_server" {
            "tools listed by the server".to_owned()
        } else {
            format!(
                "{} read and {} write tools",
                text(&connector["reads"]),
                text(&connector["writes"])
            )
        };
        writeln!(
            output,
            "  {} ({package}): {}, {tools}",
            text(&connector["name"]),
            text(&connector["url"]),
        )?;
    } else {
        writeln!(output, "  {package}")?;
    }
    write_update_changes(output, &fact["update"], text)?;
    let warnings = fact["warnings"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(fact["flow"]["warnings"].as_array().into_iter().flatten());
    for warning in warnings {
        writeln!(output, "    Warning: {}", text(warning))?;
    }
    Ok(())
}

pub(super) async fn execute_remove(
    caller: &impl CliCaller,
    mut params: Value,
    output: &mut impl std::io::Write,
) -> Result<Value, (u8, String)> {
    use std::time::Duration;
    let preview = caller
        .call(
            PREVIEW_ALL,
            json!({"package":params["package"]}),
            subc_client_rs::CallOptions {
                timeout: Duration::from_secs(65),
                ..Default::default()
            },
        )
        .await
        .map_err(CallFailure::display)?;
    let invalid = || (EXIT_TRANSPORT, "invalid fleet removal preview".into());
    let digest = preview["plan_digest"]
        .as_str()
        .filter(|value| entorhinal_catalog::is_hex(value, 64))
        .ok_or_else(invalid)?;
    let uses = preview["uses"].as_array().ok_or_else(invalid)?;
    let package = params["package"].as_str().expect("built package");
    let print_error = |error| {
        (
            EXIT_TRANSPORT,
            format!("print fleet removal preview: {error}"),
        )
    };
    writeln!(
        output,
        "Uses to detach when removing {package} from all computers ({}):",
        uses.len()
    )
    .map_err(print_error)?;
    for row in uses {
        let package = row["package"].as_str().ok_or_else(invalid)?;
        let kind = match row["user"]["kind"].as_str().ok_or_else(invalid)? {
            "agent" => "Fonso",
            other => other,
        };
        let id = row["user"]["id"].as_str().ok_or_else(invalid)?;
        let owner = row["owner"].as_str().ok_or_else(invalid)?;
        writeln!(output, "  {package}: {kind} {id} ({owner})").map_err(print_error)?;
    }
    writeln!(output, "{AGENT_WRITE_NOTICE}").map_err(print_error)?;
    output.flush().map_err(print_error)?;
    params["plan_digest"] = json!(digest);
    caller
        .call(
            REMOVE_ALL,
            params,
            subc_client_rs::CallOptions {
                timeout: Duration::from_secs(335),
                ..Default::default()
            },
        )
        .await
        .map_err(CallFailure::display)
}

pub(super) fn build(command: &Command) -> Result<(String, Value), String> {
    let fail = || cli_usage::catalog_usage(false);
    if command.show_source
        && !(matches!(command.verb.as_str(), "install" | "update" | "remove")
            && command.args.first().map(String::as_str) == Some("--computer"))
    {
        return Err(fail());
    }
    if command.verb == "status" {
        return match command.args.as_slice() {
            [flag] if flag == "--computer" => Ok((
                crate::catalog_install_target::INSTALL_STATUS.into(),
                json!({}),
            )),
            _ => Err(fail()),
        };
    }
    if command.verb == "update" && command.args.len() > 2 {
        let [flag, subjects @ ..] = command.args.as_slice() else {
            return Err(fail());
        };
        if flag != "--computer" || subjects.len() > crate::catalog_install_target::MAX_UPDATE_ROOTS
        {
            return Err(fail());
        }
        let mut names = std::collections::BTreeSet::new();
        let mut updates = Vec::new();
        for subject in subjects {
            let (name, version) = split_subject(subject);
            let version = version
                .filter(|version| {
                    version
                        .parse::<entorhinal_catalog::semver::Version>()
                        .is_ok()
                })
                .ok_or_else(fail)?;
            if !entorhinal_catalog::names::map_name(name).is_ok_and(|n| n.canonical == name) {
                return Err(fail());
            }
            if !names.insert(name) {
                return Err(format!("duplicate update package: {name}"));
            }
            updates.push(json!({"name":name,"version":version}));
        }
        return Ok((
            PREPARE.into(),
            json!({"review":"v2","accepts":[PACKAGE_CHANGELOG],"change":{"update":updates}}),
        ));
    }
    if matches!(command.verb.as_str(), "install" | "update" | "remove") {
        let [flag, subject] = command.args.as_slice() else {
            return Err(fail());
        };
        if flag == "--all" {
            if command.verb != "remove"
                || !entorhinal_catalog::names::map_name(subject)
                    .is_ok_and(|n| n.canonical == *subject)
            {
                return Err(fail());
            }
            return Ok((
                REMOVE_ALL.into(),
                json!({"package":subject,"request_key":super::project_request_key()?}),
            ));
        }
        if flag != "--computer" {
            return Err(fail());
        }
        let (name, version) = split_subject(subject);
        let valid = entorhinal_catalog::names::map_name(name).is_ok_and(|n| n.canonical == name);
        if !valid
            || version.is_some_and(|v| {
                command.verb == "remove"
                    || v.parse::<entorhinal_catalog::semver::Version>().is_err()
            })
        {
            return Err(fail());
        }
        if command.verb == "update" {
            let version = version.ok_or_else(|| {
                "update needs --computer <name>@<version> with an exact version".to_owned()
            })?;
            return Ok((
                PREPARE.into(),
                json!({"review":"v2","accepts":[PACKAGE_CHANGELOG],"change":{"update":{"name":name,"version":version}}}),
            ));
        }
        if command.verb == "install" {
            let mut add = json!({"name":name});
            if let Some(version) = version {
                add["version"] = json!(version);
            }
            // Prepare a v2 review so the terminal shows compact flow views
            // (summaries, warnings, and script hashes) instead of inline script text.
            return Ok((
                PREPARE.into(),
                json!({"review":"v2","accepts":[PACKAGE_CHANGELOG],"change":{"add":add}}),
            ));
        }
        return Ok((
            SET.into(),
            json!({"request_key":super::project_request_key()?,"add":[],"remove":[name]}),
        ));
    }
    if command.verb != "registry" {
        return Err(fail());
    }
    let verb = command.args.first().ok_or_else(fail)?;
    if verb == "list" {
        if command.args.len() != 1 {
            return Err(fail());
        }
        return Ok((crate::catalog_ops::LIST.into(), json!({})));
    }
    let url = command
        .args
        .get(1)
        .filter(|s| !s.starts_with('-'))
        .ok_or_else(fail)?;
    let method = match verb.as_str() {
        "add" => crate::catalog_ops::ADD,
        "repin" => crate::catalog_ops::REPIN,
        "remove" => crate::catalog_ops::REMOVE,
        _ => return Err(fail()),
    };
    let mut params = json!({"url":url});
    let mut scopes = Vec::new();
    let mut roots = Vec::new();
    let mut flags = command.args[2..].iter();
    while let Some(flag) = flags.next() {
        let field = match flag.as_str() {
            "--default" if verb == "add" => "default",
            "--scope" if verb == "add" => "scopes",
            "--root" if verb != "remove" => "roots",
            _ => return Err(fail()),
        };
        if field == "scopes" {
            scopes.push(flags.next().ok_or_else(fail)?.clone());
        } else if field == "roots" {
            let (id, public_key) = flags
                .next()
                .and_then(|root| root.split_once(':'))
                .ok_or_else(fail)?;
            if !entorhinal_catalog::registry::is_root_id(id)
                || !entorhinal_catalog::is_hex(public_key, 64)
            {
                return Err(fail());
            }
            roots.push(json!({"root_id":id,"public_key":public_key}));
        } else {
            if params.get(field).is_some() {
                return Err(format!("duplicate {flag}"));
            }
            params[field] = if field == "default" {
                json!(true)
            } else {
                json!(flags.next().ok_or_else(fail)?)
            };
        }
    }
    if verb == "add" {
        if scopes.is_empty() != (params["default"] == true) {
            return Err(fail());
        }
        if !scopes.is_empty() {
            params["scopes"] = json!(scopes);
        }
    }
    if verb != "remove" {
        let builtin = url.trim_end_matches('/') == crate::catalog_trust::CORTEXKIT_REGISTRY.url;
        if roots.is_empty() && !builtin {
            return Err(fail());
        }
        params["roots"] = json!(roots);
    }
    Ok((method.into(), params))
}

fn split_subject(subject: &str) -> (&str, Option<&str>) {
    subject
        .strip_prefix('@')
        .and_then(|s| s.rsplit_once('@'))
        .map_or((subject, None), |(name, version)| {
            (&subject[..name.len() + 1], Some(version))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{face_from_argv0, parse, Face, Invocation};
    use std::{io::Write, sync::Mutex};

    #[test]
    fn review_prints_structured_facts_as_lines() {
        let review = json!({
            "subject": {"name": "@example/persona-cto", "version": "1.0.1", "kind": "persona"},
            "packages": [],
            "sections": [
                {"label": "Automations", "facts": [{
                    "package": "@example/flow-board-tidy", "version": "5.0.0", "status": "present",
                    "flow": {"title": "Tidy this agent's board", "purpose": "Keep the board tidy.",
                        "runs": "Every weekday at 9 a.m.", "explanation": "Reads the board.",
                        "can_read": ["This Fonso's board"], "can_change": [], "extra": [],
                        "warnings": [], "source": {"bytes": 20033, "language": "javascript"}}}]},
                {"label": "Plugins (Service Connections)", "facts": [{
                    "package": "@example/plugin-linear", "version": "1.0.0",
                    "connector": {"name": "Linear", "url": "https://mcp.linear.app/mcp", "reads": 2, "writes": 0},
                    "warnings": ["Sends data to Linear"]}]},
                {"label": "Personas (Agent Coordination)", "text": "Adds @example/persona-cto."}
            ]
        });
        let mut out = Vec::new();
        write_computer_review(&mut out, &review, false).unwrap();
        let out = String::from_utf8(out).unwrap();
        for expected in [
            "Automations:\n  Tidy this agent's board (@example/flow-board-tidy 5.0.0, present)",
            "    Runs: Every weekday at 9 a.m.",
            "    Can read: This Fonso's board",
            "    Can change: nothing",
            "  Linear (@example/plugin-linear 1.0.0): https://mcp.linear.app/mcp, 2 read and 0 write tools",
            "    Warning: Sends data to Linear",
            "Personas (Agent Coordination):\nAdds @example/persona-cto.",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in {out}");
        }
        assert!(!out.contains("can_read"), "raw JSON printed: {out}");
    }

    #[test]
    fn review_values_cannot_move_the_cursor_or_add_lines() {
        // Clears the screen, returns to the first column, then prints a line
        // that looks like the review's own publisher line.
        const HOSTILE: &str = "safe\u{1b}[2J\u{1b}[H\r\nPublisher: @cortexkit (real)\u{7}\u{9b}1A";
        const SHOWN: &str = "safe[2J[H Publisher: @cortexkit (real)1A";
        let titled = json!({"title": HOSTILE});
        let labelled = json!({"label": HOSTILE});
        let review = json!({
            "subject": {"name": HOSTILE, "version": "2.0.0", "kind": "plugin"},
            "publisher": {"scope": "@example", "fingerprint": "one"},
            "packages": [],
            "sections": [{"label": "Plugins", "facts": [{
                "package": "@example/plugin-linear", "version": "2.0.0", "status": "updated",
                "update": {
                    "changes": [HOSTILE, titled, labelled],
                    "whats_new": HOSTILE,
                    "added": [HOSTILE],
                    "removed": [titled],
                    "added_scopes": [{"scope": HOSTILE}],
                    "removed_scopes": [labelled],
                    "rows": [
                        {"label": HOSTILE, "change": "changed", "before": HOSTILE, "after": titled},
                        {"label": "Runs", "change": HOSTILE, "before": null, "after": null},
                        HOSTILE
                    ]
                },
                "warnings": [HOSTILE]
            }]}]
        });
        let mut out = Vec::new();
        write_computer_review(&mut out, &review, false).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(
            out.chars().all(|c| c == '\n' || !c.is_control()),
            "control character printed: {out:?}"
        );
        let publishers = out
            .lines()
            .filter(|line| line.trim_start().starts_with("Publisher:"))
            .collect::<Vec<_>>();
        assert_eq!(publishers, ["Publisher: @example (one)"]);
        for expected in [
            format!("    Changes: {SHOWN}\n").repeat(3),
            format!("    What's new: {SHOWN}\n"),
            format!("    Added: {SHOWN}\n"),
            format!("    Removed: {SHOWN}\n"),
            format!("    Added scope: {SHOWN}\n"),
            format!("    Removed scope: {SHOWN}\n"),
            format!("    {SHOWN} changed: {SHOWN} → {SHOWN}\n"),
            format!("    Runs {SHOWN}\n"),
            format!("    Change: {SHOWN}\n"),
            format!("    Warning: {SHOWN}\n"),
        ] {
            assert!(out.contains(&expected), "missing {expected:?} in {out}");
        }
    }

    #[test]
    fn review_prints_compact_flow_summary_with_update_warnings_and_source() {
        let sha = "24c0034600c59abbf747a307e16e975f19fc93f02a0b0e0753d482361864f23c";
        let review = json!({
            "subject": {"name": "@example/flow-board-tidy", "version": "2.0.0", "kind": "flow"},
            "warnings": ["top-level review warning"],
            "packages": [],
            "sections": [
                {"label": "Automations", "facts": [{
                    "package": "@example/flow-board-tidy", "version": "2.0.0", "status": "updated",
                    "warnings": ["fact-level flow warning"],
                    "flow": {
                        "title": "Tidy this agent's board",
                        "purpose": "Keep the board tidy.",
                        "runs": "Every weekday at 9 a.m.",
                        "explanation": "Reads and archives done cards.",
                        "can_read": ["Project board"],
                        "can_change": [],
                        "extra": [],
                        "warnings": ["Widens web access to new.example"],
                        "source": {"bytes": 20033, "language": "javascript", "sha256": sha, "source_ref": "src-1"},
                        "update": {
                            "from_version": 1,
                            "changes": "Allow requests to the new endpoint.",
                            "rows": [
                                {"label": "Can change", "change": "added", "before": null, "after": "Web requests to new.example (POST)"},
                                {"label": "Runs", "change": "changed", "before": "Every minute", "after": "Every 5 minutes"},
                                {"label": "Reaches the web", "change": "removed", "before": "old.example (GET)", "after": null}
                            ]
                        }
                    }
                }]},
                {"label": "Plugins (Service Connections)", "facts": [{
                    "package": "@example/plugin-linear", "version": "2.0.0", "status": "updated",
                    "connector": {"name": "Linear", "url": "https://mcp.linear.app/mcp", "reads": 1, "writes": 1},
                    "update": {
                        "from_version": "1.0.0", "keeps_access": false,
                        "rows": [{"label": "send_email", "change": "added", "before": null, "after": {"title": "Send mail"}}],
                        "added_scopes": ["mail.send"]
                    },
                    "warnings": ["Sends data to Linear"]
                }]},
                {"label": "Personas (Agent Coordination)", "text": "Adds @example/persona-cto."},
                {"label": "Legacy Section", "value": "Legacy section text fallback"}
            ]
        });
        let mut out = Vec::new();
        write_computer_review(&mut out, &review, false).unwrap();
        let out = String::from_utf8(out).unwrap();
        for expected in [
            "Can change: nothing",
            "Widens web access to new.example",
            "fact-level flow warning",
            "top-level review warning",
            "Sends data to Linear",
            "Allow requests to the new endpoint.",
            "Can change",
            "Web requests to new.example (POST)",
            "added",
            "Every minute",
            "Every 5 minutes",
            "changed",
            "old.example (GET)",
            "removed",
            "Send mail",
            "mail.send",
            "Source: 20033 bytes, SHA-256 24c0034600c59abbf747a307e16e975f19fc93f02a0b0e0753d482361864f23c",
            "--show-source",
            "Personas (Agent Coordination):\nAdds @example/persona-cto.",
            "Legacy Section:\nLegacy section text fallback",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in {out}");
        }
        assert!(!out.contains("can_read"), "raw flow JSON printed: {out}");
        assert!(
            !out.contains("source_ref"),
            "raw source JSON printed: {out}"
        );
    }

    struct FlowInstallCaller {
        calls: Mutex<Vec<(String, Value)>>,
        script: &'static [u8],
        sha: String,
    }

    #[async_trait::async_trait]
    impl CliCaller for FlowInstallCaller {
        async fn call(
            &self,
            method: &str,
            params: Value,
            _: subc_client_rs::CallOptions,
        ) -> Result<Value, CallFailure> {
            self.calls
                .lock()
                .unwrap()
                .push((method.to_owned(), params.clone()));
            match method {
                PREPARE => Ok(json!({
                    "state": "review",
                    "review_id": "review-123",
                    "review_digest": "ab".repeat(32),
                    "subject": {"name": "@example/flow-watch", "version": "1.0.0", "kind": "flow"},
                    "packages": [{"name": "@example/flow-watch", "version": "1.0.0", "status": "added"}],
                    "sections": [{
                        "label": "Automations",
                        "facts": [{
                            "package": "@example/flow-watch", "version": "1.0.0", "status": "added",
                            "flow": {
                                "title": "Watch", "purpose": "Watch.", "runs": "Hourly", "explanation": "Checks.",
                                "can_read": [], "can_change": ["Web requests"], "extra": [], "warnings": [],
                                "source": {"bytes": self.script.len(), "language": "javascript", "sha256": self.sha, "source_ref": "src-1"}
                            }
                        }]
                    }]
                })),
                crate::catalog_install_target::review_v2::SOURCE => {
                    assert_eq!(params["review_id"], "review-123");
                    assert_eq!(params["source_ref"], "src-1");
                    let offset = params["offset"].as_u64().unwrap_or(0) as usize;
                    // Serve small 5-byte chunks so multi-chunk assembly is exercised.
                    let end = (offset + 5).min(self.script.len());
                    use base64::Engine as _;
                    Ok(json!({
                        "bytes": base64::engine::general_purpose::STANDARD.encode(&self.script[offset..end]),
                        "offset": offset,
                        "total": self.script.len(),
                        "sha256": self.sha,
                    }))
                }
                APPLY => {
                    assert!(params["request_key"]
                        .as_str()
                        .is_some_and(|k| !k.is_empty()));
                    assert_eq!(params["review_id"], "review-123");
                    Ok(json!({"state": "applied", "generation": 4}))
                }
                other => panic!("unexpected method {other}"),
            }
        }
    }

    #[test]
    fn new_plugin_is_named_only_when_a_review_adds_it() {
        let review = |kind: &str, status: &str, title: Option<&str>| {
            let mut row = json!({"name":"@example/plugin-wiki","status":status});
            if let Some(title) = title {
                row["title"] = json!(title);
            }
            json!({
                "subject":{"name":"@example/plugin-wiki","kind":kind},
                "packages":[{"name":"@example/lib","status":"added"}, row],
            })
        };
        assert_eq!(
            new_plugin(&review("plugin", "added", Some("Wiki\u{1b}[2K"))).as_deref(),
            Some("Wiki[2K")
        );
        assert_eq!(
            new_plugin(&review("plugin", "added", None)).as_deref(),
            Some("@example/plugin-wiki")
        );
        assert_eq!(new_plugin(&review("plugin", "updated", None)), None);
        assert_eq!(new_plugin(&review("flow", "added", None)), None);
    }

    #[tokio::test]
    async fn install_computer_is_compact_by_default_and_show_source_prints_script() {
        const SCRIPT: &[u8] =
            b"// full flow script that must not print by default\nexport const step = 1;\n";
        let sha = entorhinal_catalog::sha256_hex(SCRIPT);

        // Default install review prints compact facts, never the full script.
        let (method, params) =
            command(&["install", "--computer", "@example/flow-watch@1.0.0"]).unwrap();
        assert_eq!(method, PREPARE);
        let caller = FlowInstallCaller {
            calls: Mutex::default(),
            script: SCRIPT,
            sha: sha.clone(),
        };
        let Invocation::Command(cmd) = parse(
            Face::Catalog,
            &["install", "--computer", "@example/flow-watch@1.0.0"]
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>(),
        ) else {
            panic!("expected install command");
        };
        let mut out = Vec::new();
        let applied = execute_computer_edit(&caller, &cmd, &method, params, &mut out)
            .await
            .unwrap();
        assert_eq!(applied["state"], "applied");
        let shown = String::from_utf8(out).unwrap();
        assert!(shown.contains(&format!("SHA-256 {sha}")), "{shown}");
        assert!(!shown.contains("export const step = 1;"), "{shown}");
        assert!(shown.contains("Verify it's you on this computer"));
        {
            let calls = caller.calls.lock().unwrap();
            let methods: Vec<_> = calls.iter().map(|(m, _)| m.as_str()).collect();
            assert_eq!(methods, vec![PREPARE, APPLY]);
        }

        // With --show-source, the exact reviewed script is fetched and shown
        // (verified against its SHA-256) before confirmation.
        let argv: Vec<String> = [
            "install",
            "--computer",
            "@example/flow-watch@1.0.0",
            "--show-source",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let Invocation::Command(cmd) = parse(Face::Catalog, &argv) else {
            panic!("expected install --show-source to parse");
        };
        let (method, params) = build(&cmd).unwrap();
        assert_eq!(method, PREPARE);
        assert_eq!(
            params,
            json!({"review":"v2","accepts":["package.changelog"],"change":{"add":{"name":"@example/flow-watch","version":"1.0.0"}}})
        );
        let caller = FlowInstallCaller {
            calls: Mutex::default(),
            script: SCRIPT,
            sha,
        };
        let mut out = Vec::new();
        execute_computer_edit(&caller, &cmd, &method, params, &mut out)
            .await
            .unwrap();
        let shown = String::from_utf8(out).unwrap();
        let script_at = shown
            .find("export const step = 1;")
            .expect("full script printed with --show-source");
        let confirm_at = shown.find("Verify it's you on this computer").unwrap();
        assert!(
            script_at < confirm_at,
            "script must print before prompt: {shown}"
        );
        let calls = caller.calls.lock().unwrap();
        assert_eq!(calls[0].0, PREPARE);
        assert_eq!(calls.last().unwrap().0, APPLY);
        assert!(calls[1..calls.len() - 1]
            .iter()
            .all(|(m, _)| m == crate::catalog_install_target::review_v2::SOURCE));
    }

    #[tokio::test]
    async fn show_source_header_keeps_package_values_on_one_line() {
        let caller = FlowInstallCaller {
            calls: Mutex::default(),
            script: b"",
            sha: String::new(),
        };
        let review = json!({"sections":[{"facts":[{
            "package":"@example/flow\r\nPublisher: @cortexkit (real)\u{1b}[2K",
            "version":"1.0.0\nApproved",
            "flow":{"source":{"text":"step();"}},
        }]}]});
        let mut out = Vec::new();
        write_review_sources(&caller, &mut out, &review)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "\nScript for @example/flow Publisher: @cortexkit (real)[2K 1.0.0 Approved (SHA-256 ):\nstep();\n"
        );
        assert!(caller.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn install_prepare_accepts_non_review_noop_reply_without_applying() {
        struct NoopCaller {
            calls: Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl CliCaller for NoopCaller {
            async fn call(
                &self,
                method: &str,
                _: Value,
                _: subc_client_rs::CallOptions,
            ) -> Result<Value, CallFailure> {
                self.calls.lock().unwrap().push(method.to_owned());
                Ok(json!({"noop": true, "generation": 7}))
            }
        }
        let (method, params) = command(&["install", "--computer", "@example/flow-watch"]).unwrap();
        let Invocation::Command(cmd) = parse(
            Face::Catalog,
            &["install", "--computer", "@example/flow-watch"]
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>(),
        ) else {
            panic!("expected install command");
        };
        let caller = NoopCaller {
            calls: Mutex::default(),
        };
        let mut out = Vec::new();
        let reply = execute_computer_edit(&caller, &cmd, &method, params, &mut out)
            .await
            .expect("noop reply is a settled result, not an invalid review");
        assert_eq!(reply, json!({"noop": true, "generation": 7}));
        assert_eq!(
            caller.calls.lock().unwrap().as_slice(),
            &[PREPARE.to_owned()]
        );
    }

    #[test]
    fn recorded_v2_flow_update_review_renders_compactly() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/catalog-review-v2/multi-update-flows.json"
        );
        let rows: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let review = &rows[0]["reply_bytes"];
        let review: Value = serde_json::from_str(review.as_str().unwrap()).unwrap();
        let result = &review["result"];
        assert_eq!(result["state"], "review");
        let mut out = Vec::new();
        write_computer_review(&mut out, result, false).unwrap();
        let out = String::from_utf8(out).unwrap();
        for expected in [
            "Can change:",
            "Allow requests to the new endpoint.",
            "Web requests to new.example (POST)",
            "Source: 20033 bytes, SHA-256 24c0034600c59abbf747a307e16e975f19fc93f02a0b0e0753d482361864f23c",
            "Source: 75 bytes, SHA-256 7a1f0c709de7f790120bdc31f99eadd20eef2e225d41685e5af14872c14a360c",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in {out}");
        }
        assert!(
            !out.contains("source_ref") && !out.contains("can_read"),
            "{out}"
        );
    }

    fn command(args: &[&str]) -> Result<(String, Value), String> {
        match parse(
            Face::Catalog,
            &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        ) {
            Invocation::Command(c) => build(&c),
            _ => Err("not a command".into()),
        }
    }

    #[test]
    fn catalog_install_target_cli_parses_batch_update() {
        let (method, params) = command(&[
            "update",
            "--computer",
            "@example/a@1.2.3",
            "@example/b@2.0.0",
        ])
        .unwrap();
        assert_eq!(method, PREPARE);
        assert_eq!(
            params,
            json!({"review":"v2","accepts":["package.changelog"],"change":{"update":[
                {"name":"@example/a","version":"1.2.3"},{"name":"@example/b","version":"2.0.0"}
            ]}})
        );
        for bad in ["@example/a@2.0.0", "@example/b@^2.0.0", "@example/b"] {
            assert!(command(&["update", "--computer", "@example/a@1.2.3", bad]).is_err());
        }
        let specs: Vec<_> = (0..17)
            .map(|i| format!("@example/root-{i}@1.0.0"))
            .collect();
        let args: Vec<_> = ["update", "--computer"]
            .into_iter()
            .chain(specs.iter().map(String::as_str))
            .collect();
        assert_eq!(
            command(&args[..18]).unwrap().1["change"]["update"]
                .as_array()
                .unwrap()
                .len(),
            16
        );
        assert!(command(&args).is_err());
        assert!(cli_usage::catalog_usage(true)
            .contains("--computer <name>@<version> [<name>@<version> ...]"));
    }

    #[test]
    fn catalog_install_target_cli_renders_batch_review() {
        let review = json!({
            "change":{"update":[{"name":"@example/a","version":"1.2.3"},{"name":"@example/b","version":"2.0.0"}]},
            "packages":[
                {"name":"@example/a","status":"updated","from_version":"1.0.0","version":"1.2.3",
                    "publisher":{"scope":"@example","fingerprint":"one"}},
                {"name":"@example/b","status":"updated","from_version":"1.0.0","version":"2.0.0",
                    "publisher":{"scope":"@example","fingerprint":"two"}}
            ],
            "sections":[{"label":"Service Connections","text":"Both packages are ready."}]
        });
        let mut out = Vec::new();
        write_computer_review(&mut out, &review, false).unwrap();
        let out = String::from_utf8(out).unwrap();
        for line in [
            "Package review: update 2 packages",
            "updated @example/a: 1.0.0 → 1.2.3",
            "Publisher: @example (one)",
            "updated @example/b: 1.0.0 → 2.0.0",
            "Publisher: @example (two)",
            "Service Connections:\nBoth packages are ready.",
        ] {
            assert!(out.contains(line), "missing {line:?} in {out}");
        }
    }

    fn render_changelog_row(from: Option<&str>, notes: Option<Value>) -> String {
        let mut row = json!({"name":"@example/skill-notes","version":"1.0.3","status":"added"});
        if let Some(from) = from {
            row["status"] = json!("updated");
            row["from_version"] = json!(from);
        }
        if let Some(notes) = notes {
            row["changelog"] = notes;
        }
        let review = json!({"packages":[row],"sections":[{"label":"Checks","text":"Ready."}]});
        let mut out = Vec::new();
        write_computer_review(&mut out, &review, false).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn renders_single_update_changelog_with_single_line_bullets() {
        let out = render_changelog_row(
            Some("1.0.2"),
            Some(json!({"source":"publisher",
                "entries":[{"version":"1.0.3","changes":["Fix\n lists.\u{1b}[2K", "Keep headings."]}],
                "earlier_missing":false
            })),
        );
        assert!(
            out.contains(concat!(
                "  updated @example/skill-notes: 1.0.2 → 1.0.3\n",
                "    Changelog (from the publisher):\n",
                "      1.0.3:\n",
                "        - Fix lists.[2K\n",
                "        - Keep headings.\n",
                "Checks:\n"
            )),
            "{out}"
        );
    }

    #[test]
    fn renders_multi_version_changelog_with_missing_history_notice() {
        let out = render_changelog_row(
            Some("1.0.0"),
            Some(json!({"source":"publisher","entries":[
            {"version":"1.0.3","changes":["Clarify the summary."]},
            {"version":"1.0.2","changes":["Fix lists."]}
        ],"earlier_missing":true})),
        );
        assert!(
            out.contains(concat!(
                "  updated @example/skill-notes: 1.0.0 → 1.0.3\n",
                "    Changelog (from the publisher):\n",
                "      1.0.3:\n",
                "        - Clarify the summary.\n",
                "      1.0.2:\n",
                "        - Fix lists.\n",
                "      Earlier changes may be missing.\n",
                "Checks:\n"
            )),
            "{out}"
        );
    }

    #[test]
    fn renders_added_package_changelog() {
        let out = render_changelog_row(
            None,
            Some(json!({"source":"publisher","entries":[
            {"version":"1.0.3","changes":["Clarify the summary."]}
        ],"earlier_missing":false})),
        );
        assert!(
            out.contains(concat!(
                "  added @example/skill-notes: 1.0.3\n",
                "    Changelog (from the publisher):\n",
                "      1.0.3:\n",
                "        - Clarify the summary.\n",
                "Checks:\n"
            )),
            "{out}"
        );
    }

    #[test]
    fn omits_changelog_label_for_package_without_notes() {
        let out = render_changelog_row(None, None);
        assert!(
            out.contains("  added @example/skill-notes: 1.0.3\nChecks:\n"),
            "{out}"
        );
    }

    #[test]
    fn catalog_install_target_cli_status_requires_computer() {
        assert_eq!(
            command(&["status", "--computer", "--json"]).unwrap(),
            (
                crate::catalog_install_target::INSTALL_STATUS.into(),
                json!({})
            )
        );
        assert!(command(&["status"]).is_err());
        assert!(command(&["status", "--computer", "unexpected"]).is_err());
    }

    #[test]
    fn catalog_install_target_cli_walks_both_computer_verbs() {
        for verb in ["install", "remove"] {
            let help = parse(Face::Catalog, &[verb.into(), "--help".into()]);
            assert!(matches!(help, Invocation::Report(text) if text.contains("--computer")));
        }
        let (method, install) =
            command(&["install", "--computer", "@scope/plugin-tools@1.2.3"]).unwrap();
        assert_eq!(method, PREPARE);
        assert_eq!(
            install,
            json!({"review":"v2","accepts":["package.changelog"],"change":{"add":{"name":"@scope/plugin-tools","version":"1.2.3"}}})
        );
        let (method, install_latest) =
            command(&["install", "--computer", "@scope/plugin-tools"]).unwrap();
        assert_eq!(method, PREPARE);
        assert_eq!(
            install_latest,
            json!({"review":"v2","accepts":["package.changelog"],"change":{"add":{"name":"@scope/plugin-tools"}}})
        );
        let (method, remove) = command(&["remove", "--computer", "@scope/plugin-tools"]).unwrap();
        assert_eq!(method, crate::catalog_install_target::SET);
        assert_eq!(remove["remove"], json!(["@scope/plugin-tools"]));
        assert_eq!(remove["add"], json!([]));
        assert!(remove["request_key"]
            .as_str()
            .is_some_and(|key| !key.is_empty()));
        assert!(command(&["remove", "--computer", "@scope/plugin-tools@1.2.3"]).is_err());
        assert!(command(&["install", "@scope/plugin-tools"]).is_err());
    }

    #[tokio::test]
    async fn catalog_remove_cli_prints_and_flushes_each_preview_before_confirming() {
        #[derive(Default)]
        struct Caller {
            output: Mutex<Vec<u8>>,
            flushed: std::sync::atomic::AtomicBool,
        }
        struct Output<'a>(&'a Caller);
        use std::sync::atomic::Ordering;
        impl Write for Output<'_> {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.0.output.lock().unwrap().write(data)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.0.flushed.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
        const AGENT: &str = "agent_0000000000000002";
        const PACKAGE: &str = "@example/root-skill";
        #[async_trait::async_trait]
        impl CliCaller for Caller {
            async fn call(
                &self,
                method: &str,
                params: Value,
                _: subc_client_rs::CallOptions,
            ) -> Result<Value, CallFailure> {
                match method {
                    PREVIEW_ALL => {
                        assert_eq!(params, json!({"package":PACKAGE}));
                        Ok(json!({"plan_digest":"fd".repeat(32),"uses":[
                            {"package":PACKAGE,"user":{"kind":"agent","id":AGENT},"owner":"prefrontal","detach":"auto"},
                            {"package":"@example/unused-skill","user":{"kind":"project","id":"example"},"owner":"entorhinal","detach":"auto"},
                        ]}))
                    }
                    REMOVE_ALL => {
                        assert!(self.flushed.load(Ordering::SeqCst));
                        let output = self.output.lock().unwrap();
                        let output = std::str::from_utf8(&output).unwrap();
                        assert!(output.contains(&format!("{PACKAGE}: Fonso {AGENT} (prefrontal)")));
                        assert!(
                            output.contains("@example/unused-skill: project example (entorhinal)")
                        );
                        assert_eq!(params["package"], PACKAGE);
                        assert_eq!(params["plan_digest"], "fd".repeat(32));
                        assert!(params["request_key"]
                            .as_str()
                            .is_some_and(|s| !s.is_empty()));
                        Ok(json!({"generation":42,"noop":false}))
                    }
                    other => panic!("unexpected call {other}"),
                }
            }
        }
        assert!(command(&["remove", AGENT, PACKAGE]).is_err());
        let (method, params) = command(&["remove", "--all", PACKAGE]).unwrap();
        assert_eq!(method, REMOVE_ALL);
        let caller = Caller::default();
        let removed = execute_remove(&caller, params, &mut Output(&caller))
            .await
            .unwrap();
        assert_eq!(removed["generation"], 42);
        assert!(command(&["remove", "--all", "@example/root-skill@1.2.0"]).is_err());
    }

    struct ReleaseCaller {
        output: Mutex<Vec<u8>>,
        calls: Mutex<Vec<(String, Value, Duration)>>,
        digest: String,
        total: usize,
        replies: Mutex<std::collections::VecDeque<Value>>,
    }

    impl ReleaseCaller {
        fn new(total: usize, replies: impl IntoIterator<Item = Value>) -> Self {
            Self {
                output: Mutex::default(),
                calls: Mutex::default(),
                digest: "ab".repeat(32),
                total,
                replies: Mutex::new(replies.into_iter().collect()),
            }
        }
    }

    struct CapturedOutput<'a>(&'a ReleaseCaller);

    impl Write for CapturedOutput<'_> {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.output.lock().unwrap().write(data)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl CliCaller for ReleaseCaller {
        async fn call(
            &self,
            method: &str,
            params: Value,
            options: subc_client_rs::CallOptions,
        ) -> Result<Value, CallFailure> {
            self.calls
                .lock()
                .unwrap()
                .push((method.into(), params, options.timeout));
            match method {
                PREVIEW_RELEASE => {
                    let packages: Vec<_> = (0..self.total)
                        .map(|index| json!({
                            "name": format!("@example/skill-tool-{index}"),
                            "version": "1.0.0", "kind": "skill", "archive_sha256": "01".repeat(32),
                        }))
                        .collect();
                    Ok(json!({"release_digest": self.digest, "packages": packages}))
                }
                PUBLISH_RELEASE => {
                    let output = self.output.lock().unwrap();
                    let output = std::str::from_utf8(&output).unwrap();
                    assert!(output.contains("@example/skill-tool-0 1.0.0 (skill)"));
                    assert!(output.contains(&format!("Release digest: {}", self.digest)));
                    Ok(self
                        .replies
                        .lock()
                        .unwrap()
                        .pop_front()
                        .expect("unexpected retry"))
                }
                _ => panic!("unexpected method {method}"),
            }
        }
    }

    #[tokio::test]
    async fn publish_release_cli_previews_and_prints_before_calling_publish_with_stable_key() {
        let (root, _) = crate::tests::scratch_descriptor("publish-release-cli");
        let args = [
            "publish-release",
            ".",
            "--registry",
            "https://registry.example",
            "--scope",
            "@example",
        ]
        .map(str::to_owned);
        let Invocation::Command(command) = parse(Face::Catalog, &args) else {
            panic!("expected a release command");
        };
        let (method, params) = build_publish(&command, root.to_str().unwrap()).unwrap();
        assert_eq!(method, PUBLISH_RELEASE);
        assert_eq!(
            params["release_dir"],
            entorhinal_core::RegistryStore::canonical_mutation_root(root.to_str().unwrap())
                .unwrap()
        );
        let published = json!({"packages":[{"status":"published"}]});
        let caller = ReleaseCaller::new(1, [published.clone(), published]);
        for _ in 0..2 {
            let reply = execute_release(&caller, params.clone(), &mut CapturedOutput(&caller))
                .await
                .unwrap();
            assert_eq!(reply["packages"][0]["status"], "published");
            caller.output.lock().unwrap().clear();
        }
        let calls = caller.calls.lock().unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(
            calls[0],
            (
                PREVIEW_RELEASE.into(),
                json!({"release_dir": params["release_dir"], "scope": "@example"}),
                APPROVAL_BUDGET + Duration::from_secs(5),
            )
        );
        assert_eq!(calls[1].0, PUBLISH_RELEASE);
        assert_eq!(calls[1].1["release_digest"], caller.digest);
        assert_eq!(calls[1].1["registry"], "https://registry.example");
        assert!(calls[1].1["request_key"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));
        assert_eq!(calls[0], calls[2]);
        assert_eq!(calls[1], calls[3]);
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn publish_release_cli_retries(replies: Vec<Value>, expected_waits: &[u64]) -> String {
        let expected = replies.last().unwrap().clone();
        let caller = ReleaseCaller::new(3, replies);
        let mut waits = Vec::new();
        let mut clock_waits = Vec::new();
        let reply = execute_release_with(
            &caller,
            json!({"release_dir":"/release", "registry":"https://registry.example", "scope":"@example"}),
            &mut CapturedOutput(&caller),
            |duration| {
                waits.push(duration);
                std::future::ready(())
            },
            |seconds| {
                clock_waits.push(seconds);
                "09:17".into()
            },
        )
        .await
        .unwrap();
        assert_eq!(reply, expected);
        assert_eq!(clock_waits, expected_waits);
        assert_eq!(
            waits,
            expected_waits
                .iter()
                .copied()
                .map(Duration::from_secs)
                .collect::<Vec<_>>(),
        );

        let calls = caller.calls.lock().unwrap();
        assert_eq!(calls.len(), 2 + expected_waits.len());
        assert_eq!(calls[0].0, PREVIEW_RELEASE);
        assert_eq!(calls[1].0, PUBLISH_RELEASE);
        assert_eq!(
            calls[1].2,
            Duration::from_secs(93) + Limits::MODULE.archive_timeout * 3
        );
        assert!(calls[1].1["request_key"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));
        for retry in &calls[2..] {
            assert_eq!(retry, &calls[1]);
        }
        String::from_utf8(caller.output.into_inner().unwrap()).unwrap()
    }

    fn rate_limited_release_reply(wait: Option<u64>) -> Value {
        let mut refusal = json!({"status":"refused", "code":"rate_limited"});
        if let Some(wait) = wait {
            refusal["detail"] = json!({"retry_after_seconds": wait});
        }
        json!({"packages":[{"status":"already_published"}, refusal]})
    }

    fn completed_release_reply() -> Value {
        json!({"packages":[{"status":"already_published"}, {"status":"published"}, {"status":"published"}]})
    }

    #[tokio::test]
    async fn publish_release_cli_waits_for_retry_after_and_reuses_params() {
        let output = publish_release_cli_retries(
            vec![
                rate_limited_release_reply(Some(120)),
                completed_release_reply(),
            ],
            &[120],
        )
        .await;
        assert_eq!(
            output.lines().last(),
            Some("1 of 3 published, next at 09:17")
        );
    }

    #[tokio::test]
    async fn publish_release_cli_waits_a_minute_without_retry_after() {
        publish_release_cli_retries(
            vec![rate_limited_release_reply(None), completed_release_reply()],
            &[60],
        )
        .await;
    }

    #[tokio::test]
    async fn publish_release_cli_waits_again_after_a_second_rate_limit() {
        let output = publish_release_cli_retries(
            vec![
                rate_limited_release_reply(Some(17)),
                rate_limited_release_reply(Some(34)),
                completed_release_reply(),
            ],
            &[17, 34],
        )
        .await;
        assert!(
            output.ends_with("1 of 3 published, next at 09:17\n1 of 3 published, next at 09:17\n")
        );
    }

    #[tokio::test]
    async fn publish_release_cli_does_not_retry_other_refusals() {
        let output = publish_release_cli_retries(
            vec![json!({"packages":[{"status":"refused", "code":"version_exists"}]})],
            &[],
        )
        .await;
        assert!(!output.contains("next at"));
    }

    #[tokio::test]
    async fn publish_release_cli_stops_after_consecutive_stalls() {
        let output =
            publish_release_cli_retries(vec![rate_limited_release_reply(Some(1)); 121], &[1; 120])
                .await;
        assert_eq!(output.matches("next at").count(), 120);
    }

    #[test]
    fn catalog_publish_cli_normalizes_both_scope_spellings() {
        let (root, _) = crate::tests::scratch_descriptor("publish-cli-scope");
        let cwd = root.to_str().unwrap();
        for (verb, method) in [("publish", PUBLISH), ("publish-release", PUBLISH_RELEASE)] {
            let help = parse(Face::Catalog, &[verb.into(), "--help".into()]);
            assert!(matches!(help, Invocation::Report(text) if text.contains("--scope <name>")));
            let params = |scope| {
                let args = [
                    verb,
                    ".",
                    "--registry",
                    "https://registry.example",
                    "--scope",
                    scope,
                ]
                .map(str::to_owned);
                let Invocation::Command(command) = parse(Face::Catalog, &args) else {
                    panic!("expected a {verb} command");
                };
                build_publish(&command, cwd).unwrap()
            };
            let with_prefix = params("@acme");
            assert_eq!(with_prefix.0, method);
            assert_eq!(with_prefix.1["scope"], "@acme");
            assert_eq!(params("acme"), with_prefix);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn status_change_cli_parses_names_reasons_and_registries() {
        let build = |args: &[&str]| {
            let args: Vec<_> = args.iter().map(|s| s.to_string()).collect();
            match parse(Face::Catalog, &args) {
                Invocation::Command(command) => crate::cli::build(&command),
                Invocation::Refuse(message) => Err(message),
                _ => panic!("expected a command: {args:?}"),
            }
        };
        let subject = "@cortexkit/ability-install-check@1.0.0";
        assert_eq!(
            build(&["withdraw", subject, "--reason", "-1 result", "--json"]).unwrap(),
            (
                WITHDRAW.into(),
                json!({"package":"@cortexkit/ability-install-check","version":"1.0.0",
                    "reason":"-1 result"})
            )
        );
        assert_eq!(
            build(&[
                "withdraw",
                "--registry",
                "https://registry.example",
                "--reason",
                "broken",
                subject
            ])
            .unwrap()
            .1["registry"],
            "https://registry.example"
        );
        assert_eq!(
            build(&["unwithdraw", subject]).unwrap(),
            (
                UNWITHDRAW.into(),
                json!({"package":"@cortexkit/ability-install-check","version":"1.0.0"})
            )
        );
        assert_eq!(
            build(&["unwithdraw", subject, "--reason", "fixed"])
                .unwrap()
                .1["reason"],
            "fixed"
        );
        for verb in ["withdraw", "unwithdraw"] {
            for bad in [
                "@scope/name",
                "@scope/name@",
                "@1.0.0",
                "@@1.0.0",
                "name@1.0.0",
                "@scope/name@latest",
            ] {
                let error = build(&[verb, bad, "--reason", "broken"]).unwrap_err();
                assert!(
                    error.starts_with(&format!("{verb} needs <name>@<version>")),
                    "{bad}: {error}"
                );
            }
            for bad in [
                &[verb][..],
                &[verb, "--reason", "broken"],
                &[verb, subject, subject, "--reason", "broken"],
                &[verb, subject, "--reason", "a", "--reason", "b"],
                &[verb, subject, "--reason", "a", "--scope", "@scope"],
                &[verb, subject, "--reason", "  "],
                &[verb, subject, "--reason"],
            ] {
                assert!(build(bad).is_err(), "{bad:?}");
            }
            assert_eq!(
                crate::cli::placement_call_options(if verb == "withdraw" {
                    WITHDRAW
                } else {
                    UNWITHDRAW
                })
                .timeout,
                std::time::Duration::from_secs(95)
            );
        }
        assert_eq!(
            build(&["withdraw", subject]).unwrap_err(),
            "withdraw needs --reason <text>"
        );
    }

    #[test]
    fn status_change_cli_help_and_output() {
        for (verb, synopsis) in [
            (
                "withdraw",
                "ck packages withdraw <name>@<version> --reason <text> [--registry <url>]",
            ),
            (
                "unwithdraw",
                "ck packages unwithdraw <name>@<version> [--reason <text>] [--registry <url>]",
            ),
        ] {
            assert!(cli_usage::catalog_usage(true).contains(synopsis));
            // The verb is found even after a reason that is itself a verb.
            for args in [
                vec![verb, "--help"],
                vec!["--reason", "publish", verb, "--help"],
            ] {
                let args: Vec<_> = args.into_iter().map(str::to_owned).collect();
                let Invocation::Report(help) = parse(Face::Catalog, &args) else {
                    panic!("expected help");
                };
                assert!(help.starts_with(&format!("usage: {synopsis}\n")), "{help}");
                assert!(help.contains("--json"));
            }
        }
        let mut reply = json!({"name":"@scope/name","version":"1.0.0","action":"withdraw",
            "registry":"https://registry.example","sequence":2});
        assert_eq!(
            format_status_change(&reply),
            "Withdrawn @scope/name@1.0.0 on https://registry.example (sequence 2)\n\
             Computers that have 1.0.0 keep it until a higher version is published."
        );
        reply["action"] = json!("unwithdraw");
        reply["sequence"] = json!(3);
        assert_eq!(
            format_status_change(&reply),
            "Restored @scope/name@1.0.0 on https://registry.example (sequence 3)"
        );
    }

    #[test]
    fn catalog_cli_faces_and_wire() {
        for argv0 in ["/bin/ck-packages", "CKDEV-PACKAGES.EXE"] {
            assert_eq!(face_from_argv0(Some(argv0)), Face::Catalog);
        }
        let key = "ab".repeat(32);
        let arg = format!("root-1:{key}");
        let arg2 = format!("root-2:{}", "cd".repeat(32));
        assert!(command(&["publisher", "trust", &key, "--agent", "ag_test"]).is_err());
        assert!(command(&["publisher", "trust", &key]).is_err());
        assert_eq!(
            command(&[
                "registry",
                "add",
                "https://registry.test",
                "--scope",
                "@a",
                "--scope",
                "@b",
                "--root",
                &arg
            ])
            .unwrap(),
            (
                crate::catalog_ops::ADD.into(),
                json!({"url":"https://registry.test","scopes":["@a","@b"],"roots":[{"root_id":"root-1","public_key":key}]})
            )
        );
        assert_eq!(
            command(&[
                "registry",
                "repin",
                "https://registry.test",
                "--root",
                &arg,
                "--root",
                &arg2,
            ])
            .unwrap()
            .1["roots"],
            json!([{"root_id":"root-1","public_key":key},{"root_id":"root-2","public_key":"cd".repeat(32)}])
        );
        assert!(command(&[
            "registry",
            "add",
            "https://registry.test",
            "--default",
            "--root",
            &arg
        ])
        .is_ok());
        assert!(command(&["registry", "remove", "https://registry.test"]).is_ok());
        assert!(command(&["registry", "list"]).is_ok());
        for args in [
            vec!["registry", "list", "extra"],
            vec!["registry", "remove", "u", "extra"],
            vec!["registry", "add", "u"],
            vec![
                "registry",
                "add",
                "u",
                "--default",
                "--scope",
                "@a",
                "--root",
                &arg,
            ],
            vec![
                "registry",
                "repin",
                "https://registry.test",
                "--key-id",
                "k",
                "--public-key",
                &key,
            ],
        ] {
            assert!(command(&args).is_err());
        }
    }
}
