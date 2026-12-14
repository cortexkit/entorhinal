# Install review v2

These files are exchanges with the real `catalog.review_*` handler, recorded
by `crates/entorhinal-module/src/catalog_install_target/review_v2_tests.rs`
through `ProjectsHandler` on the local operator route (`Direct`), a paired
desktop (`app`) and a paired phone (`phone`). Each row has the case name,
the exact request bytes, `response` or `error`, and the exact reply bytes.
Random review ids and review-local source handles are replaced by
`<review-N>` and `<source-N>` in order of first appearance; everything else is
byte for byte except the digests of reviews with an existing install. Those
digests bind randomly allocated installation identities and use
`<review-digest-N>` in `cto-pair.json` and `compare.json`.

These served exchanges use stand-in consumers. The
[recorded Automations replies](../../crates/entorhinal-module/tests/fixtures/catalog-flow-view-v2/)
are exercised separately through the same consumer decoder and review builder.
Automations (`basal`)
answers `catalog_consumer.check {review: "compact/v2"}` with one typed flow
view per requested flow (no script text, `source: {language, member, sha256,
bytes}`), and Agent Coordination (`prefrontal`) answers the old shape, so its
`card_section` text becomes its section `{module_id, label, text, packages}`.

- `cto-pair.json`: the CTO persona with board-tidy (a 20,033-byte script,
  already installed, so `present`) and remind-at (new). Prepare, read the
  same review, read board-tidy's script in two chunks, an unknown
  `source_ref`, apply with one device check, `catalog.review_status`, and
  `catalog.installed` on a paired desktop showing mixed readiness: board-tidy
  `active`, the new packages `waiting` for their consumers.
- `plain-skill.json`: a plain skill with no consumer facts, prepared and
  applied on a paired phone (the phone confirms like
  `catalog.install_target_set`). The same request key answers the same reply
  again; status by review id, and `unknown` for a key never sent.
- `outside-publisher.json`: a root-certified package that depends on a
  package from another publisher; only the root has `first_party: true`.
- `subject-titles.json`: titled and untitled subjects, including a titled persona
  from `@example`. Package rows keep their original shape.
- `refusals.json`: a change after the review (`review_changed` with the new
  review in `detail`, no prompt, and the same reply for the same key),
  `review_replaced`, `request_key_conflict`, a consumer naming a script the
  signed manifest does not identify as the executable (`consumer_contract_violation`), a consumer
  reply over 1 MiB (`review_too_large` with `detail.packages`), a flow
  consumer answering the old shape (`consumer_unavailable`), the replace race
  and `replace_mismatch`, `source_mismatch` on read, and `review_expired`.
- `compare.json`: an update review with `from`/`to` `{version,
  archive_sha256}` rows and `catalog.review_compare` over those archives.
- `hire.json`: `catalog.hire_prepare {review: "v2", requested_by}` from
  prefrontal, the app refused with `review_bound_to_proposal` and able to read
  it, `agent.create` with the wrong requester refused, and the hire created
  through `install: {review_id, review_digest, requested_by}`. Includes a
  second prepare and create using `workspace_id` for a workspace head.
- `old-client.json`: with legacy reviews retired on the server, `agent.create`'s old
  `install.ask_id` form refuses `review_required`.

Regenerate with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_review_v2`,
then `shasum -a 256 README.md *.json > SHA256SUMS` in this folder.
