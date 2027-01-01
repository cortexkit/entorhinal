# Install review v2

A Fonso is your long-lived AI partner.

These files are exchanges with the real catalog review and hire handlers, recorded
by `crates/entorhinal-module/src/catalog_install_target/review_v2_tests.rs`
through `ProjectsHandler` on the local operator route (`Direct`), a paired
desktop (`app`), a paired phone (`phone`), and `reserved:prefrontal` for hires.
Each row has the case name,
the exact request bytes, `response` or `error`, and the exact reply bytes.
Random review ids, review-local source handles and connection handles are
replaced by `<review-N>`, `<source-N>`, and `<connect-ref-N>` in order of first
appearance. Everything else is byte for byte except the digests of reviews
with an existing install. Those digests bind randomly allocated installation
identities. The recorder uses `<review-digest-N>` in files with such reviews:
`agent-plugin-present-dependency.json`, `approve-here.json`, `phone-checked.json`,
`cto-pair.json`, `compare.json`, `flow-growth-text.json`, `flow-template-text.json`,
`flow-template-words.json`, `in-use.json`, `incomplete.json`, `multi-update-direct.json`,
`multi-update-flows.json`, `phone.json`, `removal.json`,
`plugin-picks-packages.json`,
`plugin-update-action-rows.json`, `plugin-update-action-rows-keeps-access.json`,
`plugin-update-connector-added.json`,
`plugin-update-connector-dropped.json`, `plugin-update-keeps-access.json`,
`plugin-update-picks-note.json`, `plugin-update-picks-preselected.json`,
`plugin-update-sign-in-added.json`, `plugin-update-sign-in-changed.json`,
`plugin-update-tools-changed.json`, `plugin-update-url.json`, `review-changelog.json`, `sections.json`, `states.json`, and
`update-removed-and-github.json`.

These served exchanges use stand-in consumers. The
[recorded Automations replies](../../crates/entorhinal-module/tests/fixtures/catalog-flow-view-v2/)
are exercised separately through the same consumer decoder and review builder.
Automations (`basal`)
answers `catalog_consumer.check {review: "compact/v2"}` with one typed flow
view per requested flow (no script text, `source: {language, member, sha256,
bytes}`), and Agent Coordination (`prefrontal`) answers the old shape, so its
`card_section` text becomes its section `{module_id, label, text, packages}`.

- `flow-growth-text.json`: a local Desktop prepares a wider update of
  `@example/flow-watch` with `accepts: ["flow.growth_text"]`. The review includes
  `text` on the `op_added` growth entry. A `catalog.review_get` for the same
  review without `accepts` keeps the growth entry and digest, but omits `text`.
- `flow-template-text.json` and `flow-template-words.json`: local batch reviews
  replay Automations' recorded [template text](../../crates/entorhinal-module/tests/fixtures/catalog-flow-template-text-v1-pretag2/)
  and [template words](../../crates/entorhinal-module/tests/fixtures/catalog-flow-template-words-v1-pretag/)
  replies. The cases show `template_changed` access growth without wording,
  with English text, and with an ordered list of module-owned phrases beside
  the English fallback. Regenerate just these two files using the test filter
  `catalog_flow_asks_template_recorded_reviews`.
- `review-changelog.json`: local prepare with `accepts: ["package.changelog"]`
  shows publisher notes for an update from 1.0.0 to 1.0.3 and its updated
  dependency. Get without the opt-in strips notes but keeps the review id and
  digest; get with the opt-in matches the prepared reply. Prepare without the
  opt-in never adds notes. A fresh install shows only the installed version;
  malformed notes and a legacy persona prompt named `CHANGELOG.md` are ignored.
- `approve-here.json`: two selected and already approved persona roots,
  `@example/persona-cto` and `@example/persona-second-root`, both require
  `@example/flow-board-tidy`. A review naming either root lists board-tidy
  as the only release needing approval. Applying through the CTO root from
  a paired phone with `catalog.review_apply_checked` approves the shared flow for
  both; `catalog.review_apply` from the phone refuses `use_review_apply_checked`.
  The next inventory includes the second root and the flow without approval
  markers. A paired desktop also approves a release; unpaired routes still
  refuse prepare and apply. The
  recorder includes `review_changed` when a release changes after prepare or
  the selection changes during confirmation. A review can also name board-tidy
  directly as a dependency-only release and approve it without selecting it as
  a root. The lost-reply sequence checks `catalog.review_status` on a target
  that still needed approval even though another computer had already approved
  the same release. The `other-computer-already-approved`,
  `target-computer-still-needs-approval`, and `target-computer-now-approved`
  inventory reads use the local operator route on the named computer.
- `phone-checked.json`: the phone installs, updates, and approves a release on
  the target computer through `catalog.review_apply_checked`. Each takes one
  plain prompt. `catalog.review_apply` refuses every stored review on the phone,
  before and after approval. The checked operation refuses removal with
  `invalid_params` and `detail.field: "review_id"`. Neither removal refusal binds
  the key, so the phone can use it for the update. The approval status is
  readable, and replay does not prompt again. After the review is purged,
  apply returns `review_unknown` on both methods while status still reports the
  retained attempt.
- `cto-pair.json`: the CTO persona with board-tidy (a 20,033-byte script,
  already installed, so `present`) and remind-at (new). Prepare, read the
  same review, read board-tidy's script in two chunks, an unknown
  `source_ref`, apply with one device check, `catalog.review_status`, and
  `catalog.installed` on a paired desktop showing mixed readiness: board-tidy
  `active`, the new packages `waiting` for their consumers.
- `plain-skill.json`: a plain skill with no consumer facts, prepared and
  applied on a paired phone with the checked operation. The same request key
  answers the same reply again; status by review id, and `unknown` for a key
  never sent.
- `outside-publisher.json`: a root-certified package that depends on a
  package from another publisher; only the root has `first_party: true`.
- The `agent-plugin-*.json` samples come from the paired-phone review
  handler with signed Agent Plugins 1.1.0 packages. As with the other plugin
  samples, a Service Connections stand-in supplies compact section facts for
  plugins being added; these samples do not contact a server. The catalog reads
  the signed archives to populate `packages[].bundled_skills`, sorted by path.
  - `agent-plugin-skills-only.json`: one bundled skill, no server or sign-in.
  - `agent-plugin-server.json`: CortexKit's `Linear` has a server and two skills.
  - `agent-plugin-third-party.json`: `@example`'s `Linear` uses a different
    server, and its plugin row identifies the third-party publisher.
  - `agent-plugin-third-party-dependency.json`: a CortexKit skill requires the
    same third-party plugin. The service fact names the dependency and its
    publisher stays on the dependency row, not the root.
  - `agent-plugin-present-dependency.json`: the same CortexKit skill requires
    `@example`'s `Linear` after the plugin is installed. Its dependency row is
    `present` and lists `skills/a-b/SKILL.md` before `skills/a/SKILL.md`;
    Service Connections returns no fact for the installed plugin.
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
- `multi-update-direct.json`: four signed stand-in session roots cannot update
  individually because their installed versions constrain one another. On the
  local operator route, the array accepts all four exact target versions in
  one review, including the Service Connections facts and every update row.
  One confirmation applies all four changes; repeating the request key returns
  the original generation without prompting again.
- `multi-update-flows.json`: two first-party flow packages, `@cortexkit/flow-board-tidy`
  and `@cortexkit/flow-remind-at`, are installed as selected roots at `1.0.0`
  and updated together to `1.0.1` through an array `change.update` on the local
  operator route (`Direct`). Automations answers `compact/v2` flow views plus
  `card_facts` access comparisons: board-tidy keeps access (`wider: false`,
  `clears_values: false`, `growth: []`) while remind-at widens access
  (`wider: true`, sorted `growth` adding `web_host_added` `"new.example"` and `web_method_added` `"new.example POST"`).
  Both flow facts appear in `sections[].facts[]` with `flow.update.access`, and
  `catalog.review_get` returns the same review. The recording test also applies
  the review on the local `Direct` route and checks that the widening flow makes
  it ask for confirmation (`"Update 2 packages?"` with no named operation)
  instead of offering the daemon's skip-prompt operation. The review digest is
  masked as described above; the apply exchanges are asserted, not recorded.
- `in-use.json`: paired desktop and phone update reviews of the same
  board-tidy flow as `phone.json`, with use reported by Automations through
  `catalog.use_sync`. First both Fonsos are listed (`used_by_total: 2`).
  Then 257 Fonsos use the flow: prepare and `catalog.review_compare` show
  the first 256, the real list cap, with `used_by_total: 257` and
  `truncated: true`.
- `hire.json`: `catalog.hire_prepare {review: "v2", requested_by}` from
  prefrontal, the app refused with `review_bound_to_proposal` and able to read
  it, `agent.create` with the wrong requester refused, and the hire created
  through `install: {review_id, review_digest, requested_by}`. Includes a
  second prepare and create using `workspace_id` for a workspace head.
- `hire-person.json`: Prefrontal relays the person's own hire with legacy
  reviews retired. Prepare and create omit `requested_by`, and create sends
  no approval marker. Adding a requester to a person hire, or omitting the
  requester from a proposed hire, refuses `invalid_request`. A root-certified
  persona without picks installs without another prompt. For a review with
  picks, declining the computer confirmation writes nothing; approving the
  same create installs the persona and creates the Fonso.
- `hire-person-workspace.json`: the same person hire for a workspace head.
  Prepare sends `workspace_id` without `requested_by` for a persona that is not
  installed yet; `agent.create` with role `workspace_head` and the review's id
  and digest creates it.
- `hire-github-skills.json`: a Software Head persona
  (`@example/persona-software-head`) whose manifest pulls in two GitHub-pinned
  skills. `catalog.hire_prepare` with `review: "v2"` runs on
  `reserved:prefrontal` for both a Fonso hire (`requested_by`, `project_id`) and
  a person hire without `requested_by` (`workspace_id`), each followed by
  `catalog.review_get` on the local app route. In `packages`, the catalog
  persona row carries `publisher`, while each GitHub-pinned skill row carries
  `source: "github"`, `version` (the full commit), `content_sha256` and
  `parents` naming the persona, and has no `publisher`.
- `old-client.json`: with legacy reviews retired on the server, `agent.create`'s old
  `install.ask_id` form refuses `review_required`.
- `incomplete.json`: reviews this computer cannot fully check. When
  `complete` is `false`, the review carries `incomplete`: one
  `{package, version, module_id, code}` entry per package and module that kept
  it from being complete, sorted by package, version and module. `code` is a
  machine code; `module_id` is absent when no module is the cause. A
  `complete: true` review has no `incomplete` member. Apply refuses
  `review_incomplete` with the same list in `detail.incomplete`.
  - `prepare-capability-missing`: the cron flow was selected while its
    capability token was provided; this computer's generation then left it out
    as `capability_missing`. Adding a persona that requires the flow lists it
    with `module_id: "basal"`, the module consuming flows here, and
    `apply-capability-missing` refuses.
  - `prepare-consumer-unavailable`: Automations does not answer its check, so
    board-tidy is listed as `consumer_unavailable` with `module_id: "basal"`.
  - `prepare-catalog-unavailable`: the daemon's module list cannot be read, so
    the CTO persona and both its flows are listed as `consumer_unavailable`
    without a `module_id`.
- `phone.json`: on the paired phone, prepare and get the CTO review with
  board-tidy already installed, read its script in two chunks, and apply with
  confirmation on the phone route. Read status by request key and
  `catalog.installed` on the same route: board-tidy is `active`, but the phone
  confirmation does not approve the new third-party packages for activation
  on this computer. Then prepare and compare an update to board-tidy that
   adds a README without changing the script.
- `phone-key-provider.json`: paired-phone `catalog.review_prepare` with
  `review: "v2"` and `catalog.review_get` for the same review in each case.
  Each served `needs` row has `provider`, `consumer`, `connect_ref`, `package`,
  and `version`. The `resource` member is absent, not `null`.
  - Adding `@cortexkit/plugin-api-key@1.0.0` returns `provider: "exa"` and
    `consumer: "plexus"` from `facts[0].needs` in the Service Connections
    compact reply. The stand-in also has the plain reply for checks that omit
    `review`.
  - Adding `@example/flow-watch@1.0.0` returns `provider: "openai"` and
    `consumer: "basal"` from the Automations compact reply's top-level `needs`.
    The plain recording supplies the script for the signed test archive.
  - Adding `@example/persona-keyed-flows@1.0.0` adds its two required flows,
    `@example/flow-note@1.0.0` and `@example/flow-watch@1.0.0`, in one
    Automations check. The compact reply binds each top-level need to its flow:
    `github` and `openai` belong to flow-note, and `openai` belongs to
    flow-watch. The three served rows have `consumer: "basal"` and share the
    review's `connect_ref`.

  [Source recordings](../../crates/entorhinal-module/tests/fixtures/catalog-phone-key-provider/)
  and their SHA-256s:
  - Service Connections plain, `plugin-check-api-key.json`: `771badd05fba9e44cc389f87a3ccbf6eb63513f26650de8bdda8477b8068fc24`
  - Service Connections compact, `plugin-review-v2-api-key.json`, from `api-key.json`
    at Plexus tag `plugin-review-v2.2`: `55d18a1f017191bafd6b877ec930cbc2027c2b4e9895dea49492c9904a872153`
  - Automations compact, `compact-v2-check.json`, from `added-provider-need.json`
    at Basal tag `catalog-flow-view-v2.3`: `95f9f29c39330c9abb5b493b3b950c30f92b8d51e7549077a97c3ec3723b52e1`
    The stand-in omits the package and version from its single-flow reply to
    exercise the fallback for older Automations replies.
  - Automations plain, `plain-check.json`, from `check-needs.json` at Basal tag
    `catalog-connect-v1.2`: `d4867098cb47f500ac646d3fa086e0a75e68d00310cf922cf49a109af9f11f4f`
  - Automations compact, `added-two-keyed-flows.json`, at Basal tag
    `catalog-flow-view-v2.3`: `a7cff7153469e398fd1565bb4cb4cd8bce724b4916b63813ee06e36f7609aca5`
- `plugin-connectorless.json`: a paired phone prepares a plugin without a
  connector using Service Connections' recorded reply. The review carries its
  fact with `connector: null` and offers no picks. Applying with `selections: {}`
  is refused; omitting `selections` succeeds, and `reserved:plexus` reads the
  approved fact through `catalog.card_status`.
- `plugin-install-scopes-google.json` and `plugin-install-slack.json`: a paired
  phone prepares and applies first installs using the tagged Service Connections
  Google Mail and Slack replies. The reviews retain scope labels and expose
  provider-only sign-in needs for `google-workspace` and `slack` respectively.
  Each includes review status and the consumer's approved card status.
- `plugin-update-action-rows.json` and `plugin-update-action-rows-keeps-access.json`:
  a paired phone updates Linear from 1.0.0 to 2.0.0. The first review removes,
  changes and adds actions, while the second removes an action and keeps access.
  Apply and the consumer's card status preserve the recorded facts.
- `plugin-update-connector-added.json`: a paired phone updates Linear from
  connectorless 1.0.0 to 2.0.0, which adds an MCP OAuth connector whose tools
  come from the server. Service Connections advertises
  `ck-catalog-consumer-check-replaces/v1`, so the check names the installed
  1.0.0 package in `replaces`. The review preserves the
  [tagged v2.5 reply](../../crates/entorhinal-module/tests/fixtures/plugin-review-v2/update-connector-added.json):
  added connector and sign-in rows, a resource-scoped MCP connection need, and
  an optional `alfonsos` pick. Apply selects one Fonso, and `reserved:plexus`
  reads the approved fact, selection and picks digest through
  `catalog.card_status`.
- `plugin-update-picks-note.json` (synthetic reply): a paired phone updates
  Linear from 1.0.0 to 1.1.0, the update in `plugin-update-keeps-access.json`
  that keeps existing access, with a pick section `note`, a member Service
  Connections does not send yet. It sends a `note` only on an update that
  keeps access; on an update that adds a connector it offers the first-install
  pick section without one. The consumer reply is made in the test, not
  recorded: it is the
  [tagged keeps-access reply](../../crates/entorhinal-module/tests/fixtures/plugin-review-v2/update-keeps-access.json)
  plus a `card_picks` section. That recording dates from when Service
  Connections treated write actions as not asking by default; today it answers
  this update (an asking write action removed) with `keeps_access: false` and
  the revoking section, so the combination here is one today's build would not
  send, though every shape in it is valid for readers. That recording offers
  no picks, so the test
  takes the `alfonsos` section of the
  [tagged connector-added reply](../../crates/entorhinal-module/tests/fixtures/plugin-review-v2/update-connector-added.json),
  labels it `Give more Fonsos access to Linear?`, adds
  `note: "Fonsos that already use it keep their access."`, and sets
  `picks_digest` to the SHA-256 of the JCS form of the changed `card_picks`.
  A `note` is optional plain text held to the rules of a section `label`; the
  review passes it through unchanged in `picks.sections[]`, and the review
  digest covers it. Apply selects one Fonso, and `reserved:plexus` reads the
  selection and picks digest through `catalog.card_status`.
  The archives are the synthetic signed test archives built by `plugin_version`
  in `review_v2_tests.rs`, the same as in `plugin-update-keeps-access.json`.
  Their bytes are not published in these vectors; their digests are:
  - 1.0.0: `archive_sha256` `431d041a606abfb26a96ab5b2cb9465df0237628b9ddbeecd326ce5ceec72f3b`,
    `manifest_sha256` `3bbe7ae1596bca3992afa92579807c9ba2056626ebc0f1af9f495e0be3e7eeaa`
  - 1.1.0: `archive_sha256` `92758bcd48fd4c6eaa79bde531217e848225589b029eee9e2da17840412e381b`,
    `manifest_sha256` `96d46726dc12e11e56806e222fe87c7e7f7b92b8ec55bff1d87888793bb89c3d`

  Both archive digests also appear in the `update.rows` of the prepare replies
  in `plugin-update-keeps-access.json` and `plugin-update-picks-note.json`, and
  both pairs of digests appear in the check request in
  `plugin-update-picks-note-consumer.json` (1.0.0 under `replaces`).
- `plugin-update-picks-note-consumer.json` (synthetic reply): the
  `catalog_consumer.check` exchange with Service Connections (`plexus`) behind
  the prepare in `plugin-update-picks-note.json`. `request_bytes` is the exact
  request this build sends, naming the installed 1.0.0 package in `replaces`;
  `reply_bytes` is the synthetic keeps-access reply with the pick section
  `note`, not a Service Connections recording. Every compact/v2 check
  request carries at least `accepts: ["flow.growth_text", "picks.note", "picks.preselected"]`,
  the sorted list of optional reply members this build accepts. It also has
  `picks.packages` when the app that prepared the review listed that. A consumer adds a pick
  section `note` or `preselected` only when the request lists the matching
  feature, because older builds refuse them.
  `connect_ref` is masked as in the other samples.
- `plugin-update-picks-preselected.json`: a paired phone prepares and then reads
  back (`catalog.review_get`) a Linear update from 1.0.0 to 2.0.0 that moves the
  server to another address and so ends every Fonso's access. The replies are
  [recorded Service Connections checks](../../crates/entorhinal-module/tests/fixtures/plugin-picks-preselected-v1/),
  one per case:
  - `one_of_three`: `picks.sections[0].preselected` has the one Fonso with access.
  - `all_three`: it has all three, in the order of `options`, which is not id order.
  - `not_accepted`: the member is absent, not `null` or an empty list.

  `preselected` is an optional, non-empty list of at most `max` ids from the same
  section's `options`, each once and in the order of `options`. An app ticks
  these options when it opens the review, and the person can change them. Reading
  the same open review again ticks nothing a second time. The list picks nothing
  by itself: apply sends the options ticked at approval in `selections`, and
  only those are stored. Both the review digest and `picks_digest` cover the list.

  Check requests from this build list `picks.note` and `picks.preselected` in `accepts`,
  so Service Connections sends `preselected` in live reviews. The first two
  cases replay replies recorded for requests that listed it. `not_accepted`
  replays a reply recorded for a request that listed only `picks.note`, so its
  review has no `preselected`; the test checks the live request's `accepts` and
  normalizes `accepts` to the capture's value when comparing the rest of the
  check request.
- `plugin-update-replaces-mismatch.json` and
  `plugin-update-replaced-unreadable.json`: the same update on a paired phone,
  where Service Connections refuses the `replaces` pin with its tagged v2.5
  `replaces_mismatch` and `replaced_package_unavailable` replies. Prepare fails
  with `consumer_refused` (not retryable) and `consumer_unavailable`
  (retryable) respectively, carrying the consumer's refusals; 1.0.0 stays
  installed.
- `plugin-update-connector-dropped.json`: a paired phone updates Google Mail
  from 1.0.0, which has a server-listed connector, to connectorless 2.0.0.
  The review preserves Service Connections' [tagged check reply](../../crates/entorhinal-module/tests/fixtures/plugin-review-v2/scopes-connector-dropped.json):
  `connector: null`, removals for the connector and sign-in, and scope changes.
  There are no connection needs or picks. Apply omits `selections`, and
  `reserved:plexus` reads the approved fact through `catalog.card_status`.
- `plugin-update-keeps-access.json`: a paired phone updates Linear from 1.0.0
  to 1.1.0. The Service Connections fact keeps existing access and removes the
  `update_issue_status` action. Apply and the consumer's card status preserve
  that fact.
- `plugin-update-sign-in-added.json`, `plugin-update-sign-in-changed.json`, and
  `plugin-update-tools-changed.json`: a paired phone updates Linear from 1.0.0
  to 2.0.0 using [Service Connections v2.5 replies](../../crates/entorhinal-module/tests/fixtures/plugin-review-v2/).
  Each update check names the installed 1.0.0 package in `replaces`.
  The reviews show a new Linear sign-in, a change to resource-scoped MCP sign-in,
  and a switch to server-listed tools with the reviewed actions removed,
  respectively. Apply omits `selections`; `reserved:plexus` reads the approved
  facts through `catalog.card_status`.
- `plugin-update-url.json`: a paired phone updates Linear from 1.0.0 to 2.0.0.
  The Service Connections fact changes the connector URL and does not keep
  existing access. Apply and the consumer's card status preserve that fact.
- `plugin-picks-empty.json`: a paired phone prepares the published Linear
  connector with an optional `alfonsos` section. Omitting the section or all
  `selections` is refused; selecting an empty `alfonsos` array succeeds, and
  `reserved:plexus` reads that empty selection and the original picks digest.
- `plugin-picks.json`: paired-desktop `catalog.review_prepare` and
  `catalog.review_apply` for the published and reviewed Linear connectors.
  The [recorded Service Connections replies](../../crates/entorhinal-module/tests/fixtures/plugin-review-v2/)
  supply the Fonso options under `picks.sections` and the connection needs.
  The published connector needs MCP OAuth for its exact resource URL; the
  reviewed connector needs Linear OAuth without a `resource` member. The
  published review offers two Fonsos named Ada, with different IDs and the
  labels `Ada (Engineering)` and `Ada (Planning)`. The review preserves the
  plugin facts, including `choices: []`. Applying with an unoffered Fonso is
  refused with `pick_invalid`. Each approved apply has a matching
  `catalog.card_status` read by `reserved:plexus` using the approval proof's
  `card_id`, not the v2 `review_id`. Its reply contains the approved selections
  and the digest of Service Connections' original `card_picks`.
- `plugin-picks-packages.json`: a paired phone prepares, reads back and applies a
  change of `@example/skill-plugin-set`, a skill that requires several plugins.
  Service Connections' replies are its
  [recorded checks](../../crates/entorhinal-module/src/catalog_install_target/review_v2_tests/fixtures/plugin-picks-several-v1/)
  except in `phone-shared-and-single`:
  - `phone-three-new` (`three_new`): three new plugins share one pick section. It
    names them in `packages` and has no `preselected`.
  - `phone-two-updates` (`two_updates_end_access_same_fonsos`): two updates share
    a section whose `preselected` lists the Fonso that has access now.
  - `phone-shared-and-single`: two new plugins share a section, and an update of a
    third has its own with `package`, `version` and `preselected`. No recorded
    check has this shape. The test joins the shared section of `three_new`,
    without its third plugin, and the Gamma update of `every_section_answered`,
    and computes `picks_digest` for the result.
  - `phone-three-new-split` (`three_new_split`): the same three plugins, prepared
    without `accepts`. Each plugin has its own section, and `catalog.review_get`
    needs no `accepts`.

  A section has either `package` and `version` or `packages`, which holds 2–16
  `{package, version}` objects sorted by name. An app gets `packages` only if it
  lists `picks.packages` in `accepts` when it prepares the review. Reading such a
  review without it is refused with `review_requires_newer_app`, as in the cases
  whose names end in `-get-without-accepts`, so an older app doesn't show a
  question without the plugins it covers. The one answer to a shared section counts for each of its
  plugins. `picks_digest` leaves out `package`, `version` and `packages`; the
  review digest covers them.
- `removal.json`: prepare and apply removal of the hello-skill root, which
  stays `present` as a dependency of alpha-skill. Then review and apply
  removal of alpha-skill, after which both packages are removed.
- `sections.json`: the same cases on the paired desktop (`app`) and paired
  phone (`phone`). Service Connections (`plexus`) replays the
  [recorded plugin replies](../../crates/entorhinal-module/tests/fixtures/plugin-review-v2/):
  a reviewed connector with zero writes, a `from_server` connector with a
  resource-scoped connection need, and an update that changes the connector
  URL. Browser and Computer Use (`cerebellum`) replays its
  [recorded Install check 1.1.0 reply](../../crates/entorhinal-module/tests/fixtures/ability-install-review-package-asks/check.reply.json)
  (Cerebellum tag `ability-install-review-v3`, commit `8dd0daca`) byte for
  byte, including `card_facts` and `package_asks`; its `card_section` text
  becomes the ability section. Magic Context (`magic-context`) answers with
  `card_section` text for a project memory pack. The assembled sections carry `text` and `packages`, not a
  `facts` array. An Automations flow install and update offer calendar and
  destination picks, including their package versions, bounds and options.
  The install is applied with selections on each route.
- `states.json`: replacement is refused with `review_applying` while the
  apply waits for phone confirmation. With no flow consumer, prepare returns
  `complete: false` with an `incomplete` entry for board-tidy (`no_consumer`),
  and apply refuses `review_incomplete`. Source reads and
  comparisons refuse replaced or expired reviews even when their archives
  are missing. After an apply commits but its reply is lost, status by the
  same request key and an apply retry return `applied` with the original
  generation and no new confirmation.
- `update-removed-and-github.json`: three update reviews on a paired phone, only
  prepared:
  - `phone-update-removes-package`: a persona release that no longer uses a flow.
    The flow's row has `status: "removed"` and its catalog `publisher`.
  - `phone-update-removes-github-skill`: a persona release that no longer uses one
    of its two GitHub skills. That row has `status: "removed"`,
    `source: "github"` and `content_sha256`, an empty `summary`, and no
    `publisher`. Its `version` is the commit.
  - `phone-update-moves-github-skill`: the other skill moves to another commit.
    `from` and `to` in `update.rows` are `{version, content_sha256}`, without
    `archive_sha256`.

### Google Workspace and Slack reviews

Each sample records `catalog.review_prepare` on a paired Desktop (`app`) and a
paired phone. The signed test registry serves the package bytes from the
[Service Connections recordings](../../crates/entorhinal-module/tests/fixtures/plugin-check-google-slack-v1/).
The stand-in replays the original Service Connections reply only if the entire
`catalog_consumer.check` body matches the recorded capture byte for byte after
checking that the live request's `accepts` is `["flow.growth_text", "picks.note", "picks.preselected"]`
and normalizing `accepts` to the capture's `["picks.note"]`. Every other byte
matches, including `plan_id`, `connect_ref`, and the old package pin in `replaces`
on updates. The capture format is indented JSON with a final newline. The samples
stop at prepare; they do not apply the review or call a connector server.

| File | Scenario |
| --- | --- |
| `google-slack-google-calendar-first-install.json` | Google Calendar 1.0.0 |
| `google-slack-google-chat-first-install.json` | Google Chat 1.0.0 |
| `google-slack-google-docs-first-install.json` | Google Docs 1.0.0 |
| `google-slack-google-drive-first-install.json` | Google Drive 1.0.0 |
| `google-slack-google-gmail-first-install.json` | Gmail 1.0.0 |
| `google-slack-google-sheets-first-install.json` | Google Sheets 1.0.0 |
| `google-slack-google-slides-first-install.json` | Google Slides 1.0.0 |
| `google-slack-google-tasks-first-install.json` | Google Tasks 1.0.0 |
| `google-slack-slack-first-install.json` | Slack 1.0.0 |
| `google-slack-google-gmail-scope-update.json` | Gmail 1.0.0 → 1.0.1 adds `https://www.googleapis.com/auth/gmail.compose` |
| `google-slack-slack-scope-update.json` | Slack 1.0.0 → 1.0.1 adds the test-only scope `bookmarks:read` |

Each review offers Ada in the `alfonsos` pick section. Both updates report
`keeps_access: false` and list the added scope in `added_scopes`; the Gmail
scope has a display label and the Slack scope's label is `null`. The update
samples mask the review digest as described above. Google plugins need
`google-workspace`; Slack needs `slack` with no `resource` member and no
separate indicator for an app the person configures. There is no combined
first-install sample because the app's `change.add` names one package.

### Apply routes

Phone calls use `catalog.review_apply_checked` except when testing that
`catalog.review_apply` is refused. Local Desktop here means the local Direct
test route, not a paired device. No apply case invokes the terminal CLI.

| File | Apply case(s) | Route |
| --- | --- | --- |
| `approve-here.json` | `phone-legacy-apply-refused`, `phone-apply`, `phone-apply-after-release-change`, `target-apply-reply-lost` | Phone |
| `approve-here.json` | `remote-desktop-apply`, `selection-changed-during-prompt` | Paired Desktop |
| `approve-here.json` | `apply-retry`, `apply-dependency-only` | Local Desktop (Direct) |
| `approve-here.json` | `unpaired-apply` | Unpaired route (refused) |
| `cto-pair.json` | `apply` | Paired Desktop |
| `dependency-flow-update.json` | `apply-flow-patch` | Local Desktop (Direct) |
| `hire.json` | `apply-proposal-review` | Local Desktop (Direct) |
| `incomplete.json` | `apply-capability-missing` | Local Desktop (Direct) |
| `multi-update-direct.json` | `apply`, `apply-replay` | Local Desktop (Direct) |
| `phone-checked.json` | `phone-install-apply`, `phone-update-apply`, `phone-approve-here-apply`, `phone-install-legacy-apply-refused`, `phone-update-legacy-apply-refused`, `phone-approve-here-legacy-apply-refused` | Phone |
| `phone-checked.json` | `phone-apply-remove-refused`, `phone-checked-refuses-remove`, `phone-approve-here-replay`, `phone-legacy-replay-refused`, `phone-legacy-purged-review`, `phone-checked-purged-review` | Phone |
| `phone.json` | `phone-apply-cto` | Phone |
| `plain-skill.json` | `phone-apply`, `phone-apply-again` | Phone |
| `plugin-connectorless.json` | `phone-connectorless-apply-empty-selections`, `phone-connectorless-apply` | Phone |
| `plugin-install-scopes-google.json`, `plugin-install-slack.json` | `phone-plugin-install-scopes-google-apply`, `phone-plugin-install-slack-apply` | Phone |
| `plugin-picks-empty.json` | `phone-picks-empty-apply-empty-object`, `phone-picks-empty-apply-omitted`, `phone-picks-empty-apply` | Phone |
| `plugin-picks-packages.json` | `phone-three-new-apply`, `phone-two-updates-apply`, `phone-shared-and-single-apply`, `phone-three-new-split-apply` | Phone |
| `plugin-picks.json` | `published-linear-with-picks-apply-invalid`, `published-linear-with-picks-apply`, `linear-with-picks-apply` | Paired Desktop |
| `plugin-update-action-rows.json`, `plugin-update-action-rows-keeps-access.json` | `phone-plugin-update-action-rows-apply`, `phone-plugin-update-action-rows-keeps-access-apply` | Phone |
| `plugin-update-connector-added.json`, `plugin-update-connector-dropped.json` | `phone-plugin-update-connector-added-apply`, `phone-plugin-update-connector-dropped-apply` | Phone |
| `plugin-update-keeps-access.json`, `plugin-update-url.json` | `phone-plugin-update-keeps-access-apply`, `phone-plugin-update-url-apply` | Phone |
| `plugin-update-picks-note.json` | `phone-plugin-update-picks-note-apply` | Phone |
| `plugin-update-sign-in-added.json`, `plugin-update-sign-in-changed.json`, `plugin-update-tools-changed.json` | `phone-plugin-update-sign-in-added-apply`, `phone-plugin-update-sign-in-changed-apply`, `phone-plugin-update-tools-changed-apply` | Phone |
| `refusals.json` | `apply-changed`, `apply-changed-again`, `apply-replaced`, `request-key-conflict`, `apply-replaced-first`, `apply-expired` | Local Desktop (Direct) |
| `removal.json` | `apply-remove-retained-root`, `apply-remove-last-root` | Local Desktop (Direct) |
| `sections.json` | `app-apply-with-selections` | Paired Desktop |
| `sections.json` | `phone-apply-with-selections` | Phone |
| `states.json` | `pending-apply-commits` | Phone |
| `states.json` | `apply-incomplete`, `apply-reply-lost`, `retry-after-lost-reply` | Local Desktop (Direct) |

Regenerate with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- review_v2_tests`,
then `shasum -a 256 README.md *.json > SHA256SUMS` in this folder.

The inventory reads in `cto-pair.json` and `phone.json` omit the newer
`approval_here` markers to preserve the published bytes.
