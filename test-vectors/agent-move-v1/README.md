# Served Fonso move v1

A Fonso is your long-lived AI partner.

Each case names the answering computer (`A` or `B`) and bound principal.
`request_bytes` is the UTF-8 request passed to Entorhinal. `reply_bytes` is
the UTF-8 response envelope returned by the handler. For `outcome: "error"`,
the recorder encodes the handler's refusal as an error body with `code`,
`message`, and `detail` when present. For `outcome: "streamed"`, `frames`
contains only the notices emitted by the handler, each tagged with the test
checkpoint at which it was observed. The recorder closes the subscription
after the last checkpoint.

The recorder runs the production handlers and move drivers against two SQLite
stores and a live in-memory hub using signed records. The daemon, session door,
and non-Entorhinal participants are stand-ins. Fixture clocks, member identities
and Fonso data are fixed. Random cut IDs are replaced consistently within each
file. The watch's process-local incarnation and sequence numbers are replaced
with a fixed incarnation and consecutive sequence numbers; the notices are not
re-encoded. The recorder lets the watch finish debouncing at each checkpoint:
a real subscriber can see fewer notices when changes coalesce.

In this run `agent.where_watch` sends nine `resync` notices: one on subscribe,
then one each at `preparing`, `preparing-held`, `exported`, `sealed`,
`published`, `handed`, `releasing`, and `released`. A notice has a cursor, not
a Fonso row, a move step, or a hold message. Those fields come from the
separate `agent.where` and `agent.move_status` replies.

## Cases

- `admission.json`: `unknown-member` (`unknown_member` with `to` and `known`),
  `target-is-this-computer` (`invalid_request`), `not-holder` (`not_holder`),
  `liveness-unknown`, `session-active`, `participant-run-active` (with `run_id`),
  `participant-custom-busy` (with the module's reason), `participant-unavailable`,
  `operator-declined`, `operator-presence-unavailable`, `busy-after-confirmation`,
  `move-cap`, and `hub-not-ready`.
- `progress.json`: `move-accepted`, `move-replay` (same request and cut), and
  `move-in-progress` (a different key before the source freezes anything).
  `status-preparing`, `status-preparing-held`, `status-exported`, `status-sealed`,
  `status-published`, `status-releasing`, and `status-released-unenforced` cover
  every source step, including an export retry and a `release_not_enforced`
  warning. `moves-preparing`, `moves-published`, and `moves-released-unenforced`
  show the matching list entries. `where-before`, `where-preparing`, `where-held`
  (with `moving.hold.message`), `where-published`, `where-handed`,
  `where-releasing`, and `where-released` show the source's whereabouts rows.
  `where-watch-during-move` records the watch notices. `abort-after-boundary`
  returns `invalid_state` once the source is releasing.
- `outcomes.json`: `move-with-optional-participant` ends with
  `status-released-with-losses`, `moves-released-with-losses`,
  `status-done-with-losses`, and `moves-done-with-losses`; the optional
  participant is absent on B. `move-for-activation-failure` produces
  `status-held-as-fork` and `moves-held-as-fork` on the receiver. `move-for-abort`
  records `abort-accepted`, `status-abort-stuck`, `moves-abort-stuck`,
  and three retries as `kind: "direct"`, the desktop's principal for requests
  that prompt locally: `abort-retry-declined` returns `operator_declined`;
  `abort-retry-refused-again` is accepted but the runner
  refuses cleanup again (`status-abort-stuck-again`); `abort-retry-after-repair`
  is accepted and cleanup finishes (`status-aborted`). `abort-already-aborted`
  returns the finished status without another abort. `move-for-contract-violation`
  records `abort-before-contract-violation`, `status-contract-violation`, and
  `moves-contract-violation`. The `held_as_fork`, `abort_stuck`, and
  `contract_violation` statuses are holds, not terminal move steps.
- `participant-refused.json`: `status-lease-acquiring` shows a prepare retry
  hold; `status-participant-refused` and `moves-participant-refused` show the
  terminal source abort and full detail after a definite prepare refusal. The
  live participant reported `lease_acquiring`, while the driver logged
  `unavailable`; the stand-in supplies `unavailable` with message
  `lease_acquiring` rather than the original participant error. `operator-abort`,
  `status-operator-aborted`, and `moves-operator-aborted` record an operator
  abort before sealing, without a participant refusal.
- `import-participant-failed.json`: receiver and source status and list reads
  after a destination `agent_data.import` refusal with `code: "participant_failed"`,
  `detail: {"reason": "move_provider_missing:word-guard"}`, and a plain-language
  message.
- `import-participant-failed-causes.json`: the same destination refusal when
  the participant includes structured `causes` (negotiated via the `causes/v1`
  consumer capability on the `agent-data` route), carrying `move_part_missing`
  for Word Guard verbatim through `move.detail.detail.causes` on both computers.
- `import-participant-failed-truncated.json`: receiver and source status and
  list reads when a `participant_failed` refusal exceeds the 2048-byte hub
  detail cap; the destination keeps its full local `detail`, while the hub
  record (and source reads) omit the oversized nested `detail` object and
  `message` whole (`truncated: true`) while `code`, `module_id`, and `op`
  remain readable.
- `diverged-advanced-reason.json`: receiver and source status and list reads after an `advanced` divergence with a participant reason.
- `diverged-advanced.json`: receiver and source status and list reads after an `advanced` divergence without a participant reason.
- `diverged-import-local-advanced.json`: receiver and source status and list reads
  after an `at_cut` answer followed by a `local_advanced` import refusal with a
  message and one ref.
- `diverged-import-local-advanced-no-ref.json`: the same refusal for multiple
  refs, with no `detail.ref` in either machine's status or list.
- `diverged-unknown.json`: receiver and source status and list reads after an `unknown` divergence without a participant reason.
- `moves-list.json`: a paired phone starts a move, replays the same request
  without prompting again, and aborts before the boundary. The phone cannot
  retry a stuck abort; a Direct retry finishes cleanup before the next move starts.
  The phone reads the next move's checkpoint and the list containing both the
  open and aborted source entries, each with its original `request_key`.
  `phone-move-declined` shows a refusal when the operator declines the prompt.
  The `phone-*` cases use a daemon-stamped federated `phone` scope on the
  recorded `reserved:callosum` principal.
- `receiver-hold.json`: while A is still at `published`, B reports a
  `receiver_disk_full` hold at `cut.takeover`. B publishes its current holds,
  keyed by cut ID, in the signed hub KV record `nodehold.<box_id>`. A's
  `agent.where`, `agent.where_many`, `agent.move_status`, and `agent.moves`
  replies show the hold with `module_id: "entorhinal"` and no `message`. After
  B's retry succeeds, B publishes an empty `holds` map. `agent.where` then omits
  `moving.hold` and `agent.moves` returns `moves[0].hold: null`, even though A is
  still at `published`.
- `targets.json`: paired-phone `agent.archive_targets` reads for a live Fonso.
  The first reply shows a compatible member (`can_take: true`), an untested
  format pair (`version_pair_untested`), and a member with no cached record
  (`unknown`). When the last member publishes its record, its missing modules
  report `waits_for_module` without clearing `can_take`, because the whole
  fleet supports waiting data.
- `folder-missing.json`: paired-phone moves refused before confirmation because
  the target has no folder for the Fonso's project or workspace. The respective
  `project_not_checked_out` and `workspace_not_checked_out` details carry the
  project or workspace id and name, plus `peer` and `peer_name`.

Display `detail.reason` as text, never markup. The agent-data contract validates
`agent_data.diverged` reasons for length and control characters. For a
`local_advanced` import refusal, Entorhinal uses the trimmed refusal message or
a fallback sentence if the participant supplies no non-blank message.

`agent.move` never answers `operator_approval_stale`. If a post-confirmation
check finds a change, it returns that check's refusal (for example `not_holder`,
`move_in_progress`, or `agent_busy`). In `busy-after-confirmation`, the runner
becomes busy during the confirmation prompt, and the reply is `agent_busy`.

## Re-record and check

`kept-chat-copy.json` records a move whose activated destination stays in
place after `cut.handoff` refuses. The source resumes after aborting the cut
and reports `kept_chat_copy` in its released status and list entry.

From the repository root:

```sh
UPDATE_VECTORS=1 cargo test --workspace --all-targets --locked -- served_agent_move_v1_records_match_published_files
cargo test --workspace --all-targets --locked -- served_agent_move_v1_records_match_published_files
```

The second command regenerates the captures in memory and compares the files
and `SHA256SUMS` without rewriting them.
