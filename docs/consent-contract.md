# Consent contract

Assistants can ask entorhinal to create workspaces and register projects. These
tools are separate from management operations such as `agent.create`, which
the operator or Prefrontal can call directly.
The local `/agent_requests` setting controls approval for creating a workspace,
registering a project and installing a catalog package. Agents that lead a
project or workspace use Prefrontal to list hires and propose hiring or
retirement. Creation requires the person's approval before `agent.create`;
retirement requires approval through the operator's `ck agents retire` path.

Code: `crates/entorhinal-module/src/tool_provider.rs` (tools and caller
admission), `tool_writes.rs` (the write path), `consent.rs` and
`consent_client.rs` (cards, sent through Cingulate), `permissions.rs`
(inventory and audit); `crates/entorhinal-core/src/agent/consent.rs`
(the local consent tables, grants and audit). Tests are in
`tool_provider_tests.rs`, `tool_writes_tests.rs`, `consent_tests.rs`,
`permissions_tests.rs` and `crates/entorhinal-core/src/agent/consent_tests.rs`.

## 1. Tools

entorhinal provides `tool-provider/v1`. The tool set is closed:

| Tool | Caller role | Writes | Consent |
|---|---|---|---|
| `projects_create_workspace` | `assistant` | yes | Follows `/agent_requests`; no standing grant exists for it. |
| `projects_register` | `assistant` | yes | Follows `/agent_requests`; can use a `workspace_projects` grant for the workspace. |
| `catalog_install` | Any live agent role | yes | Follows `/agent_requests`; can use an applicable publisher grant. |

| `/agent_requests` | Approval for a new request |
|---|---|
| `ask_with_check` (default) | A card requiring the computer's check. No "Always allow" option; standing grants are kept but not used. |
| `ask_allow_always` | A card with one-tap approval and "Always allow" where supported, or no card if covered by a grant. |
| `no_question` | No card for workspace creation, project registration, or a catalog install that needs no decisions or further publisher approval. |

The daemon delivers changes live. A retry of an existing card still follows
that card's rules. Catalog picks, structured consumer sections and flow
sections always require a card. At `no_question`, an uncovered outside
publisher still requires a computer check to trust it for that install only;
this does not create a standing grant. A project registered without a card
does not gain folder approval.

## 2. Caller admission

The caller is the agent named in the daemon's scope stamp for the route; a
tool argument never names the caller. On every call, including retries:

1. The route must carry a scope stamp, authorized by its owner, that is not a
   worker scope, not a flow scope, and not a run that does not delegate.
   Otherwise `caller_forbidden`.
2. The stamped agent must exist (`unknown_agent`), be live (`gone`), and have
   the tool's role (`role_forbidden`).
3. If the agent's hub location record failed verification,
   `claim_integrity_failed`; if the hub has confirmed that another machine
   holds the agent at epoch 1 or higher, `held_elsewhere`. A location this
   machine has not yet confirmed (for example during startup) does not refuse.
   A standing grant does not override either refusal.
4. A write tool requires `request_key`: 1–128 bytes, each printable ASCII
   (`0x20`–`0x7e`); otherwise `invalid_request_key`. This is checked before
   any other argument.

The [catalog install tool](catalog.md#agent-tools-and-consumer-protocol) reuses these stamp,
claim and consent checks but admits every live agent role for self-installation.
`catalog_install {package, version?}` derives its persisted consent and replay
key from the caller and arguments; it accepts no `request_key`.

Admission is decided from the stamp saved when the route was bound. A route
that closes loses its authority.

Tests: `every_tool_admits_only_its_table_role_before_key_or_arguments`,
`bind_captures_scope_epoch_and_mode_and_route_gone_drops_authority`,
`agent_tools_enforce_confirmed_hub_residence_even_with_standing_grants`,
`every_write_validates_printable_ascii_request_keys_before_other_arguments`.

## 3. Requests

A request is identified by `(agent, tool, request_key)` and bound to a digest
of its arguments.

1. Reusing a request key with different arguments refuses
   `request_key_conflict`, even after the first request finished.
2. Reusing it with the same arguments returns the stored terminal outcome
   (applied or refused) without asking again, or resumes a request still
   awaiting consent.
3. One request key runs at most one card and commits at most one outcome, even
   under concurrent calls; a concurrent call gets `consent_pending`.
4. Validation refusals (such as an unknown workspace or an existing project)
   happen before any card and leave no request row.

Tests: `request_keys_are_ascii_namespaced_and_conflicts_survive_terminal_state`,
`same_key_concurrency_uses_one_card_and_a_single_terminal_commit`,
`validation_refusals_raise_no_cards_or_request_rows`,
`request_namespaces_and_registration_grants_do_not_authorize_workspace_creation`.

## 4. Cards

A card is sent to Cingulate (the module that shows consent cards on the phone)
on a route opened under the requesting agent's own scope stamp. The card names
the requesting agent, the action and the target, defaults to `deny`, denies on
expiry, and expires after 10 minutes.

An install proposal applies to every computer. Its `catalog_install` card sends
`applies_to: "every_computer"` only if the serving Cingulate advertises
`card-applies-to/v1` in `catalog.list`. Project and workspace registration cards
omit `applies_to`: they approve on this computer's grants.

The card's options are closed:

| Option | Offered for | Effect |
|---|---|---|
| `approve_once` | every card | Authorizes this request only. |
| `approve_always_workspace` | `projects_register` with `ask_allow_always` | Authorizes this request and records a workspace grant. |
| `approve_always_publisher` | An eligible `catalog_install` with `ask_allow_always` | Authorizes this request and records a publisher grant for the agent. |
| `deny` | every card | Refuses. |

A checked card sends `require_presence: true` and accepts approval only with
Cingulate's verified `presence` mark. The presence requirement can be sent
without `card_picks` or `picks_digest`.

A tool call waits up to 115 seconds. Outcomes:

| Outcome | When |
|---|---|
| applied | Approved, and the re-check in section 6 passed. |
| `consent_pending` | No answer yet. Retry with the same request key; the retry reuses the same card. |
| `consent_declined` | The operator chose `deny`. |
| `consent_expired` | The card expired. |
| `consent_lost` | The answer can no longer be trusted or found: it was settled more than 24 hours ago, the request's scope changed, or a card whose creation is uncertain was never confirmed within 11 minutes. |
| `consent_unavailable` | Cingulate could not be reached for a new request. The request row is removed, so a retry starts fresh. |
| `invalid_reply` | The answer is malformed, or an "always" choice does not match the action's grant class and scope. |
| `presence_required` | A checked card's approval did not include verified presence. |

`consent_declined`, `consent_expired`, `consent_lost`, `invalid_reply`, `presence_required` and the
re-check refusals are terminal: they are recorded, audited and replayed to any
retry. An approval is never inferred from a timeout or an expiry.

Tests: `every_card_matches_frozen_cingulate_decoder_and_external_key_vector`,
`await_settlement_and_expiry_are_not_pending_or_implicit_approval`,
`deny_expiry_and_pending_retry_are_terminal_and_apply_once`,
`preterminal_capture_timeout_returns_pending_then_uses_saved_answer_without_resend`,
`recorded_retention_loss_and_missing_card_refuse_without_reraising`,
`unoffered_always_approvals_are_terminal_refusals_and_replay_without_grants`,
`always_approvals_validate_grant_class_and_saved_scope`.

## 5. Grants

A grant is held by one agent and has a class and a scope. Classes are closed:

| Class (stored) | Inventory scope | Covers |
|---|---|---|
| `register_project` | `workspace_projects` | `projects_register` in one workspace |

1. A grant is created only by an approved "always" answer whose class and scope
   match the saved action. Approving again for the same holder, class and
   scope refreshes the existing grant in place and keeps its id.
2. A grant does not expire. It stops covering requests when it is revoked,
   when its holder is retired or merged, or when its workspace is
   removed. Rows stay for the inventory history and the audit.
3. Revocation takes effect for the next request; it does not undo a write
   already made.
4. Grants are machine-local. They are never written to the identity log and
   never authorize anything on another machine.

`permissions.list {agent_id?}` lists live grants on this machine, labelled with
workspace names for project registration grants. `permissions.revoke {id}`
revokes a grant without prompting and returns `revoked`, or `not_found` for an unknown or already
ended grant. Both admit only `Direct` and `reserved:cingulate`; everyone else,
agents included, gets `permissions_operator_required`. entorhinal is a
provider of `permissions/v1`; aggregating providers for the phone is
Cingulate's job.

Publisher grants are a separate local inventory scope, `catalog_publisher`.
Their holder is the
placement agent and their subject label is the publisher fingerprint. Coverage
requires a live matching fingerprint/operation/placement row, required
capabilities within its ceiling, and no scripts; an empty ceiling is valid for
token-free packages. Root-certified CortexKit packages do not receive grants.
The operator's `ck packages publisher trust` authorizes install only, using
authenticated pinned manifests and operator confirmation. Pins are supplied by
a local trait; until a production pin source exists it refuses
`manifest_unavailable`, rather than trusting caller-supplied capabilities.
Permissions admission is unchanged. Revoke sets `revoked_at_ms`, retains the row,
and appends `grant_revoke`; refresh keeps its id and unions its capability ceiling.
Grant writes append `grant_insert` or `grant_refresh`. Each catalog audit row
includes fingerprint, operation, placement, ceiling and acting principal, and is
not served by `agent.audit_list`. Publisher grant and audit state stays local
through export and rebuild.

Tests: `grants_refresh_in_place_and_revocation_blocks_a_new_write`,
`provider_drops_grants_when_holder_or_subject_ends`,
`provider_revoke_vectors_are_idempotent_local_and_prompt_free`,
`provider_admission_precedes_decode_and_never_prompts`,
`request_conflict_and_crash_after_commit_replay_do_not_remint_revoked_grant`,
`consent_state_is_local_persistent_and_not_rebuilt_or_exported`.

## 6. Re-check before the write

An answer is evidence that the operator approved a specific action at a
specific moment. Before the write commits, inside the same transaction:

1. The requesting agent must still exist and be live, with the same role.
2. The action is prepared again and compared with the saved, approved plan. A
   changed target or placement refuses `consent_stale`.
3. A grant used for authorization must still be live and have the plan's
   class and scope.
4. A project or workspace found to exist at commit time is recorded as
   `consent_stale`.

The write, its audit row, any new grant and the request's terminal outcome
commit together. If the audit row cannot be written, nothing commits and a
retry applies the write once.

A tool write that changes shared state goes through the shared-log writer like
any other ([hub-log-contract.md](hub-log-contract.md)). Its entry
carries the authorization (such as a card id and answer or grant id), so
`verify` and `rebuild` on any machine need no live card or grant.
An authorization by the local setting stays in the local journal and audit;
the shared project or workspace entry still names the requesting agent.

Tests: `assistant_role_and_grant_scope_are_rechecked_inside_commit`,
`audit_failure_rolls_back_mutation_journal_grant_and_terminal_then_retry_applies`,
`project_writes_export_authorization_and_rebuild_without_grants`.

## 7. Audit

Each tool write that commits a terminal outcome (applied, or refused after
consent was requested) appends one audit row: `row_id`, `time_ms`,
`agent_id`, `action`, `target`, `authorization` and `outcome`. Refusals in
sections 2 and 3 come before any consent and leave no row.
Writes allowed without a card by `no_question` record
`authorization: {"kind":"agent_requests_no_question"}`.

`agent.audit_list {since_ms?, limit?, cursor?}` pages the audit newest first,
ordered by time then row id, both descending. `since_ms` is inclusive.
`limit` defaults to 200 and must be 1–200. `next_cursor` is opaque and present
only when more rows exist; pass it back unchanged to continue, including across
rows with the same timestamp. A malformed cursor refuses `invalid_request`.
Only `Direct` and `reserved:callosum` may read it; others get
`audit_operator_required`. The audit is machine-local.

Tests: `audit_pages_visit_tied_timestamps_once_and_since_is_inclusive`,
`audit_wire_pages_tied_timestamps_once_with_inclusive_since`,
`audit_admission_is_operator_or_callosum_only_before_decode`.
