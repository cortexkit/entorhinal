# Hub join v1

A Fonso is your long-lived AI partner.

These are management-operation request and reply samples from the real
entorhinal handlers. The join fixtures use live NATS hubs and a scoped key
provider with separate epoch-1 keys for each fleet. The target fleet serves
the joining computer's signed key requests. Until the vault holds the target keys
alongside the current fleet's keys, the join replies `join_keys_pending`.

- `join-report-no-document.json` shows the current review. Workspace entries no
  longer have `document_dropped`, and the prompt no longer mentions a document.
  The historical `join-report.json` also shows report refusals, including the
  count of unsettled writes in `pending_writes`.
- `join-report-empty.json` shows `done` without review for an empty registry.
- `join-report-inferred-places.json` shows a carried and a staying Fonso whose
  places come from their verified makers, and `join_residence_unknown` with
  the names and IDs of the Fonsos whose places can't be established.
- `join-report-package-losses.json` shows a computer with no Fonsos or
  projects that still needs a review. Its installed Assistant package isn't
  installed in the other group, and no Fonso uses it. The review gives the
  package's verified title and includes the loss in the summary and digest.
- `join-report-removed.json` shows the refusal when the target fleet has removed
  the joining computer and it must be readmitted first.
- `join-apply.json` shows Direct confirmation refusals and the durable result.
- `join-cancel.json` shows a Direct caller withdrawing a confirmed join at
  checkpoint 0, before the vault adopts the target keys. It shows refusals for
  an unknown request member, declined or unavailable operator confirmation,
  and a second cancel when there is no longer a confirmed join to withdraw.
- `join-cancel-not-cancellable.json` shows a refusal after checkpoint 0, when
  the join can only go forward.
- `join-status-after-cancel.json` shows `join_pending` immediately after a
  successful cancel. The selected hub is unchanged, and the join needs a new review.
- `join-status.json` shows all four durable/observable states. Watch `registry`
  in the account-local `entorhinal.changes` KV bucket and re-read join status;
  when it is `done`, consume `id_changes`.
- `join-history.json` shows no completed joins, an arrival with no id changes,
  a join with project and Fonso id changes, and two joins that rename the same
  project in succession, read before and after a module restart. Use join
  history to catch up on every completed join, and join status to see a join in
  progress.
- `join-history-restored.json` shows the opt-in `restored_from: true` replies
  after a whole-store takeover, a restore within the same group, and an own
  backup that keeps its group. The requests with `{}` still omit the field.
  Treat each restored computer's joins as a separate history, keyed by its
  `machine_id`; its sequence numbers are not from this computer's store.
- `join-status-agent-names.json` shows two completed joins. The first has a
  project ID remap, a Fonso ID remap, and an `agent_name` change. The second
  has only an `agent_name` change. In each join the target fleet claimed the
  carried Fonso's name after review, so apply renamed the Fonso without changing
  its ID. The `agent_name` entry gives `agent_id`, `old_name`, and `new_name`.
- `join-history-agent-names.json` shows the same two joins in sequence order
  (`seq`). Both rename the same Fonso, so the first `new_name` is the second
  `old_name`.

**Key and divergence.** Key each applied join by `(seq, hub_id, done_at_ms)`
and apply joins in `seq` order. If the returned list contains an applied `seq`
with a different `hub_id` or `done_at_ms`, or omits an applied `seq`, the
histories have diverged. This can happen when this computer's entorhinal store
is restored from a backup older than a join the reader already applied: a
later join can reuse that `seq`. Stop, report the divergence, and apply
nothing from the reply.

**`incarnation`.** Entorhinal draws a random id at each start. It says nothing
about the store's contents. Never compare incarnations to detect changes in
join history.

`hub.move_status` gains `join_pending`, meaning the selected hub holds a
separate fleet. `hub-move-v1` remains unchanged. A later position mismatch
under a shared first entry still means `fenced`.

The first `summary` line is the confirmation question; print all lines
verbatim. The digest is the lowercase SHA-256 of the structured report with
recursively sorted object keys and no insignificant whitespace. It excludes
`state`, `summary`, and `report_digest` itself. Supply it unchanged to apply.
The saved report's project and Fonso ids are preserved across retries; only a
head merged into another Fonso appears as a Fonso id change.

To regenerate these samples from live NATS hubs, install `nats-server` and make
it available on `PATH`:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- hub_join
(cd test-vectors/hub-join-v1 && shasum -a 256 *.json > SHA256SUMS)
```
