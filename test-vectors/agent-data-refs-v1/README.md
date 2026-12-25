# Served data reference samples v1

A Fonso is your long-lived AI partner.

A data reference, `{ref_kind, ref}`, names a piece of a Fonso's data that no
session runs, such as a sealed part of a chat's older messages. These records
come from the real module handler and driver in the two-machine acceptance
fixture. The Fonso, the computers, the modules and the `harness-part` and
`runner-part` kinds are synthetic.

| File | Meaning |
|---|---|
| `set-data-refs.json` | `agent.set_data_refs` as served to `agent-orchestrator/v1`. |
| `prepare-others.json` | The `agent_data.prepare` requests that participants of a move get. |

## `set-data-refs.json`

`capability` shows the manifest capability to check for before calling. Then,
with `reply_bytes` holding the exact reply:

| Case | Shows |
|---|---|
| `set` | Three references set: `changed: true`. |
| `set-again` | The same set again: `changed: false`, nothing written. |
| `unknown-agent` | `unknown_agent`. |
| `held-elsewhere` | Computer B refuses with `agent_held_elsewhere`; `detail` names the holder as `agent.where` does. |
| `move-in-progress` | `move_in_progress` while a move is open. |
| `clear` | `refs: []` removes every reference. |
| `archived` | `agent_held_elsewhere` for an archived Fonso. No computer holds it, so `holder` and `holder_name` are absent. |
| `hub-not-ready` | `hub_not_ready`: this computer doesn't know yet where the Fonso is held. Retry. |

## `prepare-others.json`

`features` is what the participant's `describe` listed, or `null` for none.

| Case | Shows |
|---|---|
| `whole-cut-harness`, `whole-cut-runner` | Both list `prepare_others`, so `others` names every other data and session reference of the cut. `agent`, `package-closure` and `session-bindings` references are left out. |
| `whole-cut-optional` | It doesn't list the feature, so it gets no `others`. |
| `nothing-else-runner` | Nothing else is in the cut: `others` is `[]`, not absent. |

Random cut IDs are replaced by small numbers. All other bytes are preserved.

## Reproduce and verify

From the repository root, generate only these files:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- served_agent_data_refs_v1_records_match_published_files
```

Run without the variable to compare the handler with the published files, or
check the files alone:

```sh
(cd test-vectors/agent-data-refs-v1 && shasum -a 256 -c SHA256SUMS)
```

`SHA256SUMS` lists both JSON files.
