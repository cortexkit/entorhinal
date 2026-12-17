# Waiting-module move samples, v1

Recorded by `served_agent_move_waiting_v1_records_match_published_files`
(`crates/entorhinal-module/src/two_machine_acceptance/archives/samples/move_samples/waiting.rs`)
on two computers, A and B, that both run `runner`, `browser` and `optional`
modules. B neither runs nor advertises `browser` and `optional` when the
Fonso arrives. Regenerate with `ENTO_WRITE_SERVED_VECTORS=1`; random cut ids
are replaced by `000…01`, `000…02` in order of appearance.

Each entry names its `case`, the `computer` that answered, the principal and
the exact request and reply bytes. `hub_record` entries hold the hub move
record (`move.<cut>`) as the computer's watch accepted it; `participant_calls`
and `door_calls` entries list the requests a participant or Backup and
Restore received.

| File | Shows |
| --- | --- |
| `waiting.json` | A move whose hub record lists `waiting: ["browser","optional"]` and completes; B's `agent.move_status` and `agent.where` list both as `not_installed`. Then the same move to a B whose node record lacks `agent.move.waiting` in `shared_ops`, which stops with `participant_unavailable_on_target`. |
| `late-import.json` | On B, `browser` is installed without `carried_import` (`format_unreadable`), then refuses the carried stream (`import_failed`, `floor_unsupported`), then a move from B during an interrupted late import refuses `move_in_progress` with `late_import`, and the resumed import and activate (`carried.kind: "late"`, the stream's floor 9, as `cut.read` reports it after `cut.accept`, where the manifest said 6) leave only `optional` waiting. |
| `carried.json` | B moves the Fonso on to A while both modules' data still waits on B: the hub record names them `carried: true`, A imports and activates them with `carried.kind: "move"`, and neither computer keeps anything waiting. |
| `retire.json` | The Fonso is retired on B: `cut.discard_waiting` for each waiting stream, the first refused `trim_cut_reserved` and retried, the unknown one answered `not_waiting`. |

`SHA256SUMS` lists each file's SHA-256.
