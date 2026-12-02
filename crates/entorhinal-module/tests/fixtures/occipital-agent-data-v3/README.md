# agent-data-v3

Occipital's answers as a participant in agent moves and archives
(`cortexkit-role-agent-data` 0.4.2), served through its real handler
(`crate::moves`). Each file is a JSON array of exchanges, in the order a move
driver sends them: `{op, principal, request: {method, params}, reply}`.
`reply` is the whole response body, `{"result": …}`, or the error frame's
`{code, message, detail}`.

The move carries agent `agent_0000000000000101` from a source computer to a
receiver. On the source, the moved session `ses_moved` holds one row in each
table a move copies: a call pin, a tool record and detail, a riding notice, a
wake record, a notice record, the message-to-send map, and a waiting send with
its wait. A second session, `ses_stays`, holds the same rows and doesn't move.
The archive saves the same agent's session `ses_archived`, from a third
computer, to an archive file, and a fourth computer brings it back.

| File | Computer | What it shows |
| --- | --- | --- |
| `source.json` | source | `describe` (`optional: true`, `archive: true`, `formats` writing and reading `occipital-chat-display/v1`, the one ref kind `agent`), `busy` (always idle), `prepare` (one stream item, `frozen: false`), `export`, `status` |
| `receiver.json` | receiver | `diverged` (`at_cut`), `import` (the same digest and end), `activate`, `status` |
| `release.json` | source | `release` after the receiver activated: `enforced: true` |
| `empty-agent.json` | both | an agent with no rows here: `prepare` and `import` carry no items |
| `refusals.json` | source | a caller other than Entorhinal (`caller_forbidden`), a runner's session kind (`invalid_request`), `export` of a cut never prepared (`cut_unknown`), and a second `release` naming another holder (`id_reused`) |
| `archive.json` | archiving | `release` to an archive file (`{refs, cutId, archive}`, `enforced: true`), `status` (`released`), and a second `release` of the same cut naming a computer (`id_reused`) |
| `restore.json` | restoring | bringing the archived agent back under the restore's own cut: `diverged` (`at_cut`), `import` and `activate` carrying `sourceCutId` (the archiving cut, whose stream `import` reads), `status`, and `prepare` with `sourceCutId` (`invalid_request`: only import, activate and abort take it) |

The test `moves::tests::the_participant_samples_are_what_it_serves` writes these
files with `OCCIPITAL_BLESS_VECTORS=1` and otherwise fails when a reply's bytes
would change.

The earlier sets beside this folder, `../agent-data-v1/` and
`../agent-data-v2/`, never change. Against v2, this set's `source.json`
differs only in `describe`, which now declares `archive` and `formats`, and
`refusals.json` only in the `id_reused` message, which now says "another
destination" since a release may name an archive. The other files of v2 are
byte for byte the same here, and `archive.json` and `restore.json` are new.
