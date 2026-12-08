# Prefrontal `agent-data/v1` archive and restore samples

`samples.json` records Prefrontal's participant handler archiving an agent and
then restoring it on the computer that archived it, with
`cortexkit-role-agent-data` 0.4.2. Each record names the call (`name`), the
computer that served it (`node`; `origin` throughout, because the archive and
both restores happen on one computer), the `request` (`method` and `params`)
and the `reply` (`result` or `error`, with the transport envelope omitted).
The replies come from the handler serving `reserved:entorhinal` with a scratch
store, a fake Engram door that serves the sealed stream back for each restore
cut, and a fake runner receiver. All ids are synthetic.

The recorded archive uses `prefrontal-agent/3`. A separate restore test checks
that the same handler can still restore a `prefrontal-agent/2` archive.

The records, in order:

- `archive-prepare`, `archive-export`: the archive cut `1111…` before release.
  These are repeats of the calls that produced the stream, so they show the
  first replies replayed.
- `archive-release`: the archive form of `release`, `{refs, cutId, archive}`,
  with archive id `aaaa…`, distinct from every cut id. Prefrontal answers
  `enforced: true`.
- `restore-diverged`, `restore-import`, `restore-abort`: a restore under its
  own cut `2222…`. `diverged` carries no `sourceCutId` and answers `at_cut`
  from this computer's own rows; `import` names the archive's cut as
  `sourceCutId` and only stages; `abort` repeats the import's request and drops
  the staging.
- `restore-again-diverged`, `restore-again-import`, `restore-again-activate`:
  the same archive restored under cut `3333…` after the aborted one. Activation
  applies the staged data.
- `prepare-source-cut-refused`: `prepare` carrying `sourceCutId`, refused
  `invalid_request` by the agent-data decoder.

The test also checks what the samples cannot show: after the import and again
after the abort, every row the computer kept when it archived the agent and
every published artifact file is unchanged, apart from the move's own
bookkeeping tables.

From the repository root, check the files with:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/runtime_tests::agent_move::archive_vectors::/)'
```

Set `UPDATE_PREFRONTAL_AGENT_DATA_ARCHIVE_VECTORS=1` on that command to
regenerate `samples.json` and `SHA256SUMS`, which pins `samples.json`.
