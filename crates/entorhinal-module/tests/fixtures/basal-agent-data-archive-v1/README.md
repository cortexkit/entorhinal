# Basal `agent-data/v1` archive and restore exchanges

These samples exercise Basal's real `agent-data` internal service against
scratch stores and an in-memory stand-in for Engram's door. The
`cortexkit-role-agent-data` 0.4.2 contract defines the wire shapes: the
archive form of `release` (`{refs, cutId, archive}`), and `sourceCutId` on
`import`, `activate` and `abort` when restoring from an archive file. Each
JSON file is an array of named exchanges in the format of
`basal-agent-data-v1`: `request` holds `method` and `params`; `reply` is the
success envelope (`result`), and `error` is the daemon ERROR body (`code`,
`message`, and optional `detail`). All IDs are synthetic.

The agent owns one approved, enabled, scheduled flow (`f-vector`). It is
archived under cut `ffff…` as archive `fedcba98…`. Entorhinal publishes the
archive's items again under each restore's own cut (`abab…`, and `acac…` for
the aborted one). Each restore step names the archive's cut as `sourceCutId`.

| File | Cases |
| --- | --- |
| `source-archive.json` | `describe` (`archive: true`, `formats`); `prepare`; `export`; `release-archive` (`{"enforced": true}`); `release-archive-repeat` (the same reply). After the release the flow's rows stay as they were, held, and marked archived. |
| `reinstall-while-archived.json` | `flow.install` of a new version of the archived flow from the agent's own route, refused `agent_archived` with detail `{agent_id, archive_id}`. This is Basal's op wire, not `agent-data`. `caller` names the route the request came from. |
| `refusals.json` | `prepare-with-source-cut-id`: `invalid_request`, because only `import`, `activate` and `abort` carry `sourceCutId`. |
| `restore-abort.json` | On the archiving computer: `import`, then `abort-after-import`. The archived rows and their mark stay exactly as they were. |
| `restore-same-computer.json` | On the archiving computer: `diverged-at-cut` (the restore's stream has the retained copy's end and digest); `import`; `activate-reopens`. The flow comes back enabled with its approval intact, and the archived mark is cleared. |
| `restore-elsewhere.json` | On a computer with no retained copy: `diverged-at-cut`; `import`; `activate-flows-wait-for-approval`. As on a move, the flow arrives disabled by `move`, with its version waiting for this computer's approval. |

`SHA256SUMS` pins this README and all six JSON files. To regenerate the
vectors and checksums on Linux from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --lib basal_agent_data_archive_vectors_match_service
```

Without `BASAL_WRITE_VECTORS=1`, the test compares the generated text and
checksums to the files byte for byte. The test also checks every
`agent-data` refusal against the contract's allowed codes for its operation.
