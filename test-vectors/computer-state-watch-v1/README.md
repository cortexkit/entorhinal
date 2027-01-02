# Computer state watch (v1)

`computer.state_watch {}` sends invalidations, not state. Re-read
`hub.reconcile_status` for `reconcile` or `computer.rest_status` for `rest`.
The paired desktop records both names on open, then `rest` when rest begins
and ends and `reconcile` when the computer goes out of sync and gets back in
sync. Every notice advances the stream's cursor. A paired phone is refused.

Regenerate the [stream and refusal](watch.json) from the workspace root, then
refresh [SHA256SUMS](SHA256SUMS):

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- computer_state_watch_records_transitions
(cd test-vectors/computer-state-watch-v1 && shasum -a 256 *.json > SHA256SUMS)
```
