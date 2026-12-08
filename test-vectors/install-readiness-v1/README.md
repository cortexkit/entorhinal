# Install readiness v1

`node-records.json` contains the verified bodies of signed `node.<box>` records
published by the two-computer fixture. `install_pin_digest` and
`install_incarnation_digest` describe the receiver's active or degraded install
generation. Both are `null` before any generation is active. A `ready`
generation that still needs a consumer acknowledgement never supplies these
digests. `install_trust_waiting` lists the applied closure's packages that still
need local publisher approval, sorted as `name@version`.

Release `v0.1.128` can decode all three optional `node.<box>` fields even though
it does not publish them. A source running the readiness gate refuses to move
to a node that has not published all three fields. An empty applied source
selection matches either the digests of an active empty generation or an
advertised pair of null digests, provided that `install_trust_waiting` is empty.

If the full signed record would exceed the 4 KiB fleet KV limit with a nonempty
waiting list, the publisher sends null digests and the longest sorted prefix of
the waiting list that fits under a conservative bound on signed size. The
prefix is nonempty, so this record never admits a move, even for an empty
selection. If participant declarations would leave no room for even the first
name, the record publishes an empty `participants` list. If the first entry
still does not fit, the publisher omits `install_trust_waiting` rather than
reporting an empty list; admission then refuses because readiness fields are
missing. The publisher logs the original and advertised waiting-list lengths
when it writes an overflow advertisement, including zero when it omits the
list.

If local participant discovery is unavailable, the publisher can refresh an
existing node record without changing its verified `participants` or
`engram_hub_cuts` fields. It does not publish a first record without discovery.
If preserving those fields leaves no room for readiness, the refresh omits
readiness fields rather than report a ready state or change the declarations.

`move-refusals.json` captures `agent.move` refusals before any checkpoint: no
node record, waiting for approval, an unacknowledged first generation, and an
earlier incarnation after a remove and reinstall of the same package versions.
The fixture uses fixed package identities and a paused clock, and compares the
captures by default.

To record from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- install_readiness_move_waits_for_matching_active_advertisement
(cd test-vectors/install-readiness-v1 && shasum -a 256 move-refusals.json node-records.json > SHA256SUMS)
```
