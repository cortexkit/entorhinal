# Fonsos resting after account removal

`reads.json`, `watch.json` and `end-rest.json` record replies from Fonsos and
Projects for three fictional Fonsos. Fern is unclaimed at epoch 0. Moss works
on this computer at epoch 3, rests at epoch 3 with the same `cut_id`, and then
works here again at epoch 3. Elm works on another computer throughout and never
shows `rests`; its last known place is stale while updates are stopped.

The recorded watch still sends only a cursor. Each notice is paired with the
`agent.where_many` read a client makes next, including the first notice when
subscribing during a rest.

`future-rest-word.json` is a synthetic reader sample. The current module only
emits `removed_from_account`; a reader should still pause work when it gets a
different nonempty `rests` word.

Regenerate with `ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets
--locked -- agent_rest_recordings_match_served_replies`, then run the same test
without the environment variable to verify the checked-in bytes.
Refresh `SHA256SUMS` after regenerating the recordings or editing this README.
