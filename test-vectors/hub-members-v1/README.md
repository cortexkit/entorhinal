# `hub.members` served replies

These are exact replies from the management handler in the two-machine hub
acceptance rig. `current.json` has two roster members including the reader,
an active member that published its key and then left the pairing roster, and
a removed member with only the key history carried by its signed removal.
`stale.json` shows the same persisted log prefix after a restart, before the
roster loads and the tail catches up. The handler answers while an uncommitted
write transaction and a pending hub request are deliberately held open.
`sharing-disabled.json` has no installed hub or members.

`key.version` is the fleet record key ID, not Callosum's rotation generation.
The removed member has no `key.pub` or `key.version`: a removal's unordered key
history does not nominate a last key. The removal also carries no timestamp.

To regenerate and verify the replies and checksum file from the workspace root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- hub_members_records_match_published_files
cargo test --workspace --all-targets --locked -- hub_members_records_match_published_files
```
