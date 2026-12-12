# Paired Alfonso Desktop actions

These records are served by Agents and Projects on the holding computer over
a `reserved:callosum` route with a daemon-stamped federated `app` scope and a
`fed-app:` bind harness. The harness is shown for context, not used as authority.
The records cover moving
and aborting a move, archiving, reading archive protection and progress, and
adding and removing a project folder. Refusals include declined or unavailable
confirmation, moving or archiving on the wrong computer, and protection checks
before any archive data is frozen. `presence.json` records the three new paired-device
presence refusals (`no_key`, `not_connected`, `withdrawn`) for a folder write.

`request` holds the operation's params. `reply` holds the response or refusal;
`frames` holds the archive watch observations. Archive and move cut IDs and the
scratch folder are replaced with fixed examples. The password ticket in the
refused request is redacted.

Regenerate the samples and `SHA256SUMS` from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked paired_app_actions_served_vectors
```
