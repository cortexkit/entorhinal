# Paired Alfonso Desktop actions

A Fonso is your long-lived AI partner.

These records are served by Fonsos and Projects on the holding computer over
a `reserved:callosum` route with a daemon-stamped federated `app` scope and a
`fed-app:` bind harness. The harness is shown for context, not used as authority.
The records cover moving
and aborting a move, archiving, reading archive protection and progress, and
adding and removing a project folder. Refusals include declined or unavailable
confirmation, moving or archiving on the wrong computer, and protection checks
before any archive data is frozen. `presence.json` records the three new paired-device
presence refusals (`no_key`, `not_connected`, `withdrawn`) for a folder write.

The v1.1 additions leave the v1 JSON files unchanged:

- `project-placement-v1.1.json` registers a project with a folder on the
  holding computer, and registers a rootless project as the first member of a
  named workspace. Follow the [projects-place sequence](../projects-place-v1/README.md):
  call `register`, then `assign_workspace` with the returned project ID, the new
  workspace ID and `workspaceName`. Each write confirms separately on the asking
  desktop. The sample also sets and clears a workspace root and clears project
  placement, each after confirmation on the asking desktop.
- `project-placement-refusals-v1.1.json` records a declined confirmation,
  unavailable confirmation with `detail.reason: "no_key"`, and a refused
  federated Callosum route without the daemon's paired-app facts.

`request` holds the operation's params. `reply` holds the response or refusal;
`frames` holds the archive watch observations. Archive and move cut IDs and the
scratch folders are replaced with fixed examples. The password ticket in the
refused request is redacted.

Regenerate the samples and `SHA256SUMS` from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked paired_app_actions_served_vectors
```
