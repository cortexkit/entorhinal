# Packages skipped for a missing capability token (v1)

A package's manifest can list capability tokens in `requires.capabilities`,
for example `cap/basal.cron@1`. A token is provided on a computer when a
running module declares the matching capability, here `cap-basal-cron/v1`.
When a shared install set holds a package whose locked release needs a token
that no module on this computer declares, the package waits on this computer:
it is left out of this computer's install generation, and the other packages
still install. Before this change the whole generation was refused.

The samples use two flows selected on a computer whose Basal provides the
cron token: `@example/hello-flow` (the `flow` package of the `ck-catalog-v1`
vectors in `crates/entorhinal-catalog/tests/vectors/ck-catalog-v1/`) and
`@example/cron-flow`, a copy of it whose manifest requires
`cap/basal.cron@1`. The receiving computer has no Basal at first.

`install-status.json` records `catalog.install_status`:

- `ready-with-capability-missing` and `active-with-capability-missing`: the
  skip is listed as `{name, version, reason: "capability_missing", tokens}`.
  `tokens` lists the tokens the locked release needs and no module here
  declares, sorted. The generation holds only the hello flow; packages reached
  only through a skipped package are listed as `dependent_skipped`.
- `ready-after-capability-provided`: once Basal runs and provides the token,
  the next pass prepares a new generation that skips nothing.

`installed.json` records `catalog.installed`:

- `installed-with-capability-missing`: the cron flow shows `here: "skipped"`,
  the same as other skips. It has no reason member.
- `installed-after-capability-provided`: after the new generation is
  acknowledged, both flows are `here: "active"`.

Rules:

- A token that an enabled module declares while it is starting or updating is
  on its way. The build then waits: it is refused (`no_matching_version`) and
  retried, and the package is not skipped.
- A package with any version in this computer's active generation is never
  skipped this way. Leaving it out would make its consumer remove an installed
  package with its state; the build is refused and retried until the token is
  back.
- The shared lock fixes each release, so a computer never falls back to
  another version. The computer that planned the selection already chose the
  newest release its own modules can use.
- While the generation stands, no new generation is prepared for the same
  selection until a module here declares one of the skipped package's tokens.
- An edit to the install set made on a computer that skipped a release keeps
  that release at its locked version without needing the token there. A
  release the edit newly asks for still needs its tokens.
- Install reviews treat a package the newest generation for the current
  selection skipped this way like a `no_consumer` skip: it is not checked and
  the review is incomplete.

Rollback: the generation stores the skip as `reason: "no_consumer"` plus
`tokens`, and this build reads that pair back as `capability_missing`. A build
from before this change ignores `tokens` and reads the skip as `no_consumer`,
so install status, `catalog.installed` and its install worker stay readable.

Verify or regenerate from the worktree root (setting
`ENTO_WRITE_SERVED_VECTORS=1` writes the samples), then update `SHA256SUMS`:

```sh
cargo test --workspace --all-targets --locked -- catalog_install_target_capability_missing_skips_flow_until_token_is_provided
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_target_capability_missing_skips_flow_until_token_is_provided
```

`catalog_install_target_never_skips_installed_flow_for_missing_capability` and
`catalog_install_target_edit_here_keeps_capability_missing_release` cover the
installed-package rule and edits made on the skipping computer.
