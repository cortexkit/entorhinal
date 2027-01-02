# Packages skipped for a missing capability token (v1)

A package's manifest can list capability tokens in `requires.capabilities`,
for example `cap/basal.cron@1`. A token is provided on a computer when a
running module declares the matching capability, here `cap-basal-cron/v1`.
When a shared install set holds a package whose locked release needs a token
that no module on this computer declares, the package waits on this computer:
it is left out of this computer's install generation if it has no active
release here; otherwise the computer holds the release it has. Other packages
can still install, update and be removed.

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
  and, from 0.1.192 on, the same `reason` and `tokens` as
  `catalog.install_status`.
- `installed-after-capability-provided`: after the new generation is
  acknowledged, both flows are `here: "active"`.

`held-install-status.json`, `held-installed.json` and `held-install-generation.json`
record the receiving computer with `@example/cron-flow@1.0.0` already active
when the shared set names `2.0.0`, which needs the cron token. Install status
lists `2.0.0` as skipped, installed shows it alongside active `1.0.0` with the
token in `held_for` on both kept releases, and the
consumer's generation contains only `1.0.0` of that flow. A dependency no
longer in the shared set is still in the closure and `locked` while `1.0.0`
needs it. After the module update, `2.0.0` is active, with no skip, separate
held row, or old dependency.

Rules:

- A token that an enabled module declares while it is starting or updating is
  on its way. The build then waits: it is refused (`no_matching_version`) and
  retried, and the package is not skipped.
- A package already active here keeps its exact active release, including a
  release still named in the lock after a module downgrade. Only a different
  named release is reported as skipped.
- `no_consumer` still wins: when the module that uses a package is gone, the
  computer does not hold that package for a missing token.
- A held release uses a named dependency if it fits, or keeps the active one
  otherwise, even if removed from the lock. A named release incompatible with
  a held dependency is held if already active, or skipped otherwise, using the
  tokens from the original hold. These rules repeat until the holds settle.
- A package removed from the lock is not held unless needed by a held release.
  A withdrawn release can be held, but a revoked release, missing record or
  archive, or unsatisfied dependency still refuses the build.
- Consumers use `locked` to decide when to remove permissions. It retains
  packages and their incarnations once a hold is staged. Before the hold is
  staged, a dependency removed from the shared set can lose its permissions;
  a person can grant them again if the held release still needs them.
- While the generation stands, no new generation is prepared for the same
  selection until a module here declares one of the skipped package's tokens.
- An edit to the install set made on a computer that skipped a release keeps
  that release at its locked version without needing the token there. A
  release the edit newly asks for still needs its tokens.
- Install reviews treat a package the newest generation for the current
  selection skipped this way like a `no_consumer` skip: it is not checked and
  the review is incomplete.

Rollback: the generation stores a skip as `reason: "no_consumer"` plus
`tokens`, so older builds can still read it. An older build reads a held
release in the closure as before, but refuses the next build that needs a hold.

Verify or regenerate from the worktree root (setting
`ENTO_WRITE_SERVED_VECTORS=1` writes the samples), then update `SHA256SUMS`:

```sh
cargo test --workspace --all-targets --locked -- capability_missing
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- capability_missing
```

The missing-capability tests also cover holds after a module downgrade,
refusing to hold a revoked version, and edits made on the holding computer.
