# Consumer checks that skip packages for a turned-off module (v1)

A computer can have a module turned off on purpose in the daemon's settings,
for example Service Connections (`plexus`). A flow that calls one of its tools
cannot run there. Instead of refusing the whole install set, the consumer that
checks the flow can leave it out of this computer's install generation.

`check-module-off.json` is the `catalog_consumer.check` exchange for this
computer's install generation (`plan_id` is the generation ID). The flow
consumer (in production Automations) gets `@example/hello-flow` and answers:

- `request_bytes`: the request from Agents and Projects. It carries
  `skip_codes: ["module_off"]`. Only the computer-wide install generation's
  check carries it; review checks never do.
- `reply_bytes`: a stand-in reply that skips the flow with
  `{package, version, code: "module_off", module: "plexus"}`.

The flow archive is the `flow` package of the `ck-catalog-v1` vectors in
`crates/entorhinal-catalog/tests/vectors/ck-catalog-v1/`; the
request's digests identify it.

A consumer may send a top-level `skipped` only for a code listed in the
request's `skip_codes`. An empty array is the same as no `skipped`. Each entry
has exactly `package`, `version`, `code` and `module`:

- `package` and `version` name a package sent in that request, at most once.
- The package must be newly added on this computer: no version of it may be in
  this computer's active install generation. Leaving out an installed flow,
  whether the check offers the same version or an update, would make the
  consumer remove it with its state and approvals. A turned-off module's
  installed flows stay installed and just can't run, and their updates can't
  be skipped.
- `code` is `module_off`.
- `module` is a non-empty module ID of at most 128 bytes with no control
  characters.

Any other `skipped` value refuses the check with `consumer_contract_violation`
and detail `{module_id, field: "skipped"}`, like other malformed replies.

`install-status.json` records what the person's apps then read:

- `generation-with-module-off`: the ability consumer's
  `catalog.install_generation` read. Generations list only the packages they
  apply, so the skipped flow is simply absent from the closure; no generation
  reply carries skip reasons. Incarnation IDs are masked as `000…001`.
- `ready-with-module-off` and `active-with-module-off`: `catalog.install_status`
  lists the skip as `{name, version, reason: "module_off", module}`. The
  generation holds only the ability; packages reached only through a skipped
  package are listed as `dependent_skipped`.
- `installed-with-module-off`: `catalog.installed` reports the flow with
  `here: "skipped"` and, from 0.1.192 on, the same `reason` and `module` as
  `catalog.install_status`.
- `ready-after-module-on`: once the daemon no longer lists Service Connections
  as turned off, the next pass prepares a new generation. The consumer checks
  the flow again, and the new ready generation skips nothing.

Nothing about the skip is stored beyond the generation. While Service
Connections stays turned off, no new generation is prepared for the same
selection.

Rollback: the generation stores a `module_off` skip as
`reason: "no_consumer"` plus `module`, and this build reads that pair back as
`module_off`. A build from before this change ignores `module` and reads the
skip as `no_consumer`. Install status, `catalog.installed` and its install
worker stay readable. That build's next pass prepares a generation without the
skip, and its check, which carries no `skip_codes`, gets the consumer's refusal
for the whole set, as it did before this change.

Install reviews don't ask consumers to skip packages. A review treats a package
that the newest generation for the current selection skipped this way like a
`no_consumer` skip: it is not checked and the review is incomplete. A review of
a package that no generation has skipped yet still sends it to the consumer
check.

Verify or regenerate from the worktree root (setting
`ENTO_WRITE_SERVED_VECTORS=1` writes the samples), then update `SHA256SUMS`:

```sh
cargo test --workspace --all-targets --locked -- catalog_install_target_module_off_skips_flow_until_module_is_on
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_target_module_off_skips_flow_until_module_is_on
```

`catalog_install_worker_skips_module_off_flow_until_plexus_is_on` runs the same
behaviour through the background install worker with a paused clock: a skipped
new flow and its dependency-only skill, no new generation across retry ticks
while Service Connections is off, and exactly one rebuild once it is on.
