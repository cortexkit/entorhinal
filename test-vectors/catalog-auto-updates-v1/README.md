# Automatic package updates

Each exchange records a case name, the request bytes, whether it returned a
response or an error, and the reply bytes. The recorder calls the real served
handlers on the local operator (`terminal`), federated paired phone (`phone`),
and federated paired Desktop (`desktop`) routes. Registry releases are signed
test archives; stand-in consumers supply the package review facts.

- `switch.json`: reads the never-set value, turns the switch on and off and
  reads each result on all three routes. A stale position refuses with the
  current value in `detail`; replay after switching off returns the original
  On reply. Changing the body under the same key refuses `request_key_conflict`.
  A caught-up computer that has never set the switch reports
  `{on: false, log_position: 0}` without change metadata. An unknown switch
  (including on a computer that is not caught up) omits `auto_updates` entirely.
  The phone also records `operator_declined`, `operator_presence_unavailable`
  with `detail.reason: "timeout"`, and `hub_not_ready` (no prompt when the
  shared registry isn't caught up).
  The shared-registry exchanges include `fleet` in reads and replies and
  `expect_fleet` in writes. A missing or mismatched fleet refuses with the
  current value; replay binds the expected fleet. The recorder makes the
  signed test log's randomly generated first entry ID stable in the samples.
- `inventory.json`: terminal and phone reads of eligible offers, each
  manual reason, and a pending offer that has neither `automatic` nor
  `manual_reason` because a review has not classified it
  against the currently installed versions and their dependencies.
  Treat an unknown reason as “needs a person.” An already-applied
  update carries `updated_automatically`, including on another
  computer whose exact outside release still needs local approval.
  The first-party tool addition installs automatically without
  `asks: false`. (`asks: false` is a checking module saying that an
  outside publisher's new version asks for nothing the installed
  version didn't: no new tool, scope, access, reach or nightly task.
  It never reaches an app.)
- `memory-profile-package-asks.json`: a real-handler memory-profile update
  check and its text reply, followed by the resulting `catalog.installed`
  offer. `asks: false` makes the offer `automatic: true`; `asks: true` and an
  omitted package entry both give `manual_reason: "asks"`. The random
  per-review `connect_ref` is replaced with
  `0123456789abcdef0123456789abcdef` to keep the consumer requests deterministic.

For a text-only consumer reply, optional top-level `package_asks` entries
`{package, version, asks}` sit beside `card_section` and carry the same
per-package automatic-update decision as a structured row's `asks`. The member
is stripped before the review and its digest are built; it is not valid on a
`facts` or `flows` reply.

Regenerate with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_auto_updates`,
then run `shasum -a 256 README.md *.json > SHA256SUMS` in this folder.
Published inventory vectors in older folders describe the earlier wire shape.
