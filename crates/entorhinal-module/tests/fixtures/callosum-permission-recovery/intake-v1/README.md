# Permission recovery hold and start intake v1

`cases.json` records local management requests and expected replies from
Connected Devices with recovery enabled. The harness sends the requests
through the production management handler and scripts the daemon's catalog
and supervisor replies. An allowed caller uses the daemon-attested route of
the registered `reserved:entorhinal` process, not merely a caller name. The
reader's unconditional refusal is in `../permission-recovery-reader-v1/`.

The named cases cover caller and input refusals, active holds, missing guard
acknowledgments, other fleets, and terminal retries after reopening the store.
The terminal fixtures seed the phases that a release or override would leave;
they do not exercise either operation. The IDs are test values. These are
Connected Devices samples for independent replay, not an ENTO recording or
evidence of interoperation.

The production comparison and checksum test is:

```sh
CARGO_PROFILE_DEV_DEBUG=line-tables-only cargo test --locked -p fed-runtime --lib recovery_intake_persists_before_reply_and_checks_the_current_guard_registrations
```

To regenerate into a scratch directory, set
`CK_CALLOSUM_WRITE_RECOVERY_INTAKE_VECTORS` to that directory for the same
command. Run without the variable to compare the published files.
