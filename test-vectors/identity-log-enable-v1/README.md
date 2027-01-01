# Identity log enable v1

`exchanges.json` records actual management replies to `identity_log.enable`
on a Direct route. The `prompts` array records the Verify it's you questions
shown during each call. The `already-enabled` call follows `started` on the
same computer; the other calls use independent registries.

| Case | Outcome |
|---|---|
| `started` | Starts a new shared list after confirmation. |
| `already-enabled` | Returns the enabled status without confirming again. |
| `declined` | `operator_declined` |
| `presence-unavailable` | `operator_presence_unavailable` |
| `no-hub-chosen` | `hub_unavailable` |
| `hub-unreachable` | `hub_unavailable` |
| `join-needs-empty-registry` | `join_requires_empty_registry` |
| `only-if-empty` | `enable_needs_confirmation` |

The two connection cases are distinct bus observations but have the same
operation reply today. Neither asks for confirmation.

Regenerate with `ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- identity_log_enable_served_vectors`.
Run `sha256sum -c SHA256SUMS` from this directory to verify the recording.
