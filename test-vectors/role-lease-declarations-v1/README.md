# Role lease declarations v1

A module may lease a role only if it declares the role. These samples show
the declaration as the daemon serves it in `catalog.list`, and how the real
Entorhinal management handler admits and refuses `role.lease` watches under
it. The handler runs in the `subc-client-rs` SDK's in-process
`ModuleHarness`, reading a scripted `catalog.list` through its own daemon
client. The acting window is simulated. Records use the same shape as
[role-lease-v1](../role-lease-v1/README.md): an `op`, the `request` params,
the bound `principal` and the observed `frames`.

## The declaration

A module puts this object in its manifest's `role_declarations` under the
capability name `role-lease/v1`, and may replace it while running with
`catalog.update_role_declarations`:

```json
{"roles": ["watch.*", "mail_home"]}
```

A pattern is an exact role name (the grammar in role-lease-v1) or
`<prefix>.*`, which matches every role starting with `<prefix>.` but not
`<prefix>` itself. At most 64 patterns. Other members of the object are
ignored. A malformed declaration counts as none.

## Samples

- `catalog.json`: the three `catalog.list` entries used here.
  `service-connections` (first-party) declares `watch.*`, `mail-bridge`
  (first-party) declares `watch.gmail`, and `acme-sync` (not first-party)
  declares `watch.github`.
- `admitted.json`: `service-connections` opens `role.lease` for
  `watch.github` and acks the notice. `acme-sync` also declares that name,
  but a third-party declaration is ignored, so there is no conflict.
- `refusals.json`, in order:
  1. `acme-sync` is refused `watch.github`: only `first_party` entries
     count.
  2. and 3. `mail-bridge` and `service-connections` are both refused
     `watch.gmail`, which both declarations match (one exactly, one by
     prefix). The refusal's `detail` names `role_declaration_conflict` and
     both modules.

## Reproduce and verify

From the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked served_role_lease_declarations_v1_records_match_published_files -- --nocapture
```

Without `ENTO_WRITE_SERVED_VECTORS` the test byte-compares the served records
with the published ones. Refresh `SHA256SUMS` in this folder after a reviewed
fixture change (`shasum -a 256 *.json > SHA256SUMS`).
