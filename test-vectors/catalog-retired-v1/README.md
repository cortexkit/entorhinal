# Retired catalog operations

A Fonso is your long-lived AI partner.

`served.json` records refusals from the management handler. Each refusal has
`code: "operation_retired"` and an explicit `detail.replacement`. A null
replacement means the per-Fonso operation has no successor. The install-target
form of `catalog.ack_activation` is still served.

Run the recorder from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_retired_operations_refuse_without_writing
cargo test --workspace --all-targets --locked -- catalog_retired_operations_refuse_without_writing
```
