# Signed defaults for new fleets

These are Direct replies from the Entorhinal handler after polling signed
`ck-catalog-defaults/v2` statements and reconciling the fleet install set.

- `new-fleet.json`: the signed sequence 2 list adds all four quick-session personas.
- `existing-fleet.json`: the same list does not change an unmarked registry.
- `already-installed.json`: an existing `1.0.0` pin stays at that version.
- `removed.json`: sequence 3 adds a second persona but does not re-add the one
  removed by the operator.
- `non-first-party.json`: an `@cortexkit` name without a root-certified publisher
  is absent from the install set and reported on install status.

Regenerate on Linux from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_default_install_served
(cd test-vectors/catalog-default-install-v1 && sha256sum *.json > SHA256SUMS)
```
