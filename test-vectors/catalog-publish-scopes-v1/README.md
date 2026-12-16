# Catalog publishable scopes v1

A Fonso is your long-lived AI partner.

`scopes.json` records `catalog.publishable_scopes {}` on the publishing computer.
Each case names its caller and contains the request parameters and the reply from
the served handler. The test uses a fake vault and registry; the CortexKit case
uses a test publisher root and a certificate signed by that root.

The paired Desktop and phone cases show one, two, and no usable publisher names.
Other cases show a held key not listed by the registry, an unknown scope, an
unmapped scope, a vault failure, a registry failure, a valid CortexKit publisher
certificate, and refusal of a phone route with a Fonso claim. Failures to read
the vault or registry omit both lists; they do not look like the empty success.

Regenerate from the repository root and verify the checksum:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_publishable_scopes_served_vectors
(cd test-vectors/catalog-publish-scopes-v1 && shasum -a 256 scopes.json > SHA256SUMS)
cargo test --workspace --all-targets --locked -- test_vector_sha256sums_match_samples
```
