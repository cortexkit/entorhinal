# Mail assignments management recordings

Each JSON file records the request, reply, and daemon-assigned caller
identity (a direct local client, a named reserved module, and any route
scope) for one `mail-assignments/v1` management operation from the
Entorhinal module. The fixture uses a deterministic clock (starting at
700 ms and advancing to 1700 ms before the narrow edit so `access.json`
carries a non-empty prior interval in `history`), deterministic IDs, and
simulated Gmail and Apple Mail `mail.source_addresses` replies. Because
the fixture runs in local-only mode with no remote hub, `sync_state` is
`current`, `mail.active` admits only unscoped `reserved:prefrontal` and
`reserved:basal`, and both `mail.active` and `mail.restrictions` include
two-page `next_cursor` sequences.

Regenerate the samples and their checksums with:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo nextest run --workspace --locked --bin ck-entorhinal -E 'test(=mail_assignments::tests::served_vectors)'
```

Run the same test without `ENTO_WRITE_SERVED_VECTORS` to compare the served
replies byte for byte. From this directory, `shasum -a 256 -c SHA256SUMS`
checks the checked-in recordings.
