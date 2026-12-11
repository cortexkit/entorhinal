# Catalog update replies

`served.json` records verified `catalog.update_preview` replies, the update
review from `catalog.install_target_set`, and refusals for a dependency in use
and a changed review. The preview and review display at most 256 of the 257
fixture users. Replacing the hidden user changes the digest without changing
the displayed list. The recorder replaces random review ids with
`fixture-review` and `fixture-review-changed`; the served digests stay intact.

The `truncated` case exceeds the production 1 MiB reply cap with text diffs.
The `diff-too-large` case lowers the reply cap to 128 bytes in the handler test
so that the remaining file metadata and use rows alone exceed the cap.

`golden-diff.json` specifies an independent full comparison for added, removed,
changed and unchanged files, including CRLF, missing final newlines and a file
with one non-UTF-8 side. The expected unified hunks were written by hand;
Python's `hashlib.sha256` hashed the file bytes and compact, sorted-key JSON of
the resulting diff array. This fixture uses only ASCII paths and text, for
which that JSON encoding is canonical.

Regenerate the served sample with
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_update_served_review_caps_and_refusals`,
then update `SHA256SUMS`.

Install-card and review section labels name consumer modules by their plain
display names from the daemon's `catalog.list` entry (Rule 2), falling back to
the module id when a module advertises none. `review_digest` covers those
labels, so digests recorded before the display names landed no longer match an
unchanged install.
