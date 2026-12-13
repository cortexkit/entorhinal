# GitHub skills in the install set

These records come from the served install, inventory and proposal handlers,
the shared writer, and the requests and replies on a stand-in Prefrontal's
consumer route. `install.json` covers reviews, approvals and local readiness;
`consumer.json` contains one check and one successful hash report;
`fleet-gate.json` covers a peer that lacks the required `shared_ops` entry;
`alfonso-proposal.json` covers an install proposal and its approval.

The repository, skill and file hashes are synthetic. Random review IDs,
connection references, pin incarnations and elicitation IDs are normalized
for the byte comparison. The handler never contacts GitHub in these tests.

From the repository root, regenerate and verify the samples:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- github_skills
(cd test-vectors/catalog-github-skills-v1 && shasum -a 256 *.json > SHA256SUMS)
cargo test --workspace --all-targets --locked -- github_skills
cargo test --workspace --all-targets --locked -- test_vector_sha256sums_match_samples
```

`tool-catalog.json` records the unconfigured reply (`all_tools`, `digest_only`)
and one `params.tools` reply (`catalog_install_only`); a configured reply
carries a guide only for a tag one of its tools claims, so the install-only
reply carries just the install guide. `tool-catalog-titled.json`
records a `params.tools` request for every tool, whose reply carries both
titled capability guides.

Install-card and review section labels name consumer modules by their plain
display names from the daemon's `catalog.list` entry (Rule 2), falling back to
the module id when a module advertises none. `review_digest` covers those
labels, so digests recorded before the display names landed no longer match an
unchanged install.
