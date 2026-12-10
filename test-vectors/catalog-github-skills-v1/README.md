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
