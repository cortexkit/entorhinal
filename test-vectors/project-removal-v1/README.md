# Project removal receipts v1

[Served samples](served.json) capture a paired Desktop preview and removal on Studio with Workshop in the reviewed shared roster. They cover empty selections, a registration-only removal, an identical retry, refusals, both receipt queries (including a module-scoped read on Workshop after replay), and the `project.removal` change marker. The generator substitutes a fixed id for the random `removal_id` after checking the actual retry bytes and both reads; it also substitutes the marker incarnation.

[Combined owners](combined-owners.json) captures one paired Desktop preview and removal with five owner entries: Studio's shared and local Magic Context selections from one review, Studio's empty local Prefrontal selection, and Workshop's empty local Magic Context and Prefrontal selections. Both receipt queries run on Studio.

Each `owners` entry contains a 32-character lowercase hex `computer` id, `scope`, `module`, 64-character lowercase hex `review_digest`, and `selected` group ids. Include a review even when no groups were selected. Send at most 32 entries in `(computer, module, scope)` order, without duplicates, and at most one `all_computers` review per module. Send up to 64 distinct selected ids of 1–128 bytes per entry. The canonical JSON of `owners` must fit in 65,536 bytes; an `invalid_params` size refusal reports `limit_bytes` and `actual_bytes`.

For `all_computers`, send `shared_with` as the sorted list of 1–32 distinct fleet computer ids whose reviews include the shared groups. The issuing `computer` must be first. With sharing off the list contains only the local computer. `this_computer` entries must not send `shared_with`. Preview refuses if it cannot name every affected computer in the 200-character confirmation. Remove checks the preview again before and after confirmation. With sharing on, it refuses until every computer in the hub fleet has advertised receipt support.

Without `owners`, registration-only calls retain the [project-remove-v1](../project-remove-v1/) contract. The removal reply's `generation` is still the serving computer's local journal cursor. The receipt contains only `removal_id`, `project_id`, `removed_at_ms`, and `owners`; it is separate from the existing `project.removals` journal cursor.

Regenerate on Linux from the workspace root, then refresh [SHA256SUMS](SHA256SUMS):

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- project_removal_owners_hub_receipt_vectors
(cd test-vectors/project-removal-v1 && sha256sum served.json combined-owners.json > SHA256SUMS)
```
