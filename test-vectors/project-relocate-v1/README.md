# Relocate a project folder

A Fonso is your long-lived AI partner.

These records come from the served `project.relocate_root`, `register`, and `enumerate`
routes. Each record contains the caller, method, request parameters, operator
prompt summaries, and reply. Successful replies contain `result`; refusals
show `code`, `message`, and `detail`. The fixture paths are rendered under
`/work`, and volatile minted project IDs, file identities, epochs, revisions,
incarnations, and tokens are replaced with stable opaque values. Check byte-exact
replay on the real handler before normalizing the recorded examples.

When Agent Coordination supports folder following, Projects checks whether
chats can move before Verify it's you, obtains a hold after verification, and
commits before the hold expires. If Agent Coordination reports blockers at
either step, Projects does not commit and relays the blocker details and causes.

| File | What it shows |
| --- | --- |
| `local-success.json` | Enumerate the missing bound source, rewrite an idle Fonso's session path, and enumerate the approved destination. |
| `paired-success.json` | One paired Desktop check naming the project, both paths, the target computer, and the asking device. |
| `two-step-unapproved.json` | Keep a destination already registered to the same project and approve it with that one check. |
| `unbound-source.json` | Enumerate the missing unbound source, confirm the destination with the returned token, and enumerate the approved destination. |
| `stale-target-unproven.json` | A changed, still unverified target needs a new token. |
| `stale-target-now-matches.json` | A changed target that now matches still refuses an old token. |
| `different-repository.json` | A repointed Git remote refuses even when the checkout marker matches. |
| `root-busy.json` | Unknown, active, moving, and archiving Fonsos prevent relocation. |
| `chats-cannot-follow.json` | Missing readiness or capability, an old chat program, and running work all refuse before Verify it's you. A turn that starts before the hold refuses after the prompt. Blocked replies relay Agent Coordination causes and details. |
| `chats-cannot-follow-after-confirm.json` | After verification, a running turn identifies one named Fonso; a concurrent chat change causes the relocation request to refuse without a blocked list. |
| `reuse-old-path-same-name.json` | A new project at the old path can reuse the name, but gets its own project ID and registration epoch. |
| `cached-replay.json` | An exact retry returns the saved reply without another prompt, even with both paths gone. |
| `retry-refusals.json` | A changed request, a key bound to a different operation, and a missing source after journal reset. |
| `binding-stale.json` | A revision read while the source was unbound refuses after that source is bound. |

Regenerate on Linux from the workspace root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo nextest run --workspace --locked -E 'test(served_vectors::relocate_root)'
(cd test-vectors/project-relocate-v1 && sha256sum *.json > SHA256SUMS && sha256sum -c SHA256SUMS)
```

If the checkout is read-only, set `ENTO_SERVED_VECTORS_OUTPUT` to an absolute
writable directory. The generator writes changed JSON files there, under the
same vector subdirectory names.
