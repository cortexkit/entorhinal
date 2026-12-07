# Project kind served replies (v1)

These records contain the actual management handler replies to the shown
requests. `project.kinds` lists domains from the held signed `@cortexkit`
defaults and from locally available project-role manifests named by recorded
pack identities. An unrecorded download does not add a kind.

| Sample | Fixture |
|---|---|
| [empty.json](empty.json) | Neither a held defaults list nor an installed project pack. |
| [defaults-only.json](defaults-only.json) | Two domains from the held signed defaults list. |
| [with-display-text.json](with-display-text.json) | The held defaults supply a title and summary for Software and neither for Research. |
| [installed-only.json](installed-only.json) | Two domains named in one verified installed project pack's `serves`. |
| [both.json](both.json) | Defaults and installed packs name Software; Research is defaults-only and Design is installed-only. |
| [show-set.json](show-set.json) | `project.get_domain` reads a recorded Software kind. |
| [show-unset.json](show-unset.json) | `project.get_domain` returns a null kind. |

Regenerate from the workspace root, then refresh [SHA256SUMS](SHA256SUMS):

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- project_kind_samples
(cd test-vectors/project-kinds-v1 && shasum -a 256 *.json > SHA256SUMS)
```
