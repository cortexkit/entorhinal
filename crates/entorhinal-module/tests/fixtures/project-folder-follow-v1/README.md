# Chats follow a moved project folder

These records exercise Agent Coordination's `project.folder_check` and
`project.folder_hold` handlers with synthetic project and chat names. A runner
fixture answers `role.describe` and `session.head`; the handlers use the real
store and the real admission and replay paths. The test clock is fixed so the
hold deadline is repeatable.

| Record | What it shows |
| --- | --- |
| `ready.json` | Both listed chats can follow, even if the old directory is absent. |
| `runner-too-old.json` | The chat program does not declare `follows_folder`. |
| `work-running.json` | Work at the old folder prevents relocation. |
| `held.json` | Both chats have accepted the epoch without a working folder. |
| `repeat.json` | The same request key returns the original commit deadline. |
| `turn-running.json` | A turn starts before the runner hears the new epoch, so the hold is taken back. |
| `caller-forbidden.json` | A caller without the Agents and Projects identity cannot hold the folder. |

To regenerate from the workspace root on Linux:

```sh
PREFRONTAL_FOLDER_FOLLOW_VECTORS_OUTPUT="$PWD/test-vectors/project-folder-follow-v1" \
  cargo nextest run --locked -p prefrontal-core-module --features fault-seams,test-support \
  --bins -E 'test(=project_folder::tests::operations_record_folder_follow_replies_and_replay_the_same_hold)'
(cd test-vectors/project-folder-follow-v1 && sha256sum *.json > SHA256SUMS)
```
