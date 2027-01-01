# Project folder jobs v1

Requests, replies, and watch frames recorded through `ProjectsHandler` on a
Direct route. The tests use a scratch workspace and local Git fixtures; Git
never contacts an external server. The GitHub cases use a fake vault. Progress
counts are optional and left out of finished clone recordings because Git
doesn't always report them. The generic clone error keeps the reason returned
to the caller but replaces Git's version-dependent diagnostic line.

`existing-project.json` covers the existing-project form of
`project.folder_add`, which carries `project` instead of `workspace_id`: an
empty folder recreated as a root of the already-registered project, resolved
back to that project, plus the unknown-project and different-folder
refusals. The existing-project form creates the checkout of a project whose
root key the registry already records, e.g. a project from another computer;
a different folder (another root key) refuses `root_key_conflict`.
The resolve reply's root incarnation token and registration epoch are replaced
with placeholders because the values are generated anew for each run.

`states.json` deliberately keeps the optional `received_bytes`, `objects`, and
`total_objects` counts in an in-progress `project.folder_job` reply. A fake Git
command emits fixed counts and holds the job in `cloning` while it is read.
The file also shows `project.folder_cancel` returning `done` without prompting
for a finished job, `project.folder_add` refusing `request_key_reused` for a
changed request, and cancellation refusing `folder_job_not_cancellable` during
registration. When the hub write's outcome is unknown, the job is still
`registering` and reports `hub_write_unsettled` with an explanatory message.

`vault-rate-limited.json` records a failed GitHub job using the recorded vault
rate-limit refusal, including its retry delay and a message telling the operator
when to try again.

`registration-wait.json` shows `waiting_for: "main_computer"` on a finished clone
and a later `hub_not_ready` failure with a `path` but no `project_id`: the app
kept the folder without registering it. `registration-refusals.json` shows
`root_key_exists` both when starting a job and when another project took the
repository during a wait. `disk-full.json` shows a clone stopping with
`disk_full` and no folder left behind.

Regenerate from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- project_folder
cd test-vectors/project-folder-v1
shasum -a 256 *.json > SHA256SUMS
```
