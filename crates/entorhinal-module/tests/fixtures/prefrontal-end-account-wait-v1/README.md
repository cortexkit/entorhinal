# End account wait, v1

`runner_head.end_account_wait` takes `{ "agent_id": "…" }` from the daemon-verified principal `reserved:entorhinal`. The route must have no scope stamp: Entorhinal calls as a module, not on behalf of a head or worker. The operation is declared on the private `agent-data` service under the `end-account-wait/v1` capability. A `true` result means the runner confirmed that the account-limited turn was cancelled; `false` means there was nothing left to cancel. A retryable `busy` means the operation could not confirm the end within 20 seconds. Repeat after `busy`; repeating a settled call does not file a second continuation.

After the person confirms the move, Entorhinal calls this operation for `account_limit_pause`, checks `agent_data.busy` again, and promptly sends `prepare`. It matches `detail.ref` to the chat's native session; `detail.ref_kind` is omitted if Core has not confirmed the chat's registration. A failed `prepare` does not lose the continuation. It is an ordinary wake, due two minutes after it was filed, and cannot pass a move or Sleep hold.

The samples use a fixture Fonso called `head` and a native chat called `session`. The replies use the management route's result/error envelope. `agent-data-busy.json` shows a pause whose registration is known.
