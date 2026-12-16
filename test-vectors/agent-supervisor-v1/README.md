# Served Fonso supervisor v1

A Fonso is your long-lived AI partner.

`agent-set-supervisor.json` records a confirmed Direct set, a cycle refusal,
an invalid supervisor refusal, a retirement blocked by live reports, and a
clear from the executive. `fleet-not-ready.json` records the refusal when a
member computer does not advertise support. The corresponding change feed
sample is `../agent-identity-changes-v1/agent-supervisor-changes.json`.

The records come from the routed `ProjectsHandler`. To regenerate them from
the repository root, run:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked agent_supervisor -- --nocapture
```

The fleet sample needs `nats-server` on `PATH`. With `ENTO_WRITE_SERVED_VECTORS`
unset, the tests compare the handler records against the published bytes instead
of writing files. The fleet test skips that comparison if `nats-server` is absent.
