# 10 — Deployment & Upgrades (how tinydag runs)

Status: decided (owner answer, 2026-12-25). Short by design; expand only when
reality disagrees with it.

## Process model

tinydag runs as a single long-lived service process (the scheduler) under a
supervisor that restarts it on crash — systemd is the reference setup:

```ini
[Service]
ExecStart=/usr/local/bin/tinydag serve --state-dir /var/lib/tinydag
Restart=on-failure
RestartSec=2
```

Any supervisor with equivalent restart-on-failure semantics (runit, Docker
`restart: unless-stopped`, k8s) is fine. tinydag itself does not daemonize,
fork, or self-restart; it assumes the supervisor owns its lifecycle.

Crash recovery semantics (what happens to in-flight runs on restart) are
defined in the scheduler plan (design/09); this chapter only says *who*
restarts the process and *where* state lives.

## State

All durable state lives under a single state directory (`--state-dir`,
default `/var/lib/tinydag`):

- registered pipeline definitions (compiled DAGs)
- scheduler state: queued and in-flight runs
- run history and logs

Requirements: persistent local storage (not tmpfs, not ephemeral container
FS). Back up the state directory with the host's normal backup regime; run
history is included in backups — it is state, not cache.

## Upgrades: drain, don't convert

Rule (decided): **drain before upgrade.** The upgrade procedure is:

1. Stop accepting new triggers.
2. Let in-flight runs finish (or stop them, per operator choice).
3. tinydag saves an empty queue state and exits cleanly.
4. Install the new version; supervisor starts it.
5. Only scheduled (cron) runs resume on their next trigger.

Consequence: queued and in-flight runs do **not** survive an upgrade, and
that is documented behavior, not data loss. We deliberately do not write
state-format converters for each release; the saved-state format may change
freely between versions because a drained upgrade never migrates it.
Pipeline definitions are re-registered from source via the normal CI flow
(design/02), so they are never at risk in an upgrade.

If a future deployment genuinely needs in-flight runs to survive upgrades,
that is a new decision — revisit here, don't silently add converters.
