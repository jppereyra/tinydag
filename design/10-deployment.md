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
# exit code 64 = tinydag's "stale state format, refusing to start";
# without this, the refusal below becomes a 2-second restart loop.
RestartPreventExitStatus=64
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
history is included in backups — it is state, not cache. Unlike scheduler
state, **run history keeps a stable, versioned, append-only format** (plain
JSON-lines records); upgrades may add fields but never rewrite or drop old
records, so history from any past version stays readable. "Format may change
freely" (below) applies only to scheduler queue/in-flight state, which a
drained upgrade discards anyway.

## Upgrades: drain, don't convert

Rule (decided): **drain before upgrade.** The upgrade procedure is:

1. Stop accepting new triggers.
2. Let in-flight runs finish (or stop them, per operator choice; a stopped
   run is recorded in history as **cancelled**, never failed — the run didn't
   break, the operator ended it).
3. tinydag saves an empty queue state and exits cleanly.
4. Install the new version; supervisor starts it.
5. Only scheduled (cron) runs resume on their next trigger.

Consequence: queued and in-flight runs do **not** survive an upgrade, and
that is documented behavior, not data loss. We deliberately do not write
state-format converters for each release; the saved-state format may change
freely between versions because a drained upgrade never migrates it.
Pipeline definitions are re-registered from source via the normal CI flow
(design/02), so they are never at risk in an upgrade.

### Undrained upgrades (the failure path)

The drain rule covers the planned case. If a new binary starts over an old
state directory anyway (crash mid-upgrade, package-manager auto-update,
`systemctl restart` after an install), it must not guess-parse old state.
The state directory contains a `STATE_FORMAT` file with a single integer,
bumped whenever the scheduler-state format changes. On startup:

- version matches: start normally.
- version differs (or file missing with state present): **refuse to start**
  with a clear message naming the found and expected versions and the drain
  procedure, exiting with the dedicated code **64** so supervisors can be told
  not to restart-loop on it (see the systemd unit above). The operator then either moves the stale scheduler state aside
  (history stays — its format is stable) and starts empty, or rolls back the
  binary and drains properly. tinydag never silently discards or converts
  state on its own.

This needs one startup check and one test; it is the entire cost of "format
may change freely", and it is worth paying.

If a future deployment genuinely needs in-flight runs to survive upgrades,
that is a new decision — revisit here, don't silently add converters.
