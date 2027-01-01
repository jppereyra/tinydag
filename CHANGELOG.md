# Changelog

## Unreleased

- **`runner::run` now runs on the scheduler core.** The old in-process run loop is
  gone; `run` is a one-shot wrapper over the new core. What you may notice:
  - Run ids are 32 hex digits, not dashed UUIDs.
  - The `run.id` span field is recorded only for successful runs. `RunError`
    does not carry the run id, so a failed run can't be looked up by id yet
    (known gap).
  - The per-task succeeded counter metric is removed. `tinydag.run.duration`
    is unchanged.
  - `RunOutcome::succeeded` lists tasks in the order the scheduler accepted
    their success, each once.

- **Version hashes change once.** A node's retry policy and timeout are now part of
  the DAG version hash (defect 13). After upgrading, every existing DAG gets a new
  version hash, so each one shows up as a new version on first load. That is
  expected, not a bug.
