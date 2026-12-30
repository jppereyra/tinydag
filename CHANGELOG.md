# Changelog

## Unreleased

- **Version hashes change once.** A node's retry policy and timeout are now part of
  the DAG version hash (defect 13). After upgrading, every existing DAG gets a new
  version hash, so each one shows up as a new version on first load. That is
  expected, not a bug.
