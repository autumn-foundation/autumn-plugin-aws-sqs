# ADR 0003: CI runs through `cargo xtask`

## Status

Accepted.

## Context

The CI workflow held the gate commands: the flags of fmt, clippy, the tests,
coverage and the other checks. A local run had to copy them from the YAML.
The two lists could drift. Other Autumn repositories use a `cargo xtask`
crate on [smop](https://crates.io/crates/smop), a scripting crate for Rust.

## Decision

- The `xtask` crate is a workspace member with `publish = false`. The
  published crate does not include it.
- `xtask/src/repo.rs` lists the tasks of this repository: each one is a
  named list of commands. `cargo xtask list` shows them.
- Each `run:` step of a workflow is one line: `cargo xtask <task>`. The
  workflow keeps the setup only: checkout, toolchains, caches, services.
- `cargo xtask ci` runs the CI tasks in order on a local machine.
- The tests of the xtask crate run in CI (`cargo xtask self-check`). A
  test fails when a workflow step is not `cargo xtask <task>`. A test fails
  when a task does not exist. A test fails when a task is not in CI and not
  marked local.
- `xtask/src/main.rs` and `xtask/src/guard.rs` are the same in each Autumn
  plugin repository.

## Consequences

- A new CI gate is a task in `xtask/src/repo.rs` and one `run:` line.
- Logic that a shell script held goes into Rust, with smop.
- Each CI job builds the small xtask binary first.
