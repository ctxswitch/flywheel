# Enactr flows

Flywheel's Enactr CI automation lives in `flows/`. These definitions coexist with
the GitHub Actions workflows; switching off the GitHub workflows is a separate
cutover decision.

## Git worktrees

Every command action receives its own isolated repository worktree. Both `ci` and
`main` use Enactr's automatic read-only checkout: the connected Flywheel
repository is cloned into `/workspace/src`, the run's exact `ENACTR_COMMIT` is
checked out detached, and nothing is published afterward.

Worktrees are isolated by action, including actions in the same group. A file
created by one action is not visible to another unless it is transferred through
Storage, a pushed Git ref, or another external artifact service.

## Secrets

The flows expect this tenant secret:

| Secret | Used for |
| --- | --- |
| `CODECOV_TOKEN` | Uploading Rust coverage |

## Scope

Version bumps and releases remain owned by GitHub Actions
(`.github/workflows/bump.yaml` and `.github/workflows/release.yaml`).

The original CI topology is represented by separate `ci` and `main` flows. On
pull requests (`ci`), Format and Clippy fan out first, followed by Test. On
`main`, Test and the release build run in parallel, while Coverage waits
specifically for Test.

Two GitHub Actions behaviors do not yet have direct Enactr equivalents in these
flows:

- CI does not cancel an older run for the same pull-request ref; Enactr
  concurrency is flow-wide rather than grouped by ref.
- The Rust build cache is not persisted because no durable Enactr storage
  backend has been selected for Cargo state.
