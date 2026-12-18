# Contributing

Thanks for your interest! This is a small research codebase. Its results are **simulated**, so
corrections, reproductions and questions are as welcome as code.

## Before you open a pull request

You need only Python 3.11+ and the standard library; Docker is not required for these checks.

```bash
make test     # all unit tests (feed, workload, policy) must pass
make verify   # all 8 result tables must regenerate byte-identical; Step 3b recompute: 0 mismatches
```

CI runs the same two commands on every pull request.

## Issues

- **Bugs:** include the command, what you expected, what happened, and your OS, Python and
  (if relevant) Docker/Slurm version.
- **Results questions or corrections:** point to the table and row in `results/`, or the run
  directory, you're asking about.
- **Related work:** if you know of systems where calibration or recalibration state reaches the
  scheduler, please open an issue with a link.

## Pull requests

- **Scope:** keep each PR to one change, and describe what it changes and how you checked it.
- **Tests:** add or update unit tests for new behaviour; keep them stdlib-only and Docker-free.
- **Committed results:** don't edit committed run directories or result tables by hand.
  - Tables come from `make tables`.
  - Run directories come from the runners in `policy/`.
  - If a change alters a table, say why in the PR and commit the regenerated table.
- **Claims:** label results as simulated and parameters as assumptions. State only numbers that
  are in a committed table.
- **Slurm version:** 26.05.2 is the default cluster. Use `CLUSTER_ENV_FILE=.env.26.11` for
  26.11.0 with HRES.

By contributing you agree that your contributions are licensed under the Apache License 2.0
(see [LICENSE](LICENSE)) and that you'll follow the [Code of Conduct](CODE_OF_CONDUCT.md).
