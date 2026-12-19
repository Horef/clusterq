# Contributing to clusterq

<!-- Status: current (written 2026-12-19) -->

Thank you for helping. This page covers setup, tests, style and how to propose a change.

## Set up

```bash
git clone https://github.com/Horef/clusterq.git && cd clusterq
python3 -m venv .venv && .venv/bin/pip install -e . pytest
```

clusterq itself has no dependencies beyond Python 3.11 or newer; pytest is only for the tests.

## Run the tests

```bash
.venv/bin/python -m pytest -q tests
```

The tests need no cluster, no account and no network: a fake Slurm (`tests/fakeslurm.py`) stands in for `sbatch`, `squeue`, `sacct`, `sacctmgr` and `scontrol`. The whole suite takes about 90 seconds.

## Style

- `ruff check src tests` (pyflakes and import order).
- Standard library only in `src/`; Python 3.11+.
- Every code file starts with a docstring saying what it is for. Errors are loud and say what to do next; nothing is substituted silently.
- Anything specific to one site or lab goes in a profile (`src/clusterq/profiles/`), never in the code.

## Propose a change

1. Open an issue that says what you want to change and why, before a large change.
2. Make the change on a branch, with tests, and keep each change small and focused.
3. Open a pull request: what changed, why, and how you checked it (the test output).

## How this repository is maintained

This repository is generated from the maintainers' private repository at each release: do not expect the history of the work here, and do not send changes that edit generated files. We review pull requests here, and accepted changes land in the maintainers' repository and reach this one in the next release, with credit to you.

## Questions

Open an issue on this repository.
