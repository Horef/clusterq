# clusterq - agent instructions

<!-- Status: current (written 2026-12-19) -->

clusterq is a job queue for Slurm clusters (first target: ELSC) driven from your own computer over ssh, with success counted per task. Read `CONTRIBUTING.md` first: it covers setup, tests, style and how a change is proposed; `README.md` is the user guide and `docs/design.md` the design.

## Commands
- Install: `python3 -m venv .venv && .venv/bin/pip install -e . pytest`
- Tests: `.venv/bin/python -m pytest -q tests` (no cluster needed: a fake Slurm)
- Lint: `ruff check src tests`

## Rules
- Run the tests before proposing a change, and say what you ran.
- Keep changes small and focused; add or update a test with every change of behaviour.
- Never run anything against a real cluster from tests; keep the login node light (one ssh call per action).
- This repository is generated from a private one at each release: never edit generated files or add private paths, ids or names.
