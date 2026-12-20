# Changelog

Newest first.

## 0.4.2 (2026-12-20): an element's own sacct row wins
- Fix: an array element that ran and completed was reported CANCELLED when `sacct` also listed a pending-remainder row (`JOB_[2-3]`, cancelled with `scancel JOB_3` before element 2 started). The range row was read after the element's own row and overwrote it. An element's own row (`JOB_I`) now always wins over a range row, whatever their order; a range row speaks only for elements with no row of their own; among rows of one kind the later start, then end, wins. Tests use the rows seen on ELSC.

## 0.4.1 (2026-12-19): a README for people
- The README is now a short start for lab members: what you need once (with a Windows/WSL section), three steps (install and check, submit your code, check it) and the next common needs. The full manual moved to `docs/guide.md`.
- One design document: the still-current rules of the 0.1 design (cluster state, the wrapper, deciding a task's state) are now in `docs/design.md`.

## 0.4.0 (2026-12-19): ready for every ELSC user
- **Own partitions per user.** Without `lanes.own`, own partitions now come from the user's Slurm associations (`sacctmgr show assoc user=$USER`): each partition named with a QOS nothing preempts, that QOS its normal QOS, in sacctmgr's order. `clusterq lanes` and `clusterq doctor` print which partitions were taken and why (and the associations that made none own). A pinned `lanes.own` (with `partitions.<p>.qos`) wins: associations never add a partition to it. With neither, lanes and chain planning refuse ("no own partition") and say how to pin. A config without a `[lanes]` table is now valid. `doctor` reads the QOS and associations too (one more `sacctmgr` in its single call) and fails on an ownership error.
- **The shipped `elsc` profile is for any ELSC user**: no default partition (Slurm's default and the association's QOS), only the cluster-wide partitions `elscn.q` and `gpu.q` with their QOS, no node exclusions, **borrowing off** (`borrow = true` to opt in). One lab's former policy (pinned own list, node exclusions, borrowing on) moved to `profiles/examples/ss-labs.toml` (`clusterq init --profile examples/ss-labs`); `init` lists nested profiles and says what to check next.
- Docs: the README is rewritten for newcomers (requirements incl. WSL on Windows, a 5-minute quick start with real output, tutorials, own partitions and borrowing, a lab's own profile); new `docs/for_admins.md` (what runs on the login node, what is submitted, state, removal); `docs/design.md` §3.1 records the change.
- `--mail` checked: `--mail-type=END,FAIL --mail-user` (quoted), kept by `retry`, refused without `mail_user`; one mail per array. Delivery on ELSC still untested.
- Tests: a fake `sacctmgr`; ownership derived, pinned and refused; the shipped profile on the sanitized ELSC fixture; a plain submit with the shipped profile; mail flags (59 cases).
- **Existing users:** a config written by `init` from 0.2/0.3 keeps its pinned `own` list, excludes and borrowing, so nothing changes unless it is rewritten. `clusterq init --force --profile elsc` now gives the general profile: members of the lab whose policy it was should use `--profile examples/ss-labs`, and projects calling `api.connect_profile("elsc")` get the general policy (switch to `"examples/ss-labs"` to keep the old one).

## 0.3.0 (2026-12-19)
- `clusterq chain retry`: re-plans a chain stage's failed tasks from a fresh snapshot and re-pins its pending children (per job; per-element re-pinning untested on ELSC).
- A profile-only local client (projects such as DendroGrad call the library on the login node with the shipped profile as policy).
- Status JSON names each task's array index (`aidx`).
- Used by DendroGrad: every pipeline submission is one clusterq chain (DendroGrad D48).

## 0.2.0 (2026-12-18): one cluster pipeline for every project (docs/design.md)

The three sections below (adopt, library and lanes, chains) together; site evidence on ELSC in docs/design.md sections 3.3 and 5.6; explicit lanes may carry gres/constraint.

### Chains (step B2)
- Chains: `clusterq chain submit CHAIN.json [--dry-run] [--snapshot FILE]`, `chain status NAME [--check]`, `chain reconcile NAME [--resume] [--forget TOKEN]`, and the Python API `clusterq.api` (connect, snapshot, plan, submit, status, chain_status, reconcile). Stage instances with required `requeue` and per-execution `receipt` ({task}, {restart}); edges ok/any x all/each/task:N plus external J / J_t. The planner (pure) splits by parent tuple, lane and MaxArraySize (offsets), gives every edge a physical target (aftercorr only on equal physical index, else J_t), divides a stage's max_running over its splits (refuses when it cannot), and checks submission budgets for the whole chain. One locked mutation (chain lock + run locks) rechecks the plan's age, that chain and runs are new, and external parents (alive, or COMPLETED 0:0, else refuse), then journals intent -> pins -> sbatch -> .job -> submissions.tsv per submission.
- Reconcile is idempotent: an intent whose `.job` or `submissions.tsv` line is missing is listed and repaired once, in either order; `clusterq reconcile` (0.1 runs) uses the same record step.
- On-disk formats versioned apart from the package (`common.py`: SPEC_FORMAT 2, PLAN_FORMAT 1, WRAPPER_CONTRACT 2, 7 TSV columns): the wrapper adds `CLUSTERQ_OFFSET` (logical task = array index + offset), `{restart}` in done patterns and `$CLUSTERQ_RESTART`; `retry` refuses newer spec formats and chain stages; 0.1 folders stay readable.
- Profile: `plan_max_age_s = 300`. Fake Slurm: element dependencies `J_t`, `squeue -j` on an unknown id fails as Slurm does.

### Library and lanes (step B1)
- `cli.py` split into modules (common, slurm, config, transport, state, scripts, usage, chain, adopt, cli) with no behaviour change.
- Lanes: `snapshot.py` (one read script: sinfo, sacctmgr qos and assoc, squeue -O, scontrol partition/config/reservation; a format version; saved and re-read as text), `lanes.py` (ported from DendroGrad's pipeline/pools.py at 0c5ef8d and extended: ownership by the profile's policy, killable lanes only with verified preemption by the partition's normal QOS and an effective REQUEUE mode, borrowed lanes for other labs' partitions with `--deadline` = limit + grace, partition QOS limits counted, MaxSubmitPU budgets counting every pending element, MaxArraySize, node state flags, reservations, MaxTime, GPU-only partitions kept from CPU tasks, actual allocated billing of existing jobs, bare memory billing weights per MB). `clusterq lanes --for ... [--tasks N --requeue ...]` shows them and a placement.
- `submit --requeue never|restart|resumable` (default never): every job gets `--requeue` or `--no-requeue` explicitly (ELSC has JobRequeue=1).
- The ELSC profile added pinned lanes, borrowing with a 120 s grace period and GPU node exclusions. Run `clusterq lanes` for guidance on updating older configurations.
- Tests: DendroGrad's tests/test_pools.py cases ported (tests/test_lanes.py) plus the sanitized ELSC fixture of 2026-12-18 (tests/data/elsc_2026-12-18_snapshot.txt).

### Adopt (step A)
- `clusterq adopt NAME (--job-name GLOB | --jobs IDS) [--group-by name] [--since DATE] [--done P --cwd D] [--replace]`: follow jobs another tool submitted. The cohort is frozen as explicit (array job, index) pairs; the name is matched here over the user's live jobs and, with `--since`, accounting since then (never Slurm's equality name filter); each selected job's accounting is read whole by id. New state `completed` (exit 0 per Slurm, nothing to verify) and exit 7; a job accounting lists nothing of is "observed only, total unknown" and its run never counts as done (exit 6). Done files are dated against the element's start (cluster epoch), settled for `settle_s` before failing, and labelled heuristic. cancel, retry, logs, reconcile, `--after` and `submit --replace` refuse adopted runs. `watch` covers them. Design: docs/design.md section 4, revised after review (P0-1, P0-2, P0-6, P1-12).
- Fix (0.1 bug, found on ELSC 2026-12-18): `squeue -o '%A|%a'` is a per-element job id and the ACCOUNT, not the array job and index, so every squeue row was skipped on the real cluster and a requeued task could show as failed from stale accounting. Now `%F|%K` (malformed rows are an error); `reconcile` reads `%F|%k`. The fake Slurm now prints squeue's real fields and can show stale accounting (`stale_sacct`).
- Fix: a pinned upstream task (pins read and the wrapper's gate) is judged by its highest restart across start and end records; a requeued execution that only started no longer lets an older restart's done count.
- sacct times are read as the cluster's epoch (`SLURM_TIME_FORMAT=%s`).

## 0.1.0 (2026-12-10)
- First release as its own repository, moved from the `cluster-queue` skill of the original plugin repository (branch `feature/cluster-queue`) with the behaviour unchanged. Package `clusterq` (`src/clusterq/`, console script `clusterq`, Python 3.11+, standard library only), the ELSC profile shipped inside the package (`profiles/elsc.toml`), the 22 offline cases against a fake Slurm now a pytest suite (`tests/`), `docs/` (design, first ELSC test, GPT design review, judged agent cases).
- Commands: init, doctor, submit, status, watch, logs, retry, cancel, reconcile, usage, ls. Success is exit 0 plus fresh, non-empty done files; chains run on success; immutable per-execution records, per-run locks and submission tokens with `reconcile`; optional deduplicated Herdr messages; memory and time suggestions from measured peaks.
- Revised before release after a GPT design review (`docs/history/review_gpt.md`). Tested offline and in one short run on ELSC (`docs/history/elsc_test_2026-12-10.md`); `--mail`, requeue and sacct settle timing are untested.
