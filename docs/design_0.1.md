# clusterq: design

Status: current for task states and the wrapper (section 5 checked against `state.py` `derive` on 2026-12-19; sections 3 and 4 as of 0.1, cited by the code); the architecture and chains are superseded by [design.md](design.md). Written as 0.1.0 as built (2026-12-10): written before the code, revised after a GPT review (its P0 items are in sections 3, 5, 6 and 8); tested offline against a fake Slurm only, not yet on a real cluster.

A job queue for Slurm clusters that a person types and an agent drives the same way: one command-line tool, `clusterq` (`src/clusterq/cli.py`, Python 3.11+ standard library only); a thin skill in the claude-plugins repository points agents to it. First target: the ELSC lab cluster (login node `elsc-cluster` over ssh with keys; partition, QOS and node exclusions set by the original lab profile). Everything ELSC-specific is a profile (`profiles/elsc.toml`), not code.

## 1. What it must remove (from the lab's frictions)

From DendroGrad's `docs/plans/pipeline_frictions.md` and local-run-queue's LEARNINGS:

| Friction | What clusterq does |
|---|---|
| Health checks counted job states or files, not successes; a broken stage passed (#8) | A task is **done** only when its command exited 0 **and** its done files are regular, non-empty and written by this attempt; status counts done / failed / blocked / cancelled / unresolved / running / pending **against the tasks expected** (the run's index list), never files written or jobs submitted. |
| Failed jobs found late | `watch` runs detached, exits when every run is terminal, and says so (exit code, status file, Herdr message, optional Slurm mail). |
| A failure record stayed while the rerun ran; a duplicate was nearly started (#13) | Records are immutable, one start/end pair per execution (index, Slurm job, requeue count); status reads only the latest submission's execution and believes Slurm's queue first, so a running retry or requeue shows as running. |
| Empty outputs from a failed run blocked the rerun (#16) | clusterq never creates or deletes outputs; its state lives apart from them. The README tells jobs to write outputs atomically. |
| Wrong clone or stale code on the cluster (#16, CLONE defaults) | `submit` records the remote working directory's git revision and dirty flag; if the local folder is a git repo it compares with local HEAD and warns; `--same-rev` refuses to submit on a mismatch. |
| Hand-written run lists, a zsh loop that did not split words (#3) | `--each FILE`: one task per non-empty line, the array range from the file; the line reaches the command as `$CLUSTERQ_ITEM`. |
| Chained stages: judge on training success (#1, #3) | `--after RUN` (all tasks of RUN done), `--after RUN:each` (task i after task i), `--after RUN:any` (after RUN ends, whatever happened). Success means clusterq's success (exit 0 plus done files), checked by the job itself before it runs. |
| Comma inside `--export` broke a job | clusterq never passes user values through `--export`; the command, items and environment are files in the run folder. |
| local-run-queue O4: a driver that exits when idle; no `--replace` for pending jobs | There is no driver of ours: Slurm schedules. `submit --replace` replaces a run with nothing in flight (checking and then cancelling pending jobs races with dispatch, so it refuses instead: `cancel` first). |
| model-router O14: repeated logins while the VPN is down get flagged by the admins | One ssh call per status poll (squeue, sacct and the records together), an ssh ControlMaster connection reused across calls, `BatchMode=yes`, and watch backs off exponentially while the host is unreachable. |

## 2. Where things run

- **The person's machine (or an agent's)** runs `clusterq`. It talks to the cluster only through `ssh <host> bash -s`, sending a short generated shell script on stdin. No Python, no daemon and nothing long-running on the login node: only `mkdir`, `cat`, `mv`, `grep`, `git rev-parse`, `sbatch`, `squeue`, `sacct`, `scancel`.
- **The compute node** runs the job: a generated bash wrapper (`job.sh`) around the person's command (`cmd.sh`). The wrapper writes the task's start and end records.
- `host = "local"` runs the same scripts with local `bash -s`: for a machine where the Slurm commands are on PATH, and for the tests (a fake Slurm on PATH).

## 3. State

**On the cluster (the truth), under `root` (default `~/.clusterq`, per project overridable):**

```
<root>/runs/<run>/
  spec.json          what was asked (command, cwd, indices, deps, done patterns, kind, setup, env names (not values),
                     resources, local and remote git revision, submitter host, clusterq version); written last
  indices            the expected task indices, one per line (the health check's denominator)
  items.txt          the --each lines (task i = line i+1), if any
  cmd.sh             env, setup lines (each checked) and the command (bash, pipefail)
  job.sh             the wrapper sbatch runs
  done, reuse_done   the done patterns; the resume policy if given
  .lock/             the per-run lock of a mutation (mkdir; owner host, pid, time)
  subs/<token>.intent  written before sbatch: attempt, indices, time; subs/<token>.job after it
  submissions.tsv    one line per sbatch: job id, attempt, indices, epoch, resources, token (appended under the lock)
  pins/<token>       the upstream executions this submission waits for: "<cond> <run> <index> <job>"
  tasks/<i>.<job>.<restart>.start   job, index, restart, attempt, token, host, start, rev, dirty
  tasks/<i>.<job>.<restart>.end     ... status=done|failed|blocked rc exit start end reason=...
  logs/<job>_<i>.out stdout and stderr of each execution
  cancelled          "<indices> <epoch>" per `clusterq cancel`, written before scancel
  usage.json         measured values once the run has finished
<root>/kinds/<kind>/<run>.json   per-kind measured values of finished runs
```

Writes are atomic (`tmp` then `mv`); no record is ever moved or rewritten. Per-execution files, not one shared log, because appends to one file from many nodes are not safe on NFS. The root is per user (private); collaboration is by reading each other's status, not by a shared writable root.

**Locally (a cache only):** `$XDG_CACHE_HOME/clusterq/<cluster>/<run>.json` (last status seen), `<run>.status.md`, `STATUS.md` (all cached runs, and the cluster-unreachable banner) and `<cluster>.notified.json` (Herdr events already delivered). Losing the cache loses nothing but repeat messages.

**Configuration:** `~/.config/clusterq/config.toml` (clusters: host, root, partitions with their QOS and excluded nodes, poll limits, headroom, mail address) written by `clusterq init --profile elsc`; a project may add `.clusterq.toml` at its git root (cluster, remote working directory, setup lines such as `conda activate`, root). Command-line flags win over the project, the project over the user config.

## 4. Commands

| Command | What it does |
|---|---|
| `init [--profile elsc\|PATH] [--force]` | write the user config from a profile |
| `doctor [--cluster C]` | ssh with keys (BatchMode), `sbatch`/`squeue`/`sacct` present, root writable, partitions and QOS exist (`sinfo`), mail address set |
| `submit [options] -- CMD...` or `--cmd STRING` | write the run folder and submit one Slurm array (a single task is the array `0`); prints the run name and the job id |
| `status [RUN...] [--json] [--check]` | per run: counts against expected tasks, failed tasks with their reason and the next step; `--check` exits 0 all done, 3 failed/blocked/cancelled and nothing in flight, 5 still in flight, 6 unresolved |
| `watch RUN... \| --all-active [--notify hc:ADDR] [--status-file P] [--timeout S] [--give-up-after S]` | poll until every run is terminal; status files every poll; Herdr message per new failure and at the end, deduplicated; exit 0 / 3 / 6 / 4 (timeout) / 2 (unreachable longer than `--give-up-after`) |
| `logs RUN [--task I \| --failed] [--lines N]` | tail of the task's latest log (failed: each failed task, capped) |
| `retry RUN [--tasks LIST] [--mem/--time/--cpus ...] [--force]` | resubmit failed, blocked and cancelled tasks (or the listed ones; done or unresolved ones only with `--force`) as a new attempt, re-pinned to the upstream runs' current attempts; names the runs chained on RUN (retry them explicitly) |
| `cancel RUN [--tasks LIST]` | records the cancel, then `scancel`s the run's (or the tasks') pending and running elements |
| `reconcile RUN [--forget TOKEN]` | find the job of a submission whose reply was lost, by its token (`squeue %k`, then `sacct --name ... Comment`); `--forget` drops a token Slurm never saw |
| `usage RUN` | per task MaxRSS, elapsed, CPU efficiency from `sacct`; the suggested request for the next submission; records the kind's peaks |
| `ls` | runs under the root with their last known counts |

Main `submit` options: `--name` (else `<word>-<MMDD-HHMMSS>`), `--cwd` (remote; required unless the project sets it), `-p/--partition` (QOS and excludes from the profile), `--qos`, `--cpus`, `--mem`, `--time`, `--gpus`, `--array SPEC` or `--each FILE`, `--max-running K` (`%K`), `--after RUN[:ok|each|any]` (repeatable; a bare number is a Slurm job id), `--done PATTERN` (repeatable; `{task}` is the index; globs allowed), `--kind K` (resource estimates), `--setup LINE`, `--env K=V`, `--mail`, `--slurm-arg ARG` (passed to sbatch as is), `--same-rev`, `--replace`, `--reuse-done`, `--dry-run` (prints the planned sbatch line and scripts with environment values redacted; no ssh, nothing verified). Placeholders in the command: `{task}` becomes `$CLUSTERQ_TASK`, `{item}` becomes the task's line (a whole argument `{item}` is split into words; inside a larger argument it stays one word).

## 5. Deciding a task's state

The wrapper decides success on the node: command exit 0 **and** every `--done` pattern names a regular, non-empty file whose modification time is not older than this execution's start (unless `--reuse-done`); otherwise `failed` with the reason (`exit 3`, `done files missing, empty or older than this attempt: out/3.json`, `a setup line failed`, `signal TERM`). It exits 0 only for done (96 done files, 95 blocked, 94 cannot cd, 98 cannot write its own record), so Slurm's afterok agrees with clusterq. cmd.sh runs with `pipefail`.

The client combines, for each expected index, the **latest submission** that covers it, that job's array element in Slurm (element rows only; steps add MaxRSS) and the records of that element's latest execution (highest requeue count). Slurm is read before the records in the same call, so a record written before the job ended is visible:

1. in `squeue -r` → running or pending (with the reason; `DependencyNeverSatisfied` stays pending: not terminal, the hint says to cancel or retry the upstream). A requeue shows here even when an older execution left a done record.
2. sacct `COMPLETED`: **done** only with exit `0:0` and that execution's record saying done; a failed/blocked record wins as such; no record yet → pending ("settling") until `settle_s` after the element's end, then **unresolved**.
3. sacct `FAILED`, `TIMEOUT`, `OUT_OF_MEMORY`, `NODE_FAIL`, `BOOT_FAIL`, `DEADLINE`, `PREEMPTED` → failed (OOM shows MaxRSS against the request, TIMEOUT the limit; hard kills leave no record and need none).
4. sacct `CANCELLED`: **cancelled** when a `clusterq cancel` record covers it; **blocked** when it never started and a pinned upstream execution failed (evidence from the upstream's records); otherwise failed ("not by clusterq").
5. Slurm shows nothing: pending ("settling") until `settle_s` after submission or the record's end, then **unresolved**. A failed query is an error, never evidence that a job ended.

Terminal: done, failed, blocked, cancelled, unresolved. A run is finished when every expected task is terminal. `retry` never picks unresolved tasks by itself.

## 6. Chains

`--after UP[:ok|each|any]` pins each relevant upstream index (all of UP's for ok and any; the same index for each) to UP's latest job for it, in `pins/<token>` of the downstream submission. Slurm waits only for pinned jobs still in flight: `afterok:J` when every index of J is pinned to J (an older job whose failed task was retried elsewhere would never satisfy afterok), `aftercorr:J` for `:each` when one in-flight array covers the downstream indices, otherwise `afterany:J`; always `--kill-on-invalid-dep=yes`. The wrapper's gate then checks the pinned executions' records (ok: all done; each: the same index done; any: no check). `--after` refuses an upstream (for ok/each) whose relevant tasks already failed, were blocked, cancelled or are unresolved, and an `:each` whose downstream indices have no upstream twin.

There is no automatic cascade in 0.1.0 (the review's P0: a cascade must plan in topological order, coalesce diamonds and resume after an interruption). `retry UP` names the runs chained on UP; `retry DOWN` re-pins DOWN's failed and blocked tasks to UP's current attempts and chains on the ones in flight, and refuses while a pinned upstream task stays failed.

## 7. Resources from measured peaks

`usage RUN` reads `sacct` per task (`MaxRSS` of the `.batch` step and other steps, `Elapsed`, `TotalCPU`, `AllocCPUS`, `ReqMem`, `Timelimit`) and suggests: memory = largest MaxRSS × `headroom_mem`, time = longest elapsed × `headroom_time`, from done tasks only (a task killed by OOM or TIMEOUT did not measure its requirement). CPU efficiency (TotalCPU / (Elapsed × AllocCPUS)) is reported, not turned into a smaller request: it is an average. Tasks without MaxRSS are counted and said. Headroom values are required in the profile (no defaults in code; ELSC profile: 1.25 and 1.5, to be revised from use). The peaks are stored under the run's `--kind`; `submit --kind K` without `--mem`/`--time` takes them from the kind's largest recorded peaks and says so; an explicit request below a recorded peak is warned about (likely OOM). A failed task whose state is `OUT_OF_MEMORY` or `TIMEOUT` gets the suggested `retry --mem/--time` line in `status`.

MaxRSS is an accounting observation (sampled; RSS, shared pages counted), not necessarily the cgroup's peak that the `--mem` limit is enforced against; how ELSC's accounting gathers it is to be verified, and the headroom covers the gap until then.

## 8. Watching and notifications

- **Who pushes**: nothing on the cluster can reach Herdr, so the only push is a `clusterq watch` running on the person's (or agent's) machine, in the background. While no watcher runs, or the machine sleeps, nothing is pushed; Slurm mail is the offline route. One watcher can cover every run in flight (`--all-active`).
- **Status files, always** (an output, not a delivery): every poll rewrites `<run>.status.md` and `STATUS.md` in the local cache (or `--status-file`): counts, failed tasks and reasons, when checked, "cluster unreachable since ..." and the last notification errors.
- **Herdr**, when an address is given (`--notify hc:<address>` or `notify_hc` in the config): one message per poll with new failed/blocked/unresolved tasks and one when all watched runs are terminal (or watch gives up). Events are keyed by run, index, job, requeue count and state and kept in `<cluster>.notified.json`: a restarted watch repeats nothing delivered, and an undelivered message (hc failed) is tried again at the next poll. An address given without `hc` on PATH is an error at start, not a silent fallback.
- **Email**: only Slurm's own mail (`--mail`: `--mail-type=END,FAIL --mail-user=<mail_user>`; one mail per array). It reports Slurm's outcome, not clusterq's verdict (a task with missing done files exits 96, so Slurm calls it FAILED, which agrees). Reliable once the lead has seen it arrive on ELSC.
- **Polling**: never more often than the profile's `min_poll_s` (a service limit: login-node etiquette) and never less often than `max_poll_s`; between them the interval doubles while nothing changes, drops to `min_poll_s` on a change, and wakes near the earliest expected end (a running task's start plus the median elapsed time of the run's done tasks); ±10% jitter. Each call has a whole-call deadline (`call_timeout_s`), not only ssh's connect timeout. While ssh fails the interval doubles up to `max_poll_s`.

## 9. Security

- ssh keys only: every call uses `-o BatchMode=yes` (no password or passphrase prompt; a key needing one fails with a clear message) and `ConnectTimeout`; clusterq stores no credentials.
- ControlMaster socket in `~/.ssh/clusterq-%C` (user-only directory) with `ControlPersist` 10 min.
- Mutations take the run's lock, write an intent with a token before `sbatch` (`--comment cq:<token>`), ignore SIGHUP so a dropped connection does not cut them short, and are never repeated blindly (`reconcile`).
- No user text is interpolated into remote command lines: names are validated (`[A-Za-z0-9][A-Za-z0-9._-]*`), everything else travels as file content inside quoted heredocs with a random delimiter, and paths are quoted with `shlex.quote` (a leading `~/` becomes `"$HOME"/`).
- The remote side never parses client JSON; the wrapper reads only `items.txt`, `done`, `pins/<token>` and the records. `--dry-run` redacts environment values; the spec stores environment names only.

## 10. Testing offline

`tests/fakeslurm.py` is a fake `sbatch`, `squeue`, `sacct`, `scancel`, `sinfo` and `ssh` (state in `$FAKESLURM_DIR`). Jobs stay pending until a test steps the scheduler, which evaluates `afterok`/`afterany`/`aftercorr` and `--kill-on-invalid-dep`, runs each array task's real `job.sh` with the Slurm variables, and records states; a test can override a task's final state (OOM, TIMEOUT), requeue a task, hide jobs from sacct (delayed accounting), make ssh unreachable or lose a reply, and kill a submission right after sbatch accepted it. The fake `ssh` drops its options and host and runs the command locally, so every case goes through the ssh path and its quoting. `tests/test_clusterq.py` (22 pytest cases) runs with a temp HOME and a PATH of the fake tools and system directories only.

Not testable offline (for the first real use): ELSC's `squeue -r`/`sacct` output and fields (`Start`, `End`, `Comment`), `--kill-on-invalid-dep`, `SLURM_RESTART_COUNT` on requeue, MaxRSS units and sampling, Slurm mail, ControlMaster with the person's ssh config, NFS visibility of records between nodes (and so `settle_s`), mkdir locks on the cluster's filesystem, `date -d`/`stat -c` (GNU) on the nodes.

## 11. Not in 0.1.0

Other clusters' profiles (any Slurm cluster works with a profile), non-Slurm schedulers, a pane in model-router, running clusterq on the login node itself (it would put Python there), automatic retries and cascades (a failure needs a look first; see section 6), a cleanup command for old runs (dry run first, keeping runs that live chains pin).
