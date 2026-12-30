# clusterq: the full guide

<!-- Status: current (verified 2026-12-19 by a cold-reader test, commit 5f12841) -->

A job queue for the ELSC Slurm cluster that you drive from your own computer. You say what to run, clusterq submits it over `ssh`, follows it, and tells you **by counts** how many tasks really succeeded: `40 tasks: 38 done, 2 failed`.

For jobs you submit here, success requires exit zero and a fresh, nonempty regular file for each requested output. Arrays run one task per input line. By default, `retry` makes a new attempt for failed, blocked and cancelled tasks. See the [admin guide](for_admins.md) for load, permissions and recovery.

## Quick start

Run commands on your computer unless marked otherwise. Use macOS, Linux or Ubuntu under Windows Subsystem for Linux (WSL). You need Python 3.11+, Git and OpenSSH. Python needs only the standard library at runtime. Building needs pip and setuptools >=61, normally downloaded by pip in an isolated build environment.

### Install locally

The repository is public. No access request is needed. For help with clusterq, [open an issue on the GitHub repository](https://github.com/Horef/clusterq/issues).

```sh
python3 -m venv ~/.venvs/clusterq
source ~/.venvs/clusterq/bin/activate
python -m pip install git+https://github.com/Horef/clusterq.git
clusterq --version
```

For reproducibility, append a release tag to the URL. For example, `@v0.3.0` pins a version that predates automatic partition discovery. In a new terminal activate the environment again. If the command is missing, check `command -v python` and try `python -m clusterq --version` with the interpreter that installed it.

### Configure and preview offline

```sh
clusterq init --profile elsc
```

Edit the path printed by `init`. Set `host` to your SSH alias and optionally `mail_user` for Slurm mail. The file is `clusterq/config.toml` under `$XDG_CONFIG_HOME` (default `~/.config`). The cache is `clusterq/` under `$XDG_CACHE_HOME` (default `~/.cache`). If you see `exists; --force overwrites it`, edit the existing file. Back it up before intentionally replacing it.

From a folder outside any configured project, preview a job in your remote home.

```sh
clusterq submit --dry-run --name hello --cwd '~' --mem 1G --time 10m \
    --done clusterq-hello/hello.txt -- bash -c 'mkdir -p clusterq-hello && echo hello > clusterq-hello/hello.txt'
```

```text
clusterq: dry run: nothing was checked on the cluster (cwd, revision, upstream runs, name, kind)
sbatch --parsable -J cq_hello --array=0 ...
```

Put `--dry-run` before `--`. Ordinary submit previews never use SSH. Inspect the scripts and options only. They contain references like `$ROOT`, redacted environment values and sometimes unresolved dependencies like `--dependency=<prep:each>`. Commands themselves can expose sensitive text.

### Connect to ELSC

Ask your PI to request an account from ELSC IT. Your username is the part of your HUJI email address before `@`. For account questions, use the ELSC IT support address in your account email. Off campus, connect to the HUJI VPN first to reach ELSC services, including GitLab and the cluster.

Replace the angle-bracketed values below. If you already have an Ed25519 key, keep it and skip key generation. On first connection, compare the host-key fingerprint with the one ELSC IT publishes or confirm it with ELSC IT before accepting. Stop on a mismatch.

```sh
ssh-keygen -t ed25519 -C "<your HUJI e-mail>"
ssh-copy-id <username>@loginserver.elsc.huji.ac.il
```

Add this entry to `~/.ssh/config` with your username.

```text
Host elsc-cluster
    HostName loginserver.elsc.huji.ac.il
    User <username>
    IdentityFile ~/.ssh/id_ed25519
    IdentitiesOnly yes
```

Load your key into your SSH agent if needed, then check `ssh -o BatchMode=yes elsc-cluster true`. It must succeed without prompts.

A Slurm **partition** groups compute nodes. An **account** identifies the group charged for work. A **quality of service (QOS)** sets scheduling rules and limits. Your associations link these. A partition and QOS form a **lane**.

```sh
clusterq doctor
```

```
cluster elsc: host elsc-cluster, root ~/.clusterq
  ssh: ok (1.1 s, BatchMode: keys only)
  tool sbatch ok
  ...
  root ok (writable)
  sacct ok
  partition elscn.q: ok
  partition gpu.q: ok
  own partitions from your associations (pin them with lanes.own in your config):
    elscn.q (normal QOS elsc-qos): association your-lab/elscn.q, QOS elsc-qos,killable-qos; nothing preempts elsc-qos
    gpu.q (normal QOS gpu-qos): association your-lab/gpu.q, QOS gpu-qos,killable-qos; nothing preempts gpu-qos
    not own: any partition (association your-lab, QOS killable-qos): an association without a partition makes no partition own
  borrowing: off
  mail: no mail_user (only needed for submit --mail)
all checks passed
```

This illustrates automatic discovery. Check your own associations here and with `clusterq lanes`. Fix any `FAIL` first. An ELSC smoke test (2026-12-10) covered basic doctor and job operations. Later live chain, adoption and lane use involved a pinned lab profile. Discovery has offline coverage on saved site data and still needs confirmation across users.

### Submit and follow

Rerun the original hello command above **without `--dry-run`**. Slurm chooses the partition if neither you nor your configuration selects one. The example below shows success with the default watch interval starting around one minute.

```sh
clusterq status hello          # hello: 1 task: 1 pending (in flight)
clusterq watch hello           # waits for a terminal result
                               # [10:42:07] all done: hello: 1 task: 1 done (finished)
clusterq logs hello
clusterq usage hello           # measurements for done tasks
```

For a bounded watch use `clusterq watch hello --timeout 600 --give-up-after 300`. Timeout is checked after successful polls while work remains. Outages use the separate give-up limit. For all active runs start one background watcher with `clusterq watch --all-active >clusterq-watch.log 2>&1 &`. See [exit codes](#reading-results).

### Use your own project

Put your code and inputs on the cluster yourself. For example, if the remote clone contains a script that creates `out/hello.txt`, run this from your local checkout.

```sh
clusterq submit --name project-hello --cwd '~/code/my-project' --done out/hello.txt -- python hello.py
```

Optionally put defaults in the nearest local `.clusterq.toml`, found by searching from the current directory up through its parents. Omit the site-specific conda setup unless you adapt its paths.

```toml
cwd = "~/code/my-project"            # the clone on the cluster
setup = ['eval "$(/path/to/conda shell.bash hook)"', "conda activate ~/envs/myenv"]
partition = "elscn.q"
cpus = 4
mem = "8G"
time = "2h"

[env]
OMP_NUM_THREADS = "4"
```

Flags override project defaults, which override user settings. Setup lines accumulate. Live `submit` compares local and remote Git HEAD when both exist. Different commits warn. `--same-rev` requires both commits and equality. Local uncommitted edits are neither compared nor copied. Remote tracked edits can trigger a warning. Each task records its remote HEAD (or `none`) and tracked dirty flag at start.

## Tutorials

### Many tasks from a list (arrays)

These tutorials assume your scripts and their inputs already exist in the remote clone. Create the lists locally. `--each` skips blank lines and lines starting with # after whitespace. Retained lines are numbered from zero. A standalone `{item}` expands unquoted on the cluster, so words split and wildcards expand. Quotes inside a line are literal. For one argument including spaces, replace the command after and including `--` with `--cmd 'python sweep.py --cfg "$CLUSTERQ_ITEM" --out results/$CLUSTERQ_TASK.json'`.

```sh
printf '%s\n' small.yaml large.yaml > configs.txt
clusterq submit --name sweep --cwd '~/code/my-project' --each configs.txt --mem 4G --time 1h --max-running 10 \
    --done 'results/{task}.json' -- python sweep.py --cfg {item} --out results/{task}.json

# an index array: {task} (and $CLUSTERQ_TASK) is the index
clusterq submit --name seeds --cwd '~/code/my-project' --array 0-9 --mem 2G --time 30m --done 'out/{task}.npz' -- python run.py --seed {task}

clusterq status sweep          # sweep: example: 2 tasks, 2 failed
clusterq logs sweep --failed   # the failed tasks' logs
clusterq retry sweep --mem 8G  # both failed tasks here, now with 8G
```

- `--max-running K` limits how many tasks run at once. Please use it for large arrays: the cluster is shared.
- Let your job write outputs atomically (a temp name renamed at the end), so a failed attempt leaves nothing that looks finished.
- `--kind K` groups related runs: once a run of that kind has finished, `submit --kind K` without `--mem`/`--time` takes them from the measured values.

### Run B after A (chaining runs)

```sh
printf '%s\n' subject01 subject02 > subjects.txt
clusterq submit --name prep --cwd '~/code/my-project'  --each subjects.txt --done 'prep/{task}.npz' -- python prep.py {item}
clusterq submit --name fit --cwd '~/code/my-project'   --after prep:each  --each subjects.txt --done 'fit/{task}.json' -- python fit.py {item}
clusterq submit --name merge --cwd '~/code/my-project' --after fit        --done merged.json -- python merge.py
```

`--after RUN` waits for every task of RUN to succeed, `--after RUN:each` makes task *i* wait for task *i* of RUN, `--after RUN:any` waits for RUN to end however it ended. Use the identical list in the same order for both sides of `:each`. Submit these commands in order. A task whose upstream failed ends **blocked** without running. If something upstream fails: `clusterq retry prep`, then `clusterq retry fit` (retries never cascade by themselves).

For pipelines with many stages, a chain file does the same in one locked submission over your lanes: see [Chains of stages](#chains-of-stages).

### A GPU job

```sh
clusterq lanes --for 'cpus=4 mem=16G gres=gpu:1 time=6h'     # estimate only, no reservation
clusterq submit --name train --cwd '~/code/my-project' -p gpu.q --gpus 1 -c 4 --mem 16G --time 6h --done model.pt -- python train.py
```

### Jobs you submitted some other way

```sh
clusterq adopt sweep1 --job-name 'sweep1_*' --since 'YYYY-MM-DD'      # every element of those jobs, frozen now
clusterq watch sweep1
```

Replace YYYY-MM-DD with the earliest date to include. Adoption only tracks jobs. Cancel, retry, logs and chaining are unavailable. Details in [Following jobs clusterq did not submit](#following-jobs-clusterq-did-not-submit).

### When something went wrong

| You see | Do |
|---|---|
| `N failed` with `OUT_OF_MEMORY` or `TIMEOUT` | Check `clusterq status RUN --json` for elapsed time, limits and peak memory when available. `usage` measures done tasks only. For ordinary runs adjust requests with `clusterq retry RUN --mem 8G --time 2h`. |
| `failed` with `done files missing, empty or older than this attempt` | the command exited 0 but did not write what `--done` names (check the path, relative to `--cwd`) |
| `blocked` | an upstream task failed: retry the upstream run first, then this one. The reason says whether Slurm cancelled it or it "never started (Slurm keeps no record of it)": either way `clusterq chain retry` takes it with its upstream stage |
| `unresolved` | Evidence is inconclusive after `settle_s` (Slurm does not know the job and no upstream failed, say). Inspect `clusterq logs RUN --task I` for ordinary jobs. **Confirm the old job has stopped** with Slurm or an admin before `clusterq retry RUN --tasks I --force`. For adopted jobs use the original tool. |
| "ended unclearly" or an ssh error after submit/retry | the job may have reached Slurm. Do **not** resubmit: `clusterq status RUN`, then `clusterq reconcile RUN` for ordinary runs. For chains run `clusterq chain reconcile NAME`. Stop if ambiguous or complete. Only for confirmed missing submissions run `clusterq chain reconcile NAME --resume`. |
| `doctor`: `no own partition` | your Slurm associations name no partition with a normal QOS (`sacctmgr show assoc user=$USER`); ask your lab for its profile or the admins for an association |

## Your partitions (lanes)

The ELSC profile assumes common partitions `elscn.q` and `gpu.q`. Verify access with `clusterq doctor`. The site may grant `killable-qos` for work Slurm can preempt and requeue.

clusterq calls a partition with a QOS a **lane**, and sorts lanes into three tiers:

- **own**: a partition one of your associations names, with a QOS nothing preempts (its *normal* QOS). By default clusterq **reads these from your associations**, and `doctor` and `lanes` print which partitions it took and why (as in the quick start). An association without a partition (killable-qos alone) makes no partition own. If there is none at all, `lanes` and chain planning stop with `no own partition` instead of guessing.
- **own-killable**: an own partition under a QOS its normal QOS preempts with requeue (killable-qos). Your task may start sooner but may be stopped and requeued, so only for work you submit as `--requeue restart|resumable`.
- **borrowed**: another lab's partition under a preemptible QOS. Off by default. Only enable `borrow = true` under `[clusters.elsc.lanes]` with site and lab permission. The planner requires estimated idle room and restart-safe work. A deadline allows a short pending window (120 seconds of slack by default), and enforcement can lag until Slurm checks.

```sh
clusterq lanes                                                 # your lanes, tiers, ceilings and budgets
clusterq lanes --for 'cpus=4 mem=16G time=2h' --tasks 20       # where 20 such tasks would go now
```

```
cluster elsc: snapshot ... (2026-12-18 20:56:36); borrowing off
own partitions from your associations (pin them with lanes.own in your config):
  elscn.q (normal QOS elsc-qos): association your-lab/elscn.q, QOS elsc-qos,killable-qos; nothing preempts elsc-qos
  ...
lanes (tier, partition/QOS, account):
  own           elscn.q/elsc-qos           account your-lab
      ceiling 87 (elsc-qos billing=2800 per user, 32 per task); submission budget 2400 (elsc-qos MaxSubmitPU=2400, 0 submitted)
  ...
placing 20 task(s), requeue never:
  elscn.q/elsc-qos (own): tasks 0-4; estimate: 5 of 5 can start now; ceiling 87 (...)
      sbatch -p elscn.q --qos elsc-qos --account your-lab --no-requeue -t 120
  ...
```

The **ceiling** estimates simultaneous capacity for this task shape. **Room now** estimates how much could start given current use. The **submission budget** estimates remaining slots under the per-user QOS limit (`MaxSubmitPU`), including pending elements. None reserves resources. The planner tries own, own-killable and borrowed room in order, then queues remaining work on own lanes. Save live data with `clusterq lanes --save FILE` or replay with `clusterq lanes --snapshot FILE`. Plain submit bypasses this allocator. Slurm enforces access.

To pin the list and order instead of using association order, edit the existing tables in your user config (avoid duplicate headers). Replace the sample lab names. `never` excludes partitions from allocation.

```toml
[clusters.elsc.lanes]
own = ["mylab.q", "elscn.q"]
never = ["lab-a.q"]

[clusters.elsc.partitions."mylab.q"]
qos = "mylab-qos"

[clusters.elsc.partitions."elscn.q"]
qos = "elsc-qos"
```

## Not pushing other people off a node

Many clusters let a lab's normal QOS **preempt** jobs that run under a killable QOS: when your job needs the room, Slurm requeues or cancels theirs, without asking them and without telling you. One job that asks for a whole node can push off every such job on it.

clusterq reads this from Slurm itself (which QOS preempts which, your default QOS, the partitions, what is idle, what runs) on every `submit`, `retry`, `chain submit` and `chain retry`:

**A request for whole nodes under a QOS that can push others off is refused.** That is `--exclusive` (also inside `--slurm-arg`, or `SBATCH_EXCLUSIVE` set in your shell on the cluster), a memory request of 0 (`--mem 0`: all of a node's memory, also in a chain stage) or a partition that gives every job its whole nodes. The message names the QOS and the ways out:

```
clusterq: not submitted: this job asks for whole nodes (--exclusive from --slurm-arg), and its QOS gpu-qos may push other people's running jobs off them (it preempts killable-qos: Slurm requeues or cancels such jobs without asking their owners). It happens when the job starts, which may be hours from now: an idle cluster now says nothing. Ways out:
  - run it under a QOS that pushes nobody off: add --qos killable-qos (it then waits for free nodes; others may push it off in turn, so declare requeue restart or resumable if the command can take that)
  - ask for the cores, memory and GPUs it needs instead of whole nodes
  - if pushing others off is what you mean: --may-displace (recorded with the run)
```

- The QOS in the first way out is one your account has there that preempts nothing. Such a job waits for free nodes. Since others may preempt it, submit it with `--requeue restart` or `--requeue resumable` if your command can take that.
- `--may-displace` is kept in the run's folder: `status` says the run has it, and a `retry` of the run keeps it. It works on `submit`, `retry`, `chain submit` and `chain retry` (`may_displace=True` in the Python API).
- The refusal does not depend on who is on the nodes now. The job may start hours later, when somebody else is.

**Any other job that could push someone off gets one note**, only when the partition has no free room for all its tasks at that moment:

```
clusterq: note: gpu.q has free room for 0 of 4 task(s) now and QOS gpu-qos preempts killable-qos: 3 running job(s) of others on its nodes are such jobs, and Slurm may requeue or cancel some to start this
```

The note is a look at the queue at submission, nothing more. A job without a note can still push others off if it starts later, and one with a note may not. To push nobody off whatever happens, use a QOS that preempts nothing.

**After a run ended**, `status` may add `others preempted at its start: ...`: jobs of other people that accounting shows as preempted on your run's nodes just before your tasks started there. Slurm records no link between the two, so this is matched by node and time, within the cluster's own `KillWait`, grace time and start timeout. It is asked once per run and kept on your computer (not under `status --all` without run names). Nothing is shown where the cluster hides other users' jobs (`PrivateData`).

What this does not cover: `#SBATCH` lines in your own script are not read (clusterq runs your command with `bash`, so they never reach Slurm); `sbatch` or `srun` called *by* your job is yours; jobs submitted without clusterq are not checked. With `--dry-run` nothing is asked of the cluster, so nothing is checked.

## A lab's own profile

A lab can hand its members one profile with its policy, so nobody edits theirs by hand. [`profiles/examples/ss-labs.toml`](../src/clusterq/profiles/examples/ss-labs.toml) is one lab's: lines marked `lab:` are its choices.

1. Copy the [ELSC template](../src/clusterq/profiles/elsc.toml) or the unchanged config generated by `init --profile elsc` to, say, `mylab.toml` (in the lab's shared folder or repository).
2. Set what is the lab's, not the cluster's: a default `partition`, each lab partition's normal `qos` and any `exclude = "nodes"` (nodes your software cannot use, with the reason in a comment), optionally `own = [...]` to pin ownership and order, and `borrow = true` if the lab agrees to borrow.
3. Members run `clusterq init --profile /path/to/mylab.toml`, set `host` and `mail_user`, and run `clusterq doctor`. To switch profiles, merge changes manually or back up the existing file and use `init --force --profile /path/to/mylab.toml`.

`clusterq init --profile examples/ss-labs` installs the example as it is (it names one lab's partitions and nodes, so it suits that lab only).

## Reference

### Commands

| Command | What it does |
|---|---|
| `init` | Write `~/.config/clusterq/config.toml` from a profile. `clusterq init --profile elsc` |
| `doctor` | Check ssh, Slurm tools, a writable root and its mode, partitions and your own partitions (and why). `clusterq doctor` |
| `submit` | Submit a command or an array. `clusterq submit --name train --cwd '~/code/my-project' --each runs.txt --mem 8G --time 2h --done 'out/{task}/result.json' -- python train.py {item}` (refuses a whole-node request that could [push others off](#not-pushing-other-people-off-a-node)) |
| `status` | Per-run counts and each failed task's reason. `clusterq status train` (`--check` for an exit code, `--json` for scripts, `--all` includes finished runs) |
| `watch` | Poll in the foreground until the runs end; writes status files and notifies. `clusterq watch train` or `clusterq watch --all-active` |
| `logs` | Tail of a task's log. `clusterq logs train --failed` or `clusterq logs train --task 3 --lines 100` |
| `retry` | Re-submit failed, blocked and cancelled tasks as a new attempt. `clusterq retry train --mem 16G --time 4h` (`--tasks 2,5` for others) |
| `cancel` | Cancel pending and running tasks. `clusterq cancel train --tasks 4-7` |
| `reconcile` | Find the Slurm job of a submission whose reply was lost. `clusterq reconcile train` |
| `usage` | Measured peak memory, run times and CPU use of the done tasks, with a suggested request. `clusterq usage train` |
| `ls` | The runs on the cluster. `clusterq ls` |
| `lanes` | Your own partitions (and why), the partition/QOS lanes you may use now, their tiers, ceilings and budgets; a placement for N tasks. `clusterq lanes --for 'cpus=8 mem=48G gres=gpu:1 time=4h' --tasks 8 --requeue resumable` |
| `chain` | Submit a chain of stage instances from a JSON file over the lanes in one locked call; its status; reconcile and resume it. `clusterq chain submit examples/chain.json --dry-run --snapshot examples/snapshot_elsc.txt` |
| `adopt` | Follow jobs another tool submitted (counts, `watch`), without changing them. `clusterq adopt sweep1 --job-name 'sweep1_*' --since 'YYYY-MM-DD'` |

### Submit options

- `--done PATTERN` (repeatable; `{task}`, `{item}` and globs allowed) requires at least one regular nonempty match per pattern with modification time at or after task start. Without it, exit 0 alone counts. Let your job write outputs atomically (a temp name renamed at the end) so a failed attempt leaves nothing that looks finished. `--reuse-done` lets earlier outputs count, for a resume.
- `--requeue resumable|restart` lets Slurm requeue a task after preemption or a node failure (`--requeue`); the default `never` passes `--no-requeue` explicitly (ELSC requeues by default, `JobRequeue=1`). Declare it only for a command that resumes or restarts correctly.
- `--max-running K` limits how many tasks run at once. Please use it for large arrays: the cluster is shared.
- `--kind K` groups related runs: once a run of that kind has finished, `submit --kind K` without `--mem`/`--time` takes them from the measured values, and a request below a measured peak is warned about.
- `--mail` asks Slurm to mail `mail_user` when the job ends (see Notifications).
- `--may-displace` allows a whole-node request under a QOS that can push other people's running jobs off their nodes, and records that with the run ([why](#not-pushing-other-people-off-a-node)).
- `--replace` re-uses a run name whose tasks are all finished. `--setup`, `--env`, `--slurm-arg` add a shell line, an environment variable or a raw sbatch option. No flags are reserved. Duplicates can override generated values or be rejected. Avoid conflicts with identity, comment, output, export, placement, dependencies, resources and requeue flags.

### Chains of stages

Download [chain.json](../examples/chain.json) and the [synthetic ELSC snapshot](../examples/snapshot_elsc.txt) into a local `examples/` directory or use a checkout. With the unmodified ELSC profile, preview offline.

```sh
clusterq chain submit examples/chain.json --dry-run --snapshot examples/snapshot_elsc.txt
```

Without `--snapshot` even a submit preview reads live nodes, partitions, reservations, scheduler settings, groups, QOS, associations and your queue. For a real submission drop **both** preview options to get fresh data.

```sh
clusterq chain submit examples/chain.json
clusterq chain status exp1
clusterq watch exp1.train exp1.report
```

Here is the first stage. Its command must exit zero and write a fresh, nonempty regular receipt. The second stage waits for both training tasks.

```json
{
  "key": "train",
  "indices": [
    0,
    1
  ],
  "cmd": "mkdir -p clusterq-exp1 && echo trained > clusterq-exp1/train.$CLUSTERQ_TASK.$CLUSTERQ_ATTEMPT.$CLUSTERQ_RESTART.txt",
  "receipt": "clusterq-exp1/train.{task}.{attempt}.{restart}.txt",
  "requeue": "restart",
  "resources": {
    "cpus": 1,
    "mem": "1G",
    "time": "10m"
  }
}
```

`CLUSTERQ_TASK` is the logical index, `CLUSTERQ_ATTEMPT` starts at one and advances with manual retry, and `CLUSTERQ_RESTART` starts at zero and counts Slurm restarts. Declare `never` to prevent requeue, `restart` for safe repetition from scratch or `resumable` if your program restores checkpoints. Both latter choices permit requeue and killable placement. Your program handles recovery.

Each stage becomes a run named `CHAIN.KEY`. Use these individual objects in its `after` list.

- `{"stage":"train","cond":"ok","map":"all"}` requires all tasks to succeed. `{"stage":"train","cond":"any","map":"each"}` waits for the matching task to finish regardless of outcome. `{"stage":"train","cond":"ok","map":"task:1"}` selects one parent.
- `{"job":"101_3","cond":"ok"}` references an external element. Use `"101"` for a whole job. Submission checks live parents and accounting for ended jobs. A missing ID stops submission and `ok` requires COMPLETED with exit 0:0.
- Parent mappings, lane placement and `MaxArraySize` can split a stage across arrays. Slurm index equals logical task minus offset. `aftercorr` requires matching physical indices, otherwise dependencies target elements or whole arrays. See [array limits](for_admins.md#placement-and-control).

**Retry needs the cluster**, even with `clusterq chain retry exp1 train --dry-run --snapshot FILE`. It reads the plan, retry journals, submission records, task files, queue and accounting. Without a snapshot it also reads the same live placement data as submit. A snapshot replaces only that placement read.

### Recover or retry a chain

The allocator checks all stages against estimated submission budgets. New submissions reject snapshots older than `plan_max_age_s`. The locked script records intent, dependencies, job ID and submission history as it goes. If interrupted, run `clusterq chain reconcile NAME`. Stop if any intent is ambiguous. Use `clusterq chain reconcile NAME --resume` only for confirmed gaps.

For a failed stage use `clusterq chain retry NAME STAGE --dry-run`, optionally with `--tasks 3,5` or resource overrides (`--mem`, `--time`, `--cpus`). Review the plan before removing `--dry-run`. Ordinary `clusterq retry` refuses chain runs.

- By default the new attempt includes failed, blocked and cancelled tasks and their unsuccessful descendants. A child still blocked by another failed parent is named and left out.
- Parents outside the retry stay pinned to their latest job. A pending child can have its dependency rewritten with `scontrol update`. Every pending element of that array may wait for the replacement. Queued tasks are never submitted twice by the retry planner.
- Retry writes `chains/NAME/retry-<n>.json` before the first submission. The same reconciliation commands apply.

### Python API

See [api.py](../src/clusterq/api.py) for `api.connect()` and the planning, submission and recovery methods. With site permission a pipeline on the login node can use `api.connect_profile("elsc")` to run Bash locally against the same state root.

### Following jobs clusterq did not submit

Replace YYYY-MM-DD with your start date.

```sh
clusterq adopt exp1 --job-name 'exp1_*' --group-by name --since 'YYYY-MM-DD' \
    --cwd '~/code/my-project' --done 'out/{job}-{task}.json'      # optional: what a successful element leaves
clusterq watch --all-active >clusterq-watch.log 2>&1 &
```

- The cohort is frozen when you adopt: every element (array job id, index) of the jobs whose Slurm name matches the pattern, or of `--jobs 101,102_[0-3]`. `--group-by name` makes one run per job name (`exp1.train`, `exp1.judge`, ...); repeated indices of different jobs stay separate tasks. Jobs submitted later are not added: `adopt ... --replace` refreshes the run.
- Without `--since`, only jobs still in the queue are found; their finished elements come from accounting. A job accounting lists nothing of is **observed only (total unknown)**, and its run never counts as all done.
- A non-array job uses index zero. Jobs 100 and 101 at index 3 need separate files such as `100-3.json` and `101-3.json`. Slurm supplies the state. Exit 0 is **completed**, not done, unless `--done` patterns were given: then done needs a regular, non-empty file modified at or after the element's start (`{task}` = array index, `{job}` = array job id). That is mtime evidence, a heuristic: give each element its own path. A job Slurm no longer knows becomes unresolved after `settle_s`.
- clusterq never cancels, retries, logs or chains on an adopted run (it refuses); use the tool that submitted it.

### Reading results

`clusterq status` counts tasks and gives failure reasons.

- Pending and running tasks are in flight.
- Done means verified success. Failed, blocked and cancelled are unsuccessful outcomes.
- Unresolved means evidence is missing or inconsistent. The job may still be running.
- Completed means an adopted element exited successfully without output checks.

`status --check` and `watch` use these codes. For mixed results the first matching task row wins.

| Code | Result |
|---|---|
| 5 | Still in flight (status only, watch keeps polling) |
| 6 | Unresolved or unknown adopted total |
| 3 | Failed, blocked or cancelled |
| 7 | At least one adopted task only completed, even alongside done tasks |
| 0 | All done or empty selection |
| 4 | Watch timeout |
| 2 | Unreachable, including watch giving up |
| 8 | No clusterq config on this machine (any command). Nothing was asked of Slurm, so it says nothing about your jobs: run clusterq where `clusterq init` was done |
| 1 | Usage error |

## The config file

`clusterq init --profile elsc` copies `profiles/elsc.toml` to `~/.config/clusterq/config.toml`. Edit your copy:

| Key | Meaning |
|---|---|
| `host` | ssh alias of the login node (`elsc-cluster`) |
| `root` | clusterq's state folder on the cluster (`~/.clusterq`) |
| `partition` | a default partition for `submit` (unset: Slurm's default, commonly elscn.q, with your association's QOS) |
| `[…partitions."P"]` | per partition: `qos`, its normal QOS (`submit -p P` adds `--qos`), and optionally `exclude = "nodes"` |
| `min_poll_s`, `max_poll_s` | nominal watch interval range (60–900 s before jitter and timeout adjustments) |
| `connect_timeout_s`, `call_timeout_s` | ssh connect timeout; whole-call deadline |
| `settle_s` | how long Slurm accounting and the shared filesystem may lag before a disagreement counts as unresolved |
| `headroom_mem`, `headroom_time` | multipliers on measured peaks when `usage` suggests the next request |
| `plan_max_age_s` | a chain plan older than this is refused at submission (plan again) |
| `mail_user` | your address, for `submit --mail` |
| `lanes.own` | optional: pinned own partitions, in preference order (each needs `partitions."P".qos`); unset: from your associations |
| `lanes.borrow`, `lanes.borrow_grace_s`, `lanes.borrow_owner` | borrowing (off by default): on or off, the deadline slack, other labs' partitions and their owners' QOS |
| `lanes.never` | partitions excluded from lane planning |
| `notify_hc` | optional: a [Herdr](#notifications) address for `watch` messages |

Another cluster is another `[clusters.NAME]` table; choose it with `--cluster NAME` or `cluster = "NAME"` in `.clusterq.toml`.

## Notifications

- **Status files.** On every poll `watch` writes `~/.cache/clusterq/STATUS.md` (an overview of all runs) and `~/.cache/clusterq/<cluster>/<run>.status.md` / `.json`. Open or `cat` them any time; `clusterq watch --status-file PATH` writes one more copy where you want it.
- **Mail.** `submit --mail` (and `retry` of such a run) asks Slurm itself to mail `mail_user`: `--mail-type=END,FAIL --mail-user ADDRESS`. Slurm sends it, so it works while your computer sleeps. An array gets **one** mail when the whole array has ended (not one per task); a job that ended with failures gets the FAIL mail (a task whose `--done` files are missing counts as failed). Chain submissions never mail. Delivery on ELSC is not verified yet: try it once with a small job.
- **Herdr (optional).** If you use Herdr (its `hc` command), `clusterq watch RUN --notify hc:<address>` (or `notify_hc` in the config) sends one message per new failure and one at the end. Messages exist only while a watcher runs on your computer.

A watcher is a long-running command: start it in a second terminal, `tmux` or the background; do not wrap `squeue` in `while sleep` loops.

## What is tested, and what is not

- **Offline:** the [pytest suite](../tests/) runs the real tool against a fake `sbatch`/`squeue`/`sacct`/`scancel`/`scontrol`/`sinfo`/`sacctmgr`/`ssh` (`tests/fakeslurm.py`): arrays, done-file freshness, quoting, chains, OOM and timeout, lost replies, locks, reconcile, notifications, mail flags, own partitions from associations, config errors.
- **On ELSC (2026-12-10):** doctor, an array with one failing task, `watch`, `--after RUN:each` with a blocked task, `logs --failed`, `usage`. Chains, adopt and lanes were used on ELSC (with a pinned lab profile).
- **Displacement check:** the refusal, the note and the look back are tested against the fake Slurm; the reads and the look back were also run read-only on ELSC (2026-12-30). No test submission on the real cluster.
- **Not tested on the real cluster yet:** mail delivery, own partitions derived from associations for a user other than the author, requeue (`SLURM_RESTART_COUNT`), how long `sacct` lags behind a job's end (`settle_s = 300` is a guess), and ssh `ControlMaster` with your own ssh config. Report what you see.

See the [design](design.md), especially the [wrapper](design.md#12-the-wrapper) and [task states](design.md#13-deciding-a-tasks-state).

## Development

```sh
python3 -m venv .venv && .venv/bin/pip install -e '.[test]' && .venv/bin/python -m pytest -q
```

Once dependencies are installed the suite needs no cluster and no network (about 90 s). Changes go in [CHANGELOG.md](../CHANGELOG.md).


## For agents

- Use `clusterq` for submitting, chaining and watching Slurm jobs on ELSC; do not hand-write `sbatch` scripts, run lists or `sleep`/`squeue` loops.
- The full manual is `clusterq --help` and `clusterq <command> --help`, plus this guide.
- Report results as counts against the expected tasks (`clusterq status RUN --check`, `--json` for parsing), never "N jobs submitted" or "files exist".
- Start `clusterq watch` in the background instead of sleeping in the foreground; one watcher covers all runs with `--all-active`.
- Never resubmit blindly after an unclear answer: `status`, then `reconcile`.
