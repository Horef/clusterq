# clusterq design

Status: current (verified 2026-12-19)

Sections 1–10 describe the architecture, the 0.4 ownership update (§3.1) and the December 2026 migration plans and review decisions. Sections 11–17 describe how submitted tasks run and how the client checks them. See the [full guide](guide.md) for current commands and defaults. Site examples use aliases for lab partitions, QOS, job names and IDs.

Claims are tagged **[E]** established (code read, a test, or the cluster said so on 2026-12-18), **[P]** plausible (reasoned, untested), **[U]** unresolved. `cli.py` means clusterq 0.1 at `c802206` unless a commit is named; DG means DendroGrad at `0c5ef8d` (`src/dendrograd/pipeline/`, `src/dendrograd/stage_records.py`, `cluster/`).

## 0. The proposal in twelve lines

1. clusterq becomes a **library plus a CLI**: a pure planner (Slurm text parsers, lane derivation, allocator, chain planner, task-state derivation) and explicit transports (ssh from a laptop, local on the login node). Every action is **one batched read, then at most one locked mutation**, validated against what that read saw.
2. **Moves to clusterq**: lane placement (DG `pools.py`), per-lane array splitting with dependency rewriting (DG `submit.spread`), the chain graph with physical targets for every edge, Slurm-truth task states and counts, retry/usage/watch, and `adopt` (built).
3. **Stays in DendroGrad**: which runs and stages are pending, what a stage executes, scientific stage states, packing, the device record, judge tokens, the batch config and dry run, and the claim takeover in `stage_records` (§5.3).
4. **Live identity is `%F|%K`** (array job, index). 0.1 read `%A|%a`, a per-element id and the account, and skipped every live row on ELSC **[E]**; fixed on `feature/adopt` for managed runs too.
5. **Ownership is policy, preemptibility is evidence.** The default profile derives ownership from associations. A pinned list overrides discovery. Killable and borrowed lanes require verified preemption and effective requeue mode (§3).
6. **Borrowing is optional.** A deadline bounds start eligibility. Slurm 22.05 has no atomic "start now or never" for batch jobs **[E]** (§3.3).
7. Every chain is planned whole, **preflighted against submission budgets** (MaxSubmitPU counts every pending element), journalled under a chain lock with tokens, then submitted; an interruption is reconciled before anything is resubmitted.
8. On-disk formats (spec, plan, pins, intents, wrapper contract) get **their own version numbers**, independent of the package version; 0.1 run folders stay readable.
9. Requeue eligibility is declared **per executable**, tested before a stage is called resumable; every other job gets `--no-requeue` explicitly (ELSC `JobRequeue = 1` **[E]**).
10. A done task's evidence is an **execution receipt** (stage instance, task, restart, plan identity, disposition), not a shared per-run file.
11. Migration: (a) adopt, done; (b) extract the core and prove plan equivalence on frozen snapshots and real lane cases; (c) DendroGrad submits through clusterq, one chain per fresh clone; (d) simple_complex_v1 later.
12. Sections 8 and 9 summarize the decisions behind the design.

## 1. Scope split (A)

| Piece | Today | Verdict | Why |
|---|---|---|---|
| Snapshot readers and parsers | DG `pools.py:210-303` **[E]** | **move**, hardened (§3.5) | Nothing DG-specific; scv1 `pools.sh:21-24` is a cruder copy **[E]**. design review 9 found state-flag and unit gaps. |
| Lane allocator | DG `pools.py:338-475` **[E]** | **move**, extended (§3) | Numbers from the snapshot; the only project fact is `REQUEUE_SAFE` (`pools.py:54`), which becomes a per-executable declaration. |
| Array splitting with dependency rewriting | DG `submit.py:429-502` **[E]** | **move, rewritten** on physical targets (§2.3) | design review 5: stage-name references alias repeated arrays; `submit.py:451-469` can fall back to all jobs. |
| Chain graph | DG `jobs()` `submit.py:267-400`; clusterq `--after` `cli.py:1053-1097` **[E]** | **move the mechanism, keep the content** | Kinds are general; which stages and runs are pending is DG's. |
| Task states, per-stage counts | clusterq `derive` `cli.py:600-672`; DG file counts `stages.py:703-730` **[E]** | **both, layered** | clusterq: scheduler truth per execution; DG: scientific state per run. Kept distinct (design review 13). |
| Requeue and restart bookkeeping | clusterq records per restart **[E]** | **move**; resume stays the stage's | Restart selection fixed (design review 6, §4.3). |
| Claim takeover (`stage_records.job_alive`) | DG `stage_records.py:232-365`, used by `judge/shards.py` **[E]** (per design review 8) | **keep** | It decides on compute nodes whether a running claim may be taken over; replacing it with batched status would risk duplicate writers. Batched status only for reporting and scheduling. |
| Device record, packing, judge tokens | DG `submit.py:109-206,530-533`, `stages.py:293` **[E]** | **keep**; packing generalised later | Project logic; a second project that packs is the trigger. |
| Batch config, dry run, plan, revision check | DG `batch.py`, `plan.py`, `submit.py:519-522` **[E]** | **keep** | The plan is DG's contract between dry run and jobs. |

## 2. One core, two ways in (B)

### 2.1 Layers

```
clusterq/
  slurm.py      parsers: sinfo, sacctmgr qos/assoc, squeue -r '%F|%K|...', sacct (epoch times), scontrol partition/config
  snapshot.py   Snapshot (+ format version, cluster, user, account, clock) and the ONE read script that fills it
  lanes.py      ownership policy x preemption evidence -> lanes; Allocator (pure)
  displace.py   what a submission may push off the nodes (§18; pure)
  chain.py      Chain / StageInstance / Edge model; plan(chain, snapshot, state) -> physical submissions (pure)
  state.py      derive / derive_adopted: task states from Slurm + records (pure)
  scripts.py    wrapper, submit, read scripts (text)
  transport.py  Transport.run(script, mutation): Ssh(host, ControlMaster) | Local(); the only subprocess caller
  api.py        connect(config, root, transport) -> read(), plan(), submit(plan), status(), adopt()
  cli.py        argparse only
```

0.1 is one 1,747-line `cli.py` **[E]**; the split is mechanical and comes before any behaviour change.

### 2.2 One read, one mutation (design review 10)

A client Python cannot plan from a read and send the result in the same one-shot bash call **[E]** (`cli.py:352-383`). So every action is: (1) one batched read (snapshot + run state + revision), (2) pure planning, (3) at most one mutation script that first re-validates what planning relied on (run states unchanged, revision, snapshot age within the plan's stated bound) under the chain lock, and refuses otherwise. Over ssh both calls reuse the ControlMaster connection. `watch --all-active` discovers and fetches in the same read (0.1 lists, then fetches, and can skip retried runs through a stale "finished" cache: `cli.py:1232-1247` **[E]**); caches are keyed by cluster, root and run generation. Exact offline placement (a dry run without ssh) requires a saved snapshot file.

### 2.3 Chain model with physical targets (design review 5)

- **StageInstance**: a stable key (`train`, `judge_shard[run=3]`, `judge_combine[run=3]`), its logical indices, resources, lanes, `requeue` declaration, command and receipt pattern.
- **Edge**: `(cond ok|any, upstream instance, map all|each|task:K|external J or J_t)`. External references are typed (a job id, or one element `J_t`), so DG's waits on running jobs from earlier submissions (`submit.py:297-303,318-327`) are representable **[E]**.
- **Plan**: each instance becomes one or more physical submissions (per lane, per array-size limit); the planner persists the map logical index → (submission token, physical index) and binds real job ids after `sbatch`.
- **Edge rules**: a child is split by the tuple of parent submissions its tasks depend on; `each` requires exactly one parent element per child task, including single-array cases; `aftercorr` only when child and parent share the physical index; otherwise `afterok:J_t` / `afterany:J_t` per target; `all` edges expand over every split of the parent. `any/each` has no Slurm primitive: it becomes `afterany:J_t` per element. Pins and `--kill-on-invalid-dep=yes` stay.
- **Limits**: `MaxArraySize = 1001` means indices 0..1000 **[E]**, so a split also remaps indices into range; until the mapping reaches wrappers, DG `exec`, outputs, retry and status, out-of-range indices are refused. Throttle (`%K`) scope is defined per instance across its splits (the planner divides it), so splitting never multiplies concurrency.

### 2.4 Where it runs, and installing it (design review 14)

- **(i) laptop/agent**: `Ssh` transport; **(ii) login node**: `Local` transport inside a project's pipeline, as DG already runs `validate`/`submit` there **[E]** (`submit.py:257-264`). The login node's system Python is 3.9 and clusterq needs 3.11 **[E]**: on the cluster it runs only inside a project env. Polling on the login node is refused by role (a profile key names login hosts); `watch` runs on the laptop.
- **Install**: a tag pinned to its full commit; a wheel built from it on the laptop, hashed, copied to the cluster and installed from the file (no GitHub credential needed on the cluster). The DG env lock records the hash; a check verifies installed version, hash, import and both entry paths. DG imports clusterq lazily at the call sites only (`pipeline/cli.py:51-53`, `batch.py:68`, `plan.py:67`, `submit.py:71-73` import the submission stack even for `exec` today, per design review 14), and tests `exec` and core imports without the extra.
- **Q1 (decided)**: Actions is off in both repos; local tests are the gate. A release needs clusterq's suite plus DG's integration tests against the pinned wheel with no missing-extra skips; `importorskip` only for machines without the extra, never in the release gate.

## 3. Lanes (C)

### 3.1 Ownership is policy (Q3, decided)

Before 0.4 the shipped profile pinned its own partitions. New associations could verify access but could not expand the list. The lab example retains that policy and its node exclusions.

**0.4 (2026-12-19, policy update): ownership per user by default, pinning for labs.** To share clusterq with every ELSC user, the shipped `elsc` profile no longer names one lab's partitions. Own partitions come from the user's associations (`sacctmgr show assoc user=$USER`): each partition-scoped association with a QOS that appears in no QOS's Preempt list is own, with that QOS as its normal QOS, in sacctmgr's order; a partition-less association (killable-qos alone) makes nothing own. `clusterq lanes` and `doctor` print which partitions were taken and why. A lab that wants Q3's rule pins `lanes.own` (with `partitions.<p>.qos`) in its profile: a pinned list wins and associations never promote a partition (`profiles/examples/ss-labs.toml` keeps a pinned list). If neither yields an own partition, lanes and chain planning refuse ("no own partition"). A read-only check on 2026-12-19 found partition-scoped associations for the shared queues and a partition-less killable association. The example account’s derived set matched the pinned set. Borrowing is off in the shipped profile (opt-in per user or lab); the example lab profile keeps it on.

### 3.2 Preemptibility is evidence (design review 3)

A lane `(partition, QOS)` is used only if the snapshot shows: the partition `UP` and not restricted against the user's account/groups (`AllowAccounts`, `DenyAccounts`, `AllowQos`, `AllowGroups`), and an effective association for (cluster, account, user, partition, QOS). The lane records the account it was checked for. It is **killable** when the QOS is in the `Preempt` list of the owner's normal QOS of that partition **and** the effective preempt mode applied to the victim is `REQUEUE`. ELSC: `PreemptType = preempt/qos`, `killable-qos` in the Preempt lists of `gpu-qos`, `elsc-qos`, `lab-cpu`, `lab-gpu`, cluster mode `REQUEUE` **[E]**. Where either check is uncertain, the lane is dropped with the reason printed. No override, explicit lane or raw `--slurm-arg` bypasses this for killable or borrowed lanes.

### 3.3 Placement order

1. Start-now, task by task: own lanes, then own-killable (only for executables declared requeue-safe), in the profile's preference order (Q4).
2. The rest queue over own and, for requeue-safe work, own-killable lanes by ceiling (largest remainder). Dependent work and tasks beyond an active throttle are placed by ceiling only.
3. **Borrowed lanes are opt-in.** Use only for independent, requeue-safe tasks after own and own-killable capacity is exhausted. Require a fresh cluster clock, a finite minute-rounded limit, no `--time-min` and an explicit grace period. Slurm checks the deadline when scheduling. A busy job may remain visibly pending after eligibility expires, submission may fail immediately and a requeue retains its absolute deadline. Report expiry without automatic replacement (§9).

**Site test (ELSC, 2026-12-18, four tiny jobs: 1 CPU, 100M, 2 min, `sleep 30`, `--qos=killable-qos --requeue`)** **[E]**:

| Case | Result |
|---|---|
| own `lab.q`, `--deadline=now+4minutes` | pending (Priority) at +5 s, started +14 s, COMPLETED 0:0 in 32 s |
| other lab's `lab-a.q`, same deadline | started +14 s, COMPLETED 0:0 |
| `--begin=now+10minutes --deadline=now+4minutes` (cannot start in time) | refused by sbatch: "Incompatible begin and deadline time specification" |
| `lab-a.q`, `--deadline=now+60` with a 2 min limit (cannot end in time) | accepted, then state DEADLINE (exit 1:0) at the first scheduling pass, +14 s, never started |

So Slurm removes a job that can no longer end before its deadline when the scheduler looks at it (here one pass, 14 s after submission), not at once; a job it can start does start within one pass. The occupied case (free at the snapshot, busy at submission) was not constructed: it reduces to the last row once now + limit passes the deadline, i.e. after the grace **[P]**. The late requeue was not tested (it needs `scontrol requeue`, outside the test's sbatch-only scope) **[U]**: per design review 4 a requeued borrowed job keeps its absolute deadline and so ends DEADLINE if it cannot restart within the grace, which is the wanted "never queued there"; it is reported, not replaced (Q2). The grace is the profile's `lanes.borrow_grace_s = 120` (several scheduler passes; justified in `profiles/elsc.toml`); the deadline is relative to sbatch's own clock (`now+N`), the limit minute-rounded, no `--time-min`.

### 3.4 Budgets before mutation (design review 7)

`MaxSubmitJobsPU`/`MaxSubmitPU` counts every pending and running element, held and dependency-blocked ones included **[E]** (review, `acct_policy.c`); ELSC sets it on `elsc-qos` (2400) **[E]**. DG `pools.py` charges neither queued shares nor some pending jobs (`pools.py:344-347,445-469` **[E]**). The planner therefore preflights the **whole chain** against per-QOS and per-association submission budgets (shared across lanes and stages) separately from the concurrency limits (MaxJobsPU, MaxTRESPU), reallocates or refuses before any mutation, and names the binding limit.

### 3.5 Estimates, qualified (design review 9)

The snapshot keeps state flags (`idle*` = unresponsive is not usable), partition time limits and reservations; memory units are explicit (a bare `Mem=1` weight is per MB, as Slurm reads it); billing follows `MAX_TRES` (largest local weighted TRES plus global charges) and absent weights bill allocated CPUs; existing jobs are charged their actual allocated billing and typed GRES when Slurm reports them; an untyped multi-GPU request is resolved to types before charging; unsupported units or shapes refuse. Every placement reason says "estimate", and the actual node and device are logged per execution. CPU-only work stays off GPU-only partitions by profile.

### 3.6 Requeue per executable (design review 16)

A stage instance declares `requeue: resumable | restart | never` (required when any killable lane is in its lane set; no default). `resumable` and `restart` need a test before they are declared: DG training resume (D35) is tested; packed training under requeue and restart-from-scratch output cleanup are not (DG scvport report `:34` **[E]**), so they start as `never`. `--requeue` for declared ones, `--no-requeue` for every other job (0.1 passes neither, `cli.py:886-909` **[E]**; DG already does, `pipeline_stage.sbatch:16`, `submit.py:244-245` **[E]**).

### 3.7 What is recorded (design review 17)

Per submission: lane, partition, QOS, account, tier, the reason (estimate), snapshot id (the snapshot itself under `<root>/snapshots/`), requested resources. Per execution (wrapper records): node, observed GPU type and device, restart, start/end (cluster epoch), lost time on preemption. Preference order stays the profile's until like-for-like measurements (same work unit, same recipe) justify a change (Q4).

## 4. Adopt (D): as built on `feature/adopt` (`6e8f9be`)

### 4.1 Command

```
clusterq adopt NAME (--job-name GLOB | --jobs 101,102_[0-3]) [--group-by name] [--since DATE]
                    [--done PATTERN --cwd DIR] [--replace]
clusterq status / watch NAME... | --all-active
```

### 4.2 Identity and coverage (design review 1, 2)

- Live rows are read as `%F|%K` (array job, index; `N/A` = not an array); a malformed row is an error, never a skipped job. `reconcile` reads `%F|%k`. Test: a requeued element stays pending under stale (`PREEMPTED`) and under absent accounting **[E]** (`tests/test_clusterq.py`, `test_live_requeue_wins_over_stale_or_absent_accounting`).
- The glob is matched by clusterq (Python `fnmatch`) over bounded results: the user's live elements, plus accounting since `--since` (`sacct -u -X -S`); Slurm's own name filter (an equality match) is never used. Each selected job's accounting is then read by id, from before its submission, unless it was submitted more than a day after `--since` (time-zone margin). `--jobs J_[a-b]` fixes the expected elements exactly.
- The cohort is frozen in the run folder as explicit `(array job, index)` pairs with per-job coverage: `accounting`, `explicit`, or **`observed only`** (accounting lists none of its elements: total unknown). Repeated indices of different jobs stay separate tasks (DG's shard arrays: 16 jobs x 4 = 64 tasks on ELSC). A run with an `observed only` job never certifies completion (exit 6). Zero matches adopt nothing. A purged job is never invented from a glob; a known element Slurm stops listing becomes unresolved after `settle_s`.
- Not done yet (step c): importing exact job/index sets from DG's `submissions.jsonl`, with disambiguation across submissions.

### 4.3 States (design review 6, 12)

| Evidence | State |
|---|---|
| in squeue | pending / running, with Slurm's reason |
| sacct COMPLETED `0:0`, no `--done` | **completed** (terminal, not done; exit 7) |
| COMPLETED `0:0`, every done pattern has a regular, non-empty file modified at or after the element's start | done ("mtime: heuristic" in the header) |
| same, files missing, within `settle_s` of the end / after | pending (settling) / failed |
| COMPLETED `0:0`, sacct gives no Start | unresolved |
| FAILED, TIMEOUT, OUT_OF_MEMORY, NODE_FAIL, PREEMPTED, DEADLINE | failed, with Slurm's reason |
| CANCELLED | cancelled ("before it started: an unmet dependency or scancel; clusterq cannot tell which") |
| neither, after `settle_s` from adoption | unresolved |

Times are the cluster's epoch (`SLURM_TIME_FORMAT=%s`, also for managed runs now). The settle interval is still a guess (`profiles/elsc.toml:15-17`); waiting does not bound clock skew, so mtime evidence is labelled heuristic and patterns should name per-element paths. cancel, retry, logs, reconcile, `--after` and `submit --replace` refuse adopted runs. For managed runs, the pins read and the wrapper's gate now take the **highest restart across start and end records** and require that restart's end to say done (0.1 took the last end, so a requeued start-only execution let an older done count) **[E]** (test `test_requeued_start_hides_older_done_from_the_gate`).

### 4.4 First real use (ELSC, 2026-12-18, read-only Slurm, writes only under `~/.clusterq`)

`clusterq adopt exp1 --job-name 'exp1_*' --group-by name --since 2026-12-16`, then `status --check` (exit 5): device 1 completed; train_pack 4 completed; train_gate 16 completed; screen 16 completed; prepare 1 completed; judge_plan 16 completed; judge_shard 64 (39 completed, 14 running, 11 pending); judge_combine 16 pending; agree 16 pending **[E]**. With DG's per-stage receipt patterns (§5.3) these would be `done`; without, they stay `completed`.

## 5. Migration (E)

Order per design review 15: identity fix and observation-only adoption first (done), then the core with frozen evidence, then DG.

### 5.1 Step a: adopt (built, §4)
Use `clusterq adopt ... --group-by name` followed by a background `clusterq watch --all-active`. Optionally add `--notify hc:<address>` for Herdr notifications.

### 5.2 Step b: the core, proved equivalent where it should be
- Split `cli.py` (§2.1) with no behaviour change; on-disk protocol versions (§5.4); then move `pools.py` and `spread` into `lanes.py`/`chain.py`.
- **Equivalence gate**: DG ships 91 batch configs and none uses `lanes` **[E]** (design review 15), so a dry-run diff of shipped configs would test zero lane cases. Instead: frozen snapshots and explicit legacy lanes from `tests/test_pools.py`'s cases, plus a sharded batch, mixed free and running parents and sparse retries; tokens and paths frozen; compare normalized non-empty plans and assert the edge graph. Deliberate changes (automatic lanes, explicit `--no-requeue`, physical-target edges) are tested separately, not hidden in the diff.
- Exercise `Local` and fake-ssh transports through partial failure, retry and watch.
- Then a canary: one small DG batch from a fresh clone. Old chains stay on their original submitter.

### 5.3 Step c: DendroGrad submits through clusterq
- Each stage instance is a clusterq run; the job script body (`cluster/pipeline_stage.sbatch:17-53`) becomes its command, with `PACKS`, `RUN_INDEX`, `JUDGE_TOKEN` and `DEVICE_REQUEST` passed as files, never `--export`.
- **Execution receipts** (design review 13): each `exec` writes one atomic receipt per execution, e.g. `<batch>/pipeline/receipts/<instance>/<task>.<restart>.json`, holding stage instance, task, attempt and restart, plan identity, covered runs and disposition (`trained`, `screened_out`, `skipped_done`, `shard_empty`). clusterq's done pattern names that receipt; DG validates manifest and verdict currency separately. Tests: a partial pack, an empty shard, a screened skip, a stale token, a retry of one shard. Revision 1's `<run>/<stage>.done.json` would have collided across shards and packs.
- `stage_records` claim takeover stays on compute (host/PID, restart and unknown-owner handling); batched clusterq status replaces only reporting and the "is this stage running" question when planning, and deduplication counts pending tasks that have no marker yet (friction 20).
- **One chain, one frozen world** (design review 8): a fresh checked clone and assets per chain, explicit `CLONE`/`ENV`, isolated outputs, an immutable plan, packs file and judge token; clusterq's wrapper reads `cmd.sh` and pins of its own submission token, and runs referenced by a live chain cannot be replaced. Before any `git pull` of a clone, submissions pause and the whole live user queue is cross-checked against clone paths, exports and submission logs; partial adoption, unknown ownership or a failed query never clears a clone.

### 5.4 Protocol versions and journalling (design review 7, 11)
- `spec_format`, `plan_format`, `pins_format`, `intent_format` and `wrapper_contract` are versioned independently of the package (`adopt_format: 1` is the first, on `feature/adopt`). A client refuses mutations of formats it cannot write compatibly; 0.1 fixtures (status, retry, interrupted reconcile) stay in the suite. Old `job.sh` files keep reading old pins.
- A chain submission has an immutable id; its graph, tokens, indices, resources, pins and each sbatch result are journalled under the chain lock before and after each `sbatch`. On ambiguity it stops; `reconcile` resolves idempotently (a token already recorded is not appended twice; 0.1 can append a duplicate with empty resources after a failure between `submissions.tsv` and `.job`, `cli.py:939-954,1398-1406` **[E]** per design review 7) before missing nodes are submitted. Tests: interruption between the two writes; rejection of the second submission.
- Retry re-plans with fresh policy, per-task resources (0.1 copies the first task's, `cli.py:1362` **[E]**) and current pins, includes expired tasks, never silently retargets pending children and never reuses another chain's judge token.
- **Built (step c, branch `feature/stage-retry`):** `clusterq chain retry NAME STAGE` (`chain.retry_plan`, `retry_script`, `api.Client.chain_retry`): the stage's failed/blocked/cancelled tasks plus the later tasks that ended with them, from a fresh snapshot, attempt n+1, journalled as `retry-<n>.json` (merged into the chain's plan for status and reconcile); parents outside the retry waited on while alive and pinned to their latest job; pending children on an `any` edge re-pinned explicitly (`scontrol update` of the dependency, pins rewritten, both reported per job), never silently; a retried shard keeps its chain's own inputs (DendroGrad's judge token). Tests: `tests/test_chain.py` (fake Slurm, with `hold` and `scontrol update`). Receipt patterns may hold `{attempt}` (wrapper contract 3), so a retried execution never meets its predecessor's receipt name.

### 5.5 Step d (later, no work now): simple_complex_v1
A `.clusterq.toml` (cwd, setup lines of `cluster/common.sh:9-10`), `$(cpu_pool)`/`$(gpu_pool i)` (`pools.sh:26-52`) replaced by `clusterq submit --lanes auto` or chain files, a requeue declaration per training script (`15_circle1_train` restarts from scratch, `pools.sh:17` **[E]**: `restart`, after its own test), `alloc_check.py` as a setup line.

### 5.6 Site evidence: first real chain (ELSC, 2026-12-18, `clusterq chain submit`, main at 6409a25)

Test chain (CPU only, `lanes: "auto"`, `requeue: never`, 1 CPU, 100M, 2 min limit, sleeps of 5-10 s): A 4 tasks; B 4 tasks `ok/each` after A; C task 2 `ok/task:2` after A; D 1 task `any/all` after B and C. **[E]**:
- Planned from a snapshot saved 8 s earlier: 5 submissions. A on lab.q/lab-cpu (4 of 4 start now); B split over two lanes by ceiling, tasks 0-2 on lab.q/lab-cpu and task 3 on elscn.q/elsc-qos, both `aftercorr` on A's job; C `afterok` on task 2 of A; D `afterany` on both B parts and C.
- sacct: every element COMPLETED 0:0. A ran for 11 seconds; B's elscn.q task started when A ended (+0 s), its lab.q part 20 s later; C after A; D started after the last of B and C ended. Every task's receipt `{task}.0.json` exists (10 files).
- `clusterq watch` saw it through (polled once a minute, 3 polls, exit 0 "all done"); `chain status --check` exit 0; `chain reconcile` "5 submission(s) recorded, 0 never made, 0 ambiguous".
- Not done on the cluster: an interrupted submission and `--resume` (the fake-Slurm test covers it; on ELSC it needs a killed submission script, not trivially safe); 2-lane splits of start-now work (the split here came from queued placement by ceiling).

## 6. Risks

- With borrowing disabled, placement is limited to own lanes and eligible killable lanes on those partitions. Enabling it introduces the deadline and requeue risks in §3.3.
- Physical-target edges multiply Slurm dependency strings for large splits (per-element `afterok:J_t`); Slurm's dependency length limits on ELSC are unmeasured **[U]**.
- mtime evidence for adopted runs is heuristic **[E]** by construction; receipts (§5.3) replace it for DG.
- `settle_s = 300` is unmeasured **[U]**; adopt's first real use did not need it.

## 7. Design review responses

| # | Finding | Answer | Where |
|---|---|---|---|
| 1 | Live elements disappear (`%A\|%a`) | **Accept.** `%F\|%K` for status, `%F\|%k` for reconcile, malformed rows raise; fake fixed first; requeue tests with stale and absent accounting. Built. | §4.2, `6e8f9be` |
| 2 | Adoption can lose tasks | **Accept.** Frozen (job, index) cohort, local glob over bounded rows, by-id accounting re-read, coverage per job, observed-only never certifies, zero matches refuse, shard indices not collapsed (my `--supersede` dropped). `submissions.jsonl` import: step c. | §4.2 |
| 3 | Borrowing needs two checks | **Accept.** Ownership by policy, preemption by evidence (victim's effective mode), partition access checks, account recorded, no bypass, order own → own-killable → borrowed. | §3.1-3.3 |
| 4 | Deadline is a scheduler check | Require bounded eligibility and site validation before enabling borrowing. | §3.3, §9 |
| 5 | Every edge needs a physical target | **Accept.** Stage-instance keys, typed external refs, logical→physical map, split by parent tuple, exact-one-parent `each`, per-target `J_t` deps, index range and throttle scope. | §2.3 |
| 6 | Requeue can revive stale success | **Accept.** Highest restart across starts and ends (built for pins and gate); live wins, then settle, then unresolved; retry blocked while unresolved (0.1 already requires `--force`); `sacct -D` with Submit/Start/End bounds for history in the state module; a vanished id proves nothing. | §4.3, §5.4 |
| 7 | A chain can be half submitted | **Accept.** Whole-chain budget preflight (submission vs concurrency), journal under a chain lock, idempotent reconcile, interruption tests. | §3.4, §5.4 |
| 8 | Ownership and frozen inputs | **Accept.** `stage_records` claim takeover kept; status batching only for reporting/scheduling; one fresh clone and immutable inputs per chain; pull gate over the whole live queue. | §1, §5.3 |
| 9 | Qualify placement estimates | **Accept.** State flags, units, MAX_TRES semantics, actual billing, typed GRES, estimates labelled, actual device logged. | §3.5 |
| 10 | Planning pure, transport explicit | **Accept.** One read, pure plan, one validated mutation; explicit config/root/transport; caches by root and generation; saved snapshot for offline placement; no login polling. | §2.2, §2.4 |
| 11 | Version the on-disk protocol | **Accept.** Independent format versions, 0.1 fixtures, immutable chain ids, re-planned retries with per-task resources. | §5.4 |
| 12 | Termination vs success vs provenance | **Accept.** `completed` with exit 7, cluster epochs, heuristic label, settle before failing, unknown Start unresolved, destructive commands refused. Built. | §4.3 |
| 13 | Map outputs to executions | **Accept, replacing revision 1's per-run done file** with per-execution receipts. | §5.3 |
| 14 | Test the install boundary | **Modify.** Pinned commit + hashed wheel copied to the cluster (no cluster credential), verified install, lazy imports; Q1 decided: local release gate, no CI. | §2.4 |
| 15 | Parity gate tests zero lane cases | **Accept.** Frozen-snapshot plan equivalence on real lane cases plus sharded/mixed/sparse cases; deliberate changes tested separately; staged order. | §5.2 |
| 16 | Requeue eligibility per executable | **Accept.** `requeue: resumable \| restart \| never`, required, tested before declared; packed training starts as `never`. | §3.6 |
| 17 | Record comparable work | **Accept.** Requested and observed GPU per execution, lost time, work units; preference by profile until like-for-like data. | §3.7 |

## 8. Decisions (lead, 2026-12-18; reviewed)

- **Q1** CI is off in both repos (no Actions budget): local tests are the gate; install from a pinned tag (commit + hashed wheel); `importorskip` only where the extra is absent, never in a release gate.
- **Q2** `watch` reports only (expiry, preemption, unresolved evidence); an explicit `retry` rechecks liveness and tries own lanes first.
- **Q3** `lab.q`, `lab.gpu`, `elscn.q`, `gpu.q` are own **by policy in the profile**; new associations never promote a partition. *(0.4: this is now one lab's pinned policy; the shipped profile derives ownership per user, §3.1.)*
- **Q4** Profile order now; mixed compatible GPU types across independent tasks allowed and recorded; typed requests, exclusions and same-device replay/resume constraints honoured; auto-pack and the device record keep one validated GPU request (DG `batch.py:161-165` **[E]**).

## 9. Borrowing decision

The 2026-12-18 test supported bounded start eligibility. The general profile leaves borrowing off by default (§3.1).

A partition QOS can impose an additional limit on killable jobs unless the job QOS has `OverPartQOS`. The partition policy was observed, but enforcement of that limit was not tested **[P]**.

## 10. Cluster facts used (read-only, 2026-12-18)

The site used Slurm 22.05.11 with requeue enabled and QOS preemption. The scheduler applied `MAX_TRES` billing and lacked `sbatch --immediate`. See §3 for how those settings affect placement.

With illustrative IDs, `squeue -o '%i|%A|%F|%K|%a'` returns `101_0|101|101|0|lab-own`. The last field is the account. Accounting can combine a pending range into one row such as `101_[0-15%2]`.

## 11. State on the cluster

The remote root (default `~/.clusterq`) belongs to one user. Under `runs/<run>/`, the expected logical indices determine the denominator even when Slurm has no rows yet. Adopted runs use the separate evidence rules in §4.

| Run files | Purpose |
|---|---|
| `spec.json`, `indices`, optional `items.txt` | Request, expected tasks and retained input lines. Logical task i reads line i+1. |
| `job.sh`, `cmd.sh`, `done`, `reuse_done` | Wrapper, setup and command, optional output patterns and reuse marker. |
| `.lock/`, `subs/<token>.intent`, `pins/<token>`, `subs/<token>.job` | Serialize changes, record the intended attempt and dependencies before submission, then save the returned job ID. |
| `submissions.tsv` | Job, attempt, indices, epoch, resources, token and array offset. An index can appear again on retry. |
| `tasks/<index>.<job>.<restart>.start` and `.end` | Execution identity, timing, host and code revision at start, outcome, exit codes and reason at end. Each record is published by renaming a temporary file so nodes need no shared append log. |
| `logs/<job>_<physical-index>.out`, `cancelled` | Slurm output by array element and cancellation requests by index set and time. |
| `usage.json` | Measurements for reuse (§15). |
| `may_displace` | One line per submission allowed to push others' jobs off (§18). |

If submission loses its reply, check the intent against the Slurm comment token with `reconcile` before retrying. See §5.4 for chain journals. Local JSON and Markdown summaries are caches. Removing notification history can repeat messages.

## 12. The wrapper

The node adds the submission offset to the Slurm array index, reads the item and records the start, including the restart count. It checks the upstream pins (§14), changes to the requested directory and runs `cmd.sh` under Bash with pipefail. Setup failures, command errors and trapped termination signals leave reasons in the end record when possible.

After exit zero, each `--done` pattern must match at least one nonempty regular file. The wrapper substitutes `{task}`, `{item}`, `{attempt}` and `{restart}` before globbing. File modification time in whole seconds must be at least the start time unless `--reuse-done` is set. Another writer can satisfy this test, so give concurrent tasks distinct paths.

The wrapper returns zero for done. It uses 94 for a directory change failure, 95 for a blocked dependency, 96 for missing, empty or stale output and 98 for a record write failure. A hard kill may leave only the start record.

## 13. Deciding a task's state

For each expected index, use its latest submission and the highest restart visible across start and end records for that job. With no submission, a pending intent means reconciliation is in progress. Otherwise the task is unresolved. Read Slurm before the records and look up the physical element (logical index minus offset). Apply these rules in order.

1. A queue row wins over old execution records, including on requeue. Active accounting rows also keep a task running or pending. A pending dependency reason alone cannot end a task.
2. Accounting `COMPLETED` requires exit `0:0` and a done end record for **done**. A failed or blocked end record keeps that outcome. Other disagreements stay pending for `settle_s` from the accounting end or, if absent, submission. Then they become **unresolved**.
3. Out of memory and timeout count as **failed** even without records. Other recognized Slurm failures count as failed unless the wrapper recorded **blocked**.
4. For `CANCELLED`, a covering cancellation request at or after submission means **cancelled**. Otherwise a task with no start and a failed, blocked or absent pinned upstream result is blocked. Other cancellations count as failures.
5. With no accounting state, a covering cancellation request also counts as cancelled. Remaining missing or unrecognized states settle from the later of submission and recorded end, then become unresolved, except a task with no accounting row of any kind and no wrapper record whose pinned upstream failed, was blocked or never ran (a pin of condition `any` does not count; an `each` pin counts for its own index): Slurm drops such an element without an accounting row, so it is **blocked**. A query error interrupts the read.

A run finishes when every expected task is terminal. Ordinary retry selects failed, blocked and cancelled tasks. Unresolved tasks require investigation.

## 14. Dependencies between standalone runs

`--after UP:ok` (the default condition) pins each upstream index to its latest job. `:each` requires and pins matching logical indices. Both reject known bad or unresolved prerequisites. `:any` waits for termination without checking success. Numeric job IDs use Slurm dependencies directly.

For named runs, Slurm waits on in-flight jobs. Use `afterok` for ok only when the job still owns all its indices. For each, `aftercorr` also requires one in-flight job covering the requested indices. Otherwise use `afterany` and let the wrapper enforce success. For each required pin it checks the highest restart across starts and ends. A new start alone invalidates an older success.

Retrying an upstream standalone run leaves its dependents in place. Retry the downstream run separately to pin current jobs. Multi-stage plans use physical targets (§2.3) and [chain retry](guide.md#chains-of-stages).

## 15. Resources from measured peaks

`usage` uses accounting for done tasks only. A killed task cannot establish its requirement. Multiply the largest measured MaxRSS by `headroom_mem` and the longest elapsed time by `headroom_time`. Count missing RSS observations separately. Sampling can miss a memory peak. CPU efficiency (total CPU time divided by elapsed time and allocated CPUs) is an average and does not determine the CPU request.

For a named kind, saved summaries live under `kinds/<kind>/<run>.json` in the remote root. A subsequent submission can fill omitted memory and time from the largest available peaks across those summaries with profile headroom.

## 16. Watching and notifications

The client polls while `watch` runs. Counts changing reset the interval to its floor. Otherwise it doubles toward the profile ceiling. The watcher can wake near a running task's start plus the middle observed duration of done tasks. Polling uses jitter and backs off on connection failures. Each call has its own deadline. Watch timeout and giving up during an outage are separate outcomes.

Successful polls refresh the local cache. An optional status file includes recent notification errors. Herdr delivery tracks failed, blocked and unresolved events by run, index, job, restart and state in `<cluster>.notified.json`. A failed delivery can be retried on a later poll. Completion and giving up have separate messages. While the laptop sleeps, Slurm can still send END and FAIL mail if requested. Mail reflects Slurm's verdict.

## 17. Security and offline testing

SSH uses batch mode, a connection timeout and a multiplexing socket under `~/.ssh` with 600 seconds of persistence. Mutation scripts ignore hangup and broken-pipe signals to reduce interrupted writes. The transport quotes paths and transfers file bodies in quoted heredocs. Treat setup and commands as trusted shell code. The submission spec records environment names, while the remote command script contains their values. Keep the root private.

The [offline tests](../tests/) put fake commands on PATH. Fake SSH runs the remote script locally. Stepping the fake scheduler evaluates dependencies and runs real wrappers with Slurm variables. Tests can simulate requeue, delayed accounting, lost replies and interruption after acceptance. These checks cannot establish site mail delivery, filesystem visibility delays, accounting precision or how a particular SSH configuration shares connections. See §§4.4 and 5.6 for site observations.

## 18. Not displacing others' jobs

A submission under a normal QOS with `--exclusive` can requeue every killable job on a node: the cluster allows it and the submitter is told nothing (seen on ELSC) **[E]**. Code: `displace.py`, pure; the reads are the snapshot (§2.2), taken in the same call as the run state for `submit` and `retry`.

**The rule.** A submission *displaces* when `PreemptType` is QOS-based and a QOS it may run under lists a QOS in `Preempt` whose effective mode is not off. Its QOS is the one asked for (`--slurm-arg` wins over clusterq's flags, which win over `SBATCH_*`), else the association's `DefaultQOS`, else its only QOS, else `normal`; where the associations do not say, any QOS they allow. It asks for *whole nodes* with `--exclusive` (any value or unambiguous prefix), a memory request of 0, or a partition with `OverSubscribe=EXCLUSIVE` or `ExclusiveUser`. Both together are refused, before any mutation, unless `--may-displace`. A `PreemptType` that is neither QOS nor none cannot be judged: a whole-node request is refused with that reason. An unreadable state refuses it too.

**Why static.** The job starts at an unknown time, so who runs on the nodes at submission is not a condition of the refusal. It only drives the note: when the idle resources of the eligible nodes do not hold all the tasks now, count the running jobs of others on those nodes under a QOS this one preempts.

**Consent** is a line per submission in `runs/<run>/may_displace` (time, token), written by the same locked script as the intent. A retry reads it; `status` shows it; `--replace` moves it away with the old run.

**Looking back** (`status`, once per ended run). Accounting keeps no link from a preempted job to the job that took its place, so the match is by node and time: another user's `PREEMPTED` record (`sacct -a -D -s PR`) under a QOS ours preempts, on one of our nodes, ending within `KillWait` + that QOS's `GraceTime` + `BatchStartTimeout` before one of our starts there. On ELSC, ends of preempted jobs cluster at about `KillWait` (30 s) before and at the preemptor's start **[E]** (read-only, 2026-12-30). An ordinary user can read this where `PrivateData` is none, as on ELSC **[E]**.

**Not covered.** `#SBATCH` lines in a user's script never reach Slurm (the wrapper runs it with `bash`). A request just short of a whole node (every core or GPU by number) is not refused; the note covers it when the partition is full. Jobs submitted without clusterq are not seen.
