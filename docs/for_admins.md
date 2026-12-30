# Operating clusterq on a Slurm site

Status: current (verified 2026-12-19 by a cold-reader test, commit 5f12841)

Users normally run Python on a workstation. Each remote step sends a Bash script to the login node over `ssh -T -o BatchMode=yes HOST bash -s`. A command can take several steps. No polling daemon is installed. With site approval, pipelines can instead run Python 3.11+ on the login node using `api.connect_profile("elsc")`. This executes the same scripts locally and shares the configured remote root. The API does no polling.

## Cost per invocation

Each numbered step below costs one SSH invocation unless marked local. Counts are client program launches, not controller RPC counts. Steps may be skipped on errors or empty selections. The [CLI](../src/clusterq/cli.py) combines these operations.

- **List** uses `ls` on the runs directory. Active selection consults local cached completion flags.
- **Fetch** reads specs, submissions, intents and execution records with `cat`, `awk` and shell loops. With job IDs it runs one `squeue -r -u USER` across the user's queue and one `sacct -j IDS` from the earliest submission day. Output grows with elements, steps and attempts. Adopted output checks add globs and `stat` per element and pattern. Intent checks can rescan the submission table per intent.
- **Snapshot** runs `date`, `id`, `sinfo -N`, `sacctmgr show qos` and `show assoc user=USER`, `show user USER`, `squeue -r -u USER`, `squeue -t R` over all users (kept as "mine or another's", QOS and nodes: no user names) and three `scontrol show` calls for partitions, config and reservations. Nine Slurm clients cover site inventory, the user's queue and the running jobs. A saved snapshot replaces this step locally.
- **Look back** (once per finished run): `scontrol show config`, `sacctmgr show qos`, then per run one `sacct -D -j IDS` and one `sacct -a -s PR -N NODES` over the hours its tasks started in, for jobs of others preempted on its nodes. User names are reduced to "mine or another's" on the login node. The query grows with the run's nodes and time span.
- **Journal** reads chain plans, retries and per-submission records with shell loops, `cat` and text filters. **Write** steps typically use `mkdir` locks, temporary files, `cat`, `mv` and sometimes `chmod`. Usage writes save measurements and optional kind summaries without Slurm calls.

| Command | Steps in order |
|---|---|
| `init`, ordinary `submit --dry-run` | Local only |
| `doctor` | 1. Check executables, create and probe root with `mkdir`, write, `rm`, `stat`. One each of `sinfo`, `sacct -S now`, `sacctmgr show qos` and `sacctmgr show assoc` |
| `ls` | 1. List |
| `status`, each `watch` round | 1. List for unnamed status or watch with `--all-active`. 2. One fetch for selected runs. 3. Up to one usage write per newly finished run with measurements. 4. `status` only, not `--all` without names: one look back for all newly finished runs |
| `usage` | 1. Fetch. 2. Usage write if finished with measurements |
| `logs` | 1. Fetch. 2. Tail selected logs, work grows with files and requested lines |
| `submit` | 1. Fetch target and upstream runs, check directory, Git HEAD and tracked changes, read kind history, and take a snapshot in the same call (the displacement check). 2. Write scripts, inputs and intent, optionally recheck HEAD, one `sbatch` and record ID |
| `retry` | 1. Fetch run, with a snapshot in the same call. 2. Fetch parents if needed. 3. Write and one `sbatch`. 4. Scan all run specs with `grep` for dependents |
| `cancel` | 1. Fetch. 2. Record request and one `scancel` with grouped elements |
| `reconcile` | 1. Fetch. 2. One repair call per open intent, using recorded ID or up to one `squeue` and one `sacct` by name and comment per intent |
| `adopt` | 1. One user `squeue -r` and up to two `sacct -X` reads by date and IDs. 2. Optional batched `sacct` for incomplete coverage. 3. Write selected cohorts under locks |
| `lanes` | 1. Snapshot. `--save` writes locally |
| `chain submit` | 1. Snapshot. 2. Unless previewing, one locked write with one `sbatch` per physical array and parent checks below |
| `chain status` | 1. Journal. 2. Fetch all stages |
| `chain retry` | 1. Journal. 2. Fetch all stages. 3. Snapshot. 4. Unless previewing, one locked write with one `squeue` per old task checked, parent checks, one `sbatch` per replacement array and one `squeue` plus up to one `scontrol update` per child job to re-pin |
| `chain reconcile` | 1. Journal. 2. One batched repair write with the same per-intent lookups as reconcile. 3. With `--resume` and no ambiguity, one locked submission step for the remaining arrays |

[Parent checks](../src/clusterq/chain.py) cost one `squeue` per previously submitted parent reference checked, plus one `sacct` for each external reference absent from the queue. External and chain repair accounting can reach back to 1970. New internal dependencies use returned IDs directly. Splits and repeated edges multiply work inside one connection. The [API](../src/clusterq/api.py) separates snapshot, local plan and submit. API chain status reads only the journal and API run status only fetches.

## Rate and connection policy

Run one `clusterq watch --all-active` per user and cluster on one workstation. It exits when finished. Stop duplicate watchers before restarting. Each process polls independently. There is no global throttle on manual calls, concurrent machines, retries or repairs. Serialize recovery and avoid shell polling loops.

Set agreed `min_poll_s` and `max_poll_s` in the distributed profile and existing user configs. Defaults are 60 and 900 seconds. Changes reset the interval, quiet rounds double it, and expected completions can shorten it. `--every` below the configured minimum is refused. Sleeps have ±10% jitter and a final timeout check can shorten a sleep. Allow margin for a site minimum. Enforce hard limits at the site.

[Transport](../src/clusterq/transport.py) defaults to 15 seconds to connect, keepalives every 15 seconds with three misses, and 120 seconds per call including all its Slurm clients. Only watch automatically retries outages, doubling the interval up to the nominal maximum with jitter. It can continue indefinitely unless `--give-up-after SECONDS` is set. `--timeout` is checked on successful rounds.

OpenSSH tries `ControlMaster=auto` with `~/.ssh/clusterq-%C` and `ControlPersist=600`. A missing or unusable socket, unsupported client or site restriction may mean fresh logins or failures. Sharing saves handshakes only. These options are explicit, with no clusterq disable switch. Sites prohibiting sharing should require an approved client wrapper or transport change before deployment.

## Placement and control

**Preemption.** clusterq refuses a whole-node request (`--exclusive`, memory 0, or a partition with `OverSubscribe=EXCLUSIVE` or `ExclusiveUser`) under a QOS whose `Preempt` list can push running jobs off, unless the user adds `--may-displace`, and notes other submissions that may do so when the partition is full ([guide](guide.md#not-pushing-other-people-off-a-node)). This is a client-side courtesy, not an access control: plain `sbatch` is unaffected. With a `PreemptType` other than QOS or none it cannot judge, and refuses whole-node requests with that reason.

Slurm enforces access, limits, priorities and scheduling. Ordinary [submit](../src/clusterq/scripts.py) uses user flags, project/profile defaults or Slurm defaults without lane checks. It normally sets `cq_RUN`, `--comment cq:TOKEN`, array, output, export, resources and explicit `--no-requeue` unless restart or resume is declared. **No raw flags are reserved.** Repeatable `--slurm-arg` values are appended and reused on retry. Duplicate flags may override generated options or fail, including identity, comment, placement, dependency and requeue controls. Chain stages have no such raw option.

The [allocator](../src/clusterq/lanes.py) derives own partitions from named associations with a non-preempted QOS (quality of service) or accepts a pinned list. Idle room and per-user QOS submission budgets including pending elements are snapshot estimates. New plans default to a 300-second age limit. No resources are reserved.

Killable placement requires restartable work and a preemption relationship with effective REQUEUE. Borrowing is off by default. Users can edit `lanes.borrow` themselves, so agree permission with site and lab first. Borrowing requires estimated idle room. The deadline uses the rounded runtime plus 120 seconds of default slack. A job may pend until a scheduler pass checks it or be rejected.

Ordinary `--max-running K` applies per Slurm array via `%K`. Initial chain placement divides stage `max_running` among arrays roughly by size and refuses fewer slots than arrays. Retry assigns at least one per new array even if that exceeds the limit. Existing jobs run independently.

Only chain retry changes dependencies via `scontrol update JobId=J Dependency=...`. This can change start timing for **every pending element of that child array**. File pins and scheduler updates are separate. Inspect reported update failures against live dependencies before further action. On compute nodes a Bash wrapper checks upstream records, runs the user command and records success only on zero exit and passing output checks.

## Disconnects and recovery

Normally the shell exits after its script. Submitted jobs and possibly an idle SSH master persist. Mutation scripts ignore HUP and PIPE and may keep submitting after client timeout until completion or failure. There is no remote deadline or rollback. A partial script can leave only some arrays submitted.

Locks use atomic directory creation and exit cleanup. A later writer can reclaim a dead same-host PID or an owner timestamp older than ten call deadlines (default 1,200 seconds). Age alone cannot prove death. Check host, PID and journal before recovery, especially for missing owner records or slow calls.

Run `clusterq status RUN` then `clusterq reconcile RUN`. For chains use `clusterq chain reconcile NAME` and stop on ambiguity. Allow accounting to catch up. Ask site operations to check IDs, names and token comments before considering `--forget TOKEN`, only when certain nothing was submitted. Use `clusterq chain reconcile NAME --resume` only for confirmed gaps. Do not blindly resubmit.

`squeue -u USER -o '%i %j %k' | grep ' cq:'` finds current queued or running jobs retaining managed comments. It misses overwritten comments, completed jobs and unmarked adopted work. Ordinary Slurm controls such as `scancel` still apply.

## Data, retention and removal

- Remote `~/.clusterq` by default holds run specs, commands, setup, environment values, input lists, scripts, pins, submission records, usage and chain journals. Each execution adds start and normally end records. Logs in `runs/RUN/logs` grow with job output. Retries, restarts and archived replacements under `runs/.replaced` accumulate. User outputs live separately under the chosen working directory unless redirected.
- Files inherit process umask and filesystem ACLs. A shared home can expose them to group members or others. Use owner-only directories and restrictive umasks on both machines. Doctor warns about writable modes, without certifying confidentiality. Avoid secrets in commands, environment and logs. Slurm metadata, exported environment and accounting follow site access and retention rules.
- Local `~/.config/clusterq` holds settings and `~/.cache/clusterq` holds status summaries, per-run JSON and notification state. XDG config and cache roots override these defaults. Project files, saved snapshots (groups, associations, jobs and site inventory), extra status files and redirected output stay at user-selected paths. Optional Herdr notifications send results to the configured recipient.
- Optional Slurm mail requests END and FAIL at array level, without per-element mail. Delivery on ELSC is unverified. Chains request no mail.
- No automatic history expiry. Monitor bytes and inode counts. Stop watchers, check every client sharing the root, wait for jobs and dependents to finish and resolve pending repairs. Archive related chains and runs together before pruning. Removing the shared root destroys logs and recovery history without cancelling jobs. Remove local config, cache and saved copies separately and uninstall with `python -m pip uninstall clusterq`.

## Rollout and contacts

The documented target is ELSC Slurm 22.05.11. Other versions are unverified. See the [scheduler observations](design.md) and [offline suite](../tests/). Agree polling, concurrent connections, array sizes, partition ownership, borrowing and login-node Python policy before rollout. Validate discovery across accounts, restart counters, accounting lag, connection sharing and mail delivery locally.

Report load or missing jobs to site operations with user, timestamps, run and job IDs. For help with clusterq, [open an issue on the GitHub repository](https://github.com/Horef/clusterq/issues).
