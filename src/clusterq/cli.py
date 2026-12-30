"""clusterq: put jobs on a Slurm cluster over ssh and follow them to the end (Python 3.11+, standard library only).

Design and rationale: docs/design.md in the repository. In short:
- clusterq runs on the person's (or agent's) machine and reaches the cluster with `ssh <host> bash -s`, one call per
  action, sending a generated shell script on stdin. The login node only runs shell tools (mkdir, cat, mv, grep, git,
  sbatch, squeue, sacct, scancel, sinfo): no Python and nothing long-running there. host = "local" runs the same
  scripts with a local `bash -s` (a machine with Slurm on PATH, and the tests' fake Slurm).
- State lives on the cluster under the cluster's `root` (default ~/.clusterq): runs/<run>/ holds spec.json, indices,
  items.txt, cmd.sh, job.sh, done, submissions.tsv, subs/<token>.intent|.job, pins/<token>, cancelled, may_displace, and
  tasks/<i>.<job>.<restart>.start|.end: one immutable pair per execution (array index, Slurm job, requeue count).
- A task is done only when Slurm's array element is COMPLETED with exit 0:0 AND the end record of that execution says
  done. The wrapper (job.sh) writes done only when the command exited 0 and every --done pattern names a regular,
  non-empty file written during this attempt; it exits 0 only then (96 done files missing, 95 blocked by an upstream
  task, 94 cannot cd, 98 cannot write its record), so Slurm's afterok agrees with clusterq.
- Mutations (submit, retry, cancel, replace) take a per-run lock (mkdir), write an intent with a token before sbatch
  (`--comment cq:<token>`), ignore SIGHUP so a dropped ssh does not cut them short, and never resubmit blindly:
  a token without a recorded job is found again with `clusterq reconcile`.
- Chains pin each upstream index to a concrete job; the wrapper's gate checks those pinned executions.
- A whole-node request under a QOS that pushes others' running jobs off is refused unless --may-displace (displace.py).
- `adopt` follows jobs another tool submitted (runs/<run>/spec.json with "adopted": true, elements, done, cwd): their
  states come from Slurm alone (plus done files when named); exit 0 without done files is `completed`, never `done`;
  clusterq never cancels, retries or chains on them.

Configuration: ~/.config/clusterq/config.toml (clusters.<name>: host, root, partition, min_poll_s, max_poll_s,
call_timeout_s, settle_s, connect_timeout_s, headroom_mem, headroom_time, plan_max_age_s, mail_user, notify_hc,
partitions.<p>: qos, exclude; lanes: own, borrow, borrow_grace_s, never, borrow_owner); `clusterq init --profile elsc`
writes it from the profiles shipped with the package (profiles/, a lab's example in profiles/examples/). A project may
add .clusterq.toml (cluster, cwd, root, setup, env, partition, qos, cpus, mem, time, gpus) in its folder or a parent.
Flags win over the project, the project over the user config.

Exit codes: 0 ok; 1 usage or state error; 2 the cluster is unreachable, a Slurm tool failed there, or an answer was
lost (the action may have happened: check before repeating it); 3 (status --check, watch) a task failed, was blocked
or cancelled and nothing is in flight; 4 watch --timeout reached; 5 (status --check) tasks still in flight;
6 (status --check, watch) a task stayed unresolved (Slurm and the records disagree past settle_s).
7 (status --check, watch) finished, nothing failed, but some tasks of an adopted run are only completed (exit 0
per Slurm, no done files named to verify them); 8 any command: no clusterq config on this machine (nothing was asked of
Slurm, so it says nothing about any job)."""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import secrets
import shlex
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

from . import api, displace, snapshot
from .adopt import SINCE_RE, adopt_select, adopt_write_script
from .chain import dependents, plan_chain
from .common import (
    IN_FLIGHT,
    NAME_RE,
    ORDER,
    SPEC_FORMAT,
    NotConfigured,
    Unreachable,
    UsageError,
    compress_indices,
    expand_indices,
    fmt_dur,
    fmt_mem,
    request_mem,
    request_time,
    stamp,
    version,
    warn,
    write_atomic,
)
from .config import (
    Config,
    cache_dir,
    config_dir,
    load_toml,
    looks_like_slurm_node,
    profiles_dir,
)
from .lanes import (
    Allocator,
    Policy,
    TaskSpec,
    check_array,
    ownership,
    restrict,
    sbatch_args,
)
from .lanes import derive as derive_lanes
from .scripts import (
    RECORD_SH,
    build_cmd,
    cmd_sh,
    job_sh,
    run_submit,
    sbatch_line,
    submit_script,
)
from .slurm import parse_assoc, parse_qos
from .state import (
    cache_runs,
    fetch,
    need,
    not_adopted,
    preempted_cache,
    recall_preempted,
    render,
    run_json,
    summary_line,
    verdict,
    write_overview,
)
from .transport import Remote, lock_lines, rq
from .usage import record_usage, resolve_resources, run_usage, suggest


def local_git_head() -> str | None:
    try:
        p = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, timeout=10)
        return p.stdout.strip() if p.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None


# ------------------------------------------------------------------ commands
def cmd_submit(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    command = build_cmd(args)
    cwd = args.cwd or cfg.get("cwd")
    if not cwd:
        raise UsageError("no remote working directory: pass --cwd DIR (on the cluster; ~/ allowed) or set cwd in .clusterq.toml")
    if args.array and args.each:
        raise UsageError("give --array or --each, not both")
    items = None
    if args.each:
        items = [ln for ln in Path(args.each).read_text().splitlines() if ln.strip() and not ln.lstrip().startswith("#")]
        if not items:
            raise UsageError(f"--each {args.each}: no lines (empty lines and # comments are skipped)")
        indices = list(range(len(items)))
    else:
        indices = expand_indices(args.array) if args.array else [0]
    word = re.sub(r"[^A-Za-z0-9._-]", "", Path(shlex.split(command)[0] if command.strip() else "job").name) or "job"
    name = args.name or f"{word.lstrip('.-_') or 'job'}-{time.strftime('%m%d-%H%M%S')}"
    if not NAME_RE.match(name):
        raise UsageError(f"--name {name!r}: letters, digits, . _ - only (starting with a letter or digit)")
    if args.kind and not NAME_RE.match(args.kind):
        raise UsageError(f"--kind {args.kind!r}: letters, digits, . _ - only")
    env = dict(cfg.proj.get("env") or {})
    for kv in args.env:
        k, eq, v = kv.partition("=")
        if not eq or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k):
            raise UsageError(f"--env {kv!r}: use NAME=VALUE")
        env[k] = v
    setup = list(cfg.proj.get("setup") or []) + list(args.setup)
    after_runs = [a.partition(":")[0] for a in args.after if not a.partition(":")[0].isdigit()]
    for a in after_runs:
        if not NAME_RE.match(a):
            raise UsageError(f"--after {a!r}: not a run name")
    local_rev = local_git_head()
    token = secrets.token_hex(8)
    deps, pins, remote_rev = [], [], None
    if args.dry_run:
        res, notes = resolve_resources(cfg, args, {})
        dep = ",".join(f"<{a}>" for a in args.after)
        notes.append("dry run: nothing was checked on the cluster (cwd, revision, upstream runs, name, kind)")
        whole = displace.whole_reasons(None, displace.request_of_submit(res, args.slurm_arg))
        if whole:
            notes.append(f"dry run: this asks for whole nodes ({'; '.join(whole)}); the real submit refuses it where the QOS "
                         "can push other people's jobs off, unless --may-displace")
    else:
        runs, extra = fetch(cfg, remote, after_runs + [name], kinds=[args.kind] if args.kind else [],
                            rev_cwd=cwd, exists_only=[name], cluster_state=True)
        res, notes = resolve_resources(cfg, args, extra["kinds"])
        dep, deps, pins = plan_chain(cfg, args.after, runs, indices)
        rev = extra["rev"]
        if rev.get("dir") == ["no"]:
            raise UsageError(f"--cwd {cwd}: no such directory on {cfg.name}")
        remote_rev = (rev.get("head") or [None])[0]
        if rev.get("dirty"):
            notes.append(f"WARNING: {cwd} on the cluster has uncommitted changes ({rev['dirty'][0].strip()} ...); "
                         "each task records the revision it ran")
        if local_rev and remote_rev and local_rev != remote_rev:
            msg = f"{cwd} on the cluster is at {remote_rev[:12]}, this folder at {local_rev[:12]}"
            if args.same_rev:
                raise UsageError(msg + " (--same-rev): pull on the cluster or push here first")
            notes.append("WARNING: " + msg + " (`git pull` there, or --same-rev to refuse)")
        elif args.same_rev and not (local_rev and remote_rev):
            raise UsageError("--same-rev: needs a git repo both here and at --cwd on the cluster")
        notes += displace.guard("\n".join(extra.get("snapshot", [])), res, args.slurm_arg,
                                min(len(indices), args.max_running or len(indices)), args.may_displace)
        if name in extra["exists"]:
            if not args.replace:
                raise UsageError(f"run {name} exists on {cfg.name}; pick another --name, or --replace (only when none of its tasks is in flight)")
            old = runs.get(name)
            if old and old.exists and old.adopted:
                raise UsageError(f"--replace {name}: it is an adopted run (jobs submitted by another tool); choose another --name")
            if old and old.exists:
                busy = [t for t in old.tasks.values() if t["state"] in IN_FLIGHT] or old.intents
                if busy:
                    raise UsageError(f"--replace {name}: it is in flight ({summary_line(old)}); `clusterq cancel {name}`, "
                                     "wait until `clusterq status` shows nothing pending or running, then replace")
    spec = {"name": name, "command": command, "cwd": cwd, "indices": indices, "items": bool(items),
            "deps": deps, "done": args.done, "reuse_done": args.reuse_done,
            "kind": args.kind, "setup": setup, "env_keys": sorted(env), "resources": res,
            "max_running": args.max_running, "mail": args.mail, "slurm_args": args.slurm_arg,
            "created": time.strftime("%Y-%m-%d %H:%M:%S"), "submitted_from": socket.gethostname(),
            "local_rev": local_rev, "remote_rev": remote_rev,
            "clusterq": version(), "cluster": cfg.name}
    files = {"indices": "\n".join(map(str, indices)), "cmd.sh": cmd_sh(name, command, setup, env),
             "job.sh": job_sh(name, cfg.root, cwd), "done": "".join(p + "\n" for p in args.done)}
    if args.reuse_done:
        files["reuse_done"] = "outputs from earlier attempts count (submit --reuse-done)"
    if items:
        files["items.txt"] = "\n".join(items)
    files["spec.json"] = json.dumps(spec, indent=1)  # written last by submit_script
    sb = sbatch_line(cfg, name, res, indices, args.max_running, dep, 1, token, args.mail, args.slurm_arg)
    for n in notes:
        warn(n)
    if args.dry_run:
        print(f"# run {name} on {cfg.name} ({cfg.host}), {len(indices)} task(s), cwd {cwd}\n# sbatch line (planned):\n{sb}")
        print(f"\n# ---- cmd.sh (environment values redacted)\n{cmd_sh(name, command, setup, env, redact=True)}", end="")
        print(f"\n# ---- job.sh\n{files['job.sh']}", end="")
        return 0
    job = run_submit(remote, submit_script(cfg, name, files, sb, 1, indices, res, token, pins, True,
                                           local_rev if args.same_rev else None, cwd, args.replace, args.may_displace), name)
    print(f"submitted {name}: job {job}, {len(indices)} task(s) on {cfg.name}" + (f", after {dep}" if dep else ""))
    print(f"  check: clusterq status {name}    follow: clusterq watch {name}    logs: clusterq logs {name}")
    return 0


def cmd_status(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    names = args.runs or list_runs(cfg, remote, active_only=not args.all)
    if not names:
        print(f"no runs under {cfg.root}/runs on {cfg.name}" + ("" if args.all else " in flight (--all lists finished ones)"))
        return 0
    runs, extra = fetch(cfg, remote, names)
    sel = [need(runs, n, cfg) for n in names]
    for r in sel:
        if r.finished() and not r.usage_recorded:
            record_usage(cfg, remote, r, extra["sa"])
    if args.runs or not args.all:       # not for every old run under --all: one accounting query each, on the login node
        look_back(cfg, remote, sel)
    cache_runs(cfg, sel)
    print(json.dumps([run_json(r) for r in sel], indent=1) if args.json else "\n".join(render(r, cfg) for r in sel))
    return verdict(sel) if args.check else 0


def look_back(cfg: Config, remote: Remote, sel: list) -> None:
    """For ended runs not asked about yet: others' jobs preempted on their nodes as their tasks started (one read for
    all of them, the answer kept locally). A failed read says so and is asked again next time."""
    ask = []
    for r in sel:
        jobs = sorted({t["job"] for t in r.tasks.values() if t["job"]}, key=int)
        starts = [s["epoch"] for s in r.subs] or [t["start"] for t in r.tasks.values() if t.get("start")]
        if r.finished() and jobs and starts and not recall_preempted(cfg, r):
            ask.append((r, jobs, min(starts)))
    if not ask:
        return
    try:
        rc, out, err = remote.run(displace.history_script([(r.name, jobs, since) for r, jobs, since in ask]))
        if rc != 0 or not out.rstrip().endswith("@@END"):
            raise Unreachable(f"exit {rc}: {err.strip()[-300:]}")
        got = displace.history_lines(out)
    except (Unreachable, ValueError) as e:
        warn(f"could not look for others' jobs preempted at these runs' starts ({e}); the states below are unaffected")
        return
    for r, jobs, _ in ask:
        r.preempted = got.get(r.name)
        write_atomic(preempted_cache(cfg, r), json.dumps({"jobs": sorted({*jobs}), "line": r.preempted}))


def list_runs(cfg: Config, remote: Remote, active_only: bool) -> list[str]:
    rc, out, err = remote.run(f'ROOT={rq(cfg.root)}\nls -1t "$ROOT/runs" 2>/dev/null; echo "@@END"\n')
    if "@@END" not in out:
        raise Unreachable(f"listing runs failed: {err.strip()[-300:]}")
    names = [n for n in out.split() if NAME_RE.match(n)]
    if not active_only:
        return names
    keep = []
    for n in names:
        try:
            if json.loads((cache_dir() / cfg.name / f"{n}.json").read_text()).get("finished"):
                continue
        except (OSError, ValueError):
            pass
        keep.append(n)
    return keep


def cmd_ls(args) -> int:
    cfg = Config(args.cluster)
    names = list_runs(cfg, Remote(cfg), active_only=False)
    for n in names:
        try:
            s = json.loads((cache_dir() / cfg.name / f"{n}.json").read_text())
            c = s["counts"]
            print(f"{n}: {', '.join(f'{c[k]} {k}' for k in ORDER if c.get(k))} (checked {s['checked']})")
        except (OSError, ValueError, KeyError):
            print(f"{n}: not checked from here yet (`clusterq status {n}`)")
    if not names:
        print(f"no runs under {cfg.root}/runs on {cfg.name}")
    return 0


def cmd_logs(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    runs, _ = fetch(cfg, remote, [args.run])
    r = need(runs, args.run, cfg)
    not_adopted(r, "show the logs of")
    if args.task is not None:
        if args.task not in r.tasks:
            raise UsageError(f"{args.run} has no task {args.task} (tasks {compress_indices(r.indices)})")
        tasks = [r.tasks[args.task]]
    elif args.failed:
        tasks = [t for t in r.tasks.values() if t["state"] in ("failed", "unresolved")][: args.max_tasks]
        if not tasks:
            print(f"{args.run}: no failed tasks ({summary_line(r)})")
            return 0
    else:
        tasks = [r.tasks[min(r.tasks)]]
    L = [f"ROOT={rq(cfg.root)}"]
    for t in tasks:
        f = f'"$ROOT/runs/{args.run}/logs/{t["job"]}_{t.get("aidx", t["index"])}.out"'
        L.append(f'echo "==> task {t["index"]} ({t["state"]}; job {t["job"]}_{t["index"]}, attempt {t["attempt"]})"; '
                 f'if [ -f {f} ]; then tail -n {int(args.lines)} {f}; else echo "(no log yet)"; fi')
    rc, out, err = remote.run("\n".join(L) + "\n")
    print(out, end="")
    if rc:
        warn(err.strip())
    return 0


def cmd_cancel(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    runs, _ = fetch(cfg, remote, [args.run])
    r = need(runs, args.run, cfg)
    not_adopted(r, "cancel")
    want = expand_indices(args.tasks) if args.tasks else r.indices
    targets = [r.tasks[i] for i in want if i in r.tasks and r.tasks[i]["state"] in IN_FLIGHT]
    if not targets:
        print(f"{args.run}: nothing pending or running to cancel ({summary_line(r)})")
        return 0
    byjob: dict[str, list[int]] = {}
    for t in targets:
        byjob.setdefault(t["job"], []).append(t["index"])
    ids = [f"{j}_[{compress_indices(ix)}]" for j, ix in byjob.items()]
    # the cancel record is written first (under the lock): Slurm's CANCELLED plus this record is the evidence
    L = [f"ROOT={rq(cfg.root)}", f'R="$ROOT/runs/{args.run}"'] + lock_lines(cfg, "$R") + [
        f'echo {shlex.quote(compress_indices([t["index"] for t in targets]))} "$(date +%s)" >> "$R/cancelled" || exit 33',
        f"scancel {' '.join(shlex.quote(i) for i in ids)} || exit 21", 'echo "@@OK"']
    rc, out, err = remote.run("\n".join(L) + "\n", mutation=True)
    if rc == 16:
        raise UsageError(err.strip())
    if rc != 0 or "@@OK" not in out:
        raise Unreachable(f"cancel of {args.run} ended unclearly (exit {rc}): {err.strip()}; `clusterq status {args.run}`")
    print(f"cancelled {len(targets)} task(s) of {args.run}: {', '.join(ids)}")
    return 0


def cmd_retry(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    name = args.run
    runs, extra = fetch(cfg, remote, [name], cluster_state=True)
    r = need(runs, name, cfg)
    not_adopted(r, "retry")
    if r.spec.get("chain"):
        raise UsageError(f"{name} belongs to chain {r.spec['chain']}: retry its stage with `clusterq chain retry "
                         f"{r.spec['chain']} {r.spec.get('stage')}` (it re-plans over fresh lanes and re-pins the chain's later tasks)")
    if r.spec.get("spec_format", 1) > SPEC_FORMAT:
        raise UsageError(f"{name} was written in spec format {r.spec['spec_format']}; this clusterq writes {SPEC_FORMAT}: upgrade")
    if r.intents:
        raise UsageError(f"{name} has a submission without a recorded job; `clusterq reconcile {name}` first")
    if args.tasks:
        want = expand_indices(args.tasks)
        bad = [i for i in want if i not in r.tasks]
        if bad:
            raise UsageError(f"{name} has no tasks {compress_indices(bad)}")
        busy = [i for i in want if r.tasks[i]["state"] in IN_FLIGHT]
        if busy:
            raise UsageError(f"{name}: tasks {compress_indices(busy)} are pending or running; cancel them first")
        held = [i for i in want if r.tasks[i]["state"] in ("done", "unresolved")]
        if held and not args.force:
            raise UsageError(f"{name}: tasks {compress_indices(held)} are done or unresolved (an unresolved task may "
                             "still be running somewhere); --force reruns them")
    else:
        want = [i for i, t in r.tasks.items() if t["state"] in ("failed", "blocked", "cancelled")]
        unres = [i for i, t in r.tasks.items() if t["state"] == "unresolved"]
        if unres:
            warn(f"{name}: tasks {compress_indices(unres)} are unresolved and left alone (`--tasks ... --force` after a look)")
    if not want:
        print(f"{name}: nothing to retry ({summary_line(r)})")
        return 0
    # chain again on the upstream runs' current attempts (re-pinned); refuses while an upstream task stays failed
    deps = r.spec.get("deps", [])
    dep, pins = "", []
    if deps:
        up_runs, _ = fetch(cfg, remote, [d["run"] for d in deps])
        dep, _, pins = plan_chain(cfg, [f"{d['run']}:{d['cond']}" for d in deps], up_runs, want)
    latest = r.latest()
    attempt = max((latest[i]["attempt"] for i in want if i in latest), default=0) + 1
    res = dict(latest[want[0]]["res"]) if want[0] in latest else dict(r.spec.get("resources", {}))
    if args.mem:
        res["mem"] = request_mem(args.mem)
    if args.time:
        res["time"] = request_time(args.time)
    if args.cpus:
        res["cpus"] = args.cpus
    token = secrets.token_hex(8)
    sb = sbatch_line(cfg, name, res, want, r.spec.get("max_running"), dep, attempt, token, r.spec.get("mail", False),
                     r.spec.get("slurm_args", []))
    allowed = args.may_displace or r.may_displace
    throttle = r.spec.get("max_running") or len(want)
    for n in displace.guard("\n".join(extra.get("snapshot", [])), res, r.spec.get("slurm_args", []), min(len(want), throttle),
                            allowed):
        warn(n)
    job = run_submit(remote, submit_script(cfg, name, {}, sb, attempt, want, res, token, pins, False, None, None, False,
                                           allowed), name)
    print(f"resubmitted {name} tasks {compress_indices(want)} as job {job} (attempt {attempt})" + (f", after {dep}" if dep else ""))
    downs = dependents(cfg, remote, name)
    if downs:
        print(f"  runs chained on {name}: {', '.join(downs)}. Their blocked tasks stay blocked: `clusterq retry <run>` "
              f"for each (now, to chain on job {job}, or later)")
    return 0


def cmd_reconcile(args) -> int:
    """Find the Slurm job of a submission whose reply was lost (its token is the job's comment)."""
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    runs, _ = fetch(cfg, remote, [args.run])
    r = need(runs, args.run, cfg)
    not_adopted(r, "reconcile")
    if not r.intents:
        print(f"{args.run}: every submission has its job recorded")
        return 0
    rc_all = 0
    for tok in r.intents:
        if args.forget == tok:
            L = [f"ROOT={rq(cfg.root)}", f'R="$ROOT/runs/{args.run}"'] + lock_lines(cfg, "$R") + [
                f'mv "$R/subs/{tok}.intent" "$R/subs/{tok}.forgotten" && echo "@@OK"']
            rc, out, err = remote.run("\n".join(L) + "\n", mutation=True)
            print(f"{args.run}: forgot submission {tok}" if "@@OK" in out else f"could not forget {tok}: {err.strip()}")
            continue
        L = [f"ROOT={rq(cfg.root)}", f'R="$ROOT/runs/{args.run}"', RECORD_SH] + lock_lines(cfg, "$R") + [
            f'read -r att idx ep off < "$R/subs/{tok}.intent"',
            f'jid=$(cat "$R/subs/{tok}.job" 2>/dev/null)',
            f'[ -n "$jid" ] || jid=$(squeue -h -u "$USER" -o "%F|%k" | grep "|cq:{tok}$" | head -n 1 | cut -d"|" -f1)',
            'if [ -z "$jid" ]; then sd=$(date -d "@$ep" +%Y-%m-%d 2>/dev/null || date -r "$ep" +%Y-%m-%d); '
            f'jid=$(sacct -n -X -P -S "$sd" --name=cq_{args.run} --format=JobID,Comment 2>/dev/null | grep "|cq:{tok}$" '
            '| head -n 1 | cut -d"|" -f1 | cut -d_ -f1); fi',
            'if [ -z "$jid" ]; then echo "@@NOTFOUND"; exit 0; fi',
            f'cq_record "$R" {tok} "$jid"', 'echo "@@JOB $jid"']
        rc, out, err = remote.run("\n".join(L) + "\n", mutation=True)
        m = re.search(r"@@JOB (\d+)", out)
        if m:
            print(f"{args.run}: submission {tok} is job {m.group(1)}; recorded")
        elif "@@NOTFOUND" in out:
            rc_all = 3
            print(f"{args.run}: submission {tok} is not in squeue or sacct (by its comment cq:{tok}). If you are sure it "
                  f"never reached Slurm (`squeue -u $USER`, `sacct --name cq_{args.run}`), `clusterq reconcile {args.run} --forget {tok}`")
        else:
            raise Unreachable(f"reconcile failed (exit {rc}): {err.strip()}")
    return rc_all


def cmd_usage(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    runs, extra = fetch(cfg, remote, [args.run])
    r = need(runs, args.run, cfg)
    u = run_usage(r, extra["sa"])
    if not u.get("tasks"):
        print(f"{args.run}: no done task with accounting data yet ({summary_line(r)})")
        return 0
    if r.finished():
        record_usage(cfg, remote, r, extra["sa"])
    s = suggest(u, cfg)
    if args.json:
        print(json.dumps(u | {"suggest": s}, indent=1))
        return 0
    print(f"{args.run}: {u['tasks']} done task(s) measured (failed tasks are not requirements and are left out)")
    if u["max_rss_mb"]:
        print(f"  memory: largest MaxRSS {fmt_mem(u['max_rss_mb'])}" + (f" of {fmt_mem(u['req_mem_mb'])} requested" if u.get("req_mem_mb") else "")
              + (f"; {u['tasks_without_maxrss']} task(s) without MaxRSS" if u["tasks_without_maxrss"] else ""))
    else:
        print("  memory: Slurm recorded no MaxRSS for these tasks (accounting off or too short to sample)")
    print(f"  time:   longest {fmt_dur(u['max_elapsed_s'])}, median {fmt_dur(u['median_elapsed_s'])}"
          + (f", limit {fmt_dur(u['timelimit_s'])}" if u.get("timelimit_s") else ""))
    if u.get("max_cpu_eff") is not None:
        print(f"  CPU:    {u['cpus']} allocated, best average use {u['max_cpu_eff'] * 100:.0f}% "
              "(an average; a lower --cpus is your call after looking at the code's threads)")
    sug = " ".join(f"--{k} {v}" for k, v in s.items() if v)
    print(f"  next submission: {sug or '(nothing measured)'}  (headroom mem x{cfg.c['headroom_mem']}, time x{cfg.c['headroom_time']})")
    if r.spec.get("kind"):
        print(f"  recorded under kind {r.spec['kind']}: `submit --kind {r.spec['kind']}` uses it" if r.finished()
              else "  (recorded under its kind once the run has finished)")
    return 0


def hc_send(addr: str, msg: str) -> str | None:
    try:
        p = subprocess.run(["hc", "send", addr, msg], capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as e:
        return str(e)
    return None if p.returncode == 0 else (p.stderr.strip() or p.stdout.strip() or f"exit {p.returncode}")


class Notifier:
    """Herdr messages, deduplicated by event key and persisted, so a restarted watch neither repeats nor loses them."""

    def __init__(self, cfg: Config, addr: str | None):
        self.addr = addr
        self.path = cache_dir() / f"{cfg.name}.notified.json"
        try:
            self.sent = set(json.loads(self.path.read_text()))
        except (OSError, ValueError):
            self.sent = set()
        self.errors: list[str] = []

    def send(self, keys: list[str], msg: str) -> None:
        print(f"[{stamp()}] {msg}", flush=True)
        new = [k for k in keys if k not in self.sent]
        if not new or not self.addr:
            return
        e = hc_send(self.addr, f"clusterq: {msg}")
        if e:
            self.errors.append(f"{stamp()} hc send {self.addr} failed: {e}")
            warn(self.errors[-1])
            return  # not marked sent: tried again at the next poll
        self.sent.update(new)
        write_atomic(self.path, json.dumps(sorted(self.sent)))


def cmd_watch(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    lo, hi = float(cfg.c["min_poll_s"]), float(cfg.c["max_poll_s"])
    if args.every is not None:
        if args.every < lo:
            raise UsageError(f"--every {args.every:g}: below the cluster's min_poll_s {lo:g} (login-node etiquette)")
        lo = args.every
    addr = args.notify or cfg.get("notify_hc")
    if addr:
        addr = addr[3:] if addr.startswith("hc:") else addr
        if not shutil.which("hc"):
            raise UsageError(f"--notify hc:{addr}: `hc` is not on PATH here; drop --notify (the status file is always written)")
    if not args.runs and not args.all_active:
        raise UsageError("name the runs to watch, or --all-active")
    note = Notifier(cfg, addr)
    status_file = Path(args.status_file).expanduser() if args.status_file else None
    t0 = time.time()
    interval, down_since, last = lo, None, {}
    names = list(args.runs)
    while True:
        try:
            if args.all_active:
                names = sorted(set(args.runs) | set(list_runs(cfg, remote, active_only=True)))
                if not names:
                    note.send([], "no runs in flight")
                    return 0
            runs, extra = fetch(cfg, remote, names)
            if down_since:
                print(f"[{stamp()}] cluster reachable again", flush=True)
            down_since = None
        except Unreachable as e:
            down_since = down_since or time.time()
            msg = f"cluster unreachable since {time.strftime('%H:%M:%S', time.localtime(down_since))}: {e}"
            write_overview(msg)
            if status_file:
                write_atomic(status_file, f"# clusterq watch\n\n**{msg}**\n\nStates below are from before.\n")
            print(f"[{stamp()}] {msg}", file=sys.stderr, flush=True)
            if args.give_up_after and time.time() - down_since > args.give_up_after:
                note.send([f"giveup:{t0}"], f"watch of {', '.join(names)} gave up: {msg}")
                return 2
            interval = min(hi, interval * 2)
            time.sleep(interval * random.uniform(0.9, 1.1))
            continue
        sel = [need(runs, n, cfg) for n in names]
        changed, news, keys = False, [], []
        for r in sel:
            c = r.counts()
            if last.get(r.name) != c:
                changed = True
                print(f"[{stamp()}] {summary_line(r)}", flush=True)
                last[r.name] = c
            bad = [t for t in r.tasks.values() if t["state"] in ("failed", "blocked", "unresolved")]
            k = [f"{r.name}:{t['index']}:{t['job']}:{t.get('restart')}:{t['state']}" for t in bad]
            fresh = [t for t, kk in zip(bad, k) if kk not in note.sent]
            if fresh:
                reasons = "; ".join(f"{t['index']} {t['state']}: {t['reason']}" for t in fresh[:5])
                news.append(f"{r.name}: {len(fresh)} task(s) failed/blocked/unresolved ({reasons}{' ...' if len(fresh) > 5 else ''})")
                keys += [kk for kk in k if kk not in note.sent]
            if r.finished() and not r.usage_recorded:
                record_usage(cfg, remote, r, extra["sa"])
        if news:
            note.send(keys, " | ".join(news) + f". `clusterq status {' '.join(names)}`")
        cache_runs(cfg, sel, note=f"watch pid {os.getpid()}")
        if status_file:
            errs = ("\n\nNotification errors:\n" + "\n".join(note.errors[-5:])) if note.errors else ""
            write_atomic(status_file, f"# clusterq watch\n\nChecked {time.strftime('%Y-%m-%d %H:%M:%S')}\n\n```\n"
                         + "\n".join(render(r, cfg, 50) for r in sel) + f"\n```{errs}\n")
        if all(r.finished() for r in sel):
            code = verdict(sel)
            head = {0: "all done", 3: "finished with failures", 6: "finished, some tasks unresolved (or an adopted job's total unknown)",
                    7: "finished; some adopted tasks only completed (exit 0, no done files to verify)"}[code]
            jobs = ",".join(sorted({t["job"] for r in sel for t in r.tasks.values()}))
            note.send([f"end:{'+'.join(names)}:{jobs}"], f"{head}: " + " | ".join(summary_line(r) for r in sel))
            return code
        if args.timeout and time.time() - t0 > args.timeout:
            print(f"[{stamp()}] watch timeout after {fmt_dur(time.time() - t0)}: "
                  + " | ".join(summary_line(r) for r in sel), flush=True)
            return 4
        # next poll: the floor after a change, doubling while nothing changes, and near the earliest expected end
        interval = lo if changed else min(hi, interval * 2)
        nxt = interval
        for r in sel:
            el = sorted(t["elapsed_s"] for t in r.tasks.values() if t["state"] == "done" and t.get("elapsed_s"))
            if el:
                typical = el[len(el) // 2]
                for t in r.tasks.values():
                    if t["state"] == "running" and t.get("start"):
                        left = t["start"] + typical - extra["now"]
                        if left > 0:
                            nxt = min(nxt, max(lo, left))
        if args.timeout:
            nxt = min(nxt, max(0.5, args.timeout - (time.time() - t0)))
        time.sleep(nxt * random.uniform(0.9, 1.1))


def cmd_adopt(args) -> int:
    cfg = Config(args.cluster)
    if not NAME_RE.match(args.name):
        raise UsageError(f"adopt name {args.name!r}: letters, digits, '.', '_', '-' (starting with a letter or digit)")
    if bool(args.job_name) == bool(args.jobs):
        raise UsageError("adopt: give --job-name GLOB or --jobs IDS (one of them)")
    if args.job_name and ("\n" in args.job_name or not args.job_name.strip()):
        raise UsageError("--job-name: one non-empty pattern on one line")
    if args.since and not SINCE_RE.match(args.since):
        raise UsageError(f"--since {args.since!r}: YYYY-MM-DD or YYYY-MM-DDTHH:MM")
    for p in args.done:
        if "\n" in p or not p.strip():
            raise UsageError(f"--done {p!r}: one non-empty pattern per --done")
        if not (p.startswith("/") or p.startswith("~/")) and not args.cwd:
            raise UsageError(f"--done {p!r} is relative: give --cwd (the cluster folder the jobs wrote it relative to), or an absolute path")
    remote = Remote(cfg)
    plans, now = adopt_select(args, cfg, remote)
    bad = [pl["name"] for pl in plans if not NAME_RE.match(pl["name"])]
    if bad:
        raise UsageError(f"cannot name runs {bad} from the job names: choose another adopt name")
    rc, out, err = remote.run(adopt_write_script(cfg, plans, args, now), mutation=True)
    refused = re.findall(r"@@REFUSE (\S+) (\w+)", out)
    if refused:
        raise UsageError("nothing adopted: " + "; ".join(
            f"{n} exists as a run clusterq submitted (choose another adopt name)" if why == "submitted"
            else f"{n} is already adopted (--replace refreshes it)" for n, why in refused))
    if rc == 16:
        raise UsageError(err.strip())
    wrote = re.findall(r"@@WROTE (\S+)", out)
    if rc != 0 or len(wrote) != len(plans):
        raise Unreachable(f"adopt ended unclearly (exit {rc}; wrote {wrote or 'nothing'}): {err.strip()[-300:]}; "
                          "`clusterq ls`, then adopt again with --replace")
    for pl in plans:
        js = sorted(pl["jobs"], key=int)
        part = [j for j in js if pl["jobs"][j]["coverage"] == "observed only"]
        print(f"adopted {pl['name']}: {len(pl['elements'])} task(s) of job(s) {','.join(js)}"
              + (f" ({pl['group']})" if pl["group"] else "")
              + (f"; jobs {','.join(part)}: observed only, total unknown (accounting lists none of their elements)" if part else ""))
    names = " ".join(pl["name"] for pl in plans)
    print(f"next: `clusterq status {names}`; `clusterq watch {names} --notify hc:<address>` in the background"
          + ("" if args.done else ". Without --done, exit 0 counts as completed, not done"))
    return 0


def cmd_lanes(args) -> int:
    """The lanes this user may use now (design.md section 3): tiers from the profile's policy and the cluster's
    evidence, and for a task shape each lane's ceiling, binding limit and submission budget; with --tasks, a placement."""
    cfg = Config(args.cluster)
    pol = Policy.from_config(cfg.c)
    if args.snapshot:
        snap = snapshot.parse(Path(args.snapshot).expanduser().read_text())
    else:
        snap = snapshot.read(Remote(cfg))
    if args.save:
        write_atomic(Path(args.save).expanduser(), snap.text)
    d = derive_lanes(snap, pol)
    when = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap.now))
    print(f"cluster {cfg.name}: snapshot {snap.id} ({when}{', from ' + args.snapshot if args.snapshot else ''}); "
          f"borrowing {'on, grace ' + format(pol.borrow_grace_s, 'g') + ' s' if pol.borrow else 'off'}")
    print("\n".join(d.ownership.lines()))
    t = TaskSpec.parse(args.for_) if args.for_ else None
    alloc = Allocator(snap)
    print("lanes (tier, partition/QOS, account):")
    for ln in d.lanes:
        row = f"  {ln.tier:<13} {ln.name:<26} account {ln.account}" + (f", exclude {ln.exclude}" if ln.exclude else "")
        if t:
            c, why = alloc.ceiling(ln, t)
            room, rwhy = alloc.submit_room(ln)
            row += f"\n      ceiling {c} ({why}); submission budget {'unlimited' if room == float('inf') else int(room)}"
            row += "" if room == float("inf") else f" ({rwhy})"
        print(row)
    if d.dropped and (args.all or not d.lanes):
        print("  not used:")
        for p, q, why in d.dropped:
            print(f"    {p}/{q}: {why}")
    elif d.dropped:
        print(f"  ({len(d.dropped)} partition/QOS pair(s) not used: --all lists them)")
    if args.tasks:
        if not t:
            raise UsageError("--tasks needs --for (the task's shape)")
        idx = list(range(args.tasks))
        check_array(idx, snap)
        use = restrict(d, args.lane) if args.lane else d.lanes
        print(f"placing {args.tasks} task(s), requeue {args.requeue}" + (" (dependent: by ceiling only)" if args.dependent else "") + ":")
        for p in Allocator(snap).place(use, t, idx, requeue=args.requeue, dependent=args.dependent, throttle=args.max_running):
            print(f"  {p.lane.name} ({p.lane.tier}): tasks {compress_indices(p.indices)}; {p.why}")
            print("      sbatch " + " ".join(sbatch_args(p.lane, t, requeue=args.requeue, grace_s=pol.borrow_grace_s)))
    return 0


def cmd_chain(args) -> int:
    """`chain submit CHAIN.json [--dry-run] [--snapshot FILE]`, `chain status NAME`, `chain reconcile NAME [--resume]`."""
    cq = api.Client(Config(args.cluster))
    if args.chain_cmd == "submit":
        try:
            spec = json.loads(Path(args.file).expanduser().read_text())
        except (OSError, ValueError) as e:
            raise UsageError(f"{args.file}: {e}") from None
        snap = cq.snapshot(args.snapshot)
        p = cq.plan(spec, snap, may_displace=args.may_displace)
        for n in p["notes"]:
            warn(f"note: {n}")
        for s in p["subs"]:
            print(f"{s['k']:>3} {s['run']}: tasks {compress_indices(s['indices'])}"
                  + (f" (array offset {s['offset']})" if s["offset"] else "") + f" on {s['lane']} ({s['tier']}); "
                  + (", ".join(_dep_text(d, p) for d in s["deps"]) or "no dependency") + f"; {s['why']}")
        if args.dry_run:
            print(f"dry run: {len(p['subs'])} submission(s) planned from snapshot {p['snapshot']}; nothing submitted")
            return 0
        jobs = cq.submit(p)
        print(f"chain {p['chain']}: {len(jobs)} submission(s): " + ", ".join(f"{k}={j}" for k, j in sorted(jobs.items())))
        print(f"next: `clusterq chain status {p['chain']}`; `clusterq watch {' '.join(p['runs'])}` in the background")
        return 0
    if args.chain_cmd == "status":
        st = cq.chain_status(args.name)
        p, state = st["plan"], st["state"]
        names = list(p["runs"])
        runs, _ = fetch(cq.cfg, cq.remote, names)
        for n in names:
            print(render(need(runs, n, cq.cfg), cq.cfg))
        missing = [k for k, v in state.items() if not v]
        half = [k for k, v in state.items() if v and not (v.get("job") and v.get("in_tsv"))]
        if missing or half:
            print(f"chain {args.name}: {len(missing)} submission(s) never made, {len(half)} not fully recorded: "
                  f"`clusterq chain reconcile {args.name} --resume`")
        return verdict([need(runs, n, cq.cfg) for n in names]) if args.check else 0
    if args.chain_cmd == "retry":
        res = {k: v for k, v in (("mem", args.mem and request_mem(args.mem)), ("time", args.time and request_time(args.time)),
                                 ("cpus", args.cpus)) if v}
        out = cq.chain_retry(args.name, args.stage, tasks=expand_indices(args.tasks) if args.tasks else None, force=args.force,
                             res=res or None, snapshot=args.snapshot, dry_run=args.dry_run, may_displace=args.may_displace)
        rp = out["plan"]
        if rp is None:
            print(f"chain {args.name} stage {args.stage}: nothing to retry")
            return 0
        print(f"retry {rp['retry']} of chain {args.name}: " + "; ".join(f"{r} tasks {compress_indices(v)}" for r, v in rp["retried"].items()))
        for s in rp["subs"]:
            print(f"{s['k']:>3} {s['run']}: tasks {compress_indices(s['indices'])} attempt {s['attempt']}"
                  + (f" (array offset {s['offset']})" if s["offset"] else "") + f" on {s['lane']} ({s['tier']}); "
                  + (", ".join(_dep_text(d, rp) for d in s["deps"]) or "no dependency") + f"; {s['why']}")
        for x in rp["repins"]:
            print(f"    re-pin {x['run']} job {x['job']} (pending tasks {compress_indices(x['indices'])}): "
                  + ", ".join(_dep_text(d, rp) for d in x["deps"]))
        for n in rp["notes"]:
            print(f"  note: {n}")
        if args.dry_run:
            print(f"dry run: {len(rp['subs'])} submission(s), {len(rp['repins'])} re-pin(s) planned; nothing submitted")
            return 0
        print("submitted: " + ", ".join(f"{k}={j}" for k, j in sorted(out["jobs"].items())))
        for ln in out["repins"]:
            print(f"  {ln}")
        bad = [ln for ln in out["repins"] if ln.startswith("REPINFAIL")]
        return 4 if bad else 0
    out = cq.reconcile(args.name, resume=args.resume, forget=args.forget)
    print(f"chain {args.name}: {len(out['known'])} submission(s) recorded, {len(out['unsubmitted'])} never made, "
          f"{len(out['ambiguous'])} ambiguous" + (f": {out['ambiguous']}" if out["ambiguous"] else ""))
    if out["submitted"]:
        print("resumed: " + ", ".join(f"{k}={j}" for k, j in sorted(out["submitted"].items())))
    elif out["unsubmitted"] and not args.resume:
        print(f"`clusterq chain reconcile {args.name} --resume` submits the rest")
    return 3 if out["ambiguous"] else 0


def _dep_text(d: dict, p: dict) -> str:
    if "ext" in d:
        return f"{d['kind']}:{d['ext']} (external, rechecked at submission)"
    if "prior" in d:
        return f"{d['kind']}:{d['prior']}" + (f"_{d['phys']}" if "phys" in d else "") + " (earlier job, while it runs)"
    return f"{d['kind']}:<{d['sub']}>" + (f"_{d['phys']}" if "phys" in d else "")


def cmd_init(args) -> int:
    dst = config_dir() / "config.toml"
    if dst.exists() and not args.force:
        raise UsageError(f"{dst} exists; --force overwrites it")
    src = Path(args.profile)
    if not src.is_file():
        src = profiles_dir() / f"{args.profile}.toml"
    if not src.is_file():
        avail = ", ".join(sorted(str(p.relative_to(profiles_dir()).with_suffix("")) for p in profiles_dir().rglob("*.toml"))) or "none"
        raise UsageError(f"no profile {args.profile!r} (built in: {avail}; or give a path)")
    load_toml(src)
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)
    print(f"wrote {dst} from {src}\nnext: check `host` there (your ssh alias for the cluster), set mail_user for --mail, "
          "then run `clusterq doctor`")
    if looks_like_slurm_node():
        warn("note: this machine looks like a Slurm cluster node. clusterq normally runs on your own machine (host = your ssh "
             "alias for the cluster); on a node set `host = \"local\"` in the config you just wrote")
    return 0


def cmd_doctor(args) -> int:
    cfg = Config(args.cluster)
    remote = Remote(cfg)
    print(f"cluster {cfg.name}: host {cfg.host}, root {cfg.root}" + (f", project config {cfg.project_path}" if cfg.project_path else ""))
    script = f"""ROOT={rq(cfg.root)}
for t in sbatch squeue sacct scancel sinfo sacctmgr git; do if command -v $t >/dev/null; then echo "tool $t ok"; else echo "tool $t MISSING"; fi; done
mkdir -p "$ROOT/runs" && f="$ROOT/.doctor.$$" && echo x > "$f" && rm -f "$f" && echo "root ok (writable)" || echo "root NOT WRITABLE"
p=$(stat -c %a "$ROOT" 2>/dev/null || stat -f %Lp "$ROOT"); echo "rootmode $p"
sinfo -h -o '%P' 2>/dev/null | sed 's/^/part /'
sacct -n -X -P -S now --format=JobID >/dev/null 2>&1 && echo "sacct ok" || echo "sacct FAILED (no accounting: states after a job ends cannot be read)"
echo "@@QOS"; sacctmgr -nP show qos format=Name,Preempt,PreemptMode,MaxTRESPU,MaxJobsPU,MaxSubmitPU 2>/dev/null
echo "@@ASSOC"; sacctmgr -nP show assoc user="$USER" format=Cluster,Account,Partition,QOS 2>/dev/null
echo "@@END"
"""
    t = time.time()
    rc, out, err = remote.run(script)
    if "@@END" not in out:
        raise Unreachable(f"doctor script failed (exit {rc}): {err.strip()[-300:]}")
    print(f"  ssh: ok ({time.time() - t:.1f} s{', BatchMode: keys only' if cfg.host != 'local' else ', local'})")
    problems = 0
    out, _, acct = out.partition("@@QOS")
    qos_text, _, assoc_text = acct.partition("@@ASSOC")
    parts = {ln.split()[1].rstrip("*") for ln in out.splitlines() if ln.startswith("part ") and len(ln.split()) > 1}
    for ln in out.splitlines():
        if ln.startswith(("tool ", "root ", "sacct ")):
            print("  " + ln)
            problems += any(w in ln for w in ("MISSING", "NOT", "FAILED"))
        if ln.startswith("rootmode ") and ln.split()[1][-2:] not in ("00", "0", "") and ln.split()[1][-1] in "2367":
            print(f"  root is writable by others (mode {ln.split()[1]}): keep it private (chmod go-w)")
            problems += 1
    for p in cfg.c.get("partitions") or {}:
        ok = p in parts
        print(f"  partition {p}: {'ok' if ok else 'NOT FOUND in sinfo'}")
        problems += not ok
    try:
        own = ownership(parse_assoc(assoc_text.replace("@@END", "")), parse_qos(qos_text), Policy.from_config(cfg.c))
        print("\n".join("  " + ln for ln in own.lines()))
        print(f"  borrowing: {'on (lanes.borrow = true)' if Policy.from_config(cfg.c).borrow else 'off'}")
    except UsageError as e:
        print(f"  lanes: {e}")
        problems += 1
    if not cfg.get("mail_user"):
        print("  mail: no mail_user (only needed for submit --mail)")
    print("all checks passed" if not problems else f"{problems} problem(s)")
    return 0 if not problems else 2


# ------------------------------------------------------------------ main
def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="clusterq", description=__doc__.split("\n\n")[0],
                                 formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog="Exit codes: 0 ok; 1 usage or state error; 2 cluster unreachable or answer lost; "
                                        "3 failed (status --check, watch);\n4 watch timeout; 5 in flight; 6 unresolved; "
                                        "7 adopted tasks only completed;\n8 no clusterq config on this machine "
                                        "(nothing was asked of Slurm: says nothing about any job).")
    ap.add_argument("--cluster", help="a cluster of the config (default: the project's, then default_cluster)")
    ap.add_argument("--version", action="version", version=f"clusterq {version()}")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("init", help="write ~/.config/clusterq/config.toml from a profile")
    p.add_argument("--profile", default="elsc", help="a built-in profile name or a path (default elsc)")
    p.add_argument("--force", action="store_true")
    p.set_defaults(fn=cmd_init)

    p = sub.add_parser("doctor", help="check ssh, Slurm tools, the root folder and partitions")
    p.set_defaults(fn=cmd_doctor)

    p = sub.add_parser("submit", help="submit a command or an array", formatter_class=argparse.RawDescriptionHelpFormatter,
                       epilog="Placeholders: {task} -> $CLUSTERQ_TASK, {item} -> the task's --each line.\n"
                              "Example: clusterq submit --name train --each runs.txt --mem 8G --time 2h "
                              "--done 'out/{task}/result.json' -- python train.py {item}")
    p.add_argument("--name")
    p.add_argument("--cwd", help="working directory on the cluster (~/ allowed)")
    p.add_argument("-p", "--partition")
    p.add_argument("--qos")
    p.add_argument("--exclude", help="nodes to avoid (default: the partition's in the profile; '' for none)")
    p.add_argument("-c", "--cpus", type=int)
    p.add_argument("--mem")
    p.add_argument("-t", "--time")
    p.add_argument("--gpus", type=int)
    p.add_argument("--array", help="indices: 0-9, 1,3,5-7, 0-20:5")
    p.add_argument("--each", help="a local file: one task per non-empty line ($CLUSTERQ_ITEM, {item})")
    p.add_argument("--max-running", type=int, help="at most K tasks at once (%%K); be fair on a shared cluster")
    p.add_argument("--after", action="append", default=[], help="RUN[:ok|each|any] or a Slurm job id; repeatable")
    p.add_argument("--done", action="append", default=[],
                   help="a file each task must leave (regular, non-empty, written by this attempt; {task}, {item}, globs); repeatable")
    p.add_argument("--reuse-done", action="store_true", help="done files from earlier attempts count (resume)")
    p.add_argument("--requeue", choices=["never", "restart", "resumable"], default="never",
                   help="may Slurm requeue a task (preemption, node failure)? never (default: --no-requeue) unless the command "
                        "restarts or resumes correctly (--requeue)")
    p.add_argument("--kind", help="resource kind: measured values of earlier runs set --mem/--time when not given")
    p.add_argument("--setup", action="append", default=[], help="a shell line run before the command; repeatable")
    p.add_argument("--env", action="append", default=[], help="NAME=VALUE for the command; repeatable")
    p.add_argument("--mail", action="store_true", help="Slurm mail at END and FAIL to mail_user")
    p.add_argument("--slurm-arg", action="append", default=[], help="passed to sbatch as is; repeatable")
    p.add_argument("--same-rev", action="store_true", help="refuse unless the cluster's --cwd is at this folder's git HEAD")
    p.add_argument("--replace", action="store_true", help="replace an existing run that has nothing in flight")
    p.add_argument("--may-displace", action="store_true",
                   help="allow a whole-node request (--exclusive, memory 0) under a QOS that pushes other people's running "
                        "jobs off their nodes; recorded with the run")
    p.add_argument("--dry-run", action="store_true", help="print the planned scripts and sbatch line; no ssh")
    p.add_argument("--cmd", dest="cmd_str", help="the command as one shell string")
    p.add_argument("command", nargs=argparse.REMAINDER)
    p.set_defaults(fn=cmd_submit)

    p = sub.add_parser("status", help="per-run counts and failed tasks")
    p.add_argument("runs", nargs="*")
    p.add_argument("--all", action="store_true", help="with no runs named: also finished ones")
    p.add_argument("--json", action="store_true")
    p.add_argument("--check", action="store_true", help="exit 0 all done, 3 failures, 5 in flight, 6 unresolved (8: no config on this machine)")
    p.set_defaults(fn=cmd_status)

    p = sub.add_parser("watch", help="poll until every run has finished; status file and Herdr messages")
    p.add_argument("runs", nargs="*")
    p.add_argument("--all-active", action="store_true", help="every run in flight (one watcher for all)")
    p.add_argument("--notify", help="hc:ADDRESS (Herdr)")
    p.add_argument("--status-file", help="also write the status here")
    p.add_argument("--every", type=float, help="seconds between polls at least (not below min_poll_s)")
    p.add_argument("--timeout", type=float, help="stop after this many seconds (exit 4)")
    p.add_argument("--give-up-after", type=float, help="exit 2 when unreachable this many seconds")
    p.set_defaults(fn=cmd_watch)

    p = sub.add_parser("logs", help="tail of a task's log")
    p.add_argument("run")
    p.add_argument("--task", type=int)
    p.add_argument("--failed", action="store_true")
    p.add_argument("--lines", type=int, default=40)
    p.add_argument("--max-tasks", type=int, default=5)
    p.set_defaults(fn=cmd_logs)

    p = sub.add_parser("retry", help="resubmit failed, blocked and cancelled tasks as a new attempt")
    p.add_argument("run")
    p.add_argument("--tasks", help="these indices instead")
    p.add_argument("--mem")
    p.add_argument("-t", "--time")
    p.add_argument("-c", "--cpus", type=int)
    p.add_argument("--force", action="store_true", help="allow rerunning done or unresolved tasks named in --tasks")
    p.add_argument("--may-displace", action="store_true",
                   help="as for submit (a run submitted with it keeps it)")
    p.set_defaults(fn=cmd_retry)

    p = sub.add_parser("cancel", help="cancel a run's pending and running tasks")
    p.add_argument("run")
    p.add_argument("--tasks")
    p.set_defaults(fn=cmd_cancel)

    p = sub.add_parser("reconcile", help="find the job of a submission whose reply was lost")
    p.add_argument("run")
    p.add_argument("--forget", metavar="TOKEN", help="drop a submission that never reached Slurm")
    p.set_defaults(fn=cmd_reconcile)

    p = sub.add_parser("usage", help="measured values and the suggested request")
    p.add_argument("run")
    p.add_argument("--json", action="store_true")
    p.set_defaults(fn=cmd_usage)

    p = sub.add_parser("adopt", help="follow jobs another tool submitted (counts, watch); never changes them",
                       epilog="Example: clusterq adopt sweep1 --job-name 'sweep1_*' --group-by name --since 2026-12-16 "
                              "--cwd '~/code/my-project' --done 'out/{task}.json'")
    p.add_argument("name", help="the run name (with --group-by name: the prefix of one run per Slurm job name)")
    p.add_argument("--job-name", help="a pattern for your jobs' Slurm names (bash glob: *, ?, [...])")
    p.add_argument("--jobs", help="array job ids, comma-separated; JOB_[a-b] or JOB_I fixes the expected elements exactly")
    p.add_argument("--group-by", choices=["name"], help="one run per Slurm job name (e.g. per pipeline stage)")
    p.add_argument("--since", help="also jobs that already ended, from accounting since YYYY-MM-DD[THH:MM]")
    p.add_argument("--done", action="append", default=[],
                   help="a file each element must leave (regular, non-empty, modified after the element started; {task} = "
                        "array index, {job} = array job id, globs); repeatable. Without it exit 0 counts as completed, not done")
    p.add_argument("--cwd", help="the cluster folder relative --done patterns are read from (~/ allowed)")
    p.add_argument("--replace", action="store_true", help="refresh an adopted run (new jobs, other patterns)")
    p.set_defaults(fn=cmd_adopt)

    p = sub.add_parser("lanes", help="the lanes (partition/QOS) you may use now, their tiers and limits; a placement",
                       epilog="Example: clusterq lanes --for 'cpus=8 mem=48G gres=gpu:rtxpro6000:1 time=4h' --tasks 8 --requeue resumable")
    p.add_argument("--for", dest="for_", help="the task's shape: cpus=N mem=SIZE time=DURATION [gres=gpu[:TYPE]:N] [constraint=F]")
    p.add_argument("--tasks", type=int, help="also place this many tasks (indices 0..N-1), as a submission would")
    p.add_argument("--requeue", choices=["never", "restart", "resumable"], default="never",
                   help="the executable's requeue declaration: killable and borrowed lanes need restart or resumable")
    p.add_argument("--lane", action="append", default=[], help="only these lanes (partition/qos); repeatable")
    p.add_argument("--dependent", action="store_true", help="the tasks wait on a dependency: placed by ceiling only")
    p.add_argument("--max-running", type=int, help="the throttle: only this many may start now")
    p.add_argument("--all", action="store_true", help="also list partition/QOS pairs not used, with why")
    p.add_argument("--snapshot", help="read the cluster's state from this saved file instead of the cluster")
    p.add_argument("--save", help="save the cluster's state read now to this file (for --snapshot later)")
    p.set_defaults(fn=cmd_lanes)

    p = sub.add_parser("chain", help="submit a chain of stage instances from CHAIN.json; its status; reconcile and resume it")
    cs = p.add_subparsers(dest="chain_cmd", required=True)
    q = cs.add_parser("submit", help="plan CHAIN.json over the lanes and submit it in one locked call")
    q.add_argument("file")
    q.add_argument("--dry-run", action="store_true", help="plan and print; submit nothing")
    q.add_argument("--snapshot", help="place from this saved cluster state (`clusterq lanes --save`) instead of reading it")
    q.add_argument("--may-displace", action="store_true",
                   help="allow a whole-node request (--exclusive, memory 0) under a QOS that pushes other people's running "
                        "jobs off their nodes; recorded with the run")
    q = cs.add_parser("status", help="the chain's runs and its journal")
    q.add_argument("name")
    q.add_argument("--check", action="store_true", help="exit codes as status --check")
    q = cs.add_parser("reconcile", help="record what reached Slurm after an interruption; --resume submits the rest")
    q.add_argument("name")
    q.add_argument("--resume", action="store_true")
    q.add_argument("--forget", metavar="TOKEN", help="drop a submission that never reached Slurm")
    q = cs.add_parser("retry", help="plan a stage's failed tasks (and the later tasks that ended with them) again over fresh "
                                    "lanes; re-pin the later tasks still pending on them")
    q.add_argument("name")
    q.add_argument("stage", help="the stage's key in the chain")
    q.add_argument("--tasks", help="these tasks only (e.g. 3,5-7); default: its failed, blocked and cancelled tasks")
    q.add_argument("--force", action="store_true", help="with --tasks: also rerun done or unresolved tasks")
    q.add_argument("--mem", help="a new memory request for the retried tasks")
    q.add_argument("--time", help="a new time limit for the retried tasks")
    q.add_argument("--cpus", type=int, help="a new CPU count for the retried tasks")
    q.add_argument("--dry-run", action="store_true", help="plan and print; submit nothing")
    q.add_argument("--snapshot", help="place from this saved cluster state instead of reading it")
    q.add_argument("--may-displace", action="store_true", help="as for submit (a run submitted with it keeps it)")
    p.set_defaults(fn=cmd_chain)

    p = sub.add_parser("ls", help="runs under the root")
    p.set_defaults(fn=cmd_ls)

    args = ap.parse_args(argv)
    try:
        return args.fn(args)
    except NotConfigured as e:
        warn(str(e))
        return 8
    except UsageError as e:
        warn(str(e))
        return 1
    except Unreachable as e:
        warn(str(e))
        return 2


if __name__ == "__main__":
    sys.exit(main())
