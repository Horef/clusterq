"""Chains: clusterq 0.1's --after (pins to concrete upstream jobs) and chains of stage instances planned onto physical
submissions with a journal (docs/design.md sections 2.3, 5.4)."""

from __future__ import annotations

import json as _json
import re as _re
import secrets as _secrets
import shlex as _shlex
import time as _time
from dataclasses import asdict as _asdict

from .common import (
    IN_FLIGHT,
    NAME_RE,
    PLAN_FORMAT,
    SPEC_FORMAT,
    WRAPPER_CONTRACT,
    Unreachable,
    UsageError,
    compress_indices,
    dep_string,
    expand_indices,
    version,
)
from .config import Config
from .displace import guard_chain
from .lanes import Allocator, Lane, Policy, TaskSpec, restrict, sbatch_args
from .lanes import derive as derive_lanes
from .scripts import RECORD_SH, cmd_sh, job_sh
from .state import Run, need, summary_line
from .transport import Remote, heredoc, rq


# ------------------------------------------------------------------ chains
def plan_chain(cfg: Config, after: list[str], runs: dict[str, Run], indices: list[int],
               for_retry: bool = False) -> tuple[str, list[dict], list[tuple]]:
    """--after values -> (Slurm dependency, deps [{cond, run}], pins [(cond, up, index, job)]).
    Each upstream index is pinned to its latest job; Slurm waits on the pinned jobs still in flight: afterok on a job
    only when every index of it is pinned to it (an older job with a retried failure would never satisfy afterok),
    aftercorr for :each on one array that covers our indices, else afterany; the wrapper's gate checks the pins."""
    groups: dict[str, list[str]] = {}
    deps, pins = [], []
    for a in after:
        name, _, cond = a.partition(":")
        cond = cond or "ok"
        if cond not in ("ok", "each", "any"):
            raise UsageError(f"--after {a}: the condition is ok, each or any")
        if name.isdigit():
            groups.setdefault({"ok": "afterok", "each": "aftercorr", "any": "afterany"}[cond], []).append(name)
            continue
        up = need(runs, name, cfg)
        if up.adopted:
            raise UsageError(f"--after {a}: {name} is adopted (no records to pin to); chain on its Slurm job ids instead "
                             f"(--after JOBID, :ok -> afterok): {','.join(sorted(up.spec.get('jobs', {}), key=int))}")
        deps.append({"cond": cond, "run": name})
        rel = [i for i in indices] if cond == "each" else up.indices
        if cond == "each":
            missing = sorted(set(indices) - set(up.indices))
            if missing:
                raise UsageError(f"--after {name}:each: tasks {compress_indices(missing)} have no task of the same index in {name}")
        if up.intents:
            raise UsageError(f"--after {name}: it has a submission without a recorded job; `clusterq reconcile {name}` first")
        bad = [i for i in rel if up.tasks[i]["state"] in ("failed", "blocked", "cancelled", "unresolved")]
        if bad and cond != "any":
            raise UsageError(f"--after {name}: its tasks {compress_indices(bad)} are not done and will not be "
                             f"({summary_line(up)}); `clusterq retry {name}` first")
        latest = up.latest()
        pinned: dict[str, list[int]] = {}
        for i in rel:
            pins.append((cond, name, i, latest[i]["job"]))
            pinned.setdefault(latest[i]["job"], []).append(i)
        flying = [j for j in pinned if any(up.tasks[i]["state"] in IN_FLIGHT for i in pinned[j])]
        for j in flying:
            job_idx = set(next(s["indices"] for s in up.subs if s["job"] == j))
            own = all(latest[i]["job"] == j for i in job_idx)
            if cond == "ok" and own:
                groups.setdefault("afterok", []).append(j)
            elif cond == "each" and own and len(flying) == 1 and set(indices) <= job_idx:
                groups.setdefault("aftercorr", []).append(j)
            else:
                groups.setdefault("afterany", []).append(j)
    return dep_string(groups), deps, pins


def dependents(cfg: Config, remote: Remote, name: str) -> list[str]:
    rc, out, _ = remote.run(f'ROOT={rq(cfg.root)}\nfor f in "$ROOT"/runs/*/spec.json; do '
                            f'grep -q \'"run": "{name}"\' "$f" 2>/dev/null && basename "$(dirname "$f")"; done; true\n')
    return sorted(n for n in out.split() if NAME_RE.match(n) and n != name)


# ================================================================== chains of stage instances (docs/design.md 2.3, 5.4)
# A chain file (CHAIN.json, chain_format 1) names stage instances; the planner turns them into physical submissions:
# each instance is one clusterq run; its tasks are split by the tuple of parent submissions they depend on, by lane and
# by array-size chunk (a chunk whose indices exceed MaxArraySize gets an offset: Slurm's index = logical - offset).
# Every edge gets a physical target: aftercorr only when child and parent share the physical index, otherwise
# afterok/afterany on the parent element J_t (or the whole parent array for `all`). The plan is pure data; the
# submission is one locked script that rechecks what the plan relied on, then writes intent, pins, sbatch, record
# per submission in topological order. An interruption is reconciled from the run folders (`chain reconcile`).

CHAIN_FORMAT = 1
KEY_RE = _re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,59}$")
STAGE_KEYS = {"key", "indices", "cmd", "receipt", "resources", "lanes", "requeue", "max_running", "after", "env", "setup"}
EDGE_KINDS = {("ok", "all"), ("ok", "each"), ("ok", "task"), ("any", "all"), ("any", "each"), ("any", "task")}


def _indices(v, where: str) -> list[int]:
    if isinstance(v, str):
        return expand_indices(v)
    if isinstance(v, list) and v and all(isinstance(i, int) and i >= 0 for i in v) and len(set(v)) == len(v):
        return sorted(v)
    raise UsageError(f"{where}.indices: a non-empty list of distinct non-negative integers, or a range like '0-9'")


def _edge(e, where: str, stages: dict) -> dict:
    """{"stage": K, "cond": ok|any, "map": all|each|task:N} or {"job": "J" | "J_t", "cond": ok|any}."""
    if not isinstance(e, dict):
        raise UsageError(f"{where}: an edge is an object")
    cond = e.get("cond", "ok")
    if cond not in ("ok", "any"):
        raise UsageError(f"{where}.cond {cond!r}: ok or any")
    if "job" in e:
        if set(e) - {"job", "cond"} or not _re.fullmatch(r"\d+(_\d+)?", str(e["job"])):
            raise UsageError(f"{where}: an external edge is {{\"job\": \"J\" or \"J_t\", \"cond\": ok|any}}")
        return {"ext": str(e["job"]), "cond": cond}
    if set(e) - {"stage", "cond", "map"} or e.get("stage") not in stages:
        raise UsageError(f"{where}: {{\"stage\": <an earlier stage's key>, \"cond\": ok|any, \"map\": all|each|task:N}} "
                         f"(stage {e.get('stage')!r} is not defined before it)")
    m = str(e.get("map", "all"))
    task = None
    if m.startswith("task:"):
        if not m[5:].isdigit():
            raise UsageError(f"{where}.map {m!r}: task:N with N a task of {e['stage']}")
        task, m = int(m[5:]), "task"
        if task not in stages[e["stage"]]["indices"]:
            raise UsageError(f"{where}: {e['stage']} has no task {task}")
    if (cond, m) not in EDGE_KINDS:
        raise UsageError(f"{where}.map {m!r}: all, each or task:N")
    return {"stage": e["stage"], "cond": cond, "map": m, "task": task}


def load_chain(d: dict) -> dict:
    """Check a chain file (fail loudly, naming the key) and return it normalized; stages must come after their parents."""
    if not isinstance(d, dict) or d.get("chain_format") != CHAIN_FORMAT:
        raise UsageError(f"chain file: chain_format {d.get('chain_format') if isinstance(d, dict) else None!r}; this clusterq reads {CHAIN_FORMAT}")
    bad = set(d) - {"chain_format", "name", "cwd", "setup", "env", "stages"}
    if bad:
        raise UsageError(f"chain file: unknown keys {sorted(bad)}")
    if not NAME_RE.match(str(d.get("name", ""))) or "." in str(d.get("name")):
        raise UsageError("chain name: letters, digits, '_' and '-' (it prefixes the run names)")
    if not d.get("cwd"):
        raise UsageError("chain cwd: the working directory on the cluster (~/ allowed)")
    stages: dict = {}
    for k, s in enumerate(d.get("stages") or []):
        w = f"stages[{k}]"
        if not isinstance(s, dict) or set(s) - STAGE_KEYS:
            raise UsageError(f"{w}: unknown keys {sorted(set(s) - STAGE_KEYS) if isinstance(s, dict) else s!r}")
        key = s.get("key")
        if not KEY_RE.match(str(key)) or key in stages:
            raise UsageError(f"{w}.key {key!r}: unique, letters, digits, '_' or '-' (at most 60)")
        w = f"stage {key}"
        for req in ("cmd", "receipt", "resources", "requeue"):
            if req not in s:
                raise UsageError(f"{w}: {req} is required (receipt: the per-execution file the command writes, with "
                                 "{task} and {restart}; requeue: never, restart or resumable)")
        if "{task}" not in s["receipt"] or "{restart}" not in s["receipt"]:
            raise UsageError(f"{w}.receipt {s['receipt']!r}: must hold {{task}} and {{restart}}: one receipt per execution")
        if s["requeue"] not in ("never", "restart", "resumable"):
            raise UsageError(f"{w}.requeue {s['requeue']!r}: never, restart or resumable (no default)")
        r = s["resources"]
        if not isinstance(r, dict) or set(r) - {"cpus", "mem", "time", "gres", "constraint"} or not {"cpus", "mem", "time"} <= set(r):
            raise UsageError(f"{w}.resources: cpus, mem, time (required), gres, constraint")
        spec = " ".join(f"{a}={b}" for a, b in r.items())
        st = {"key": key, "indices": _indices(s.get("indices"), w), "cmd": s["cmd"], "receipt": s["receipt"],
              "resources": dict(r), "task": TaskSpec.parse(spec), "lanes": s.get("lanes", "auto"), "requeue": s["requeue"],
              "max_running": s.get("max_running"), "env": {**(d.get("env") or {}), **(s.get("env") or {})},
              "setup": list(s.get("setup", d.get("setup") or []))}
        if st["lanes"] != "auto" and not (isinstance(st["lanes"], list) and st["lanes"]):
            raise UsageError(f"{w}.lanes: \"auto\" or a list of partition/qos names (`clusterq lanes` lists them)")
        st["after"] = [_edge(e, f"{w}.after[{i}]", stages) for i, e in enumerate(s.get("after") or [])]
        for e in st["after"]:
            if e.get("map") == "each":
                miss = sorted(set(st["indices"]) - set(stages[e["stage"]]["indices"]))
                if miss:
                    raise UsageError(f"{w}: map each on {e['stage']}, which has no task {compress_indices(miss)}")
        stages[key] = st
    if not stages:
        raise UsageError("chain file: no stages")
    return {"name": d["name"], "cwd": d["cwd"], "stages": stages}


def _chunks(idx: list[int], m: int | None) -> list[tuple[list[int], int]]:
    """Indices -> [(chunk, offset)]: each chunk fits one array (fewer than m tasks, physical index = logical - offset < m)."""
    if m is None or not idx or max(idx) < m:
        return [(idx, 0)]
    out, cur = [], []
    for i in idx:
        if cur and (i - cur[0] >= m):
            out.append(cur)
            cur = []
        cur.append(i)
    out.append(cur)
    return [(c, 0 if max(c) < m else c[0]) for c in out]


def plan(cfg: Config, chain: dict, snap, *, plan_max_age_s: float, may_displace: bool = False) -> dict:
    """The physical plan of `chain` against one snapshot (pure). Placement over lanes with one Allocator, so the
    submission budgets are checked for the whole chain before anything is submitted (Astra 7)."""
    pol = Policy.from_config(cfg.c)
    derived = derive_lanes(snap, pol)
    alloc = Allocator(snap)
    subs: list[dict] = []
    held: dict[str, dict[int, int]] = {}          # stage -> logical index -> sub number
    runs: dict = {}
    for key, st in chain["stages"].items():
        run = f"{chain['name']}.{key}"
        if st["lanes"] == "auto":
            lanes = derived.lanes
        elif all(isinstance(x, Lane) for x in st["lanes"]):          # a caller's own resolved lanes (an API user's legacy list)
            lanes = list(st["lanes"])
        else:
            lanes = restrict(derived, st["lanes"])
        # signature of each task: the parent submissions (and physical elements) it depends on
        def sig(i, st=st):
            parts = []
            for e in st["after"]:
                if "ext" in e:
                    parts.append(("ext", e["ext"]))
                elif e["map"] == "each":
                    parts.append(("sub", held[e["stage"]][i]))
                elif e["map"] == "task":
                    parts.append(("sub", held[e["stage"]][e["task"]]))
                else:
                    parts.append(("all", e["stage"]))
            return tuple(parts)
        groups: dict = {}
        for i in st["indices"]:
            groups.setdefault(sig(i), []).append(i)
        mine = []
        for g in groups.values():
            for p in alloc.place(lanes, st["task"], g, requeue=st["requeue"], dependent=bool(st["after"])):
                for chunk, off in _chunks(p.indices, snap.max_array_size):
                    mine.append({"k": len(subs) + len(mine), "run": run, "stage": key, "indices": chunk, "offset": off,
                                 "lane": p.lane.name, "tier": p.lane.tier, "why": p.why, "lane_fields": _asdict(p.lane),
                                 "sbatch": sbatch_args(p.lane, st["task"], requeue=st["requeue"], grace_s=pol.borrow_grace_s)})
        if st["max_running"]:
            if st["max_running"] < len(mine):
                raise UsageError(f"stage {key}: max_running {st['max_running']} is below its {len(mine)} physical submissions "
                                 "(lanes and splits); raise it or restrict the lanes, so splitting does not multiply concurrency")
            share = [max(1, st["max_running"] * len(s["indices"]) // len(st["indices"])) for s in mine]
            while sum(share) > st["max_running"]:
                share[share.index(max(share))] -= 1
            for s, n in zip(mine, share):
                s["throttle"] = n
        held[key] = {i: s["k"] for s in mine for i in s["indices"]}
        for s in mine:
            deps, pins = [], []
            for e in st["after"]:
                kind = "afterok" if e["cond"] == "ok" else "afterany"
                if "ext" in e:
                    deps.append({"kind": kind, "ext": e["ext"], "cond": e["cond"]})
                    continue
                subs_by_k = {x["k"]: x for x in subs}
                up_run = f"{chain['name']}.{e['stage']}"
                if e["map"] == "each":
                    parents = sorted({held[e["stage"]][i] for i in s["indices"]})
                    assert len(parents) == 1, "the signature groups each child submission under one parent per edge"
                    par = subs_by_k[parents[0]]
                    if e["cond"] == "ok" and par["offset"] == s["offset"]:
                        deps.append({"kind": "aftercorr", "sub": par["k"]})
                    else:
                        deps += [{"kind": kind, "sub": par["k"], "phys": i - par["offset"]} for i in s["indices"]]
                    if e["cond"] == "ok":
                        pins += [["each", up_run, i, par["k"]] for i in s["indices"]]
                elif e["map"] == "task":
                    par = subs_by_k[held[e["stage"]][e["task"]]]
                    deps.append({"kind": kind, "sub": par["k"], "phys": e["task"] - par["offset"]})
                    if e["cond"] == "ok":
                        pins.append(["ok", up_run, e["task"], par["k"]])
                else:
                    for par_k in sorted(set(held[e["stage"]].values())):
                        deps.append({"kind": kind, "sub": par_k})
                    if e["cond"] == "ok":
                        pins += [["ok", up_run, i, k] for i, k in sorted(held[e["stage"]].items())]
            s["deps"], s["pins"] = deps, pins
        subs += mine
        runs[run] = {"stage": key, "indices": st["indices"], "cmd": st["cmd"], "receipt": st["receipt"], "requeue": st["requeue"],
                     "resources": st["resources"], "env": st["env"], "setup": st["setup"], "max_running": st["max_running"],
                     "after": st["after"], "lanes": _lanes_record(st["lanes"])}
    notes = guard_chain(snap, chain["name"], subs, {r: v["resources"] for r, v in runs.items()}, may_displace)
    for s in subs:
        s["token"] = _secrets.token_hex(8)
    return {"notes": notes, "plan_format": PLAN_FORMAT, "chain": chain["name"], "cwd": chain["cwd"], "cluster": cfg.name,
            "created": _time.strftime("%Y-%m-%d %H:%M:%S"), "clusterq": version(), "snapshot": snap.id,
            "snapshot_now": snap.now, "plan_max_age_s": plan_max_age_s, "runs": runs, "subs": subs}


# ------------------------------------------------------------------ the submission script
CHAIN_FUNCS = r"""cq_locks=""
trap 'for l in $cq_locks; do rm -rf "$l"; done' EXIT
cq_lock() {   # a dir lock; a crashed holder's (same host, process gone, or older than the stale bound) is taken over
  if ! mkdir "$1" 2>/dev/null; then
    read -r oh op t < "$1/owner" 2>/dev/null || t=""
    dead=0; [ "$oh" = "$(hostname)" ] && [ -n "$op" ] && ! kill -0 "$op" 2>/dev/null && dead=1
    if [ "$dead" = 1 ] || { [ -n "$t" ] && [ $(( $(date +%s) - t )) -gt @STALE@ ]; }; then rm -rf "$1"; mkdir "$1" || exit 16
    else echo "locked: $1 (by $(cat "$1/owner" 2>/dev/null)); try again" >&2; exit 16; fi
  fi
  echo "$(hostname) $$ $(date +%s)" > "$1/owner"; cq_locks="$cq_locks $1"
}
cq_alive() {  # J or J_t still in Slurm's queue; a failed squeue stops everything (a failed query is no evidence)
  local j=${1%%_*} t="" o rc
  [ "$j" != "$1" ] && t=${1#*_}
  o=$(squeue -h -r -j "$j" -o '%F|%K' 2>&1); rc=$?
  if [ $rc -ne 0 ]; then case $o in *"Invalid job id"*) return 1;; *) echo "squeue failed: $o" >&2; exit 23;; esac; fi
  if [ -z "$t" ]; then [ -n "$o" ]; else printf '%s\n' "$o" | grep -q "^$j|$t\$"; fi
}
cq_ended_ok() {  # 0: every element of J (or J_t) COMPLETED 0:0 in accounting; 1: some ended otherwise; 2: accounting knows none
  local j=${1%%_*} rows
  rows=$(SLURM_TIME_FORMAT=%s sacct -n -X -P -S 1970-01-01T00:00:00 -j "$j" --format=JobID,State,ExitCode) || { echo "sacct failed" >&2; exit 23; }
  [ "$j" != "$1" ] && rows=$(printf '%s\n' "$rows" | grep "^$1|")
  [ -n "$rows" ] || return 2
  printf '%s\n' "$rows" | grep -qv '|COMPLETED|0:0$' && return 1
  return 0
}
cq_dep=""
cq_add() { cq_dep="$cq_dep${cq_dep:+,}$1"; }
cq_ext() {  # kind ref cond: attach while alive; once ended, ok needs COMPLETED 0:0 (then nothing to wait for), any needs evidence
  if cq_alive "$2"; then cq_add "$1:$2"; return; fi
  cq_ended_ok "$2"; local s=$?
  if [ "$3" = ok ] && [ $s -ne 0 ]; then echo "external parent $2 is not running and did not complete 0:0 (sacct $s): not submitting" >&2; exit 19; fi
  if [ $s -eq 2 ]; then echo "external parent $2 is in neither squeue nor sacct: a vanished id proves nothing; not submitting" >&2; exit 19; fi
}
cq_known() {  # kind ref: a parent of this chain submitted earlier (resume): wait while alive; once ended the pins gate it
  if cq_alive "$2"; then cq_add "$1:$2"; fi
}
"""


def _lanes_record(lanes) -> object:
    """A stage's lanes as the plan keeps them for a retry: "auto", the names, or a caller's resolved lanes (fields)."""
    if lanes == "auto" or all(isinstance(x, str) for x in lanes):
        return lanes
    return [_asdict(x) for x in lanes]


def _dep_lines(s: dict, known: dict, subs: dict) -> list[str]:
    L = ['cq_dep=""']
    for d in s["deps"]:
        if "ext" in d:
            L.append(f"cq_ext {d['kind']} {d['ext']} {d['cond']}")
            continue
        suffix = f"_{d['phys']}" if "phys" in d else ""
        if "prior" in d:                       # a job of an earlier submission of this chain (a retry's parent left as it was)
            L.append(f"cq_known {d['kind']} {d['prior']}{suffix}")
        elif d["sub"] in known:
            L.append(f"cq_known {d['kind']} {known[d['sub']]}{suffix}")
        else:
            L.append(f'cq_add "{d["kind"]}:${{J_{d["sub"]}}}{suffix}"')
    return L


def _run_files(cfg: Config, p: dict, run: str, r: dict) -> dict:
    command = r["cmd"].replace("{task}", "$CLUSTERQ_TASK").replace("{restart}", "$CLUSTERQ_RESTART").replace("{attempt}", "$CLUSTERQ_ATTEMPT")
    spec = {"name": run, "command": command, "cwd": p["cwd"], "indices": r["indices"], "items": False, "deps": [],
            "done": [r["receipt"]], "reuse_done": False, "kind": None, "setup": r["setup"], "env_keys": sorted(r["env"]),
            "resources": r["resources"], "max_running": r["max_running"], "mail": False, "slurm_args": [],
            "created": p["created"], "submitted_from": "", "chain": p["chain"], "stage": r["stage"], "chain_after": r["after"],
            "requeue": r["requeue"], "spec_format": SPEC_FORMAT, "wrapper_contract": WRAPPER_CONTRACT,
            "clusterq": version(), "cluster": cfg.name}
    return {"indices": "\n".join(map(str, r["indices"])), "cmd.sh": cmd_sh(run, command, r["setup"], r["env"]),
            "job.sh": job_sh(run, cfg.root, p["cwd"]), "done": r["receipt"], "spec.json": _json.dumps(spec, indent=1)}


def submit_script(cfg: Config, p: dict, *, known: dict | None = None, new: bool = True) -> str:
    """The one locked mutation for plan `p`: rechecks (chain and runs new, plan age, external parents), then per
    submission in order intent, pins, sbatch, record. `known`: sub number -> job id already recorded (resume)."""
    known = known or {}
    stale = int(10 * float(cfg.c["call_timeout_s"]))
    L = ["set -u", f"ROOT={rq(cfg.root)}", f'CH="$ROOT/chains/{p["chain"]}"', CHAIN_FUNCS.replace("@STALE@", str(stale)), RECORD_SH,
         'mkdir -p "$ROOT/chains" "$ROOT/runs" || exit 14']
    if new:
        L += [f'[ -e "$CH" ] && {{ echo "chain {p["chain"]} exists: `clusterq chain status/reconcile {p["chain"]}`" >&2; exit 11; }}']
        L += [f'[ -e "$ROOT/runs/{r}" ] && {{ echo "run {r} exists (another chain?): choose another chain name" >&2; exit 11; }}' for r in p["runs"]]
        L += [f'age=$(( $(date +%s) - {int(p["snapshot_now"])} ))',
              f'[ $age -le {int(p["plan_max_age_s"])} ] || {{ echo "the plan is $age s old (plan_max_age_s {int(p["plan_max_age_s"])}): plan again" >&2; exit 18; }}']
        L += ['mkdir -p "$CH" || exit 14', 'cq_lock "$CH/.lock"']
    else:
        L += [f'[ -f "$CH/plan.json" ] || {{ echo "chain {p["chain"]} has no plan" >&2; exit 15; }}', 'cq_lock "$CH/.lock"']
    for run in p["runs"]:
        L.append(f'mkdir -p "$ROOT/runs/{run}" && cq_lock "$ROOT/runs/{run}/.lock"')
    if new:
        L.append(heredoc('"$CH/plan.json"', _json.dumps(p, indent=1)))
        for run, r in p["runs"].items():
            L.append(f'R="$ROOT/runs/{run}"; mkdir -p "$R/tasks" "$R/logs" "$R/subs" "$R/pins" || exit 14')
            files = _run_files(cfg, p, run, r)
            for fname, content in files.items():
                if fname != "spec.json":
                    L.append(heredoc(f'"$R/{fname}"', content))
            L += ['chmod +x "$R/job.sh" "$R/cmd.sh"', heredoc('"$R/spec.json"', files["spec.json"])]
    subs = {s["k"]: s for s in p["subs"]}
    for s in p["subs"]:
        if s["k"] not in known:
            L += _sub_lines(p, s, known, subs)
    L.append('echo "@@END"')
    return "\n".join(L) + "\n"


def _sub_lines(p: dict, s: dict, known: dict, subs: dict) -> list[str]:
    """One submission's lines: its dependencies, intent, pins, sbatch and record (`J_<k>` holds its job afterwards)."""
    L: list[str] = []
    run, tok, att = s["run"], s["token"], int(s.get("attempt", 1))
    res = s.get("res") or p["runs"][run]["resources"]
    idx = compress_indices([i - s["offset"] for i in s["indices"]])
    arr = idx + (f"%{s['throttle']}" if s.get("throttle") else "")
    L += [f'R="$ROOT/runs/{run}"', *_dep_lines(s, known, subs),
          f'[ -f "$R/subs/{tok}.intent" ] && {{ echo "submission {tok} has an intent: `clusterq chain reconcile {p["chain"]}`" >&2; exit 17; }}',
          f'echo "{att} {compress_indices(s["indices"])} $(date +%s) {s["offset"]}" > "$R/subs/{tok}.intent" || exit 31']
    if s.get("may_displace"):
        L.append(f'echo "$(date +%s) {tok}" >> "$R/may_displace" || exit 31')
    if s["pins"]:
        L.append(f': > "$R/pins/{tok}.tmp"')
        for cond, up, i, k in s["pins"]:
            job = k if isinstance(k, str) else known.get(k, f"${{J_{k}}}")      # a str: an earlier submission's job
            L.append(f'echo "{cond} {up} {i} {job}" >> "$R/pins/{tok}.tmp"')
        L.append(f'mv -f "$R/pins/{tok}.tmp" "$R/pins/{tok}" || exit 31')
    sb = ["sbatch", "--parsable", "-J", _shlex.quote(f"cq_{run}"), f"--array={arr}", "--comment", f"cq:{tok}",
          "-o", '"$R/logs/%A_%a.out"', f"--export=ALL,CLUSTERQ_ATTEMPT={att},CLUSTERQ_SUB={tok},CLUSTERQ_OFFSET={s['offset']}",
          "-c", str(res["cpus"]), "--mem", _shlex.quote(str(res["mem"])),
          *[_shlex.quote(a) for a in s["sbatch"]]]
    lf = s.get("lane_fields") or {}
    if res.get("gres") and not lf.get("gres"):
        sb += [f"--gres={_shlex.quote(res['gres'])}"]
    if res.get("constraint") and not lf.get("constraint"):
        sb += ["-C", _shlex.quote(res["constraint"])]
    sb += ['${cq_dep:+--dependency=$cq_dep --kill-on-invalid-dep=yes}', '"$R/job.sh"']
    L += [f"out=$({' '.join(sb)})", "rc=$?",
          f'if [ $rc -ne 0 ]; then echo "sbatch of {run} failed ($rc): $out" >&2; rm -f "$R/subs/{tok}.intent" "$R/pins/{tok}"; '
          f'echo "@@FAILED {s["k"]}"; exit 20; fi',
          f'J_{s["k"]}=${{out%%;*}}', f'cq_record "$R" {tok} "$J_{s["k"]}"', f'echo "@@JOB {s["k"]} $J_{s["k"]}"']
    return L


def merged(base: dict, retries: list[dict]) -> dict:
    """The chain's effective plan: its first plan with every retry's submissions appended (retry-<n>.json, in order); each
    retry submission is self-contained (attempt, resources, dependencies on earlier jobs), so reconcile and resume treat it
    as any other."""
    p = dict(base, subs=list(base["subs"]), retries=[r["retry"] for r in retries])
    for r in retries:
        p["subs"] += r["subs"]
    return p


def read_chain_state(cfg: Config, remote: Remote, name: str) -> tuple[dict, dict]:
    """The chain's plan (with its retries, `merged`) and, per submission number, what its run folder says: {"job"}
    recorded, {"intent"} only, or nothing."""
    L = ["set -u", f"ROOT={rq(cfg.root)}", f'CH="$ROOT/chains/{name}"',
         'if [ ! -f "$CH/plan.json" ]; then echo "@@NOPLAN"; echo "@@END"; exit 0; fi', 'echo "@@PLAN"; cat "$CH/plan.json"', 'echo',
         'for f in "$CH"/retry-*.json; do [ -f "$f" ] || continue; echo "@@RETRY"; cat "$f"; echo; done',
         'echo "@@SUBS"', 'for d in "$ROOT"/runs/*; do [ -f "$d/spec.json" ] || continue; for f in "$d"/subs/*.intent; do [ -f "$f" ] || continue;',
         '  t=$(basename "$f" .intent); j=$(cat "$d/subs/$t.job" 2>/dev/null); in=0;',
         "  awk -F'\\t' -v t=\"$t\" '$6 == t { f = 1 } END { exit !f }' \"$d/submissions.tsv\" 2>/dev/null && in=1;",
         '  echo "$t ${j:--} $in"; done; done', 'echo "@@END"']
    rc, out, err = remote.run("\n".join(L) + "\n")
    if rc != 0 or not out.rstrip().endswith("@@END"):
        raise Unreachable(f"reading chain {name} failed (exit {rc}): {err.strip()[-300:]}")
    if "@@NOPLAN" in out:
        raise UsageError(f"no chain {name} under {cfg.root}/chains on {cfg.name}")
    plan_txt, *retry_txt = out.split("@@PLAN\n", 1)[1].split("\n@@SUBS", 1)[0].split("\n@@RETRY\n")
    p = _json.loads(plan_txt)
    if p.get("plan_format", 1) > PLAN_FORMAT:
        raise UsageError(f"chain {name} was planned in format {p['plan_format']}; this clusterq handles {PLAN_FORMAT}: upgrade")
    p = merged(p, sorted((_json.loads(t) for t in retry_txt), key=lambda r: r["retry"]))
    seen = {}
    for line in out.split("@@SUBS\n", 1)[1].splitlines():
        f = line.split()
        if len(f) == 3:
            seen[f[0]] = {"job": None if f[1] == "-" else f[1], "in_tsv": f[2] == "1"}
    state = {s["k"]: seen.get(s["token"], {}) for s in p["subs"]}
    return p, state

REPAIR_SH = r"""cq_find() {  # run dir, run name, token: the job of a submission whose reply was lost (its comment is cq:<token>)
  local j
  j=$(cat "$1/subs/$3.job" 2>/dev/null)
  [ -n "$j" ] || j=$(squeue -h -u "$USER" -o '%F|%k' | grep "|cq:$3\$" | head -n 1 | cut -d'|' -f1)
  [ -n "$j" ] || j=$(sacct -n -X -P -S 1970-01-01T00:00:00 --name="cq_$2" --format=JobID,Comment 2>/dev/null | grep "|cq:$3\$" | head -n 1 | cut -d'|' -f1 | cut -d_ -f1)
  printf '%s' "$j"
}
"""


def reconcile(cfg: Config, remote: Remote, name: str, *, forget: str | None = None) -> tuple[dict, dict, dict, list]:
    """Repair the journal of chain `name` idempotently: a recorded job missing from submissions.tsv is added once; an
    intent without a job is found by its comment and recorded; `forget` drops one intent Slurm never saw. Returns
    (plan, known {k: job}, unsubmitted {k: sub}, ambiguous [sub])."""
    p, state = read_chain_state(cfg, remote, name)
    fix = [s for s in p["subs"] if state[s["k"]] and not (state[s["k"]].get("job") and state[s["k"]].get("in_tsv"))]
    if fix:
        stale = int(10 * float(cfg.c["call_timeout_s"]))
        L = ["set -u", f"ROOT={rq(cfg.root)}", f'CH="$ROOT/chains/{name}"', CHAIN_FUNCS.replace("@STALE@", str(stale)), RECORD_SH,
             REPAIR_SH, 'cq_lock "$CH/.lock"']
        for run in sorted({s["run"] for s in fix}):
            L.append(f'cq_lock "$ROOT/runs/{run}/.lock"')
        for s in fix:
            R = f'"$ROOT/runs/{s["run"]}"'
            if forget and s["token"] == forget:
                L.append(f'mv "$ROOT/runs/{s["run"]}/subs/{forget}.intent" "$ROOT/runs/{s["run"]}/subs/{forget}.forgotten" && echo "@@FORGOT {s["k"]}"')
                continue
            L += [f'j=$(cq_find {R} {s["run"]} {s["token"]})',
                  f'if [ -n "$j" ]; then cq_record {R} {s["token"]} "$j"; echo "@@REC {s["k"]} $j"; else echo "@@NOTFOUND {s["k"]}"; fi']
        L.append('echo "@@END"')
        rc, out, err = remote.run("\n".join(L) + "\n", mutation=True)
        if rc == 16:
            raise UsageError(err.strip())
        if rc != 0 or "@@END" not in out:
            raise Unreachable(f"reconcile of chain {name} ended unclearly (exit {rc}): {err.strip()[-300:]}; run it again")
        for k, j in _re.findall(r"@@REC (\d+) (\d+)", out):
            state[int(k)] = {"job": j, "in_tsv": True}
        for k in _re.findall(r"@@FORGOT (\d+)", out):
            state[int(k)] = {}
    known = {s["k"]: state[s["k"]]["job"] for s in p["subs"] if state[s["k"]].get("job") and state[s["k"]].get("in_tsv")}
    ambiguous = [s for s in p["subs"] if state[s["k"]] and s["k"] not in known]
    unsubmitted = {s["k"]: s for s in p["subs"] if not state[s["k"]]}
    return p, known, unsubmitted, ambiguous


def run_chain_script(remote: Remote, script: str, name: str) -> dict:
    """Run a chain submission script; {sub number: job id} of what it submitted. A failure says what is recorded."""
    rc, out, err = remote.run(script, mutation=True)
    jobs = {int(k): j for k, j in _re.findall(r"@@JOB (\d+) (\d+)", out)}
    if rc == 0 and out.rstrip().endswith("@@END"):
        return jobs
    msg = err.strip()[-800:] or out.strip()[-300:]
    if rc in (11, 15, 16, 17, 18, 19, 23) and not jobs:
        raise UsageError(f"chain {name}: nothing submitted: {msg}")
    raise Unreachable(f"chain {name} stopped after {len(jobs)} submission(s) (exit {rc}): {msg}. Do not submit again: "
                      f"`clusterq chain reconcile {name}` records what reached Slurm, then `--resume` submits the rest")


# ================================================================== retrying a chain's stage (docs/design.md 5.4)
# `chain retry NAME STAGE`: the stage's failed, blocked and cancelled tasks (or --tasks), and every later task of the
# chain that depends on one of them and ended without success (blocked or cancelled by Slurm, or failed after an `any`
# edge), are planned again from a fresh snapshot (lanes re-derived, budgets checked) as a new attempt of their runs. A
# parent task left out of the retry is waited on where it still runs and pinned to its latest job. A later task still
# pending on a retried task (an `any` edge: Slurm let it wait) is re-pinned: its pending job's dependency is rewritten to
# wait for the new job (scontrol update) and its pins name it. Nothing else is resubmitted, so a task already queued is
# never queued twice (DendroGrad friction 20). The plan is journalled as chains/<name>/retry-<n>.json before its first
# sbatch, so `chain reconcile` and `--resume` see its submissions as any other.

RETRYABLE = ("failed", "blocked", "cancelled")


def _parents(e: dict, i: int, up_indices: list[int]) -> list[int]:
    return [i] if e["map"] == "each" else [e["task"]] if e["map"] == "task" else list(up_indices)


def _stuck(p: dict, runs: dict, run_of: dict, R: dict, run: str, i: int) -> str | None:
    """The first `ok` parent task of `run` task i that is neither retried (in R) nor done nor in flight, in words; None
    when there is none (a retried task with such a parent could never pass its gate)."""
    for e in p["runs"][run]["after"]:
        if "ext" in e or e["cond"] != "ok":
            continue
        up = run_of[e["stage"]]
        for pi in _parents(e, i, p["runs"][up]["indices"]):
            if pi in R.get(up, ()):
                continue
            st = runs[up].tasks[pi]["state"]
            if st not in ("done", *IN_FLIGHT):
                return f"{up} task {pi}, which is {st}"
    return None


def _retry_lanes(cfg: Config, p: dict, run: str, derived) -> list:
    """The lanes a retried stage is placed over, from the fresh snapshot: its recorded lanes ("auto", names, or a caller's
    resolved lanes, each re-derived by name with its own gres, constraint and exclusions); a plan without the record
    (before retries) gives the lanes its first submissions used."""
    rec = p["runs"][run].get("lanes")
    if rec == "auto":
        return derived.lanes
    if rec and all(isinstance(x, str) for x in rec):
        return restrict(derived, rec)
    fields = rec or list({s["lane"]: s.get("lane_fields") or {} for s in p["subs"] if s["run"] == run}.values())
    by = {ln.name: ln for ln in derived.lanes}
    why = {f"{a}/{b}": w for a, b, w in derived.dropped}
    out = []
    for f in fields:
        name = f"{f.get('partition')}/{f.get('qos')}"
        if name not in by:
            raise UsageError(f"{run}: lane {name} is not available now ({why.get(name, 'not derived from the cluster and the profile')})")
        out.append(by[name].with_overrides(gres=f.get("gres"), constraint=f.get("constraint"), exclude=f.get("exclude", "")))
    return out


def retry_plan(cfg: Config, p: dict, runs: dict, snap, stage: str, *, tasks: list[int] | None = None, force: bool = False,
               res: dict | None = None, plan_max_age_s: float, may_displace: bool = False) -> dict | None:
    """The retry of `stage` in chain plan `p` (merged, with earlier retries) against the runs' present states and a fresh
    snapshot (pure). None when nothing is to retry. `res` overrides the retried tasks' cpus, mem or time."""
    order = list(p["runs"])
    run_of = {p["runs"][r]["stage"]: r for r in order}
    if stage not in run_of:
        raise UsageError(f"chain {p['chain']} has no stage {stage!r} (its stages: {', '.join(run_of)})")
    for r in order:
        if r not in runs or not runs[r].exists:
            raise UsageError(f"chain {p['chain']}: run {r} is missing under {cfg.root}/runs")
        if runs[r].intents:
            raise UsageError(f"{r} has a submission without a recorded job: `clusterq chain reconcile {p['chain']}` first")
    r0 = run_of[stage]
    T = runs[r0].tasks
    if tasks is None:
        want = [i for i, t in T.items() if t["state"] in RETRYABLE]
    else:
        bad = [i for i in tasks if i not in T]
        if bad:
            raise UsageError(f"{r0} has no tasks {compress_indices(bad)}")
        busy = [i for i in tasks if T[i]["state"] in IN_FLIGHT]
        if busy:
            raise UsageError(f"{r0}: tasks {compress_indices(busy)} are pending or running; cancel them first")
        held = [i for i in tasks if T[i]["state"] in ("done", "completed", "unresolved")]
        if held and not force:
            raise UsageError(f"{r0}: tasks {compress_indices(held)} are done or unresolved (an unresolved task may still be "
                             "running somewhere); --force reruns them")
        want = list(tasks)
    if not want:
        return None
    for i in want:                       # the stage's own tasks: an `ok` parent outside the retry must be done or in flight
        stuck = _stuck(p, runs, run_of, {}, r0, i)
        if stuck:
            raise UsageError(f"{r0} task {i} needs {stuck}, which this retry does not include: retry that stage first")
    R: dict[str, set] = {r0: set(want)}
    pending: dict[str, set] = {}
    notes: list[str] = []
    for child in order[order.index(r0) + 1:]:
        info = p["runs"][child]
        hit = set()
        for i in info["indices"]:
            touched = False
            for e in info["after"]:
                if "ext" in e:
                    continue
                up = run_of[e["stage"]]
                if up in R and set(_parents(e, i, p["runs"][up]["indices"])) & R[up]:
                    touched = True
            if not touched:
                continue
            st = runs[child].tasks[i]["state"]
            if st in RETRYABLE:
                stuck = _stuck(p, runs, run_of, R, child, i)
                if stuck:
                    notes.append(f"{child} task {i} also waits on {stuck}: left out; retry that stage, and it comes along")
                else:
                    hit.add(i)
            elif st == "pending":
                pending.setdefault(child, set()).add(i)
            else:
                notes.append(f"{child} task {i} is {st}: it ran (or runs) on the earlier result; retry it with "
                             f"`clusterq chain retry {p['chain']} {info['stage']} --tasks {i} --force` if it must see the new one")
        if hit:
            R[child] = hit
    pol = Policy.from_config(cfg.c)
    derived = derive_lanes(snap, pol)
    alloc = Allocator(snap)
    k0 = max(s["k"] for s in p["subs"]) + 1
    subs: list[dict] = []
    held_new: dict[str, dict[int, dict]] = {}
    latest = {r: runs[r].latest() for r in order}

    def prior(up: str, i: int) -> tuple[str, int]:
        s = latest[up].get(i)
        if s is None:
            raise UsageError(f"{up} task {i} was never submitted: `clusterq chain reconcile {p['chain']}` first")
        return s["job"], int(s.get("offset", 0))

    for run in [r for r in order if r in R]:
        info = p["runs"][run]
        idx = sorted(R[run])
        lanes = _retry_lanes(cfg, p, run, derived)
        r_res = {**info["resources"], **(res or {})}
        task = TaskSpec.parse(" ".join(f"{a}={b}" for a, b in r_res.items()))

        def target(e: dict, pi: int) -> tuple:
            up = run_of[e["stage"]]
            if pi in held_new.get(up, {}):
                return ("new", held_new[up][pi]["k"])
            return ("prior", prior(up, pi)[0])

        def sig(i: int, info=info) -> tuple:
            parts = []
            for e in info["after"]:
                if "ext" in e:
                    parts.append(("ext", e["ext"]))
                elif e["map"] in ("each", "task"):
                    parts.append(target(e, _parents(e, i, [])[0]))
                else:
                    parts.append(("all", e["stage"]))
            return tuple(parts)
        groups: dict = {}
        for i in idx:
            groups.setdefault(sig(i), []).append(i)
        mine = []
        for g in groups.values():
            for pl in alloc.place(lanes, task, g, requeue=info["requeue"], dependent=bool(info["after"])):
                for chunk, off in _chunks(pl.indices, snap.max_array_size):
                    att = max((latest[run][i]["attempt"] for i in chunk if i in latest[run]), default=0) + 1
                    mine.append({"k": k0 + len(subs) + len(mine), "run": run, "stage": info["stage"], "indices": chunk,
                                 "offset": off, "attempt": att, "res": r_res, "lane": pl.lane.name, "tier": pl.lane.tier,
                                 "why": pl.why, "lane_fields": _asdict(pl.lane),
                                 "sbatch": sbatch_args(pl.lane, task, requeue=info["requeue"], grace_s=pol.borrow_grace_s)})
        if info.get("max_running"):
            share = [max(1, info["max_running"] * len(s["indices"]) // len(info["indices"])) for s in mine]
            while sum(share) > info["max_running"] and max(share) > 1:
                share[share.index(max(share))] -= 1
            for s, n in zip(mine, share):
                s["throttle"] = n
        held_new[run] = {i: s for s in mine for i in s["indices"]}
        for s in mine:
            deps, pins = [], []
            for e in info["after"]:
                kind = "afterok" if e["cond"] == "ok" else "afterany"
                if "ext" in e:
                    deps.append({"kind": kind, "ext": e["ext"], "cond": e["cond"]})
                    continue
                up = run_of[e["stage"]]
                if e["map"] in ("each", "task"):
                    for i in s["indices"]:
                        pi = i if e["map"] == "each" else e["task"]
                        if pi in held_new.get(up, {}):
                            par = held_new[up][pi]
                            if e["map"] == "each" and e["cond"] == "ok" and par["offset"] == s["offset"] \
                                    and all(held_new[up].get(j) is par for j in s["indices"]):
                                d = {"kind": "aftercorr", "sub": par["k"]}
                            else:
                                d = {"kind": kind, "sub": par["k"], "phys": pi - par["offset"]}
                            pin = par["k"]
                        else:
                            job, off = prior(up, pi)
                            d, pin = {"kind": kind, "prior": job, "phys": pi - off}, job
                        if d not in deps:
                            deps.append(d)
                        if e["cond"] == "ok" and ["each" if e["map"] == "each" else "ok", up, pi, pin] not in pins:
                            pins.append(["each" if e["map"] == "each" else "ok", up, pi, pin])
                else:
                    for pi in p["runs"][up]["indices"]:
                        if pi in held_new.get(up, {}):
                            d, pin = {"kind": kind, "sub": held_new[up][pi]["k"]}, held_new[up][pi]["k"]
                        else:
                            job = prior(up, pi)[0]
                            d, pin = {"kind": kind, "prior": job}, job
                        if d not in deps:
                            deps.append(d)
                        if e["cond"] == "ok":
                            pins.append(["ok", up, pi, pin])
            s["deps"], s["pins"] = deps, pins
        subs += mine
    repins = _repins(p, runs, R, held_new, pending, notes)
    notes += guard_chain(snap, p["chain"], subs, {r: p["runs"][r]["resources"] for r in R},
                         may_displace or {r for r in R if runs[r].may_displace})
    for s in subs:
        s["token"] = _secrets.token_hex(8)
    n = max(p.get("retries") or [0]) + 1
    retried = {r: sorted(v) for r, v in R.items()}
    check = [[r, i, latest[r][i]["job"], i - int(latest[r][i].get("offset", 0))] for r, v in retried.items() for i in v if i in latest[r]]
    return {"retry": n, "chain": p["chain"], "stage": stage, "created": _time.strftime("%Y-%m-%d %H:%M:%S"),
            "clusterq": version(), "snapshot": snap.id, "snapshot_now": snap.now, "plan_max_age_s": plan_max_age_s,
            "retried": retried, "was": check, "subs": subs, "repins": repins, "notes": notes}


def _repins(p: dict, runs: dict, R: dict, held_new: dict, pending: dict, notes: list) -> list[dict]:
    """Per pending child submission that waits on a retried task: its dependency and pins rewritten onto the new jobs."""
    subs_by_k = {s["k"]: s for s in p["subs"]}
    by_token = {s["token"]: s for s in p["subs"]}
    out = []
    for child, idx in pending.items():
        toks: dict[str, list[int]] = {}
        for i in idx:
            ls = runs[child].latest()[i]
            toks.setdefault(ls["token"], []).append(i)
        for tok, its in toks.items():
            ps = by_token.get(tok)
            if ps is None:
                notes.append(f"{child} tasks {compress_indices(its)} are pending in a submission ({tok}) this chain's plans do not "
                             "hold: not re-pinned")
                continue
            job = runs[child].latest()[its[0]]["job"]
            deps, changed = [], False

            def jobof(k: int) -> str:
                tk = subs_by_k[k]["token"]
                j = next((s["job"] for r in runs.values() for s in r.subs if s["token"] == tk), None)
                if j is None:
                    raise UsageError(f"submission {k} of chain {p['chain']} has no recorded job: `clusterq chain reconcile {p['chain']}` first")
                return j
            for d in ps["deps"]:
                if "ext" in d:
                    deps.append({"kind": d["kind"], "prior": d["ext"]})
                    continue
                if "prior" in d:
                    deps.append(d)
                    continue
                par = subs_by_k[d["sub"]]
                up, pj = par["run"], jobof(d["sub"])
                hit = R.get(up, set())
                if "phys" in d:
                    li = d["phys"] + par["offset"]
                    if li in hit:
                        ns = held_new[up][li]
                        deps.append({"kind": d["kind"], "sub": ns["k"], "phys": li - ns["offset"]})
                        changed = True
                    else:
                        deps.append({"kind": d["kind"], "prior": pj, "phys": d["phys"]})
                    continue
                deps.append({"kind": d["kind"], "prior": pj})
                if d["kind"] == "aftercorr":
                    continue
                for li in par["indices"]:
                    if li in hit:
                        nd = {"kind": d["kind"], "sub": held_new[up][li]["k"]}
                        if nd not in deps:
                            deps.append(nd)
                        changed = True
            pins = []
            for cond, up, i, k in ps["pins"]:
                if i in R.get(up, set()):
                    pins.append([cond, up, i, held_new[up][i]["k"]])
                    changed = True
                else:
                    pins.append([cond, up, i, k if isinstance(k, str) else jobof(k)])
            if changed:
                out.append({"run": child, "token": tok, "job": job, "indices": sorted(its), "deps": deps, "pins": pins})
    return out


def retry_script(cfg: Config, p: dict, rp: dict) -> str:
    """The one locked mutation of a retry: rechecks (no retry since, plan age, the retried tasks still out of Slurm's
    queue), journals retry-<n>.json, submits each new submission as `submit_script` does, then re-pins the pending
    children (squeue: still pending; scontrol update of the dependency; the pins file replaced)."""
    stale = int(10 * float(cfg.c["call_timeout_s"]))
    n = rp["retry"]
    L = ["set -u", f"ROOT={rq(cfg.root)}", f'CH="$ROOT/chains/{p["chain"]}"', CHAIN_FUNCS.replace("@STALE@", str(stale)), RECORD_SH,
         f'[ -f "$CH/plan.json" ] || {{ echo "chain {p["chain"]} has no plan" >&2; exit 15; }}', 'cq_lock "$CH/.lock"',
         f'[ -e "$CH/retry-{n}.json" ] && {{ echo "chain {p["chain"]} was retried since this plan (retry-{n}.json exists): plan again" >&2; exit 11; }}',
         f'age=$(( $(date +%s) - {int(rp["snapshot_now"])} ))',
         f'[ $age -le {int(rp["plan_max_age_s"])} ] || {{ echo "the plan is $age s old (plan_max_age_s {int(rp["plan_max_age_s"])}): plan again" >&2; exit 18; }}']
    for run in sorted({s["run"] for s in rp["subs"]} | {x["run"] for x in rp["repins"]}):
        L.append(f'cq_lock "$ROOT/runs/{run}/.lock"')
    for run, i, job, phys in rp["was"]:
        L.append(f'cq_alive {job}_{phys} && {{ echo "{run} task {i} is in Slurm\'s queue again ({job}_{phys}): plan again" >&2; exit 21; }}')
    L.append(heredoc(f'"$CH/retry-{n}.json"', _json.dumps(rp, indent=1)))
    subs = {s["k"]: s for s in p["subs"] + rp["subs"]}
    for s in rp["subs"]:
        L += _sub_lines(p, s, {}, subs)
    for x in rp["repins"]:
        R, tok, job = f'"$ROOT/runs/{x["run"]}"', x["token"], x["job"]
        L += [f'o=$(squeue -h -r -j {job} -t PD -o %K 2>&1); rc=$?',
              f'if [ $rc -ne 0 ] && ! printf %s "$o" | grep -q "Invalid job id"; then echo "@@REPINFAIL {job} squeue failed: $o"',
              f'elif [ $rc -ne 0 ] || [ -z "$o" ]; then echo "@@NOTPENDING {job}"', 'else',
              *("  " + ln for ln in _dep_lines(x, {}, subs))]
        if x["pins"]:
            L.append(f'  : > {R}/pins/{tok}.tmp')
            for cond, up, i, k in x["pins"]:
                L.append(f'  echo "{cond} {up} {i} {k if isinstance(k, str) else f"${{J_{k}}}"}" >> {R}/pins/{tok}.tmp')
            L.append(f'  mv -f {R}/pins/{tok}.tmp {R}/pins/{tok}')
        L += [(f'  if u=$(scontrol update JobId={job} Dependency="$cq_dep" 2>&1); then echo "@@REPIN {job} $cq_dep"; '
               f'else echo "@@REPINFAIL {job} scontrol: $u"; fi'), 'fi']
    L.append('echo "@@END"')
    return "\n".join(L) + "\n"


def run_retry_script(remote: Remote, script: str, name: str) -> tuple[dict, list[str]]:
    """Run a retry script: ({sub number: job id}, the re-pin lines). A failure says what is recorded."""
    rc, out, err = remote.run(script, mutation=True)
    jobs = {int(k): j for k, j in _re.findall(r"@@JOB (\d+) (\d+)", out)}
    repins = [ln[2:] for ln in out.splitlines() if ln.startswith(("@@REPIN", "@@NOTPENDING"))]
    if rc == 0 and out.rstrip().endswith("@@END"):
        return jobs, repins
    msg = err.strip()[-800:] or out.strip()[-300:]
    if rc in (11, 15, 16, 18, 21, 23) and not jobs:
        raise UsageError(f"chain {name}: nothing retried: {msg}")
    raise Unreachable(f"retry of chain {name} stopped after {len(jobs)} submission(s) (exit {rc}): {msg}. Do not retry again: "
                      f"`clusterq chain reconcile {name}` records what reached Slurm, then `--resume` submits the rest")
