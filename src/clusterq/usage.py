"""Measured resources: MaxRSS, elapsed and CPU use of done tasks, the suggested next request, kinds."""

from __future__ import annotations

import json
import math
import time

from .common import (
    fmt_dur,
    fmt_mem,
    fmt_slurm_time,
    parse_mem_mb,
    request_mem,
    request_time,
    warn,
)
from .config import Config
from .state import Run
from .transport import Remote, heredoc, rq


# ------------------------------------------------------------------ resources
def kind_peaks(records: list[dict]) -> dict:
    rss = [r["max_rss_mb"] for r in records if r.get("max_rss_mb")]
    el = [r["max_elapsed_s"] for r in records if r.get("max_elapsed_s")]
    return {"max_rss_mb": max(rss) if rss else None, "max_elapsed_s": max(el) if el else None,
            "runs": [r.get("run") for r in records]}


def run_usage(r: Run, sa: dict) -> dict:
    """Measured values of a run's done tasks (latest executions): MaxRSS, elapsed, CPU efficiency. Failed tasks
    (OOM, TIMEOUT) are left out: a killed task's numbers are not its requirement."""
    rows, no_rss = [], 0
    for t in r.tasks.values():
        a = sa.get((t["job"], t.get("aidx", t["index"])))
        if not a or t["state"] != "done":
            continue
        eff = None
        if a.get("elapsed_s") and a.get("cpus") and a.get("totalcpu_s") is not None:
            eff = a["totalcpu_s"] / (a["elapsed_s"] * a["cpus"])
        if not a.get("maxrss_mb"):
            no_rss += 1
        rows.append({"index": t["index"], "maxrss_mb": a.get("maxrss_mb"), "elapsed_s": a.get("elapsed_s"),
                     "cpus": a.get("cpus"), "cpu_eff": eff, "reqmem_mb": a.get("reqmem_mb"),
                     "timelimit_s": a.get("timelimit_s")})
    if not rows:
        return {"tasks": 0}
    rss = [x["maxrss_mb"] for x in rows if x["maxrss_mb"]]
    el = sorted(x["elapsed_s"] for x in rows if x["elapsed_s"] is not None)
    effs = [x["cpu_eff"] for x in rows if x["cpu_eff"] is not None]
    return {"run": r.name, "kind": r.spec.get("kind"), "tasks": len(rows), "tasks_without_maxrss": no_rss,
            "max_rss_mb": max(rss) if rss else None, "max_elapsed_s": el[-1] if el else None,
            "median_elapsed_s": el[len(el) // 2] if el else None, "cpus": rows[0]["cpus"],
            "max_cpu_eff": max(effs) if effs else None, "req_mem_mb": rows[0]["reqmem_mb"],
            "timelimit_s": rows[0]["timelimit_s"], "rows": rows, "recorded": time.strftime("%Y-%m-%d %H:%M:%S")}


def suggest(u: dict, cfg: Config) -> dict:
    hm, ht = float(cfg.c["headroom_mem"]), float(cfg.c["headroom_time"])
    return {"mem": f"{math.ceil(u['max_rss_mb'] * hm)}M" if u.get("max_rss_mb") else None,
            "time": fmt_slurm_time(u["max_elapsed_s"] * ht) if u.get("max_elapsed_s") else None}


def record_usage(cfg: Config, remote: Remote, r: Run, sa: dict) -> dict | None:
    u = run_usage(r, sa)
    if not u.get("tasks"):
        return None
    L = [f"ROOT={rq(cfg.root)}", heredoc(f'"$ROOT/runs/{r.name}/usage.json"', json.dumps(u, indent=1))]
    if r.spec.get("kind"):
        k = r.spec["kind"]
        slim = {key: v for key, v in u.items() if key != "rows"}
        L += [f'mkdir -p "$ROOT/kinds/{k}"', heredoc(f'"$ROOT/kinds/{k}/{r.name}.json"', json.dumps(slim))]
    rc, _, err = remote.run("\n".join(L) + "\n")
    if rc != 0:
        warn(f"could not record the usage of {r.name}: {err.strip()[-200:]}")
    r.usage_recorded = True
    return u


def resolve_resources(cfg: Config, args, kinds: dict) -> tuple[dict, list[str]]:
    notes = []
    part = args.partition or cfg.get("partition")
    popts = cfg.partition_opts(part) if part else {}
    if part and cfg.c.get("partitions") and part not in cfg.c["partitions"]:
        notes.append(f"partition {part} is not in the profile: no QOS or excluded nodes added")
    res = {"partition": part, "qos": args.qos or cfg.proj.get("qos") or popts.get("qos"),
           "exclude": args.exclude if args.exclude is not None else popts.get("exclude"),
           "cpus": args.cpus or cfg.proj.get("cpus"), "gpus": args.gpus or cfg.proj.get("gpus"),
           "requeue": getattr(args, "requeue", None) or "never"}
    mem, tim = args.mem or cfg.proj.get("mem"), args.time or cfg.proj.get("time")
    peaks = kind_peaks(kinds.get(args.kind, [])) if args.kind else {}
    if args.kind and (peaks.get("max_rss_mb") or peaks.get("max_elapsed_s")):
        if not mem and peaks.get("max_rss_mb"):
            mem = f"{math.ceil(peaks['max_rss_mb'] * float(cfg.c['headroom_mem']))}M"
            notes.append(f"--mem {mem} from kind {args.kind}: MaxRSS {fmt_mem(peaks['max_rss_mb'])} x headroom {cfg.c['headroom_mem']}")
        if not tim and peaks.get("max_elapsed_s"):
            tim = fmt_slurm_time(peaks["max_elapsed_s"] * float(cfg.c["headroom_time"]))
            notes.append(f"--time {tim} from kind {args.kind}: longest {fmt_dur(peaks['max_elapsed_s'])} x headroom {cfg.c['headroom_time']}")
    elif args.kind:
        notes.append(f"kind {args.kind} has no measured values yet: memory and time as given (or Slurm's defaults)")
    if mem:
        res["mem"] = request_mem(mem)
        if peaks.get("max_rss_mb") and parse_mem_mb(res["mem"], bare_unit="M") < peaks["max_rss_mb"]:
            notes.append(f"WARNING: --mem {res['mem']} is below kind {args.kind}'s measured MaxRSS {fmt_mem(peaks['max_rss_mb'])}: likely OUT_OF_MEMORY")
    if tim:
        res["time"] = request_time(tim)
    return {k: v for k, v in res.items() if v not in (None, "")}, notes
