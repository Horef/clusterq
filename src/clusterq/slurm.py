"""Reading Slurm's text: job ids, squeue -r rows ('%F|%K|...'), sacct rows and times (the cluster's epoch), and the cluster's state for lanes (sinfo, sacctmgr qos and assoc, scontrol partition, config and reservations)."""

from __future__ import annotations

import re
import time
from dataclasses import dataclass

from .common import (
    Unreachable,
    UsageError,
    expand_indices,
    parse_duration_s,
    parse_mem_mb,
)

SLURM_FAILED = {"FAILED", "TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "BOOT_FAIL", "DEADLINE", "PREEMPTED", "REVOKED"}
SLURM_ACTIVE = {"RUNNING", "CONFIGURING", "COMPLETING", "STAGE_OUT", "SIGNALING", "RESIZING", "SUSPENDED",
                "PENDING", "REQUEUED", "REQUEUE_HOLD", "REQUEUE_FED", "RESV_DEL_HOLD", "SPECIAL_EXIT"}
SLURM_RUNNING = {"RUNNING", "CONFIGURING", "COMPLETING", "STAGE_OUT", "SIGNALING", "RESIZING", "SUSPENDED"}
SACCT_FIELDS = "JobID,State,ExitCode,Elapsed,MaxRSS,ReqMem,Timelimit,AllocCPUS,TotalCPU,NodeList,Start,End"
SQUEUE_FMT = "%F|%K|%T|%r|%M|%N"   # array job id | index (N/A: not an array); %A is a per-element id, %a the account


def parse_slurm_epoch(s: str | None) -> float | None:
    """sacct Start/End -> epoch: the cluster's own epoch when Slurm printed one (SLURM_TIME_FORMAT=%s, what clusterq
    asks for), else '2026-12-10T10:00:00' read in this machine's time zone; None for Unknown, None, ''."""
    if not s or not s[0].isdigit():
        return None
    if s.strip().isdigit():
        return float(s.strip())
    try:
        return time.mktime(time.strptime(s.strip(), "%Y-%m-%dT%H:%M:%S"))
    except ValueError:
        return None


def parse_jobid(s: str) -> tuple[str, list[int] | None, str]:
    """'123_4' -> ('123', [4], ''); '123_[5-9%2]' -> ('123', [5..9], ''); '123_4.batch' -> ('123', [4], 'batch');
    '123' -> ('123', None, '')."""
    m = re.fullmatch(r"(\d+)(?:_(\d+|\[[^\]]*\]))?(?:\.(\S+))?(?:\+\d+)?", s.strip())
    if not m:
        return s.strip(), None, ""
    job, arr, step = m.group(1), m.group(2), m.group(3) or ""
    if arr is None:
        return job, None, step
    if arr.startswith("["):
        return job, expand_indices(arr[1:-1].split("%")[0]), step
    return job, [int(arr)], step


def squeue_key(line: str, nfields: int) -> tuple[str, int, list[str]]:
    """A `squeue -r -o '%F|%K|...'` row -> (array job id, index, fields). %K is N/A for a job that is not an array
    (index 0, as sacct's rows are read). A malformed row is an error, never a skipped job."""
    f = line.split("|")
    k = f[1].strip() if len(f) > 1 else ""
    if len(f) < nfields or not f[0].strip().isdigit() or not (k.isdigit() or k == "N/A"):
        raise Unreachable(f"cannot read squeue's row {line!r} (expected {nfields} fields, '%F|%K|...'): not reading state from it")
    return f[0].strip(), int(k) if k.isdigit() else 0, f


def slurm_tables(extra: dict) -> tuple[dict, dict]:
    """squeue and sacct lines -> {(job, index): row}. The verdict uses array-element rows; steps add MaxRSS only.
    An element's own sacct row ('J_I') wins over a range row ('J_[a-b]'), whatever their order; a range row speaks
    only for elements with no row of their own."""
    sq: dict[tuple[str, int], dict] = {}
    for line in extra["squeue"]:
        job, i, f = squeue_key(line, 6)
        sq[(job, i)] = {"state": f[2].strip(), "reason": f[3].strip(), "time": f[4].strip(), "node": f[5].strip()}
    sa: dict[tuple[str, int], dict] = {}
    best: dict[tuple[str, int], tuple] = {}     # element -> rank of the row its fields came from
    names = SACCT_FIELDS.split(",")
    for seq, line in enumerate(extra["sacct"]):
        f = line.split("|")
        if len(f) < len(names):
            continue
        row = dict(zip(names, f))
        job, idxs, step = parse_jobid(row["JobID"])
        own = idxs is None or "[" not in row["JobID"]      # 'J_I' (or a plain job) is the element's own row; 'J_[a-b]' a range
        for i in (idxs if idxs is not None else [0]):
            e = sa.setdefault((job, i), {"maxrss_mb": None})
            if step == "":
                # An element's own row always beats a range row (a pending remainder 'J_[2-3]' that scancel marked
                # CANCELLED covers elements that have since run); within a kind, the later start, end, then row wins.
                st, en = parse_slurm_epoch(row["Start"]), parse_slurm_epoch(row["End"])
                rank = (own, st if st is not None else -1.0, en if en is not None else -1.0, seq)
                if rank < best.get((job, i), rank):
                    continue
                best[(job, i)] = rank
                cpus = int(row["AllocCPUS"]) if row["AllocCPUS"].isdigit() else 1
                e.update(state=row["State"].split()[0] if row["State"] else "", state_full=row["State"],
                         exitcode=row["ExitCode"], elapsed_s=parse_duration_s(row["Elapsed"]),
                         reqmem_mb=parse_mem_mb(row["ReqMem"], cpus, bare_unit="M"),
                         timelimit_s=parse_duration_s(row["Timelimit"]), cpus=cpus,
                         totalcpu_s=parse_duration_s(row["TotalCPU"]), node=row["NodeList"],
                         start=st, end=en)
            rss = parse_mem_mb(row["MaxRSS"]) if row["MaxRSS"] else None
            if rss is not None:
                e["maxrss_mb"] = max(e["maxrss_mb"] or 0.0, rss)
    return sq, sa


# ------------------------------------------------------------------ the cluster's state, for lanes (snapshot.py reads it)
# Ported from DendroGrad's pipeline/pools.py (2026-12-18) and hardened after Astra's review 9: node state flags kept,
# memory units explicit, partition access and partition QOS read, actual allocated billing of existing jobs.
SINFO_FIELDS = ("NodeHost", "Partition", "CPUsState", "Memory", "AllocMem", "Gres", "GresUsed", "Features", "StateCompact")
SQUEUE_LANE_FIELDS = ("ArrayJobID", "ArrayTaskID", "Partition", "QOS", "State", "NumCPUs", "tres-per-node", "MinMemory",
                      "NumNodes", "Reason", "tres-alloc")
USABLE_STATES = ("idle", "mix", "mixed", "alloc", "allocated", "completing", "comp")
# sinfo's state suffixes: * not responding, ~ powered off, # powering up, ! pending power down, % powering down,
# $ maintenance reservation, @ pending reboot, ^ reboot issued, - planned by the backfill scheduler (still usable)
UNUSABLE_FLAGS = set("*~#!%$@^")


@dataclass
class Node:
    name: str
    partition: str
    state: str
    cpus_idle: int
    cpus_total: int
    mem_total_mb: float
    mem_alloc_mb: float
    gpus_total: dict           # type -> count ("" untyped)
    gpus_used: dict
    features: list

    @property
    def usable(self) -> bool:
        base = re.sub(r"[^a-z]", "", self.state.lower())
        return base in USABLE_STATES and not (set(self.state) & UNUSABLE_FLAGS)


def gres_counts(s: str) -> dict:
    """``gpu:rtxpro6000:8(S:0-1),gpu:v100:2(IDX:0-1)`` -> ``{"rtxpro6000": 8, "v100": 2}`` (an untyped ``gpu:4`` under ``""``)."""
    out: dict = {}
    for item in re.split(r",(?![^(]*\))", s or ""):
        item = re.sub(r"\(.*?\)", "", item).strip()
        if not item.startswith("gpu"):
            continue
        parts = item.split(":")
        n = int(parts[-1]) if len(parts) > 1 and parts[-1].isdigit() else 0
        t = parts[1] if len(parts) == 3 else ""
        out[t] = out.get(t, 0) + n
    return out


def gres_request(gres: str | None) -> tuple[int, str | None]:
    """``(GPUs per task, type or None)``: ``gpu:rtxpro6000:1`` -> ``(1, "rtxpro6000")``, ``gpu:2`` -> ``(2, None)``, none -> ``(0, None)``."""
    if not gres or gres in ("N/A", "(null)"):
        return 0, None
    g = re.sub(r"^gres[:/]", "", str(gres).split(",")[0])
    parts = g.split(":")
    if parts[0] != "gpu" or len(parts) > 3:
        raise UsageError(f"gres {gres!r}: gpu, gpu:N or gpu:TYPE:N (lanes count GPUs only)")
    if len(parts) == 1:
        return 1, None
    if len(parts) == 2:
        return (int(parts[1]), None) if parts[1].isdigit() else (1, parts[1])
    if not parts[2].isdigit():
        raise UsageError(f"gres {gres!r}: the count must be an integer")
    return int(parts[2]), parts[1]


def expand_hosts(s: str | None) -> set[str]:
    """The node names of a Slurm host list: ``node-1,node-[2-3,5]``."""
    out: set[str] = set()
    for item in re.findall(r"[^,\[]+(?:\[[^\]]*\])?[^,]*", str(s or "")):
        m = re.fullmatch(r"(.*)\[([^\]]*)\](.*)", item)
        if not m:
            if item and item != "(null)":
                out.add(item)
            continue
        for r in m.group(2).split(","):
            lo, _, hi = r.partition("-")
            for n in range(int(lo), int(hi or lo) + 1):
                out.add(f"{m.group(1)}{str(n).zfill(len(lo))}{m.group(3)}")
    return out


def tres(s: str) -> dict:
    """``billing=1600,gres/gpu=4,mem=100G`` -> ``{"billing": 1600.0, "gres/gpu": 4.0, "mem": 102400.0}`` (mem in MB)."""
    out = {}
    for item in (s or "").split(","):
        if "=" not in item:
            continue
        k, v = (x.strip() for x in item.split("=", 1))
        k = k if k.lower().startswith("gres/") else k.lower()
        if k == "mem":
            mb = parse_mem_mb(v, bare_unit="M")
            if mb is None:
                raise UsageError(f"TRES {item!r}: memory not understood")
            out[k] = mb
        else:
            try:
                out[k] = float(v)
            except ValueError:
                raise UsageError(f"TRES {item!r}: not a number") from None
    return out


def parse_sinfo(text: str) -> list[Node]:
    """``sinfo -h -N -O <SINFO_FIELDS, each :0|>``: one line per (node, partition)."""
    nodes = []
    for line in text.splitlines():
        if not line.strip():
            continue
        f = [x.strip() for x in line.split("|")]
        if len(f) < 9:
            raise UsageError(f"sinfo row {line!r}: expected {len(SINFO_FIELDS)} fields")
        name, part, cpus, mem, alloc, gres, used, feats, state = f[:9]
        _, i, _, t = (int(x) for x in cpus.split("/"))
        nodes.append(Node(name, part.rstrip("*"), state, i, t, float(mem or 0), float(alloc or 0), gres_counts(gres),
                          gres_counts(used), [x for x in feats.split(",") if x and x != "(null)"]))
    return nodes


def parse_qos(text: str) -> dict:
    """``sacctmgr -nP show qos format=Name,Preempt,PreemptMode,MaxTRESPU,MaxJobsPU,MaxSubmitPU``."""
    out = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        name, preempt, mode, tr, jobs, submit = (line.split("|") + [""] * 6)[:6]
        out[name.strip()] = {"preempt": [x for x in preempt.split(",") if x], "mode": mode.strip().lower(), "tres": tres(tr),
                             "jobs": int(jobs) if jobs.strip().isdigit() else None,
                             "submit": int(submit) if submit.strip().isdigit() else None}
    return out


def parse_assoc(text: str) -> list[dict]:
    """``sacctmgr -nP show assoc user=$USER format=Cluster,Account,Partition,QOS,DefaultQOS``: partition "" = any
    partition (DefaultQOS "": none set, or an older saved snapshot without the column)."""
    out = []
    for line in text.splitlines():
        if line.strip():
            c, a, p, q, d = (line.split("|") + [""] * 5)[:5]
            out.append({"cluster": c, "account": a, "partition": p, "qos": [x for x in q.split(",") if x], "default_qos": d.strip()})
    return out


def parse_jobs(text: str) -> list[dict]:
    """The user's elements from ``squeue -h -r -O <SQUEUE_LANE_FIELDS, each :0|>``; tres-alloc carries Slurm's own billing."""
    out = []
    for line in text.splitlines():
        if not line.strip():
            continue
        f = [x.strip() for x in line.split("|")]
        if len(f) < len(SQUEUE_LANE_FIELDS) or not f[0].isdigit():
            raise UsageError(f"squeue row {line!r}: expected {len(SQUEUE_LANE_FIELDS)} fields")
        job, task, part, qos, state, cpus, tpn, mem, nn, reason, alloc = f[:11]
        n, t = gres_request(tpn) if "gpu" in tpn else (0, None)
        out.append({"job": job, "task": task, "partition": part.split(",")[0], "qos": qos, "state": state, "cpus": int(cpus or 0),
                    "mem_mb": parse_mem_mb(mem, bare_unit="M") or 0.0, "nodes": int(nn or 1), "gpus": n, "gpu_type": t,
                    "reason": reason, "alloc": tres(alloc) if alloc and alloc not in ("N/A", "(null)") else {}})
    return out


def _kv(line: str) -> dict:
    return dict(m.groups() for m in re.finditer(r"(\w+)=(\S*)", line))


def billing_weights(s: str) -> dict:
    """``TRESBillingWeights`` -> ``{"cpu": 8.0, "mem": <per GB>, "gres/gpu:rtxpro6000": 500.0}``. Slurm reads a bare memory
    weight per MB (so per GB it is x1024), ``G`` per GB, ``K`` per KB, ``T`` per TB."""
    out = {}
    for item in (s or "").split(","):
        if "=" not in item:
            continue
        k, v = (x.strip() for x in item.split("=", 1))
        k = k.lower() if not k.upper().startswith("GRES/") else "gres/" + k[5:]
        if k == "mem":
            m = re.fullmatch(r"([0-9.]+)([KMGT]?)", v, re.I)
            if not m:
                raise UsageError(f"TRESBillingWeights Mem={v!r}: not understood")
            out[k] = float(m.group(1)) * {"K": 1024.0 ** 2, "M": 1024.0, "": 1024.0, "G": 1.0, "T": 1 / 1024}[m.group(2).upper()]
        else:
            out[k] = float(v)
    return out


def parse_partitions(text: str) -> dict:
    """``scontrol show partition -o``: per partition its state, access lists, partition QOS, preempt mode, MaxTime, billing weights,
    whether it is the default partition and whether a job there gets its whole nodes."""
    out = {}
    for line in text.splitlines():
        if not line.startswith("PartitionName="):
            continue
        kv = _kv(line)
        lst = lambda k: [x for x in kv.get(k, "").split(",") if x and x != "(null)"]   # noqa: E731
        out[kv["PartitionName"]] = {
            "state": kv.get("State", ""), "allow_accounts": lst("AllowAccounts"), "deny_accounts": lst("DenyAccounts"),
            "allow_qos": lst("AllowQos"), "deny_qos": lst("DenyQos"), "allow_groups": lst("AllowGroups"),
            "qos": None if kv.get("QoS") in (None, "N/A", "(null)") else kv["QoS"], "preempt_mode": kv.get("PreemptMode", "").lower(),
            "max_time_s": parse_duration_s(kv.get("MaxTime")), "weights": billing_weights(kv.get("TRESBillingWeights", "")),
            "default": kv.get("Default") == "YES",
            "whole_nodes": kv.get("OverSubscribe", "").upper().startswith("EXCLUSIVE") or kv.get("ExclusiveUser") == "YES"}
    return out


def parse_config(text: str) -> dict:
    """``scontrol show config`` lines ``Key = Value`` -> dict."""
    out = {}
    for line in text.splitlines():
        k, sep, v = line.partition("=")
        if sep:
            out[k.strip()] = v.strip()
    return out


def parse_reservations(text: str) -> list[dict]:
    """``scontrol show reservation -o``: active reservations, their nodes, users and accounts."""
    out = []
    for line in text.splitlines():
        if line.startswith("ReservationName="):
            kv = _kv(line)
            out.append({"name": kv["ReservationName"], "state": kv.get("State", ""), "nodes": sorted(expand_hosts(kv.get("Nodes"))),
                        "users": [x for x in kv.get("Users", "").split(",") if x and x != "(null)"],
                        "accounts": [x for x in kv.get("Accounts", "").split(",") if x and x != "(null)"]})
    return out
