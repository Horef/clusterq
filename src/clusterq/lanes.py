"""Lanes: where an array's tasks may run (a partition under a QOS), derived from the cluster's state and the profile's
policy, and the allocator that places tasks over them (docs/design.md section 3, revision 2).

    pol = lanes.Policy.from_config(cfg.c)                     # the profile's [clusters.<c>.lanes] and partitions.<p>
    got = lanes.derive(snap, pol)                             # Derived(lanes=[Lane...], dropped=[(partition, qos, why)])
    task = lanes.TaskSpec.parse("cpus=8 mem=48G gres=gpu:rtxpro6000:1 time=4h")
    alloc = lanes.Allocator(snap)
    parts = alloc.place(got.lanes, task, list(range(8)), requeue="resumable")    # [Placement(lane, indices, now, ...)]
    lanes.sbatch_args(parts[0].lane, task, requeue="resumable", grace_s=pol.borrow_grace_s)

**Ownership is per user** (`ownership`): by default the user's own partitions are those of their associations
(`sacctmgr show assoc user=$USER`) that name a partition with a QOS nothing preempts (that QOS is the partition's normal
QOS; a partition-less association makes no partition own); the preference order is the associations' order. A lab may
pin them instead (`lanes.own`, with `partitions.<P>.qos`, also the preference order, Q4): a pinned list wins and an
association then never promotes a partition (Q3). No own partition at all refuses, saying how to pin one.
**Preemptibility is evidence** (Astra 3): a lane (P, Q) is killable only when the owner's normal QOS of P (own: as
above; borrowed: `borrow_owner.<P>`) lists Q in its Preempt, PreemptType is qos-based, and the mode Slurm applies to Q is
REQUEUE (Q's own mode, or for "cluster" the partition's, else the cluster's). Uncertain lanes are dropped with the
reason. A lane also needs an association for (account, partition or any partition, Q), the partition UP and open to the
account, Q and the user's groups.

Tiers: `own` (P own, Q its normal QOS or another non-preemptible QOS), `own-killable` (P own, Q verified killable),
`borrowed` (P not own, listed in `borrow_owner`, Q verified killable, `borrow` on; off unless the config turns it
on). Placement (Allocator.place):
1. start now, task by task, tier order then preference order: a lane takes a task when every QOS that applies to it (the
   job's and the partition's) has per-user headroom (MaxTRESPU incl. billing as Slurm computes it, MaxJobsPU), the
   submission budget (MaxSubmitPU, counting every pending and running element) has room, and a usable node has the idle
   resources. Killable and borrowed tiers only for `requeue` resumable or restart; dependent work and tasks beyond the
   throttle do not start-now (they are placed by ceiling).
2. the rest queue over own (and own-killable when requeue-safe) lanes in proportion to their ceilings (largest
   remainder), capped by each lane's submission budget; never on borrowed lanes. When the budgets cannot hold every
   task, nothing is placed: the error names the binding limit.
Every number is an estimate from one snapshot (Astra 9); the actual node and device are recorded by the job itself.

Borrowed tasks get `--deadline=now+<minute-rounded limit + grace>`: the site test of 2026-12-18 (docs/design.md
section 3.3) showed Slurm removes (state DEADLINE) a job that can no longer end before its deadline at its first
scheduling pass, so a borrowed task waits at most about the grace plus one scheduler pass, never queues beyond it.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field

from .common import UsageError, parse_duration_s, parse_mem_mb
from .slurm import Node, expand_hosts, gres_request
from .snapshot import Snapshot

TIERS = ("own", "own-killable", "borrowed")
REQUEUE = ("never", "restart", "resumable")
UNHELD = ("Dependency", "JobHeldUser", "JobHeldAdmin", "BeginTime", "DependencyNeverSatisfied")   # pending: no concurrency now
LIMIT_KEYS = ("cpu", "mem", "node", "billing")


# ------------------------------------------------------------------ policy and lanes
@dataclass
class Policy:
    """The config's lane policy: own partitions pinned in preference order (None: from the user's associations), each
    pinned partition's normal QOS, exclusions, other labs' partitions that may be borrowed with their owners' QOS, and
    the borrowing switch and grace. A config without a [lanes] table derives ownership and does not borrow."""

    own: list | None                 # pinned own partitions (lanes.own), or None: derived per user (ownership())
    normal_qos: dict                 # pinned own partition -> its normal QOS (partitions.<p>.qos)
    exclude: dict                    # partition -> Slurm host list
    borrow: bool
    borrow_owner: dict               # other lab's partition -> its owners' normal QOS
    borrow_grace_s: float | None
    never: list = field(default_factory=list)

    @classmethod
    def from_config(cls, c: dict) -> "Policy":
        lp = c.get("lanes", {})
        if not isinstance(lp, dict):
            raise UsageError("lanes: a table ([clusters.<name>.lanes]) or absent (own partitions from your associations, no borrowing)")
        parts = c.get("partitions") or {}
        own = lp.get("own")
        if own is not None:
            if not own or not isinstance(own, list):
                raise UsageError("lanes.own: a non-empty list of your own partitions in preference order, or remove it to take "
                                 "them from your associations (sacctmgr show assoc user=$USER)")
            missing = [p for p in own if not (parts.get(p) or {}).get("qos")]
            if missing:
                raise UsageError(f"lanes.own lists {missing} without partitions.<p>.qos: each pinned own partition needs its normal QOS")
        borrow = lp.get("borrow", False)
        if not isinstance(borrow, bool):
            raise UsageError("lanes.borrow: true or false (whether other labs' partitions may be used, killable, as a last resort)")
        grace = lp.get("borrow_grace_s")
        if borrow and not (isinstance(grace, (int, float)) and grace > 0):
            raise UsageError("lanes.borrow_grace_s: required with borrow = true: the most seconds a task may wait to start on "
                             "another lab's partition before Slurm removes it (justify it in the config)")
        return cls(own=list(own) if own is not None else None, normal_qos={p: parts[p]["qos"] for p in own or []},
                   exclude={p: v["exclude"] for p, v in parts.items() if v.get("exclude")}, borrow=borrow,
                   borrow_owner=dict(lp.get("borrow_owner") or {}), borrow_grace_s=float(grace) if grace else None,
                   never=list(lp.get("never") or []))


@dataclass
class Ownership:
    own: list                        # own partitions in preference order
    normal: dict                     # own partition -> its normal QOS (a list: several when nothing preempts any of them)
    why: dict                        # own partition -> where its ownership comes from
    notes: list                      # associations that made no partition own, and why
    pinned: bool

    def lines(self) -> list[str]:
        head = ("own partitions pinned by lanes.own in your config (associations never add one):" if self.pinned else
                "own partitions from your associations (pin them with lanes.own in your config):")
        return [head] + [f"  {p} (normal QOS {','.join(self.normal[p])}): {self.why[p]}" for p in self.own] + \
            [f"  not own: {n}" for n in self.notes]


def ownership(assoc: list, qos: dict, pol: Policy) -> Ownership:
    """The user's own partitions and their normal QOS: pinned by the policy, else from the associations (module
    docstring); refuses when there are none, saying how to pin them."""
    if pol.own is not None:
        own = [p for p in pol.own if p not in pol.never]
        notes = [f"{a['partition']} (association {a['account']}/{a['partition']}, QOS {','.join(a['qos'])}): lanes.own is pinned"
                 for a in assoc if a["partition"] and a["partition"] not in own and a["partition"] not in pol.never]
        o = Ownership(own, {p: [pol.normal_qos[p]] for p in own}, {p: "pinned (lanes.own)" for p in own}, notes, True)
    else:
        preempted = {q for v in qos.values() for q in v.get("preempt", [])}
        o = Ownership([], {}, {}, [], False)
        for a in assoc:
            p, qs = a["partition"], a["qos"]
            if not p:
                o.notes.append(f"any partition (association {a['account']}, QOS {','.join(qs) or 'none'}): an association "
                               "without a partition makes no partition own")
                continue
            if p in pol.never:
                o.notes.append(f"{p}: the config says never")
                continue
            normal = [q for q in qs if q not in preempted]
            if not normal:
                o.notes.append(f"{p} (association {a['account']}/{p}): every QOS of it ({','.join(qs) or 'none'}) is preempted by another")
                continue
            if p not in o.own:
                o.own.append(p)
                o.normal[p], o.why[p] = [], f"association {a['account']}/{p}, QOS {','.join(qs)}; nothing preempts {','.join(normal)}"
            o.normal[p] += [q for q in normal if q not in o.normal[p]]
    if not o.own:
        raise UsageError("no own partition: " + ("lanes.own lists only partitions the config says never" if o.pinned else
                         "none of your associations (sacctmgr show assoc user=$USER) names a partition with a QOS that "
                         "nothing preempts" + (f" ({'; '.join(o.notes)})" if o.notes else "")) +
                         ". Ask your lab or the cluster's admins which partitions are yours and pin them in your config: "
                         "lanes.own = [\"P\", ...] and partitions.\"P\".qos = \"its normal QOS\" (docs/guide.md: Your partitions (lanes))")
    return o


@dataclass(frozen=True)
class Lane:
    partition: str
    qos: str
    tier: str
    account: str
    exclude: str = ""
    gres: str | None = None          # an explicit lane's own GPU request (a caller's legacy lane list): it replaces the task's
    constraint: str | None = None    # ... and its own node features

    @property
    def name(self) -> str:
        return f"{self.partition}/{self.qos}"

    def task(self, t: "TaskSpec") -> "TaskSpec":
        """The task as this lane runs it: its own gres and constraint, when it has them, replace the task's."""
        if self.gres is None and self.constraint is None:
            return t
        n, typ = gres_request(self.gres) if self.gres is not None else (t.gpus, t.gpu_type)
        return TaskSpec(t.cpus, t.mem_mb, n, typ, t.time_s, self.constraint if self.constraint is not None else t.constraint)

    def with_overrides(self, *, gres: str | None = None, constraint: str | None = None, exclude: str | None = None) -> "Lane":
        if constraint:
            constraint_terms(constraint)
        if gres:
            gres_request(gres)
        return Lane(self.partition, self.qos, self.tier, self.account, self.exclude if exclude is None else exclude, gres, constraint)

    @property
    def killable(self) -> bool:
        return self.tier != "own"


@dataclass
class Derived:
    lanes: list                      # in placement order: tier, then preference
    dropped: list                    # (partition, qos, why)
    ownership: Ownership | None = None


def _effective_mode(snap: Snapshot, qos: str, partition: str) -> str:
    m = (snap.qos.get(qos) or {}).get("mode", "")
    if m in ("", "cluster"):
        m = (snap.partitions.get(partition) or {}).get("preempt_mode") or snap.config.get("PreemptMode", "").lower()
    return m


def killable_why_not(snap: Snapshot, owner_qos: str | None, qos: str, partition: str) -> str | None:
    """None when Q is verified killable on P (preempted by the owner's QOS, and requeued), else why not."""
    if not owner_qos:
        return f"no owner QOS known for {partition}"
    if "qos" not in snap.config.get("PreemptType", ""):
        return f"PreemptType {snap.config.get('PreemptType')!r} is not preempt/qos: preemption cannot be verified from QOS"
    if qos not in (snap.qos.get(owner_qos) or {}).get("preempt", []):
        return f"{owner_qos} does not list {qos} in Preempt"
    mode = _effective_mode(snap, qos, partition)
    if "requeue" not in mode:
        return f"{qos} on {partition} would be {mode or 'not'} preempted, not requeued"
    return None


def _access(snap: Snapshot, partition: str, qos: str) -> tuple[str | None, str | None]:
    """(account, None) when the user may submit (partition, qos), else (None, why)."""
    p = snap.partitions.get(partition)
    if p is None:
        return None, "scontrol does not list the partition"
    if p["state"].upper() != "UP":
        return None, f"partition state {p['state']}"
    accts = [a for a in snap.assoc if qos in a["qos"] and a["partition"] in ("", partition)]
    if not accts:
        return None, "no association for this QOS here"
    acct = accts[0]["account"]
    if (p["allow_accounts"] and "ALL" not in p["allow_accounts"] and acct not in p["allow_accounts"]) or acct in p["deny_accounts"]:
        return None, f"partition closed to account {acct}"
    if (p["allow_qos"] and "ALL" not in p["allow_qos"] and qos not in p["allow_qos"]) or qos in p["deny_qos"]:
        return None, f"partition does not allow QOS {qos}"
    if p["allow_groups"] and "ALL" not in p["allow_groups"] and not set(p["allow_groups"]) & set(snap.groups):
        return None, "partition closed to the user's groups"
    return acct, None


def derive(snap: Snapshot, pol: Policy) -> Derived:
    """The lanes this user may use, with tiers from ownership and evidence (module docstring)."""
    own_of = ownership(snap.assoc, snap.qos, pol)
    partitions = []
    for n in snap.nodes:
        if n.partition not in partitions:
            partitions.append(n.partition)
    qos_names = sorted({q for a in snap.assoc for q in a["qos"]})
    lanes, dropped = [], []
    for p in partitions:
        if p in pol.never:
            dropped.append((p, "*", "the config says never"))
            continue
        own = p in own_of.own
        if not own and p not in pol.borrow_owner:
            dropped.append((p, "*", "not own and not in the config's borrow_owner"))
            continue
        for q in qos_names:
            acct, why = _access(snap, p, q)
            if why:
                if any(q in a["qos"] and a["partition"] in ("", p) for a in snap.assoc):
                    dropped.append((p, q, why))
                continue
            if own and q in own_of.normal[p]:
                tier = "own"
            else:
                owners = own_of.normal[p] if own else [pol.borrow_owner[p]]
                kws = [killable_why_not(snap, o, q, p) for o in owners]
                kw = None if None in kws else kws[0]
                if own and kw and not any(q in (snap.qos.get(o) or {}).get("preempt", []) for o in snap.qos):
                    tier = "own"                              # another QOS of ours that nothing preempts
                elif kw:
                    dropped.append((p, q, kw))
                    continue
                elif not own and not pol.borrow:
                    dropped.append((p, q, "borrowing is off (lanes.borrow = false)"))
                    continue
                else:
                    tier = "own-killable" if own else "borrowed"
            lanes.append(Lane(p, q, tier, acct, pol.exclude.get(p, "")))
    pref = {p: k for k, p in enumerate(own_of.own)}
    lanes.sort(key=lambda ln: (TIERS.index(ln.tier), pref.get(ln.partition, len(pref)), partitions.index(ln.partition)))
    return Derived(lanes, dropped, own_of)


def restrict(d: Derived, names: list[str]) -> list[Lane]:
    """The derived lanes named `partition/qos` (a stage's restriction); a name not derived is refused with why."""
    by = {ln.name: ln for ln in d.lanes}
    bad = [n for n in names if n not in by]
    if bad:
        why = {f"{p}/{q}": w for p, q, w in d.dropped}
        raise UsageError("lanes not available: " + "; ".join(f"{n} ({why.get(n, 'not derived from the cluster and the profile')})" for n in bad))
    return [by[n] for n in names]


# ------------------------------------------------------------------ the task
@dataclass(frozen=True)
class TaskSpec:
    cpus: int
    mem_mb: float
    gpus: int
    gpu_type: str | None
    time_s: float
    constraint: str | None = None

    @classmethod
    def parse(cls, s: str) -> "TaskSpec":
        """``cpus=8 mem=48G gres=gpu:rtxpro6000:1 time=4h [constraint=rtxpro]``; cpus, mem and time are required."""
        kv = dict(x.split("=", 1) for x in s.split() if "=" in x)
        bad = sorted(set(kv) - {"cpus", "mem", "gres", "time", "constraint"})
        if bad or not {"cpus", "mem", "time"} <= set(kv):
            raise UsageError(f"--for {s!r}: cpus=N mem=SIZE time=DURATION [gres=gpu[:TYPE]:N] [constraint=FEATURES]")
        mem = parse_mem_mb(kv["mem"], bare_unit="M")
        t = parse_duration_s(kv["time"]) if ":" in kv["time"] or kv["time"].isdigit() else _human_s(kv["time"])
        if mem is None or not t:
            raise UsageError(f"--for {s!r}: mem like 48G, time like 4h, 90m or 04:00:00")
        n, typ = gres_request(kv.get("gres"))
        if kv.get("constraint"):
            constraint_terms(kv["constraint"])
        return cls(int(kv["cpus"]), mem, n, typ, t, kv.get("constraint"))


def _human_s(s: str) -> float | None:
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([smhd])", s)
    return float(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)] if m else None


def constraint_terms(c: str) -> tuple[str, list[str]]:
    """``("&" | "|", features)``; anything richer cannot be checked against the nodes and is refused."""
    c = str(c).strip()
    if re.search(r"[\[\]()*!]", c) or ("&" in c and "|" in c):
        raise UsageError(f"constraint {c!r}: a feature, or features joined by & or by | (not both, no brackets, counts or negation)")
    op = "|" if "|" in c else "&"
    return op, [t.strip() for t in c.split(op) if t.strip()]


def billing(t: TaskSpec, weights: dict, max_tres: bool, gpu_type: str | None = None) -> float:
    """One task's billing on a partition (TRESBillingWeights; PriorityFlags=MAX_TRES: the largest weighted local TRES,
    else their sum; no weights: Slurm bills allocated CPUs)."""
    if not weights:
        return float(t.cpus)
    typ = gpu_type or t.gpu_type
    w_gpu = weights.get(f"gres/gpu:{typ}", weights.get("gres/gpu", 0.0)) if t.gpus else 0.0
    if t.gpus and typ is None and "gres/gpu" not in weights:      # untyped: bill as the dearest type it may get
        w_gpu = max([v for k, v in weights.items() if k.startswith("gres/gpu:")], default=0.0)
    terms = [t.cpus * weights.get("cpu", 0.0), t.mem_mb / 1024.0 * weights.get("mem", 0.0), t.gpus * w_gpu]
    return max(terms) if max_tres else sum(terms)


# ------------------------------------------------------------------ placement
@dataclass
class Placement:
    lane: Lane
    indices: list
    now: int
    ceiling: int
    why: str


class Allocator:
    """Places tasks over lanes against one snapshot; carries what it placed across the calls of one submission."""

    def __init__(self, snap: Snapshot):
        self.snap = snap
        self.idle = {(n.name, n.partition): self._idle(n) for n in snap.nodes}
        reserved = {h for r in snap.reservations if r["state"].upper() == "ACTIVE" for h in r["nodes"]}
        self.reserved = reserved
        self.held: dict = {}             # qos -> {TRES: in use now, "jobs": n}   (concurrency)
        self.submitted: dict = {}        # qos -> pending + running elements      (MaxSubmitPU)
        for j in snap.jobs:
            qs = self._qoses(j["partition"], j["qos"])
            for q in qs:
                self.submitted[q] = self.submitted.get(q, 0) + 1
            if j["state"] == "RUNNING" or (j["state"] == "PENDING" and j["reason"] not in UNHELD):
                u = self._job_usage(j)
                for q in qs:
                    self._take(q, u)

    def _qoses(self, partition: str, qos: str) -> list[str]:
        """The QOSes whose limits apply: the job's and the partition's (Slurm counts a job in both when they differ)."""
        pq = self.snap.partition_qos(partition)
        return [qos] + ([pq] if pq and pq != qos else [])

    @staticmethod
    def _idle(n: Node) -> dict:
        return {"cpus": n.cpus_idle, "mem": n.mem_total_mb - n.mem_alloc_mb, "gpus": {t: c - n.gpus_used.get(t, 0) for t, c in n.gpus_total.items()}}

    def _job_usage(self, j: dict) -> dict:
        a = j.get("alloc") or {}
        if a:                                                       # Slurm's own numbers (tres-alloc)
            return {k: v for k, v in a.items() if k in LIMIT_KEYS or k.startswith("gres/gpu")}
        t = TaskSpec(j["cpus"], j["mem_mb"] * max(j["nodes"], 1), j["gpus"], j["gpu_type"], 0)
        return self.usage(t, j["partition"], j["gpu_type"])

    def usage(self, t: TaskSpec, partition: str, gpu_type: str | None = None) -> dict:
        """The TRES one task holds, under the names of QOS limits."""
        p = self.snap.partitions.get(partition) or {}
        typ = gpu_type or t.gpu_type
        u = {"cpu": float(t.cpus), "mem": t.mem_mb, "node": 1.0, "billing": billing(t, p.get("weights", {}), self.snap.max_tres, typ)}
        if t.gpus:
            u["gres/gpu"] = float(t.gpus)
            if typ:
                u[f"gres/gpu:{typ}"] = float(t.gpus)
        return u

    def _take(self, qos: str, u: dict) -> None:
        h = self.held.setdefault(qos, {"jobs": 0.0})
        h["jobs"] += 1
        for k, v in u.items():
            h[k] = h.get(k, 0.0) + v

    def _qos_room(self, qos: str, u: dict, now: bool) -> tuple[float, str]:
        lim = self.snap.qos.get(qos)
        if lim is None:
            raise UsageError(f"QOS {qos}: sacctmgr does not list it")
        held = self.held.get(qos, {}) if now else {}
        best, why = math.inf, "no per-user limit"
        for k, cap in lim["tres"].items():
            if k not in LIMIT_KEYS and not k.startswith("gres/gpu"):
                raise UsageError(f"QOS {qos}: limit {k}={cap:g} is not one lanes count (cpu, mem, node, billing, gres/gpu[:type])")
            need = u.get(k, 0.0)
            if need > 0:
                n = (cap - held.get(k, 0.0)) // need
                if n < best:
                    best, why = max(n, 0), f"{qos} {k}={cap:g} per user, {need:g} per task" + (f", {held.get(k, 0.0):g} in use" if now else "")
        if lim["jobs"] is not None:
            n = lim["jobs"] - held.get("jobs", 0.0)
            if n < best:
                best, why = max(n, 0), f"{qos} MaxJobsPU={lim['jobs']}" + (f", {held.get('jobs', 0.0):g} running" if now else "")
        return best, why

    def submit_room(self, lane: Lane) -> tuple[float, str]:
        """How many more elements MaxSubmitPU allows for every QOS of the lane (every pending and running element counts)."""
        best, why = math.inf, "no submission limit"
        for q in self._qoses(lane.partition, lane.qos):
            cap = (self.snap.qos.get(q) or {}).get("submit")
            if cap is not None and cap - self.submitted.get(q, 0) < best:
                best, why = max(cap - self.submitted.get(q, 0), 0), f"{q} MaxSubmitPU={cap}, {self.submitted.get(q, 0)} submitted"
        return best, why

    def _nodes(self, lane: Lane, t: TaskSpec) -> list[Node]:
        t = lane.task(t)
        excl = expand_hosts(lane.exclude) | self.reserved
        op, feats = constraint_terms(t.constraint) if t.constraint else ("&", [])
        out = []
        for n in self.snap.nodes:
            if n.partition != lane.partition or not n.usable or n.name in excl:
                continue
            if feats and not (all if op == "&" else any)(f in n.features for f in feats):
                continue
            if t.gpus and not (n.gpus_total.get(t.gpu_type, 0) if t.gpu_type else max(n.gpus_total.values(), default=0)):
                continue
            out.append(n)
        return out

    def gpu_only(self, partition: str) -> bool:
        ns = [n for n in self.snap.nodes if n.partition == partition]
        return bool(ns) and all(sum(n.gpus_total.values()) for n in ns)

    @staticmethod
    def _fits(free: dict, t: TaskSpec) -> tuple[int, str | None]:
        """How many tasks `free` holds, and the GPU type they would get (an untyped request: one type with room)."""
        k = [free["cpus"] // t.cpus if t.cpus else math.inf, free["mem"] // t.mem_mb if t.mem_mb else math.inf]
        typ = t.gpu_type
        if t.gpus:
            if typ is None:
                typ = max(free["gpus"], key=lambda x: free["gpus"][x], default=None)
            k.append((free["gpus"].get(typ, 0) if typ is not None else 0) // t.gpus)
        return int(max(min(k), 0)), typ

    def unfit(self, lane: Lane, t: TaskSpec) -> str | None:
        """Why the lane can never run this task, or None."""
        t = lane.task(t)
        p = self.snap.partitions.get(lane.partition) or {}
        if p.get("max_time_s") is not None and t.time_s > p["max_time_s"]:
            return f"time {t.time_s:g} s above {lane.partition}'s MaxTime {p['max_time_s']:g} s"
        if not t.gpus and self.gpu_only(lane.partition):
            return f"{lane.partition} is a GPU partition (every node has GPUs) and the task asks for none"
        return None

    def ceiling(self, lane: Lane, t: TaskSpec) -> tuple[int, str]:
        """The most tasks the lane could run at once (QOS limits from nothing, its usable nodes' whole resources)."""
        t = lane.task(t)
        bad = self.unfit(lane, t)
        if bad:
            return 0, bad
        q, why_q = min((self._qos_room(q, self.usage(t, lane.partition), False) for q in self._qoses(lane.partition, lane.qos)),
                       key=lambda x: x[0])
        nodes = self._nodes(lane, t)
        cap = sum(self._fits({"cpus": n.cpus_total, "mem": n.mem_total_mb, "gpus": dict(n.gpus_total)}, t)[0] for n in nodes)
        why_n = (f"{len(nodes)} usable node(s) of {lane.partition} hold {cap}" if nodes else
                 f"no usable node of {lane.partition}" + (f" with {t.gpu_type} GPUs" if t.gpu_type else (" with GPUs" if t.gpus else ""))
                 + (f" and {t.constraint}" if t.constraint else ""))
        return (int(q), why_q) if q <= cap else (cap, why_n)

    def _start_now(self, lane: Lane, t: TaskSpec) -> bool:
        t = lane.task(t)
        if self.unfit(lane, t) or self.submit_room(lane)[0] < 1:
            return False
        for n in self._nodes(lane, t):
            k, typ = self._fits(self.idle[(n.name, n.partition)], t)
            if k < 1:
                continue
            u = self.usage(t, lane.partition, typ)
            if any(self._qos_room(q, u, True)[0] < 1 for q in self._qoses(lane.partition, lane.qos)):
                return False
            for (name, _), f in self.idle.items():                  # the node's resources are shared by its partitions
                if name == n.name:
                    f["cpus"] -= t.cpus
                    f["mem"] -= t.mem_mb
                    if t.gpus:
                        f["gpus"][typ] = f["gpus"].get(typ, 0) - t.gpus
            for q in self._qoses(lane.partition, lane.qos):
                self._take(q, u)
                self.submitted[q] = self.submitted.get(q, 0) + 1
            return True
        return False

    def place(self, lanes: list[Lane], t: TaskSpec, indices: list, *, requeue: str, dependent: bool = False,
              throttle: int | None = None) -> list[Placement]:
        """The tasks `indices` over `lanes` (module docstring). `requeue` is the executable's declaration (never, restart,
        resumable): killable and borrowed lanes only for restart or resumable."""
        if requeue not in REQUEUE:
            raise UsageError(f"requeue {requeue!r}: one of {', '.join(REQUEUE)} (the executable's declaration; no default)")
        safe = requeue != "never"
        use = [ln for ln in lanes if ln.tier == "own" or safe]
        if not use:
            raise UsageError("no lane: every lane given is killable and the task is not requeue-safe (requeue = never)")
        got: dict = {ln: [] for ln in use}
        now: dict = {ln: 0 for ln in use}
        queued = []
        starters = set() if dependent else set(indices[: throttle if throttle else len(indices)])
        for i in indices:
            if i in starters:
                for ln in use:
                    if self._start_now(ln, t):
                        got[ln].append(i)
                        now[ln] += 1
                        break
                else:
                    queued.append(i)
            else:
                queued.append(i)
        qlanes = [ln for ln in use if ln.tier != "borrowed"]          # never queued on another lab's partition
        ceil = {ln: self.ceiling(ln, t) for ln in use}
        if queued:
            room = {ln: self.submit_room(ln)[0] for ln in qlanes}
            if not qlanes or sum(c for ln, (c, _) in ceil.items() if ln in qlanes) == 0:
                raise UsageError("no lane can ever run these tasks: " + "; ".join(f"{ln.name} ({ln.tier}): {ceil[ln][1]}" for ln in use))
            share = {ln: ceil[ln][0] for ln in qlanes}
            if any(math.isinf(v) for v in share.values()):
                share = {ln: (1 if math.isinf(v) else 0) for ln, v in share.items()}
            left = list(queued)
            while left:
                cand = [ln for ln in qlanes if share[ln] > 0 and room[ln] >= 1]
                if not cand:
                    lim = "; ".join(f"{ln.name}: {self.submit_room(ln)[1]}" for ln in qlanes)
                    raise UsageError(f"the submission budgets cannot hold {len(left)} more task(s) ({lim}): nothing placed")
                total = sum(share[ln] for ln in cand)
                num = {ln: len(left) * share[ln] for ln in cand}
                n = {ln: int(min(num[ln] // total, room[ln])) for ln in cand}
                extra = len(left) - sum(n.values())
                for ln in sorted(cand, key=lambda ln: (-(num[ln] % total), cand.index(ln))):
                    if extra <= 0:
                        break
                    if n[ln] < room[ln]:
                        n[ln] += 1
                        extra -= 1
                if sum(n.values()) == 0:
                    n[cand[0]] = 1
                for ln in cand:
                    take, left = left[: n[ln]], left[n[ln]:]
                    got[ln] += take
                    room[ln] -= len(take)
                    for q in self._qoses(ln.partition, ln.qos):
                        self.submitted[q] = self.submitted.get(q, 0) + len(take)
        return [Placement(ln, sorted(got[ln]), now[ln], ceil[ln][0],
                          f"estimate: {now[ln]} of {len(got[ln])} can start now; ceiling {ceil[ln][0]} ({ceil[ln][1]})")
                for ln in use if got[ln]]


# ------------------------------------------------------------------ what a lane adds to sbatch
def sbatch_args(lane: Lane, t: TaskSpec, *, requeue: str, grace_s: float | None) -> list[str]:
    """Partition, QOS, account, exclusions, an explicit --requeue/--no-requeue (ELSC has JobRequeue=1), the minute-rounded
    time limit, and on a borrowed lane the deadline that keeps it from waiting there: now + that limit + the grace."""
    if requeue not in REQUEUE:
        raise UsageError(f"requeue {requeue!r}: one of {', '.join(REQUEUE)}")
    if lane.killable and requeue == "never":
        raise UsageError(f"{lane.name} is {lane.tier}: only requeue-safe executables (restart, resumable) may use it")
    a = ["-p", lane.partition, "--qos", lane.qos, "--account", lane.account]
    if lane.exclude:
        a += ["--exclude", lane.exclude]
    if lane.gres:
        a.append(f"--gres={lane.gres}")
    if lane.constraint:
        a += ["-C", lane.constraint]
    a.append("--requeue" if requeue != "never" else "--no-requeue")
    limit = math.ceil(t.time_s / 60) * 60                        # minute-rounded, as Slurm keeps it; no --time-min
    a += ["-t", str(int(limit // 60))]
    if lane.tier == "borrowed":
        if not grace_s or grace_s <= 0:
            raise UsageError(f"{lane.name} is borrowed: a grace (lanes.borrow_grace_s) is required")
        a.append(f"--deadline=now+{int(limit + grace_s)}")    # relative to sbatch's own clock on the cluster
    return a


def check_array(indices: list[int], snap: Snapshot) -> None:
    """Refuse indices Slurm cannot hold in one array (MaxArraySize = n allows 0..n-1); remapping is the planner's (B2)."""
    m = snap.max_array_size
    if m is not None and indices and (max(indices) >= m or len(indices) > m):
        raise UsageError(f"array indices up to {max(indices)} ({len(indices)} tasks): MaxArraySize={m} allows 0..{m - 1}; "
                         "split the work or remap its indices")
