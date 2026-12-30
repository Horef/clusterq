"""What a submission may push off the nodes: preemption seen from the preemptor's side (docs/design.md section 18).

Pure: the cluster's state (a Snapshot) and what one submission asks for (a Request) in; a refusal, a one-line note or
nothing out. Everything comes from Slurm's own tables: which QOS preempts which (`sacctmgr show qos`, PreemptType,
the preempt modes), the association's default QOS, the partitions, the idle resources and the running jobs.

    notes = displace.guard(snapshot_text, res, slurm_args, tasks, may_displace)   # submit and retry: refuses, or notes
    notes = displace.guard_chain(snap, chain_name, subs, resources, may_displace)  # a chain's physical submissions

Both read `request_of_submit` (clusterq's resources, --slurm-arg, SBATCH_*), `assess` (can it push anyone off? does
it ask for whole nodes?), `refusal` and `note` (None: free room now, or nobody to push off).

`history_script` / `history_line` are the look back after a run ended: others' jobs Slurm preempted on its nodes
just before its tasks started there.
"""

from __future__ import annotations

import math
import shlex
from dataclasses import dataclass

from . import snapshot as S
from .common import Unreachable, UsageError, compress_indices, parse_mem_mb
from .lanes import constraint_terms, effective_mode
from .slurm import expand_hosts, gres_request, parse_config, parse_slurm_epoch

# sbatch's long options this module reads, with the neighbours that make a shortened spelling ambiguous (sbatch
# takes any unambiguous prefix: --exclusi is --exclusive, --q is neither --qos nor --quiet)
LONG = ("account", "acctg-freq", "constraint", "contiguous", "cpus-per-gpu", "cpus-per-task", "exclude", "exclusive",
        "gpus", "gpus-per-node", "gres", "gres-flags", "mem", "mem-bind", "mem-per-cpu", "mem-per-gpu", "nodefile",
        "nodelist", "nodes", "ntasks", "ntasks-per-node", "parsable", "partition", "qos", "quiet")
SHORT = {"A": "account", "C": "constraint", "c": "cpus-per-task", "G": "gpus", "N": "nodes", "n": "ntasks",
         "p": "partition", "q": "qos", "w": "nodelist", "x": "exclude"}
NO_VALUE = ("contiguous", "exclusive", "parsable", "quiet")     # --exclusive takes a value only as --exclusive=V


def sbatch_options(args: list[str]) -> dict[str, str]:
    """The options of `LONG` among sbatch arguments -> their last value ("" for a flag), as sbatch would read them."""
    out: dict[str, str] = {}
    i = 0
    while i < len(args):
        a, name, value = args[i], None, None
        if a.startswith("--") and len(a) > 2:
            key, eq, v = a[2:].partition("=")
            match = [key] if key in LONG else [k for k in LONG if k.startswith(key)]
            if len(match) == 1:
                name, value = match[0], v if eq else None
        elif a.startswith("-") and len(a) > 1 and a[1] in SHORT:
            name, value = SHORT[a[1]], a[2:] or None
        if name:
            if value is None and name not in NO_VALUE and i + 1 < len(args):
                i += 1
                value = args[i]
            out[name] = value or ""
        i += 1
    return out


@dataclass
class Request:
    """What one submission asks of Slurm, as far as displacing others goes. None: not asked (Slurm's default)."""

    partition: str | None = None
    qos: str | None = None
    account: str | None = None
    cpus: int = 1                    # per Slurm task
    ntasks: int = 1
    nodes: int = 1
    mem_mb: float | None = None      # per node
    mem_per_cpu_mb: float | None = None
    gpus: int = 0
    gpu_type: str | None = None
    constraint: str = ""
    nodelist: str = ""
    exclude: str = ""
    exclusive: str = ""              # where --exclusive comes from ("": not asked)
    mem_from: str = ""               # where the memory request comes from


def _int(v: str, default: int) -> int:
    head = str(v).split("-")[0].strip()          # --nodes 2-4: the fewest
    return int(head) if head.isdigit() and int(head) > 0 else default


def _apply(req: Request, opts: dict[str, str], source: str) -> None:
    for key in ("partition", "qos", "account", "constraint", "nodelist", "exclude"):
        if opts.get(key):
            setattr(req, key, opts[key])
    if "exclusive" in opts:
        req.exclusive = source
    if "cpus-per-task" in opts:
        req.cpus = _int(opts["cpus-per-task"], req.cpus)
    if "ntasks" in opts:
        req.ntasks = _int(opts["ntasks"], req.ntasks)
    if "nodes" in opts:
        req.nodes = _int(opts["nodes"], req.nodes)
    for key, attr in (("mem", "mem_mb"), ("mem-per-cpu", "mem_per_cpu_mb")):
        if key in opts:
            mb = parse_mem_mb(opts[key], bare_unit="M")
            if mb is not None:
                setattr(req, attr, mb)
                req.mem_from = f"--{key} from {source}"
                if attr == "mem_per_cpu_mb":
                    req.mem_mb = None
    for key in ("gres", "gpus", "gpus-per-node"):
        v = opts.get(key)
        if not v:
            continue
        if key == "gres":
            if "gpu" not in v:
                continue
            v = next(x for x in v.split(",") if "gpu" in x)
        else:
            v = f"gpu:{v}"
        try:
            req.gpus, req.gpu_type = gres_request(v)
        except (UsageError, ValueError):
            pass                                  # a shape clusterq does not count: sbatch reads it, the note does not


ENV_OPTS = {"SBATCH_PARTITION": "partition", "SBATCH_QOS": "qos", "SBATCH_ACCOUNT": "account",
            "SBATCH_CONSTRAINT": "constraint", "SBATCH_EXCLUSIVE": "exclusive", "SBATCH_MEM_PER_NODE": "mem",
            "SBATCH_MEM_PER_CPU": "mem-per-cpu", "SBATCH_GRES": "gres", "SBATCH_GPUS": "gpus"}


def request_of_submit(res: dict, slurm_args: list[str], env: dict[str, str] | None = None) -> Request:
    """sbatch's own precedence: SBATCH_* in the submitting shell, then clusterq's flags (`res`: partition, qos,
    exclude, cpus, mem, gpus, gres, constraint), then the raw arguments, which come last on the line and win."""
    req = Request()
    for name, key in ENV_OPTS.items():
        if env and name in env:
            _apply(req, {key: env[name]}, f"{name} in the cluster's shell")
    flags = {"partition": res.get("partition"), "qos": res.get("qos"), "exclude": res.get("exclude"),
             "constraint": res.get("constraint"), "cpus-per-task": res.get("cpus"), "gpus": res.get("gpus"),
             "gres": res.get("gres"), "mem": res.get("mem")}
    _apply(req, {k: str(v) for k, v in flags.items() if v not in (None, "")}, "the job's resources")
    _apply(req, sbatch_options(list(slurm_args)), "--slurm-arg")
    return req


def partitions_of(snap, req: Request) -> list[str]:
    if req.partition:
        return [p for p in req.partition.split(",") if p]
    return [p for p, v in snap.partitions.items() if v.get("default")][:1]


def whole_reasons(snap, req: Request) -> list[str]:
    """Why the job asks for whole nodes, in words; [] when it does not. `snap` may be None (nothing read)."""
    out = []
    if req.exclusive:
        out.append(f"--exclusive from {req.exclusive}")
    if req.mem_mb == 0 or (req.mem_mb is None and req.mem_per_cpu_mb == 0):
        out.append(f"a memory request of 0, which is all of a node's memory ({req.mem_from})")
    if snap is not None:
        out += [f"partition {p} gives a job its whole nodes" for p in partitions_of(snap, req)
                if (snap.partitions.get(p) or {}).get("whole_nodes")]
    return out


def _assoc_rows(snap, account: str | None, partition: str) -> list[dict]:
    rows = [a for a in snap.assoc if not account or a["account"] == account]
    return [a for a in rows if a["partition"] == partition] or [a for a in rows if not a["partition"]]


def qos_candidates(snap, req: Request, partition: str) -> list[str]:
    """The QOS the job will run under. Asked for: that one. Else Slurm's choice: the association's DefaultQOS, else
    its only QOS, else "normal"; when the associations do not say, every QOS they allow (any of them may be it)."""
    if req.qos:
        return [q for q in req.qos.split(",") if q]
    rows = _assoc_rows(snap, req.account or snap.default_account, partition)
    for a in rows:
        if a.get("default_qos"):
            return [a["default_qos"]]
    allowed = sorted({q for a in (rows or snap.assoc) for q in a["qos"]})
    if len(allowed) > 1 and rows and "normal" in allowed:
        return ["normal"]
    return allowed


def victims_of(snap, qos: str, partition: str) -> list[str] | None:
    """The QOSes whose running jobs a `qos` job may push off; None when it cannot be told from QOS preemption."""
    ptype = snap.config.get("PreemptType", "")
    if "none" in ptype:
        return []
    if "qos" not in ptype:
        return None
    return [v for v in (snap.qos.get(qos) or {}).get("preempt", [])
            if effective_mode(snap, v, partition) not in ("", "off")]


@dataclass
class Risk:
    partitions: list                 # where it may run ([""]: Slurm's default, not listed)
    qos: list                        # the QOSes it may run under that push others off
    victims: list                    # the QOSes of the jobs they push off
    unverified: str                  # why preemption cannot be judged ("": it can)
    whole: list                      # why it asks for whole nodes

    @property
    def displaces(self) -> bool:
        return bool(self.qos or self.unverified)

    @property
    def refuses(self) -> bool:
        return self.displaces and bool(self.whole)


def assess(snap, req: Request) -> Risk:
    parts = partitions_of(snap, req) or [""]
    qos, victims, unverified = [], [], ""
    for p in parts:
        for q in qos_candidates(snap, req, p):
            v = victims_of(snap, q, p)
            if v is None:
                unverified = f"PreemptType {snap.config.get('PreemptType') or 'unknown'}: clusterq reads QOS preemption only"
                continue
            if v and q not in qos:
                qos.append(q)
            victims += [x for x in v if x not in victims]
    return Risk(parts, qos, victims, unverified, whole_reasons(snap, req))


def gentle_qos(snap, req: Request, partitions: list[str]) -> list[str]:
    """The QOSes this account may use there that push nobody off, the ones others may preempt (the killable) first."""
    out: list[str] = []
    for p in partitions:
        info = snap.partitions.get(p) or {}
        for a in _assoc_rows(snap, req.account or snap.default_account, p):
            for q in a["qos"]:
                if ((info.get("allow_qos") and "ALL" not in info["allow_qos"] and q not in info["allow_qos"])
                        or q in info.get("deny_qos", [])):
                    continue
                if q not in out and victims_of(snap, q, p) == []:
                    out.append(q)
    return sorted(out, key=lambda q: not preemptible(snap, q))


def preemptible(snap, qos: str) -> bool:
    return any(qos in v.get("preempt", []) for v in snap.qos.values())


def refusal(snap, req: Request, risk: Risk, *, how_qos: str = "", flag: str = "--may-displace") -> str:
    """The sentence a refused submission gets: why, and the ways out. `how_qos` replaces the default advice for
    choosing another QOS (chains choose it by lane)."""
    why = f"not submitted: this job asks for whole nodes ({'; '.join(risk.whole)}), and "
    if risk.qos:
        why += (f"its QOS {', '.join(risk.qos)} may push other people's running jobs off them (it preempts "
                f"{', '.join(risk.victims)}: Slurm requeues or cancels such jobs without asking their owners)")
    else:
        why += f"clusterq cannot tell whether that pushes other people's running jobs off them ({risk.unverified})"
    ways = []
    gentle = gentle_qos(snap, req, risk.partitions) if risk.qos else []
    if gentle:
        advice = how_qos.format(qos=gentle[0]) if how_qos else f"add --qos {gentle[0]}"
        also = ("; others may push it off in turn, so declare requeue restart or resumable if the command can take that"
                if preemptible(snap, gentle[0]) else "")
        ways.append(f"run it under a QOS that pushes nobody off: {advice} (it then waits for free nodes{also})")
    elif risk.qos:
        ways.append("(your account has no QOS here that pushes nobody off)")
    shared = " (and use a partition that shares its nodes)" if any(w.startswith("partition ") for w in risk.whole) else ""
    ways.append(f"ask for the cores, memory and GPUs it needs instead of whole nodes{shared}")
    ways.append(f"if pushing others off is what you mean: {flag} (recorded with the run)")
    return (why + ". It happens when the job starts, which may be hours from now: an idle cluster now says nothing. "
            "Ways out:\n" + "\n".join(f"  - {w}" for w in ways))


def _eligible(snap, req: Request, partitions: list[str]) -> list:
    """The usable nodes of the partitions that could run one task of the request."""
    reserved = {h for r in snap.reservations if r["state"].upper() == "ACTIVE" for h in r["nodes"]}
    excluded = expand_hosts(req.exclude) | reserved
    only = expand_hosts(req.nodelist)
    try:
        op, feats = constraint_terms(req.constraint) if req.constraint else ("&", [])
    except UsageError:
        op, feats = "&", []                      # a richer constraint: every node of the partition is counted
    out = {}
    for n in snap.nodes:
        if n.partition not in partitions or not n.usable or n.name in excluded or (only and n.name not in only):
            continue
        if feats and not (all if op == "&" else any)(f in n.features for f in feats):
            continue
        if req.gpus and not (n.gpus_total.get(req.gpu_type, 0) if req.gpu_type else sum(n.gpus_total.values())):
            continue
        out[n.name] = n
    return list(out.values())


def free_room(snap, req: Request, risk: Risk) -> tuple[int, list]:
    """How many tasks the eligible nodes' idle resources hold now, and those nodes."""
    nodes = _eligible(snap, req, risk.partitions)
    cpus = math.ceil(req.cpus * req.ntasks / req.nodes)
    mem = req.mem_mb
    if mem is None:
        per_cpu = req.mem_per_cpu_mb
        if per_cpu is None:
            per_cpu = parse_mem_mb(snap.config.get("DefMemPerCPU", ""), bare_unit="M")
        mem = per_cpu * cpus if per_cpu else parse_mem_mb(snap.config.get("DefMemPerNode", ""), bare_unit="M") or 0.0
    slots = 0
    for n in nodes:
        free_mem = n.mem_total_mb - n.mem_alloc_mb
        free_gpu = {t: c - n.gpus_used.get(t, 0) for t, c in n.gpus_total.items()}
        if risk.whole:
            slots += n.cpus_idle == n.cpus_total and n.mem_alloc_mb == 0 and not any(n.gpus_used.values())
            continue
        k = [n.cpus_idle // cpus]
        if mem:
            k.append(free_mem // mem)
        if req.gpus:
            k.append((free_gpu.get(req.gpu_type, 0) if req.gpu_type else sum(free_gpu.values())) // req.gpus)
        slots += max(int(min(k)), 0)
    return int(slots // req.nodes), nodes


def note(snap, req: Request, risk: Risk, tasks: int) -> str | None:
    """One line, only when the job can push others off and the partition has no free room for all `tasks` now: how
    many running jobs of others are there that it may push off."""
    if not risk.qos:
        return None
    room, nodes = free_room(snap, req, risk)
    if room >= tasks:
        return None
    where = ", ".join(p for p in risk.partitions if p) or "the default partition"
    head = (f"{where} has free room for {room} of {tasks} task(s) now and QOS {', '.join(risk.qos)} preempts "
            f"{', '.join(risk.victims)}")
    if "jobs" in snap.config.get("PrivateData", "").lower():
        return head + ": others' jobs are hidden from you (PrivateData), so how many it may push off is unknown"
    if snap.running is None:
        return head + ": the running jobs could not be listed, so how many it may push off is unknown"
    names = {n.name for n in nodes}
    n = sum(1 for whose, qos, hosts in snap.running if whose != "me" and qos in risk.victims and hosts & names)
    if not n:
        return None
    return f"{head}: {n} running job(s) of others on its nodes are such jobs, and Slurm may requeue or cancel some to start this"


# ------------------------------------------------------------------ the two ways in
def guard(snapshot_text: str, res: dict, slurm_args: list[str], tasks: int, may_displace: bool) -> list[str]:
    """One command's submission (submit, retry) against the cluster's state read with it: refuses one that takes whole
    nodes from others without --may-displace, else returns the lines to print. When that state could not be read, a
    whole-node request is refused too (a failed query is no evidence that nobody is pushed off)."""
    try:
        snap, error = S.parse(snapshot_text), ""
    except (Unreachable, UsageError, KeyError, ValueError) as e:
        snap, error = None, str(e)
    req = request_of_submit(res, slurm_args, snap.env if snap else None)
    if snap is None:
        whole = whole_reasons(None, req)
        if whole and not may_displace:
            raise Unreachable(f"not submitted: this job asks for whole nodes ({'; '.join(whole)}), and clusterq could not "
                              f"read the cluster's preemption settings ({error}), so it cannot tell whether that pushes "
                              "others' jobs off. Try again, ask for cores and memory instead, or add --may-displace")
        return [f"WARNING: could not check whether this pushes other people's jobs off their nodes: {error}"]
    risk = assess(snap, req)
    if risk.refuses and not may_displace:
        raise UsageError(refusal(snap, req, risk))
    line = note(snap, req, risk, tasks)
    return [f"note: {line}"] if line else []


def guard_chain(snap, chain: str, subs: list[dict], resources: dict, may_displace: set | bool) -> list[str]:
    """The same for a chain's physical submissions (`resources`: run -> cpus, mem, gres, constraint; a retry's
    submission carries its own). `may_displace`: True, or the runs already submitted with it. Marks the allowed
    submissions; refuses before anything is submitted."""
    refused: list[tuple] = []
    by_lane: dict[str, tuple] = {}
    for s in subs:
        req = request_of_submit(s.get("res") or resources[s["run"]], s["sbatch"], snap.env)
        risk = assess(snap, req)
        allowed = may_displace is True or (bool(may_displace) and s["run"] in may_displace)
        if allowed:
            s["may_displace"] = True
        elif risk.refuses:
            refused.append((s, req, risk))
        tasks = len(s["indices"])
        if s["lane"] not in by_lane or tasks > by_lane[s["lane"]][2]:
            by_lane[s["lane"]] = (req, risk, tasks)
    if refused:
        s, req, risk = refused[0]
        stages = ", ".join(dict.fromkeys(x[0]["stage"] for x in refused))
        lane = f'restrict the stage to such a lane ("lanes": ["{risk.partitions[0]}/' + '{qos}"])'
        raise UsageError(f"chain {chain}, stage(s) {stages} (tasks {compress_indices(s['indices'])} on {s['lane']}): "
                         + refusal(snap, req, risk, how_qos=lane))
    lines = [note(snap, req, risk, tasks) for req, risk, tasks in by_lane.values()]
    return [x for x in dict.fromkeys(lines) if x]


# ------------------------------------------------------------------ after the run
# Matching is by node and time, because accounting keeps no link from a preempted job to the one that took its place.
# A victim's record ends when it is signalled; the preemptor starts once it has gone: at most KillWait plus the
# victim QOS's GraceTime later, plus BatchStartTimeout for the start itself. All three are the cluster's own settings.
HISTORY_HEAD = r"""set -u
export SLURM_TIME_FORMAT=%s
cq_at() { date -d "@$1" +%Y-%m-%dT%H:%M:%S 2>/dev/null || date -r "$1" +%Y-%m-%dT%H:%M:%S; }
cfg=$(scontrol show config) || { echo "scontrol show config failed" >&2; exit 23; }
qos=$(sacctmgr -nP show qos format=Name,Preempt,GraceTime) || { echo "sacctmgr show qos failed" >&2; exit 23; }
echo "@@CONFIG"; printf '%s\n' "$cfg" | grep -E '^(KillWait|BatchStartTimeout|PreemptType|PrivateData) '
echo "@@QOS"; printf '%s\n' "$qos"
w=$( { printf '%s\n' "$cfg" | awk '/^(KillWait|BatchStartTimeout) /{s += $3} END {print s + 0}'
       printf '%s\n' "$qos" | awk -F'|' '{d = 0; t = $3; if (split(t, p, "-") == 2) {d = p[1]; t = p[2]}
         split(t, a, ":"); s = d * 86400 + a[1] * 3600 + a[2] * 60 + a[3]; if (s > m) m = s} END {print m + 0}'
     } | awk '{s += $1} END {print s}')
cq_run() {   # run name, its job ids, a date before its first submission
  echo "@@RUN $1"
  own=$(sacct -D -X -n -P -j "$2" -S "$(cq_at "$3")" --format=QOS,Start,NodeList) || { echo "sacct failed" >&2; exit 23; }
  printf '%s\n' "$own"
  read -r lo hi nodes <<< "$(printf '%s\n' "$own" | awk -F'|' '$2 ~ /^[0-9]+$/ && $3 != "" && $3 != "None assigned" {
      if (lo == "" || $2 + 0 < lo) lo = $2 + 0; if ($2 + 0 > hi) hi = $2 + 0; if (!seen[$3]++) n = n (n ? "," : "") $3 }
      END {print lo, hi, n}')"
  [ -n "${nodes:-}" ] || return 0
  v=$(sacct -a -D -X -n -P -s PR -N "$nodes" -S "$(cq_at $((lo - w)))" -E "$(cq_at $((hi + w)))" --format=JobID,User,QOS,End,NodeList) \
    || { echo "sacct of preempted jobs failed" >&2; exit 23; }
  echo "@@VICTIMS"
  printf '%s\n' "$v" | awk -F'|' -v OFS='|' -v me="$USER" 'NF >= 5 {$2 = ($2 == me ? "me" : "other"); print}'
}
"""


def history_script(runs: list[tuple[str, list[str], float]]) -> str:
    """One read for several ended runs: (name, job ids, an epoch before their first submission). No user names come
    back: a victim's owner is "me" or "other"."""
    calls = [f"cq_run {shlex.quote(name)} {shlex.quote(','.join(jobs))} {int(since) - 86400}"   # a day's margin, as fetch takes
             for name, jobs, since in runs]
    return HISTORY_HEAD + "\n".join(calls) + '\necho "@@END"\n'


def history_lines(text: str) -> dict[str, str | None]:
    """The answer of `history_script` -> per run, the line `status` shows, or None."""
    sections: dict[str, list[str]] = {}
    runs: dict[str, tuple[list, list]] = {}
    cur, name = None, None
    for line in text.splitlines():
        if line.startswith("@@"):
            tag, _, rest = line[2:].partition(" ")
            if tag == "RUN":
                name = rest
                runs[name] = ([], [])
                cur = runs[name][0]
            elif tag == "VICTIMS":
                cur = runs[name][1]
            else:
                cur = sections.setdefault(tag, [])
        elif cur is not None and line.strip():
            cur.append(line)
    cfg = parse_config("\n".join(sections.get("CONFIG", [])))
    qos = {}
    for line in sections.get("QOS", []):
        q, preempt, grace = (line.split("|") + ["", ""])[:3]
        day, _, clock = grace.rpartition("-")
        secs = 0
        for part in clock.split(":"):
            secs = secs * 60 + int(part or 0)
        qos[q] = {"preempt": [x for x in preempt.split(",") if x], "grace": int(day or 0) * 86400 + secs}
    base = sum(int(cfg.get(k, "0").split()[0]) for k in ("KillWait", "BatchStartTimeout"))
    out: dict[str, str | None] = {}
    for name, (own, victims) in runs.items():
        out[name] = None
        starts = []
        for line in own:
            q, start, hosts = (line.split("|") + ["", ""])[:3]
            t = parse_slurm_epoch(start)
            if t is not None and qos.get(q, {}).get("preempt") and "qos" in cfg.get("PreemptType", ""):
                starts.append((q, t, expand_hosts(hosts)))
        if not starts:
            continue
        if "jobs" in cfg.get("PrivateData", "").lower():
            out[name] = "others preempted at its start: not visible to you (PrivateData hides others' jobs)"
            continue
        hit, window = set(), 0
        for line in victims:
            job, whose, q, end, hosts = (line.split("|") + [""] * 4)[:5]
            t = parse_slurm_epoch(end)
            if whose != "other" or t is None:
                continue
            w = base + qos.get(q, {}).get("grace", 0)
            nodes = expand_hosts(hosts)
            if any(q in qos[mine]["preempt"] and nodes & where and start - w <= t <= start + 1 for mine, start, where in starts):
                hit.add((job, t))
                window = max(window, w)
        if hit:
            out[name] = (f"others preempted at its start: {len(hit)} job(s) of others were preempted on its node(s) within "
                         f"{window} s before a task of it started there (Slurm records no link: matched by node and time)")
    return out
