"""Reading runs from the cluster and deriving each task's state (docs/design.md section 13; adopted runs, design.md section 4); rendering and the local cache."""

from __future__ import annotations

import json
import math
import re
import shlex
import time

from .common import (
    IN_FLIGHT,
    ORDER,
    TERMINAL,
    Unreachable,
    UsageError,
    expand_indices,
    fmt_dur,
    fmt_mem,
    fmt_slurm_time,
    parse_record,
    write_atomic,
)
from .config import Config, cache_dir
from .slurm import (
    SACCT_FIELDS,
    SLURM_ACTIVE,
    SLURM_FAILED,
    SLURM_RUNNING,
    SQUEUE_FMT,
    slurm_tables,
)
from .snapshot import READ_SCRIPT
from .transport import Remote, rq

# ------------------------------------------------------------------ reading state
# An adopted run's done files (`adopt --done`): per element ("k job index" in elements) and pattern, the newest
# modification time of a regular, non-empty match, or "-"; read in the run's cwd. Run after Slurm's state is read.
DONEF_SH = r"""  if [ -f "@D@/elements" ] && [ -s "@D@/done" ]; then echo "@@DONEF"
    C=$(cat "@D@/cwd" 2>/dev/null); C="${C:-$HOME}"; case $C in "~") C=$HOME;; "~/"*) C="$HOME/${C#\~/}";; esac
    if ! cd "$C" 2>/dev/null; then echo "@@NOCWD"
    else ( while read -r k j i; do n=0; while IFS= read -r p; do
        p="${p//\{task\}/$i}"; p="${p//\{job\}/$j}"; case $p in "~/"*) p="$HOME/${p#\~/}";; esac
        best=-; OIFS=$IFS; IFS=$'\n'
        for f in $p; do if [ -f "$f" ] && [ -s "$f" ]; then m=$(cqm "$f"); if [ "$best" = - ] || [ "$m" -gt "$best" ]; then best=$m; fi; fi; done
        IFS=$OIFS; echo "$k $n $best"; n=$((n + 1))
      done < "@D@/done"; done < "@D@/elements" ); cd "$HOME" || true; fi
  fi"""


def fetch_script(cfg: Config, runs: list[str], kinds=(), rev_cwd: str | None = None, exists_only=(),
                 cluster_state: bool = False) -> str:
    L = ["set -u", f"ROOT={rq(cfg.root)}", "ids=''", "since=''",
         'cqm() { stat -c %Y "$1" 2>/dev/null || stat -f %m "$1"; }']
    for r in runs:
        d = f"$ROOT/runs/{r}"
        L += [f'echo "@@RUN {r}"',
              f'if [ -f "{d}/spec.json" ]; then',
              f'  echo "@@SPEC"; cat "{d}/spec.json"; echo',
              f'  echo "@@SUBS"; cat "{d}/submissions.tsv" 2>/dev/null',
              f'  echo "@@INTENTS"; for f in "{d}"/subs/*.intent; do [ -f "$f" ] || continue; t=$(basename "$f" .intent); '
              f'{{ [ -f "{d}/subs/$t.job" ] && awk -F"\\t" -v t="$t" \'$6 == t {{ f = 1 }} END {{ exit !f }}\' "{d}/submissions.tsv"; }} '
              f'|| echo "$t $(cat "$f")"; done',
              f'  echo "@@CANCEL"; cat "{d}/cancelled" 2>/dev/null',
              f'  echo "@@DISPLACE"; cat "{d}/may_displace" 2>/dev/null',
              f'  echo "@@USAGE"; [ -f "{d}/usage.json" ] && echo recorded',
              f'  for j in $(cut -f1 "{d}/submissions.tsv" 2>/dev/null); do ids="$ids${{ids:+,}}$j"; done',
              f'  s=$(head -n1 "{d}/submissions.tsv" 2>/dev/null | cut -f4)',
              '  if [ -n "$s" ] && { [ -z "$since" ] || [ "$s" -lt "$since" ]; }; then since=$s; fi',
              'fi']
    for r in exists_only:
        L.append(f'[ -e "$ROOT/runs/{r}" ] && echo "@@EXISTS {r}"')
    for k in kinds:
        L += [f'echo "@@KIND {k}"', f'for f in "$ROOT/kinds/{k}"/*.json; do [ -f "$f" ] && {{ cat "$f"; echo; }}; done']
    if rev_cwd:
        c = rq(rev_cwd)
        L += ['echo "@@REV"', f'if [ -d {c} ]; then echo "dir yes"; else echo "dir no"; fi',
              f'git -C {c} rev-parse HEAD 2>/dev/null | sed "s/^/head /"',
              f'git -C {c} status --porcelain --untracked-files=no 2>/dev/null | head -n 3 | sed "s/^/dirty /"']
    if runs:
        L += ['echo "@@NOW $(date +%s)"', 'echo "@@SQUEUE"',
              f'if [ -n "$ids" ]; then squeue -h -r -u "$USER" -o {shlex.quote(SQUEUE_FMT)} || echo "@@ERR squeue exit $?"; fi',
              'echo "@@SACCT"',
              'if [ -n "$ids" ]; then '
              'sd=$(date -d "@$since" +%Y-%m-%d 2>/dev/null || date -r "$since" +%Y-%m-%d); '
              f'SLURM_TIME_FORMAT=%s sacct -n -P -j "$ids" -S "$sd" --format={SACCT_FIELDS} || echo "@@ERR sacct exit $?"; fi']
        # records after Slurm's state: an element Slurm already shows as ended has its record visible here
        for r in runs:
            d = f"$ROOT/runs/{r}"
            L += [f'echo "@@RUN {r}"', f'if [ -f "{d}/spec.json" ]; then',
              f'  echo "@@REC"; ( cd "{d}/tasks" 2>/dev/null && grep -H . -- *.start *.end 2>/dev/null )',
              f'  echo "@@PINS"; for f in "{d}"/pins/*; do [ -f "$f" ] || continue; t=$(basename "$f"); '
              f'while read -r c u i j; do s=none; '
              f'n=$(cd "$ROOT/runs/$u/tasks" 2>/dev/null && ls -1 "$i.$j".*.start "$i.$j".*.end 2>/dev/null | cut -d. -f3 | sort -n | tail -n1); '
              f'e="$ROOT/runs/$u/tasks/$i.$j.$n.end"; '
              f'if [ -n "$n" ] && [ -f "$e" ]; then s=$(grep -o "status=[a-z]*" "$e" | cut -d= -f2); elif [ -n "$n" ]; then s=started; fi; '
              f'echo "$t $c $u $i $j $s"; done < "$f"; done',
              DONEF_SH.replace("@D@", d),
              'fi']
    if cluster_state:        # the whole snapshot in the same call, its markers as ## so this answer's stay apart
        L += ['echo "@@SNAPSHOT"', "(", READ_SCRIPT.replace("@@", "##"), ")"]
    L.append('echo "@@END"')
    return "\n".join(L) + "\n"


class Run:
    """One run as read from the cluster; derive() fills each expected task's state."""

    def __init__(self, name: str):
        self.name = name
        self.exists = False
        self.spec: dict = {}
        self.subs: list[dict] = []
        self.intents: list[str] = []
        self.recs: dict[tuple[int, str, int], dict] = {}   # (index, job, restart) -> {'start': rec, 'end': rec}
        self.pins: dict[str, list[dict]] = {}              # token -> [{cond, up, index, job, status}]
        self.cancels: list[tuple[set[int], int]] = []
        self.usage_recorded = False
        self.tasks: dict[int, dict] = {}
        self.donef: dict[tuple[int, int], float | None] = {}   # adopted: (element, pattern) -> newest fresh-candidate mtime
        self.nocwd = False
        self.may_displace = False             # some submission of it was given --may-displace
        self.preempted: str | None = None     # after it ended: others' jobs preempted at its start (`status` asks once)

    @property
    def adopted(self) -> bool:
        return bool(self.spec.get("adopted"))

    @property
    def coverage_unknown(self) -> bool:
        """An adopted run with a job whose elements accounting never listed: what is shown is all that was observed."""
        return self.adopted and any(j.get("coverage") == "observed only" for j in self.spec.get("jobs", {}).values())

    @property
    def indices(self) -> list[int]:
        return self.spec.get("indices", [])

    def latest(self) -> dict[int, dict]:
        out = {}
        for s in self.subs:
            for i in s["indices"]:
                out[i] = s
        return out

    def counts(self) -> dict[str, int]:
        c = {k: 0 for k in ORDER}
        for t in self.tasks.values():
            c[t["state"]] += 1
        return c

    def finished(self) -> bool:
        return bool(self.tasks) and all(t["state"] in TERMINAL for t in self.tasks.values())

    def all_done(self) -> bool:
        return self.counts()["done"] == len(self.indices)

    def in_flight_jobs(self) -> list[str]:
        return sorted({t["job"] for t in self.tasks.values() if t["state"] in IN_FLIGHT and t["job"]}, key=int)

    def execution(self, i: int, job: str) -> tuple[dict | None, dict | None, int]:
        """The latest execution of index i in job: (start, end, restart); end only if it belongs to that start."""
        rs = [k[2] for k in self.recs if k[0] == i and k[1] == job]
        if not rs:
            return None, None, -1
        r = max(rs)
        e = self.recs[(i, job, r)]
        return e.get("start"), e.get("end"), r


def parse_fetch(out: str) -> tuple[dict[str, Run], dict]:
    if not out.rstrip().endswith("@@END"):
        raise Unreachable("the cluster's answer was cut short (no @@END); try again")
    runs: dict[str, Run] = {}
    extra: dict = {"kinds": {}, "rev": {}, "exists": set(), "squeue": [], "sacct": [], "errors": [], "now": time.time()}
    cur: Run | None = None
    section = kind = None
    spec_lines: list[str] = []

    def close_spec():
        nonlocal spec_lines
        if section == "SPEC" and cur is not None:
            txt = "\n".join(spec_lines).strip()
            cur.spec = json.loads(txt) if txt else {}
            cur.exists = True
        spec_lines = []

    for line in out.splitlines():
        if line.startswith("@@"):
            close_spec()
            tag, _, rest = line[2:].partition(" ")
            section = tag
            if tag == "RUN":
                cur = runs.setdefault(rest, Run(rest))
            elif tag == "EXISTS":
                extra["exists"].add(rest)
            elif tag == "KIND":
                kind = rest
                extra["kinds"][kind] = []
            elif tag == "ERR":
                extra["errors"].append(rest)
            elif tag == "NOW":
                extra["now"] = float(rest)
            elif tag == "NOCWD" and cur is not None:
                cur.nocwd = True
            continue
        if not line.strip() and section != "SPEC":
            continue
        if section == "SPEC":
            spec_lines.append(line)
        elif section == "SUBS":
            f = line.split("\t")
            cur.subs.append({"job": f[0], "attempt": int(f[1]), "indices": expand_indices(f[2]) if f[2] else [],
                             "epoch": int(f[3]), "res": json.loads(f[4]) if len(f) > 4 and f[4] else {},
                             "token": f[5] if len(f) > 5 else "", "offset": int(f[6]) if len(f) > 6 and f[6] else 0})
        elif section == "INTENTS":
            cur.intents.append(line.split()[0])
        elif section == "REC":
            fname, _, body = line.partition(":")
            m = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)\.(start|end)", fname)
            if m:
                cur.recs.setdefault((int(m.group(1)), m.group(2), int(m.group(3))), {})[m.group(4)] = parse_record(body)
        elif section == "PINS":
            f = line.split()
            if len(f) == 6:
                cur.pins.setdefault(f[0], []).append({"cond": f[1], "up": f[2], "index": int(f[3]), "job": f[4],
                                                      "status": f[5]})
        elif section == "DISPLACE":
            cur.may_displace = True
        elif section == "CANCEL":
            f = line.split()
            if len(f) >= 2:
                cur.cancels.append((set(expand_indices(f[0])), int(f[1])))
        elif section == "DONEF":
            f = line.split()
            if len(f) == 3 and f[0].isdigit() and f[1].isdigit():
                cur.donef[(int(f[0]), int(f[1]))] = None if f[2] == "-" else float(f[2])
        elif section == "USAGE" and line.strip() == "recorded":
            cur.usage_recorded = True
        elif section == "KIND":
            try:
                extra["kinds"][kind].append(json.loads(line))
            except ValueError:
                pass
        elif section == "REV":
            k, _, v = line.partition(" ")
            extra["rev"].setdefault(k, []).append(v)
        elif section == "SQUEUE":
            extra["squeue"].append(line)
        elif section == "SACCT":
            extra["sacct"].append(line)
        elif section == "SNAPSHOT":
            extra.setdefault("snapshot", []).append("@@" + line[2:] if line.startswith("##") else line)
    return runs, extra


def in_queue(t: dict, q: dict) -> None:
    """A task whose element squeue shows: running or pending, with Slurm's reason."""
    if q["state"] in SLURM_RUNNING:
        t["state"], t["reason"] = "running", f"{q['time']} on {q['node']}"
    else:
        t["state"] = "pending"
        t["reason"] = q["reason"].strip("()")
        if "DependencyNeverSatisfied" in q["reason"]:
            t["reason"] = "upstream failed; Slurm has not cancelled it (cancel it, or retry the upstream)"


def slurm_failure(a: dict, st: str) -> str:
    if st == "OUT_OF_MEMORY":
        return f"OUT_OF_MEMORY: MaxRSS {fmt_mem(a.get('maxrss_mb'))} of {fmt_mem(a.get('reqmem_mb'))} requested"
    if st == "TIMEOUT":
        return f"TIMEOUT after {fmt_dur(a.get('elapsed_s'))} (limit {fmt_dur(a.get('timelimit_s'))})"
    if st == "DEADLINE":
        return "DEADLINE: Slurm removed it, it could not end before its --deadline"
    return f"{st} {a.get('exitcode', '')}".strip()


def derive_adopted(run: Run, sq: dict, sa: dict, now: float, settle: float) -> None:
    """Each element of an adopted run (jobs clusterq did not submit) from Slurm alone, plus its done files when
    `adopt --done` named some (docs/design.md section 4): there are no wrapper records, so exit 0 without done
    files to check is `completed`, never `done`; a job Slurm no longer knows becomes unresolved after settle_s."""
    pats = run.spec.get("done") or []
    base = float(run.spec.get("adopted_epoch") or 0)
    run.tasks = {}
    for k, job, i in run.spec.get("elements", []):
        el = f"{job}_{i}"
        q = sq.get((job, i))
        a = sa.get((job, i), {})
        t = {"index": k, "aidx": i, "element": el, "state": "unresolved", "reason": "", "job": job, "attempt": 0,
             "slurm": (q or {}).get("state") or a.get("state", ""), "node": a.get("node") or (q or {}).get("node", ""),
             "maxrss_mb": a.get("maxrss_mb"), "reqmem_mb": a.get("reqmem_mb"), "elapsed_s": a.get("elapsed_s"),
             "timelimit_s": a.get("timelimit_s"), "start": a.get("start"), "restart": None, "rev": None}
        run.tasks[k] = t
        if q:
            in_queue(t, q)
            continue
        st = a.get("state", "")
        if st in SLURM_ACTIVE:
            t["state"], t["reason"] = ("running" if st in SLURM_RUNNING else "pending"), f"sacct {st}"
        elif st == "COMPLETED":
            if a.get("exitcode") != "0:0":
                t["state"], t["reason"] = "failed", f"COMPLETED with exit {a.get('exitcode')}"
            elif not pats:
                t["state"], t["reason"] = "completed", "exit 0:0 per Slurm; no done files named at adopt, so not verified"
            elif run.nocwd:
                t["reason"] = f"cannot check its done files: cannot cd to {run.spec.get('cwd')} on the cluster"
            elif a.get("start") is None:
                t["reason"] = "exit 0:0, but sacct gives no start time: its done files cannot be dated"
            else:
                start = a["start"]
                miss = [p.replace("{task}", str(i)).replace("{job}", job) for n, p in enumerate(pats)
                        if run.donef.get((k, n)) is None or run.donef[(k, n)] < start]
                if not miss:
                    t["state"], t["reason"] = "done", "exit 0:0 and done files modified after its start (mtime: heuristic)"
                elif now - (a.get("end") or start) < settle:
                    t["state"], t["reason"] = "pending", "settling: exit 0:0, its done files are not visible yet"
                else:
                    t["state"] = "failed"
                    t["reason"] = "exit 0:0, but no regular, non-empty file modified after its start: " + ", ".join(miss)
        elif st in SLURM_FAILED:
            t["state"], t["reason"] = "failed", slurm_failure(a, st)
        elif st == "CANCELLED":
            t["state"] = "cancelled"
            t["reason"] = (f"{a.get('state_full', st)} before it started (an unmet dependency, or scancel: clusterq did "
                           "not submit it, so it cannot tell which)" if a.get("start") is None else f"{a.get('state_full', st)} while running")
        elif now - base < settle:
            t["state"], t["reason"] = "pending", "settling: Slurm does not show the job yet"
        else:
            t["reason"] = f"Slurm knows nothing of {el} (accounting purged, or never there) after {settle:g} s"


def derive(run: Run, sq: dict, sa: dict, now: float, settle: float) -> None:
    """Each expected index's state from the latest submission's Slurm element and that execution's records
    (docs/design.md section 13): done needs both COMPLETED 0:0 and a done record; disagreement settles, then is unresolved."""
    latest = run.latest()
    run.tasks = {}
    for i in run.indices:
        sub = latest.get(i)
        t = {"index": i, "state": "unresolved", "reason": "", "job": sub["job"] if sub else "",
             "attempt": sub["attempt"] if sub else 0, "slurm": "", "node": ""}
        run.tasks[i] = t
        if sub is None:
            t["state"], t["reason"] = ("pending", "submission being reconciled") if run.intents else ("unresolved", "never submitted")
            continue
        job = sub["job"]
        start, end, restart = run.execution(i, job)
        phys = i - sub.get("offset", 0)                 # Slurm's array index (a remapped array: logical - offset)
        t["aidx"] = phys
        q = sq.get((job, phys))
        a = sa.get((job, phys), {})
        t.update(slurm=(q or {}).get("state") or a.get("state", ""), maxrss_mb=a.get("maxrss_mb"),
                 reqmem_mb=a.get("reqmem_mb"), elapsed_s=a.get("elapsed_s"), timelimit_s=a.get("timelimit_s"),
                 node=a.get("node") or (q or {}).get("node", ""), restart=restart,
                 start=int(start["start"]) if start and start.get("start", "").isdigit() else None,
                 rev=(start or {}).get("rev"))
        cancelled = any(i in ix and ep >= sub["epoch"] for ix, ep in run.cancels)
        rec_reason = (end or {}).get("reason", "")
        if q:  # still in Slurm's queue: in flight whatever older records say (a requeue reuses job and index)
            in_queue(t, q)
            continue
        st = a.get("state", "")
        if st in SLURM_ACTIVE:
            t["state"], t["reason"] = ("running" if st in SLURM_RUNNING else "pending"), f"sacct {st}"
        elif st == "COMPLETED":
            if end and end.get("status") == "done" and a.get("exitcode") == "0:0":
                t["state"], t["reason"] = "done", ""
            elif end and end.get("status") in ("failed", "blocked"):
                t["state"], t["reason"] = end["status"], rec_reason + " (Slurm says COMPLETED)"
            elif now - (a.get("end") or sub["epoch"]) < settle:
                t["state"], t["reason"] = "pending", "settling: Slurm says COMPLETED, the end record is not visible yet"
            else:
                t["reason"] = f"Slurm says COMPLETED {a.get('exitcode')} but no done record of job {job} (after {settle:g} s)"
        elif st in SLURM_FAILED:
            t["state"] = "failed"
            if st in ("OUT_OF_MEMORY", "TIMEOUT"):
                t["reason"] = slurm_failure(a, st)
            elif end and end.get("status") == "blocked":
                t["state"], t["reason"] = "blocked", rec_reason
            else:
                t["reason"] = rec_reason or f"{st} {a.get('exitcode', '')} (no end record)"
        elif st == "CANCELLED":
            # an upstream that failed, or never ran (cancelled in its turn: Slurm cancels down the whole chain)
            failed_up = [p for p in run.pins.get(sub.get("token", ""), []) if p["status"] in ("failed", "blocked", "none")]
            if cancelled:
                t["state"], t["reason"] = "cancelled", "cancelled with clusterq cancel"
            elif start is None and failed_up:
                p = failed_up[0]
                what = "never ran" if p["status"] == "none" else p["status"]
                t["state"], t["reason"] = "blocked", f"upstream {p['up']} task {p['index']} {what}; Slurm cancelled this one"
            else:
                t["state"], t["reason"] = "failed", f"{a.get('state_full', 'CANCELLED')} (not by clusterq)"
        elif cancelled and not st:
            t["state"], t["reason"] = "cancelled", "cancelled with clusterq cancel"
        elif now - max(sub["epoch"], (end or {}).get("end") and int(end["end"]) or 0) < settle:
            t["state"], t["reason"] = "pending", "settling: Slurm does not show the job yet"
        else:
            # Slurm shows nothing for it, past settle: no queue row, no accounting row of any kind (an unrecognised or blank
            # state, a lone step row, times without a state all count as evidence), and the wrapper left no record. If its
            # upstream failed, was blocked or never ran, it is what Slurm drops without a row (kill-on-invalid-dep, or a
            # row outside the sacct window): blocked, so that retry picks it up. Anything else stays unresolved.
            # (A pin of condition any lets the element run whatever its upstream did; an each pin concerns its own index.)
            failed_up = sorted((p for p in run.pins.get(sub.get("token", ""), [])
                                if p["status"] in ("failed", "blocked", "none") and p["cond"] != "any"
                                and (p["cond"] != "each" or p["index"] == i)), key=lambda p: p["status"] == "none")
            if (job, phys) not in sa and restart == -1 and failed_up:
                p = failed_up[0]
                t["state"] = "blocked"
                what = ("has no record visible (inferred: it never ran)" if p["status"] == "none" else p["status"])
                t["reason"] = f"upstream {p['up']} task {p['index']} {what}; never started (Slurm keeps no record of it)"
            else:
                t["reason"] = (f"Slurm does not know job {job}_{i} (after {settle:g} s)"
                               + (f"; its record says {end.get('status')}" if end else ""))


def fetch(cfg: Config, remote: Remote, names: list[str], **kw) -> tuple[dict[str, Run], dict]:
    rc, out, err = remote.run(fetch_script(cfg, names, **kw))
    if rc != 0:
        raise Unreachable(f"reading state failed (exit {rc}): {err.strip()[-500:]}")
    runs, extra = parse_fetch(out)
    if extra["errors"]:
        raise Unreachable(f"Slurm tools failed on the cluster ({'; '.join(extra['errors'])}): {err.strip()[-300:]}"
                          " - a failed query is not evidence that jobs ended; try again")
    sq, sa = slurm_tables(extra)
    for r in runs.values():
        if r.exists:
            (derive_adopted if r.adopted else derive)(r, sq, sa, extra["now"], cfg.settle)
    extra["sa"] = sa
    return runs, extra


def need(runs: dict[str, Run], name: str, cfg: Config) -> Run:
    r = runs.get(name)
    if r is None or not r.exists:
        raise UsageError(f"no run {name!r} under {cfg.root}/runs on {cfg.name} (`clusterq ls` lists them)")
    return r


def not_adopted(r: Run, what: str) -> None:
    """Refuse a command that changes or reads clusterq's own records of a run it only follows."""
    if r.adopted:
        raise UsageError(f"{r.name} is adopted (jobs {','.join(sorted(r.spec.get('jobs', {}), key=int))}, submitted by another "
                         f"tool): clusterq only follows it and cannot {what} it. Use the tool that submitted it "
                         "(scancel, its own resubmission and logs); `clusterq status` keeps counting.")


# ------------------------------------------------------------------ rendering and cache
def summary_line(r: Run) -> str:
    c = r.counts()
    parts = [f"{c[k]} {k}" for k in ORDER if c[k]]
    n = len(r.indices)
    tag = "finished" if r.finished() else "in flight"
    if r.adopted:
        tag += ", adopted" + (", observed only: total unknown" if r.coverage_unknown else "")
    return f"{r.name}: {n} task{'s' if n != 1 else ''}: {', '.join(parts) or 'none'} ({tag})"


def render(r: Run, cfg: Config, detail: int = 10) -> str:
    out = [summary_line(r)]
    if r.adopted:
        out.append(f"  adopted jobs {','.join(sorted(r.spec.get('jobs', {}), key=int))}: Slurm's view only (no per-execution records)"
                   + ("; done = exit 0:0 and done files modified after the element's start (mtime evidence: heuristic; a "
                      "shared glob can be met by a sibling)" if r.spec.get("done") else "; exit 0:0 counts as completed, not done (no --done)"))
        part = [j for j, v in r.spec.get("jobs", {}).items() if v.get("coverage") == "observed only"]
        if part:
            out.append(f"  jobs {','.join(sorted(part, key=int))}: observed only, total unknown (accounting lists none of their "
                       "elements): this run never counts as all done")
    if r.may_displace:
        out.append("  submitted with --may-displace: allowed to push other people's running jobs off their nodes")
    if r.preempted:
        out.append("  " + r.preempted)
    if r.intents:
        out.append(f"  submission without a recorded job (token {', '.join(r.intents)}): `clusterq reconcile {r.name}`")
    bad = [t for t in r.tasks.values() if t["state"] in ("failed", "blocked", "unresolved")]
    for t in bad[:detail]:
        if r.adopted:
            out.append(f"  task {t['index']} ({t['element']}) {t['state']}: {t['reason']}")
            continue
        out.append(f"  task {t['index']} {t['state']}: {t['reason']}"
                   + (f" [job {t['job']}_{t['index']}, attempt {t['attempt']}]" if t["job"] else ""))
    if len(bad) > detail:
        out.append(f"  ... {len(bad) - detail} more (`clusterq status {r.name} --json`)")
    hint = next_steps(r)
    if hint:
        out.append("  next: " + hint)
    return "\n".join(out)


def next_steps(r: Run) -> str:
    if r.adopted:
        if any(t["state"] in ("failed", "cancelled", "unresolved") for t in r.tasks.values()):
            return ("adopted run: clusterq only follows it; read the logs where the submitting tool put them, fix and "
                    "resubmit with that tool, then `clusterq adopt ... --replace`")
        return ""
    failed = [t for t in r.tasks.values() if t["state"] == "failed"]
    oom = [t for t in failed if "OUT_OF_MEMORY" in t["reason"]]
    tmo = [t for t in failed if "TIMEOUT" in t["reason"]]
    hints = []
    if oom:
        req = max((t.get("reqmem_mb") or 0) for t in oom)
        hints.append(f"OOM: the task needs more than {fmt_mem(req)} (MaxRSS is not a measured requirement when "
                     f"killed); retry with more, e.g. `clusterq retry {r.name} --mem {math.ceil(req * 2 / 1024)}G`")
    if tmo:
        lim = max((t.get("timelimit_s") or 0) for t in tmo)
        hints.append(f"TIMEOUT: `clusterq retry {r.name} --time {fmt_slurm_time(lim * 2) if lim else '<longer>'}`")
    if len(failed) > len(oom) + len(tmo):
        hints.append(f"`clusterq logs {r.name} --failed`, then `clusterq retry {r.name}`")
    if any(t["state"] == "blocked" for t in r.tasks.values()):
        ups = ", ".join(d["run"] for d in r.spec.get("deps", []))
        hints.append(f"blocked: retry the upstream ({ups}), then `clusterq retry {r.name}`")
    return "; ".join(hints)


def run_json(r: Run) -> dict:
    keys = ("index", "aidx", "state", "reason", "job", "attempt", "restart", "slurm", "maxrss_mb", "elapsed_s", "node", "rev", "element")   # aidx: Slurm's array index (task - offset)
    return {"name": r.name, "adopted": r.adopted, "counts": r.counts(), "finished": r.finished(), "n": len(r.indices),
            "tasks": [{k: t.get(k) for k in keys} for t in r.tasks.values()], "kind": r.spec.get("kind"),
            "deps": r.spec.get("deps", []), "submitted": r.spec.get("created"), "intents": r.intents,
            "may_displace": r.may_displace, "preempted_at_start": r.preempted}


def preempted_cache(cfg: Config, r: Run):
    """Where `status` keeps its one look back at an ended run."""
    return cache_dir() / cfg.name / f"{r.name}.preempted"


def recall_preempted(cfg: Config, r: Run) -> bool:
    """Set r.preempted from that file when it was asked for these same jobs; False: not asked yet."""
    try:
        got = json.loads(preempted_cache(cfg, r).read_text())
    except (OSError, ValueError):
        return False
    if got.get("jobs") != sorted({t["job"] for t in r.tasks.values() if t["job"]}):
        return False
    r.preempted = got.get("line")
    return True


def cache_runs(cfg: Config, runs: list[Run], note: str = "") -> None:
    d = cache_dir() / cfg.name
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    for r in runs:
        recall_preempted(cfg, r)
        write_atomic(d / f"{r.name}.json", json.dumps(run_json(r) | {"checked": now, "cluster": cfg.name}, indent=1))
        write_atomic(d / f"{r.name}.status.md",
                     f"# {r.name} on {cfg.name}\n\nChecked {now}. {note}\n\n```\n{render(r, cfg, 50)}\n```\n")
    write_overview()


def write_overview(problem: str = "") -> None:
    root = cache_dir()
    rows = []
    for p in sorted(root.glob("*/*.json")):
        try:
            s = json.loads(p.read_text())
            c = s["counts"]
        except (OSError, ValueError, KeyError, TypeError):
            continue
        rows.append((bool(s.get("finished")), s.get("checked", ""), s.get("cluster", ""), s.get("name", ""),
                     ", ".join(f"{c[k]} {k}" for k in ORDER if c.get(k))))
    rows.sort(key=lambda x: (x[0], x[1]))
    lines = ["# clusterq status", "", f"Written {time.strftime('%Y-%m-%d %H:%M:%S')}." + (f" **{problem}**" if problem else ""),
             "", "| run | cluster | tasks | state | checked |", "|---|---|---|---|---|"]
    lines += [f"| {r[3]} | {r[2]} | {r[4]} | {'finished' if r[0] else 'in flight'} | {r[1]} |" for r in rows]
    write_atomic(root / "STATUS.md", "\n".join(lines) + "\n")


def verdict(sel: list[Run]) -> int:
    if any(not r.finished() for r in sel):
        return 5
    if any(r.counts()["unresolved"] or r.coverage_unknown for r in sel):
        return 6
    if any(r.counts()[k] for r in sel for k in ("failed", "blocked", "cancelled")):
        return 3
    return 7 if any(r.counts()["completed"] for r in sel) else 0
