"""adopt: following jobs another tool submitted, as a frozen cohort of (array job, index) pairs (design.md section 4)."""

from __future__ import annotations

import fnmatch
import json
import re
import shlex
import socket
import time

from .common import Unreachable, UsageError, compress_indices, expand_indices, version
from .config import Config
from .slurm import parse_jobid, parse_slurm_epoch, squeue_key
from .transport import Remote, heredoc, lock_lines, rq

# ------------------------------------------------------------------ adopt: follow jobs clusterq did not submit
# docs/design.md section 4, revised after Astra's review (P0-1, P0-2, P1-12): the cohort is frozen at adopt time
# as explicit (array job, index) pairs; names are matched here, never by Slurm's name filter; a job whose elements
# accounting does not list is "observed only" (total unknown) and its run can never certify completion.
SINCE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}(:\d{2})?)?$")
ADOPT_SACCT = "JobID,JobName,State,Submit"


def adopt_discover_script(ids: list[str], since: str) -> str:
    """One read-only call: the user's live elements (squeue -r) and, bounded by user and time, accounting since
    SINCE (sacct -u -X); for --jobs, those ids' accounting too. Times as the cluster's epoch."""
    L = ["set -u", 'echo "@@NOW $(date +%s)"', "export SLURM_TIME_FORMAT=%s",
         'echo "@@SQ"', "squeue -h -r -u \"$USER\" -o '%F|%K|%j|%V' || echo \"@@ERR squeue exit $?\""]
    if since:
        L += ['echo "@@SA"', f'sacct -n -X -P -u "$USER" -S {shlex.quote(since)} --format={ADOPT_SACCT} || echo "@@ERR sacct exit $?"']
    if ids:
        L += ['echo "@@SAJ"', f'sacct -n -X -P -j {",".join(ids)}' + (f" -S {shlex.quote(since)}" if since else "")
              + f' --format={ADOPT_SACCT} || echo "@@ERR sacct exit $?"']
    L.append('echo "@@END"')
    return "\n".join(L) + "\n"


def adopt_requery_script(ids: list[str], start_day: str) -> str:
    """The selected jobs' whole accounting (every element that ran, and pending ranges): their denominators."""
    return ("set -u\nexport SLURM_TIME_FORMAT=%s\necho \"@@SAJ\"\n"
            f'sacct -n -X -P -j {",".join(ids)} -S {shlex.quote(start_day)} --format={ADOPT_SACCT} || echo "@@ERR sacct exit $?"\n'
            'echo "@@END"\n')


def adopt_rows(out: str) -> dict:
    """{section: [rows]} of an adopt call's answer, plus NOW; Slurm errors raise (a failed query is not an empty queue)."""
    if not out.rstrip().endswith("@@END"):
        raise Unreachable("the cluster's answer was cut short (no @@END); try again")
    errs = [ln[6:] for ln in out.splitlines() if ln.startswith("@@ERR ")]
    if errs:
        raise Unreachable(f"Slurm tools failed on the cluster: {'; '.join(errs)}")
    got: dict = {"NOW": time.time()}
    sec = None
    for line in out.splitlines():
        if line.startswith("@@"):
            tag, _, rest = line[2:].partition(" ")
            sec = tag
            if tag == "NOW":
                got["NOW"] = float(rest)
            else:
                got.setdefault(tag, [])
            continue
        if sec and sec != "NOW" and line.strip():
            got[sec].append(line)
    return got


def parse_adopt_jobs(spec: str) -> dict[str, list[int] | None]:
    """--jobs '101,102_[0-3],103_2' -> {job: explicit indices or None (all of the job's elements)}."""
    out: dict[str, list[int] | None] = {}
    for part in re.findall(r"[^,\[]+(?:\[[^\]]*\])?", spec):
        m = re.fullmatch(r"(\d+)(?:_(\d+|\[[0-9,\-]+\]))?", part.strip())
        if not m:
            raise UsageError(f"--jobs {spec!r}: '{part}' is not JOB, JOB_I or JOB_[a-b,c]")
        job, arr = m.group(1), m.group(2)
        if arr is None:
            if job in out and out[job] is not None:
                raise UsageError(f"--jobs: job {job} given both whole and with indices")
            out[job] = None
        else:
            idx = expand_indices(arr.strip("[]"))
            if job in out and out[job] is None:
                raise UsageError(f"--jobs: job {job} given both whole and with indices")
            out[job] = sorted(set(out.get(job) or []) | set(idx))
    return out


def _sacct_elems(rows: list[str], jobs: dict, elems: dict, acct: set) -> None:
    for line in rows:
        f = line.split("|")
        if len(f) < 4:
            raise Unreachable(f"cannot read sacct's row {line!r} (expected {ADOPT_SACCT})")
        job, idxs, step = parse_jobid(f[0])
        if step or not job.isdigit():
            continue
        jobs.setdefault(job, {"name": f[1], "submit": parse_slurm_epoch(f[3])})
        acct.add(job)
        elems.setdefault(job, set()).update(idxs if idxs is not None else [0])


def adopt_select(args, cfg: Config, remote: Remote) -> tuple[list[dict], float]:
    """The cohort: [{name, group, jobs: {job: {name, submit, coverage}}, elements: [(job, i)]}] and the cluster's NOW."""
    want = parse_adopt_jobs(args.jobs) if args.jobs else {}
    rc, out, err = remote.run(adopt_discover_script(sorted(want, key=int), args.since or ""))
    if rc != 0:
        raise Unreachable(f"finding the jobs failed (exit {rc}): {err.strip()[-500:]}")
    got = adopt_rows(out)
    now = got["NOW"]
    jobs: dict[str, dict] = {}
    live: dict[str, set] = {}
    for line in got.get("SQ", []):
        job, i, f = squeue_key(line, 4)
        jobs.setdefault(job, {"name": f[2], "submit": parse_slurm_epoch(f[3])})
        live.setdefault(job, set()).add(i)
    elems: dict[str, set] = {j: set(v) for j, v in live.items()}
    acct: set = set()
    _sacct_elems(got.get("SA", []) + got.get("SAJ", []), jobs, elems, acct)
    if args.job_name:   # matched here, over the bounded user/time rows (Slurm's --name is an equality filter)
        ids = sorted({j for j, info in jobs.items() if fnmatch.fnmatchcase(info["name"], args.job_name)}, key=int)
    else:
        ids = sorted(want, key=int)
    if not ids:
        sel = f"name {args.job_name!r}" if args.job_name else f"ids {args.jobs}"
        raise UsageError(f"no job of yours matches {sel} in the queue" + (f" or in accounting since {args.since}" if args.since
                         else " (jobs that already ended are found only with --since DATE)") + ": nothing adopted")
    since_e = None
    if args.since:
        full = args.since if "T" in args.since else args.since + "T00:00"
        since_e = parse_slurm_epoch(full + (":00" if full.count(":") == 1 else ""))
    # accounting since SINCE saw a job whole only if the job was submitted after SINCE; a day of margin covers a time
    # zone between this machine and the cluster. Every other selected job is asked for by id, from before its submission.
    whole = {j for j in ids if j in acct and since_e is not None and (jobs[j]["submit"] or 0) >= since_e + 86400}
    todo = [j for j in ids if j not in whole]
    if todo:
        first = min((jobs[j]["submit"] for j in todo if jobs[j].get("submit")), default=now) - 86400
        rc, out, err = remote.run(adopt_requery_script(todo, time.strftime("%Y-%m-%d", time.localtime(first))))
        if rc != 0:
            raise Unreachable(f"reading the jobs' accounting failed (exit {rc}): {err.strip()[-500:]}")
        add: set = set()
        _sacct_elems(adopt_rows(out).get("SAJ", []), jobs, elems, add)
        acct |= add
    missing = [j for j in ids if not elems.get(j) and want.get(j) is None]
    if missing:
        raise UsageError(f"jobs {','.join(missing)}: neither squeue nor sacct lists an element of them"
                         + ("" if args.since else " (give --since DATE for jobs that ended)") + "; nothing adopted")
    for j in ids:
        jobs.setdefault(j, {"name": "?", "submit": None})
        jobs[j]["coverage"] = "explicit" if want.get(j) is not None else ("accounting" if j in acct else "observed only")
    groups: dict[str, list[str]] = {}
    for j in ids:
        groups.setdefault(jobs[j]["name"] if args.group_by == "name" else "", []).append(j)
    lit = re.split(r"[*?\[]", args.job_name or "")[0]
    plans = []
    for g, js in groups.items():
        if g:
            suffix = g[len(lit):] if lit and g.startswith(lit) and len(g) > len(lit) else g
            name = f"{args.name}.{re.sub(r'[^A-Za-z0-9._-]', '_', suffix)}"[:100]
        else:
            name = args.name
        pairs = [(j, i) for j in js for i in (want[j] if want.get(j) is not None else sorted(elems[j]))]
        plans.append({"name": name, "group": g or None, "jobs": {j: jobs[j] for j in js}, "elements": pairs})
    return plans, now


def adopt_write_script(cfg: Config, plans: list[dict], args, now: float) -> str:
    """Under each run's lock: refuse a run clusterq submitted (or an adopted one without --replace) before writing
    anything, then elements, done, cwd, submissions.tsv and spec.json (last)."""
    L = ["set -u", f"ROOT={rq(cfg.root)}", 'mkdir -p "$ROOT/runs" || exit 41', "refuse=0"]
    for pl in plans:
        r = f'"$ROOT/runs/{pl["name"]}"'
        again = "" if args.replace else 'echo "@@REFUSE ' + pl["name"] + ' adopted"; refuse=1; '
        L += [f'if [ -f {r}/spec.json ]; then',
              '  if grep -q \'"adopted": true\' ' + r + '/spec.json; then ' + again + ':',
              f'  else echo "@@REFUSE {pl["name"]} submitted"; refuse=1; fi',
              'fi']
    L.append('[ "$refuse" = 1 ] && { echo "@@END"; exit 0; }')
    for pl in plans:
        spec = {"name": pl["name"], "adopted": True, "adopt_format": 1, "group": pl["group"],
                "selector": {"job_name": args.job_name} if args.job_name else {"jobs": args.jobs},
                "jobs": pl["jobs"], "elements": [[k, j, i] for k, (j, i) in enumerate(pl["elements"])],
                "indices": list(range(len(pl["elements"]))), "done": args.done, "cwd": args.cwd,
                "since": args.since, "adopted_epoch": now,
                "created": time.strftime("%Y-%m-%d %H:%M:%S"), "submitted_from": socket.gethostname(),
                "clusterq": version(), "cluster": cfg.name}
        subs = sorted(pl["jobs"].items(), key=lambda x: (x[1]["submit"] or now, int(x[0])))
        tsv = "\n".join(f"{j}\t0\t{compress_indices([i for jj, i in pl['elements'] if jj == j])}\t{int(info['submit'] or now)}\t{{}}\tadopted"
                        for j, info in subs)
        d = "$R"
        L += ["(", f'R="$ROOT/runs/{pl["name"]}"', 'mkdir -p "$R" || exit 42'] + lock_lines(cfg, "$R") + [
            f'rm -f "{d}/done" "{d}/cwd" "{d}/usage.json"',
            heredoc(f'"{d}/elements"', "\n".join(f"{k} {j} {i}" for k, (j, i) in enumerate(pl["elements"]))),
            heredoc(f'"{d}/submissions.tsv"', tsv)]
        if args.done:
            L.append(heredoc(f'"{d}/done"', "\n".join(args.done)))
        if args.cwd:
            L.append(heredoc(f'"{d}/cwd"', args.cwd))
        L += [heredoc(f'"{d}/spec.json"', json.dumps(spec, indent=1)), f'echo "@@WROTE {pl["name"]}"', ") || exit $?"]
    L.append('echo "@@END"')
    return "\n".join(L) + "\n"
