#!/usr/bin/env python3
"""A fake Slurm (and ssh) for clusterq's offline tests. Never used against a real cluster.

`fakeslurm.py install BINDIR` writes shims sbatch, squeue, sacct, scancel, sinfo and ssh into BINDIR (put it first on
PATH). State lives in $FAKESLURM_DIR/db.json. Jobs stay PENDING until the test runs `fakeslurm.py step`, which
evaluates dependencies (afterok, afterany, aftercorr; --kill-on-invalid-dep) and runs each eligible array task's
script for real, with SLURM_ARRAY_JOB_ID, SLURM_ARRAY_TASK_ID, SLURM_JOB_ID, SLURM_RESTART_COUNT and the --export
values set, output to the -o pattern. Test controls:
  step [--start-only] [--outcome NAME:IDX=STATE]...   run (or only start) eligible tasks; STATE overrides the result
  requeue JOB IDX                                      put a finished task back to PENDING with restart+1
  $FAKESLURM_DIR/hide_sacct   job ids (one per line) sacct does not show yet (delayed accounting)
  $FAKESLURM_DIR/stale_sacct  JOB_I=STATE words: sacct shows that (old) state for the element whatever it is now
  $FAKESLURM_DIR/down         ssh fails like an unreachable host
  $FAKESLURM_DIR/drop_reply   ssh runs the command but loses the reply (one shot; a number N lets N calls through first)
  $FAKESLURM_DIR/die_after_sbatch  sbatch accepts the job, then kills the submitting script (one shot)
  $FAKESLURM_DIR/hold         job ids (one per line) step never starts (they stay PENDING, reason JobHeldUser)
  scontrol update JobId=J Dependency=D   replaces a job's dependency (its pending tasks wait on D from then on)
  $FAKESLURM_DIR/sinfo, partitions, config   the node rows, `scontrol show partition -o` and `show config` lines,
                                              in place of the idle defaults below
  $FAKESLURM_DIR/others       other users' running jobs as squeue shows them: 'qos|nodelist' lines
  $FAKESLURM_DIR/preempted    other jobs accounting shows PREEMPTED: 'JobID|User|QOS|End epoch|NodeList' lines
  $FAKESLURM_DIR/fail_snapshot   sinfo -N fails (the cluster's state cannot be read)
A task's command may write a MaxRSS value ('2500M') to $FAKESLURM_RSS_FILE.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

D = Path(os.environ.get("FAKESLURM_DIR", "/nonexistent"))
TERMINAL = {"COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL"}


class DB:
    def __enter__(self):
        D.mkdir(parents=True, exist_ok=True)
        self.lockf = open(D / "db.lock", "w")
        fcntl.flock(self.lockf, fcntl.LOCK_EX)
        p = D / "db.json"
        self.data = json.loads(p.read_text()) if p.exists() else {"next": 1000, "jobs": {}}
        return self.data

    def __exit__(self, *a):
        tmp = D / "db.json.tmp"
        tmp.write_text(json.dumps(self.data, indent=1))
        os.replace(tmp, D / "db.json")
        fcntl.flock(self.lockf, fcntl.LOCK_UN)
        self.lockf.close()


def expand(spec: str) -> list[int]:
    out = []
    for part in spec.split(","):
        m = re.fullmatch(r"(\d+)(?:-(\d+)(?::(\d+))?)?", part)
        a = int(m.group(1))
        b = int(m.group(2)) if m.group(2) else a
        out += list(range(a, b + 1, int(m.group(3) or 1)))
    return out


def compress(idx) -> str:
    idx = sorted(idx)
    out, i = [], 0
    while i < len(idx):
        j = i
        while j + 1 < len(idx) and idx[j + 1] == idx[j] + 1:
            j += 1
        out.append(str(idx[i]) if i == j else f"{idx[i]}-{idx[j]}")
        i = j + 1
    return ",".join(out)


def opts(argv: list[str], short: dict[str, str]) -> tuple[dict, list[str]]:
    o, rest, i = {}, [], 0
    while i < len(argv):
        a = argv[i]
        if a.startswith("--"):
            k, eq, v = a[2:].partition("=")
            if eq:
                o[k] = v
            elif k in ("parsable", "kill-on-invalid-dep", "array-only", "noheader", "parsable2", "allocations", "requeue", "no-requeue", "exclusive"):
                o[k] = "yes"
            else:
                o[k] = argv[i + 1]
                i += 1
        elif a.startswith("-") and len(a) >= 2 and a[1] in short:
            k = short[a[1]]
            if k in ("noheader", "array", "parsable2", "allocations", "allusers", "duplicates", "nodesep"):
                o[k] = "yes"
            else:
                o[k] = a[2:] if len(a) > 2 else argv[i + 1]
                if len(a) == 2:
                    i += 1
        else:
            rest.append(a)
        i += 1
    return o, rest


def sbatch(argv):
    o, rest = opts(argv, {"J": "job-name", "o": "output", "p": "partition", "t": "time", "c": "cpus-per-task"})
    script = os.path.abspath(rest[0])
    with DB() as db:
        dep = o.get("dependency", "")
        for grp in filter(None, dep.split(",")):
            for j in grp.split(":")[1:]:
                j, _, t = j.partition("_")
                if j not in db["jobs"] or (t and t not in db["jobs"][j]["tasks"]):
                    print("sbatch: error: Batch job submission failed: Job dependency problem", file=sys.stderr)
                    return 1
        jid = str(db["next"])
        db["next"] += 1
        arr = o.get("array", "0").split("%")[0]
        exports = {}
        for kv in o.get("export", "ALL").split(",")[1:]:
            k, _, v = kv.partition("=")
            exports[k] = v
        db["jobs"][jid] = {"name": o.get("job-name", Path(script).name), "script": script, "cwd": os.getcwd(),
                           "deps": dep, "kill": "kill-on-invalid-dep" in o, "export": exports,
                           "out": o.get("output", "slurm-%A_%a.out"), "comment": o.get("comment", ""), "qos": o.get("qos", ""),
                           "mem": o.get("mem", "4G"), "time": o.get("time", "01:00:00"),
                           "cpus": o.get("cpus-per-task", "1"), "submit": time.time(), "argv": argv,
                           "tasks": {str(i): {"state": "PENDING", "reason": "Priority", "restart": 0} for i in expand(arr)}}
    print(jid if "parsable" in o else f"Submitted batch job {jid}")
    sys.stdout.flush()
    flag = D / "die_after_sbatch"
    if flag.exists():
        flag.unlink()
        sub = os.getppid()  # the $(...) subshell; its parent is the submitting script
        script_pid = int(subprocess.run(["ps", "-o", "ppid=", "-p", str(sub)], capture_output=True, text=True).stdout.strip())
        os.kill(script_pid, signal.SIGKILL)
        os.kill(sub, signal.SIGKILL)
    return 0


def dep_state(db, job, i) -> str:
    """'ok', 'wait' or 'never' for task i of job."""
    worst = "ok"
    for grp in filter(None, job["deps"].split(",")):
        kind, *ids = grp.split(":")
        for j in ids:
            j, _, elem = j.partition("_")
            tasks = db["jobs"][j]["tasks"]
            if elem:
                sel = [tasks[elem]]
            elif kind == "aftercorr" and str(i) in tasks:
                sel = [tasks[str(i)]]
            else:
                sel = list(tasks.values())
            states = [t["state"] for t in sel]
            if kind == "afterany":
                s = "ok" if all(x in TERMINAL for x in states) else "wait"
            else:
                if any(x in TERMINAL and x != "COMPLETED" for x in states):
                    s = "never"
                elif all(x == "COMPLETED" for x in states):
                    s = "ok"
                else:
                    s = "wait"
            if s == "never":
                return "never"
            if s == "wait":
                worst = "wait"
    return worst


def run_task(jid, job, i, t, outcome):
    env = dict(os.environ)
    tid = f"{jid}{int(i):04d}"
    env.update(job["export"], SLURM_JOB_ID=tid, SLURM_ARRAY_JOB_ID=jid, SLURM_ARRAY_TASK_ID=str(i),
               SLURM_JOB_NAME=job["name"])
    if t["restart"]:
        env["SLURM_RESTART_COUNT"] = str(t["restart"])
    rss = D / f"rss.{jid}_{i}"
    rss.unlink(missing_ok=True)
    env["FAKESLURM_RSS_FILE"] = str(rss)
    out = job["out"].replace("%A", jid).replace("%a", str(i)).replace("%j", tid)
    t0 = time.time()
    with open(out, "a") as f:
        p = subprocess.run(["bash", job["script"]], cwd=job["cwd"], env=env, stdout=f, stderr=subprocess.STDOUT)
    rc = p.returncode
    t.update(start=t0, end=time.time(), node="fakenode1", maxrss=rss.read_text().strip() if rss.exists() else "50M")
    if rc < 0:
        t.update(state="FAILED", exit=f"0:{-rc}")
    else:
        t.update(state="COMPLETED" if rc == 0 else "FAILED", exit=f"{rc}:0")
    if outcome:
        t["state"] = outcome
        if outcome == "OUT_OF_MEMORY":
            t["exit"] = "0:125"


def step(argv):
    start_only = "--start-only" in argv
    outcomes = {}
    for k, a in enumerate(argv):
        if a == "--outcome":
            key, _, st = argv[k + 1].partition("=")
            outcomes[key] = st
    held = set((D / "hold").read_text().split()) if (D / "hold").exists() else set()
    progress = True
    while progress:
        progress = False
        with DB() as db:
            for jid, job in db["jobs"].items():
                if jid in held:
                    for t in job["tasks"].values():
                        if t["state"] == "PENDING":
                            t["reason"] = "JobHeldUser"
                    continue
                for i, t in job["tasks"].items():
                    if t["state"] == "RUNNING" and not start_only:
                        pass
                    elif t["state"] != "PENDING":
                        continue
                    ds = dep_state(db, job, i)
                    if ds == "wait":
                        t["reason"] = "Dependency"
                        continue
                    if ds == "never":
                        if job["kill"]:
                            t.update(state="CANCELLED", reason="DependencyNeverSatisfied", exit="0:0")
                            progress = True
                        else:
                            t["reason"] = "DependencyNeverSatisfied"
                        continue
                    if start_only:
                        if t["state"] == "PENDING":
                            t.update(state="RUNNING", start=time.time(), node="fakenode1", reason="None")
                        continue
                    name = job["name"][3:] if job["name"].startswith("cq_") else job["name"]
                    run_task(jid, job, i, t, outcomes.get(f"{name}:{i}"))
                    progress = True
        if start_only:
            break
    return 0


def requeue(argv):
    jid, i = argv[0], argv[1]
    with DB() as db:
        t = db["jobs"][jid]["tasks"][i]
        t.update(state="PENDING", reason="BeginTime", restart=t["restart"] + 1)
        t.pop("end", None)
    return 0


def fmt_dur(s):
    s = int(s)
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def fmt_ts(e):
    if not e:
        return "Unknown"
    if os.environ.get("SLURM_TIME_FORMAT") == "%s":   # as real Slurm: the epoch
        return str(int(e))
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(e))


def squeue(argv):
    """Real squeue's fields (checked on ELSC, 2026-12-18): %i "<array job>_<index>", %A a per-element job id (here
    the fake's task id), %F the array job id, %K the index, %a the ACCOUNT, %j the name, %V the submit time, %r the
    reason without parentheses."""
    o, _ = opts(argv, {"h": "noheader", "r": "array", "u": "user", "o": "format", "O": "long", "j": "jobs", "t": "states"})
    if "long" in o:          # the snapshot's -O read of the user's own elements: nothing the tests read from it
        return 0
    if "%q" in o.get("format", "") and (D / "others").exists():
        for line in (D / "others").read_text().split():
            print("someone|" + line)
    only = {"PD": "PENDING", "R": "RUNNING"}.get(o.get("states", ""), None)
    fmt = o.get("format", "%i|%T")
    want = set(o["jobs"].split(",")) if "jobs" in o else None
    with DB() as db:
        if want is not None and not want <= set(db["jobs"]):
            print("slurm_load_jobs error: Invalid job id specified", file=sys.stderr)   # as real squeue -j on an unknown id
            return 1
        for jid, job in db["jobs"].items():
            if want is not None and jid not in want:
                continue
            for i, t in job["tasks"].items():
                if t["state"] not in ("PENDING", "RUNNING") or (only and t["state"] != only):
                    continue
                vals = {"A": f"{jid}{int(i):04d}", "F": jid, "K": i, "a": "ss-labs", "T": t["state"],
                        "r": t.get("reason", "None") if t["state"] == "PENDING" else "None", "j": job["name"],
                        "V": fmt_ts(job["submit"]),
                        "M": fmt_dur(time.time() - t.get("start", time.time())) if t["state"] == "RUNNING" else "0:00",
                        "N": t.get("node", "") if t["state"] == "RUNNING" else "", "k": job["comment"], "i": f"{jid}_{i}",
                        "u": os.environ.get("USER", ""), "q": job.get("qos", "")}
                print(re.sub(r"%(\w)", lambda m: vals.get(m.group(1), "?"), fmt))
    return 0


def sacct(argv):
    o, _ = opts(argv, {"n": "noheader", "P": "parsable2", "j": "jobs", "S": "starttime", "X": "allocations", "o": "format",
                       "u": "user", "a": "allusers", "D": "duplicates", "s": "state", "N": "nodelist", "E": "endtime"})
    fields = o.get("format", "JobID,State").split(",")
    if o.get("state") == "PR":
        ep = lambda v: time.mktime(time.strptime(v, "%Y-%m-%dT%H:%M:%S"))
        lo, hi, nodes = ep(o["starttime"]), ep(o["endtime"]), set(o["nodelist"].split(","))
        for line in (D / "preempted").read_text().split() if (D / "preempted").exists() else []:
            row = dict(zip(("JobID", "User", "QOS", "End", "NodeList"), line.split("|")))
            if row["NodeList"] in nodes and lo <= float(row["End"]) <= hi:
                print("|".join(row[f] for f in fields))
        return 0
    hidden = set((D / "hide_sacct").read_text().split()) if (D / "hide_sacct").exists() else set()
    stale = dict(x.split("=", 1) for x in (D / "stale_sacct").read_text().split()) if (D / "stale_sacct").exists() else {}
    want = set(o["jobs"].split(",")) if "jobs" in o else None
    with DB() as db:
        for jid, job in db["jobs"].items():
            if jid in hidden or (want is not None and jid not in want):
                continue
            if "name" in o and job["name"] not in o["name"].split(","):
                continue
            pend = [int(i) for i, t in job["tasks"].items() if t["state"] == "PENDING"]
            rows = []
            if pend:
                rows.append((f"{jid}_[{compress(pend)}]", {"state": "PENDING"}, False))
            for i, t in job["tasks"].items():
                if t["state"] == "PENDING":
                    continue
                rows.append((f"{jid}_{i}", t, False))
                if t.get("end") and "allocations" not in o:
                    rows.append((f"{jid}_{i}.batch", t, True))
            for rid, t, is_step in rows:
                st = stale.get(rid, t["state"])
                el = (t.get("end") or time.time()) - t["start"] if t.get("start") else 0
                vals = {"JobID": rid, "State": ("CANCELLED by 501" if st == "CANCELLED" else st),
                        "ExitCode": t.get("exit", "0:0"), "Elapsed": fmt_dur(el),
                        "MaxRSS": t.get("maxrss", "") if is_step else "", "ReqMem": "" if is_step else job["mem"],
                        "Timelimit": "" if is_step else job["time"], "AllocCPUS": job["cpus"],
                        "TotalCPU": fmt_dur(el * 0.5) if is_step else "00:00:00", "NodeList": t.get("node", "None assigned"),
                        "Start": fmt_ts(t.get("start")), "End": fmt_ts(t.get("end")), "Comment": job["comment"],
                        "JobName": job["name"], "Submit": fmt_ts(job["submit"]), "QOS": job.get("qos", "")}
                print("|".join(str(vals.get(f, "")) for f in fields))
    return 0


def scancel(argv):
    with DB() as db:
        for a in argv:
            m = re.fullmatch(r"(\d+)(?:_(\d+|\[([^\]]+)\]))?", a)
            jid = m.group(1)
            job = db["jobs"].get(jid)
            if not job:
                print(f"scancel: error: Invalid job id {a}", file=sys.stderr)
                return 1
            idx = list(job["tasks"]) if m.group(2) is None else (
                [str(x) for x in expand(m.group(3))] if m.group(3) else [m.group(2)])
            for i in idx:
                t = job["tasks"].get(i)
                if t and t["state"] in ("PENDING", "RUNNING"):
                    t.update(state="CANCELLED", end=time.time(), exit="0:15" if t["state"] == "RUNNING" else "0:0")
    return 0


PARTITIONS = "".join(f"PartitionName={p} AllowGroups=ALL AllowAccounts=ALL AllowQos=ALL Default={'YES' if p == 'elscn.q' else 'NO'} "
                     "MaxTime=7-00:00:00 OverSubscribe=NO ExclusiveUser=NO PreemptMode=REQUEUE State=UP\n"
                     for p in ("ss.q", "gpu.q", "ss.gpu", "elscn.q"))
CONFIG = """BatchStartTimeout       = 10 sec
DefMemPerCPU            = 3072
KillWait                = 30 sec
MaxArraySize            = 1001
PreemptMode             = REQUEUE
PreemptType             = preempt/qos
PriorityFlags           = MAX_TRES
PrivateData             = none
"""
NODES = ("fakenode1|ss.q|0/64/0/64|256000|0|(null)|gpu:0|avx|idle|\n"
         "fakenode2|gpu.q|0/64/0/64|500000|0|gpu:rtxpro6000:8|gpu:rtxpro6000:0|avx|idle|\n"
         "fakenode3|ss.gpu|0/64/0/64|500000|0|gpu:rtx6000ada:4|gpu:rtx6000ada:0|avx|idle|\n"
         "fakenode4|elscn.q|0/64/0/64|256000|0|(null)|gpu:0|avx|idle|\n")


def shown(name, default):
    return (D / name).read_text() if (D / name).exists() else default


def scontrol(argv):
    """`scontrol show partition|config|reservation`, and `update JobId=J Dependency=D` (chain retry; logged)."""
    if argv[:1] == ["show"]:
        print({"partition": shown("partitions", PARTITIONS), "config": shown("config", CONFIG),
               "reservation": "No reservations in the system\n"}[argv[1]], end="")
        return 0
    D.mkdir(parents=True, exist_ok=True)
    with open(D / "scontrol.log", "a") as f:
        f.write(json.dumps(argv) + "\n")
    kv = dict(a.split("=", 1) for a in argv[1:] if "=" in a)
    if argv[:1] != ["update"] or "JobId" not in kv or "Dependency" not in kv:
        print(f"scontrol: the fake knows only update JobId=J Dependency=D, not {argv}", file=sys.stderr)
        return 1
    with DB() as db:
        job = db["jobs"].get(kv["JobId"])
        if job is None or not any(t["state"] == "PENDING" for t in job["tasks"].values()):
            print(f"slurm_update error: Invalid job id specified ({kv['JobId']})", file=sys.stderr)
            return 1
        for grp in filter(None, kv["Dependency"].split(",")):
            for j in grp.split(":")[1:]:
                if j.partition("_")[0] not in db["jobs"]:
                    print("slurm_update error: Job dependency problem", file=sys.stderr)
                    return 1
        job["deps"] = kv["Dependency"]
    return 0


def sinfo(argv):
    if "-O" in argv:                                             # the snapshot's node rows
        if (D / "fail_snapshot").exists():
            print("sinfo: error: fake failure", file=sys.stderr)
            return 1
        print(shown("sinfo", NODES), end="")
        return 0
    print("ss.q*\ngpu.q\nss.gpu\nelscn.q")      # the profile's partitions (doctor); lanes tests parse snapshot text instead
    return 0


SACCTMGR = {
    "qos": "normal|killable-qos|requeue|||\nelsc-qos|killable-qos|requeue|billing=2800|1500|2400\ngpu-qos|killable-qos|requeue|||\n"
           "ss-cpu|killable-qos|cluster|||\nss-gpu|killable-qos|cluster|gres/gpu=4||\nkillable-qos||cluster|gres/gpu=8||\n",
    "assoc": "cluster|ss-labs||killable-qos\ncluster|ss-labs|elscn.q|elsc-qos,killable-qos\ncluster|ss-labs|ss.q|killable-qos,ss-cpu\n"
             "cluster|ss-labs|ss.gpu|killable-qos,ss-gpu\ncluster|ss-labs|gpu.q|gpu-qos,killable-qos\n",
}


def sacctmgr(argv):
    """`sacctmgr -nP show qos|assoc|user ...`: ELSC-shaped text, or $FAKESLURM_DIR/sacctmgr_<qos|assoc> when present."""
    if "user" in argv:
        print("ss-labs")
        return 0
    if "format=Name,Preempt,GraceTime" in argv:
        rows = shown("sacctmgr_qos", SACCTMGR["qos"]).splitlines()
        print("".join(f"{x.split('|')[0]}|{x.split('|')[1]}|00:00:00\n" for x in rows), end="")
        return 0
    what = next(a for a in argv if a in SACCTMGR)
    f = D / f"sacctmgr_{what}"
    print(f.read_text() if f.exists() else SACCTMGR[what], end="")
    return 0


def ssh(argv):
    D.mkdir(parents=True, exist_ok=True)
    with open(D / "ssh.log", "a") as f:
        f.write(json.dumps(argv) + "\n")
    i = 0
    while i < len(argv) and argv[i].startswith("-"):
        i += 2 if argv[i] in ("-o", "-p", "-l", "-i", "-F", "-S", "-E", "-J") else 1
    host, cmd = argv[i], " ".join(argv[i + 1:])
    if (D / "down").exists():
        print(f"ssh: connect to host {host} port 22: Operation timed out", file=sys.stderr)
        return 255
    if (D / "drop_reply").exists():
        skip = (D / "drop_reply").read_text().strip()
        if skip.isdigit() and int(skip) > 0:  # let this many calls through first
            (D / "drop_reply").write_text(str(int(skip) - 1))
            return subprocess.run(["bash", "-c", cmd]).returncode
        (D / "drop_reply").unlink()
        subprocess.run(["bash", "-c", cmd], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("Connection to host closed by remote host.", file=sys.stderr)
        return 255
    return subprocess.run(["bash", "-c", cmd]).returncode


def install(bindir):
    b = Path(bindir)
    b.mkdir(parents=True, exist_ok=True)
    me = Path(__file__).resolve()
    for tool in ("sbatch", "squeue", "sacct", "scancel", "scontrol", "sinfo", "sacctmgr", "ssh"):
        p = b / tool
        p.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{me}" {tool} "$@"\n')
        p.chmod(0o755)
    return 0


TOOLS = {"sbatch": sbatch, "squeue": squeue, "sacct": sacct, "scancel": scancel, "scontrol": scontrol, "sinfo": sinfo,
         "sacctmgr": sacctmgr, "ssh": ssh,
         "step": step, "requeue": requeue}

if __name__ == "__main__":
    cmd, rest = sys.argv[1], sys.argv[2:]
    if cmd == "install":
        sys.exit(install(rest[0]))
    sys.exit(TOOLS[cmd](rest))
