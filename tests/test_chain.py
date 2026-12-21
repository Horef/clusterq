"""Chains (src/clusterq/chain.py, api.py, `clusterq chain`): the planner's physical edges on DendroGrad's shapes (judge
after its own training, shard after its run's plan task, combine after its plan task and all its shards, gate after its
pack task, an external running element J_t), splitting by parent tuple and by MaxArraySize with offsets, receipts as the
done contract, the whole-chain submission budget, and a submission interrupted between its journal writes, reconciled
and resumed without a duplicate. Runs against the fake Slurm and ssh (tests/fakeslurm.py); placement from a saved
snapshot (synthetic text, test_lanes.py's cluster, taken now)."""

from __future__ import annotations

import json
import subprocess
import time

import pytest
from test_clusterq import PY, Env, counts
from test_lanes import QOS, text

RECEIPT = "rc/{task}.{restart}.json"


@pytest.fixture
def e(tmp_path):
    return Env(tmp_path)


def snapfile(e: Env, **kw) -> str:
    p = e.tmp / "snap.txt"
    p.write_text(text(**kw).replace("@@NOW 1797620196", f"@@NOW {int(time.time())}"))
    return str(p)


def stage(key, indices, *, after=None, lanes=None, write=True, requeue="never", cpus=1, **kw):
    rc = f"rc/{key}"
    cmd = (f'mkdir -p {rc} && echo "{{}}" > {rc}/$CLUSTERQ_TASK.$CLUSTERQ_RESTART.json' if write else "true")
    s = {"key": key, "indices": indices, "cmd": cmd, "receipt": f"{rc}/{{task}}.{{restart}}.json", "requeue": requeue,
         "resources": {"cpus": cpus, "mem": "100M", "time": "10m"}, "lanes": lanes or ["ss.q/ss-cpu"]}
    if after:
        s["after"] = after
    s.update(kw)
    return s


def chain(e: Env, name, stages):
    p = e.work / f"{name}.json"
    p.write_text(json.dumps({"chain_format": 1, "name": name, "cwd": str(e.work), "stages": stages}))
    return p


def argv_of(e: Env, run: str) -> list[list[str]]:
    return [j["argv"] for j in e.db()["jobs"].values() if j["name"] == f"cq_{run}"]


def holding(e: Env, run: str, i: int) -> str:
    """The job of `run` whose array holds logical task i (no offsets in these cases)."""
    from clusterq.common import expand_indices
    return next(j for j, v in e.db()["jobs"].items() if v["name"] == f"cq_{run}" and i in expand_indices(opt(v["argv"], "--array").split("%")[0]))


def opt(argv, flag):
    for a in argv:
        if a.startswith(flag + "="):
            return a.split("=", 1)[1]
    return argv[argv.index(flag) + 1] if flag in argv else None


def test_dendrograd_edge_shapes_get_physical_targets_and_run(e: Env):
    sh = e.work / "f.sh"
    sh.write_text("#!/bin/bash\ntrue\n")
    fid = subprocess.run(["sbatch", "--parsable", "-J", "foreign", "--array", "0-2", "-o", str(e.work / "f_%A_%a.out"), str(sh)],
                         capture_output=True, text=True, env=e.env, cwd=e.work, check=True).stdout.strip()
    two = ["ss.q/ss-cpu", "elscn.q/elsc-qos"]
    c = chain(e, "dg", [
        stage("train", [0, 1, 2, 3], lanes=two, cpus=12, requeue="resumable"),     # c1 holds 2 now, e1 the rest: two parents
        stage("judge", [0, 1, 2, 3], after=[{"stage": "train", "cond": "ok", "map": "each"}], lanes=two),
        stage("plan", [0, 1, 2, 3], after=[{"stage": "train", "cond": "ok", "map": "each"}]),
        stage("shard-r2", [0, 1, 2], after=[{"stage": "plan", "cond": "ok", "map": "task:2"}]),
        stage("combine-r2", [2], after=[{"stage": "plan", "cond": "ok", "map": "task:2"}, {"stage": "shard-r2", "cond": "any", "map": "all"}]),
        stage("pack", [0, 1]),
        stage("gate-p1", [2, 3], after=[{"stage": "pack", "cond": "any", "map": "task:1"}]),
        stage("ext", [0], after=[{"job": f"{fid}_1", "cond": "ok"}]),
    ])
    p = e.cq("chain", "submit", c, "--snapshot", snapfile(e))
    jobs = dict(x.split("=") for x in p.stdout.split("submission(s): ")[1].splitlines()[0].split(", "))
    tr = argv_of(e, "dg.train")
    assert len(tr) == 2 and {opt(a, "-p") for a in tr} == {"ss.q", "elscn.q"}, tr
    assert all("--requeue" in a and "--no-requeue" not in a for a in tr)            # declared resumable
    train_jobs = {opt(a, "--array"): j for j, a in ((jid, e.db()["jobs"][jid]["argv"]) for jid in jobs.values()) if a in tr}
    for a in argv_of(e, "dg.judge"):                                                 # each judge part on its own training part
        dep = opt(a, "--dependency")
        assert dep.startswith("aftercorr:") and dep.split(":")[1] in train_jobs.values() and "--no-requeue" in a, a
    plan_job = holding(e, "dg.plan", 2)                                               # plan is split by train's two parts
    (shard,) = argv_of(e, "dg.shard-r2")
    assert opt(shard, "--dependency") == f"afterok:{plan_job}_2"
    shard_job = next(j for j in jobs.values() if e.db()["jobs"][j]["name"] == "cq_dg.shard-r2")
    (comb,) = argv_of(e, "dg.combine-r2")
    assert opt(comb, "--dependency") == f"afterok:{plan_job}_2,afterany:{shard_job}" and opt(comb, "--array") == "2"
    pack_job = next(j for j in jobs.values() if e.db()["jobs"][j]["name"] == "cq_dg.pack")
    (gate,) = argv_of(e, "dg.gate-p1")
    assert opt(gate, "--dependency") == f"afterany:{pack_job}_1"
    (x,) = argv_of(e, "dg.ext")
    assert opt(x, "--dependency") == f"afterok:{fid}_1" and opt(x, "--account") == "ss-labs"
    e.step()
    s = e.status(*[f"dg.{k}" for k in ("train", "judge", "plan", "shard-r2", "combine-r2", "pack", "gate-p1", "ext")])
    assert all(set(counts(s, n)) == {"done"} for n in s), {n: counts(s, n) for n in s}
    e.cq("chain", "status", "dg", "--check", ok=0)
    e.cq("chain", "submit", c, "--snapshot", snapfile(e), ok=1)                     # the chain exists: not submitted twice
    e.cq("retry", "dg.train", ok=1)                                                  # chain stages are not retried by 0.1's retry


def test_array_size_remap_split_by_parent_and_receipts(e: Env):
    snap = snapfile(e, config="MaxArraySize = 4\nPreemptType = preempt/qos\nPriorityFlags = MAX_TRES\n")
    c = chain(e, "big", [
        stage("a", list(range(10))),
        stage("b", list(range(10)), after=[{"stage": "a", "cond": "ok", "map": "each"}]),
        stage("c", [5, 6, 7, 8], after=[{"stage": "a", "cond": "ok", "map": "each"}]),
        stage("nr", [0, 1], write=False),                                           # exits 0 without its receipt
    ])
    e.cq("chain", "submit", c, "--snapshot", snap)
    a = sorted(argv_of(e, "big.a"), key=lambda v: opt(v, "--export"))
    assert sorted(opt(v, "--array") for v in a) == ["0-1", "0-3", "0-3"]               # 0-3, 4-7 (offset 4), 8-9 (offset 8)
    assert sorted(opt(v, "--export").rsplit("=", 1)[1] for v in a) == ["0", "4", "8"]
    assert all(opt(v, "--dependency").startswith("aftercorr:") for v in argv_of(e, "big.b"))   # same chunks: equal physical index
    cdeps = sorted(opt(v, "--dependency") for v in argv_of(e, "big.c"))
    # c's 5-7 sit at offset 5 (physical 0-2) against a's offset 4: per element; 8 shares a's offset 8: aftercorr
    assert any(d.count("afterok:") == 3 and "_1" in d and "_3" in d for d in cdeps) and any(d.startswith("aftercorr:") for d in cdeps), cdeps
    e.step()
    s = e.status("big.a", "big.b", "big.c", "big.nr")
    assert counts(s, "big.a") == {"done": 10} and counts(s, "big.b") == {"done": 10} and counts(s, "big.c") == {"done": 4}, s
    assert counts(s, "big.nr") == {"failed": 2} and "done files missing" in s["big.nr"]["tasks"][0]["reason"]
    assert (e.work / "rc" / "a" / "9.0.json").exists()                                # logical task 9 = physical 1 + offset 8


def test_the_submission_budget_is_checked_for_the_whole_chain_before_anything_is_submitted(e: Env):
    snap = snapfile(e, qos=QOS.replace("ss-cpu|killable-qos|cluster|||", "ss-cpu|killable-qos|cluster|||5"))
    c = chain(e, "bud", [stage("a", [0, 1, 2]), stage("b", [0, 1, 2], after=[{"stage": "a", "cond": "ok", "map": "each"}])])
    p = e.cq("chain", "submit", c, "--snapshot", snap, ok=1)
    assert "MaxSubmitPU=5" in p.stderr and "nothing placed" in p.stderr, p.stderr
    assert not (e.fs / "db.json").exists() or not e.db()["jobs"]


def test_external_parents_are_rechecked_when_submitting(e: Env):
    sh = e.work / "f.sh"
    sh.write_text("#!/bin/bash\n[ $SLURM_ARRAY_TASK_ID != 1 ]\n")
    fid = subprocess.run(["sbatch", "--parsable", "-J", "foreign", "--array", "0-2", "-o", str(e.work / "f_%A_%a.out"), str(sh)],
                         capture_output=True, text=True, env=e.env, cwd=e.work, check=True).stdout.strip()
    e.step()                                                                         # 0 and 2 COMPLETED, 1 FAILED; none alive
    e.cq("chain", "submit", chain(e, "x1", [stage("s", [0], after=[{"job": f"{fid}_0", "cond": "ok"}])]), "--snapshot", snapfile(e))
    (a,) = argv_of(e, "x1.s")
    assert opt(a, "--dependency") is None                                            # ended 0:0: nothing to wait for
    p = e.cq("chain", "submit", chain(e, "x2", [stage("s", [0], after=[{"job": f"{fid}_1", "cond": "ok"}])]), "--snapshot", snapfile(e), ok=1)
    assert "did not complete 0:0" in p.stderr and not argv_of(e, "x2.s"), p.stderr
    p = e.cq("chain", "submit", chain(e, "x3", [stage("s", [0], after=[{"job": "99999_0", "cond": "any"}])]), "--snapshot", snapfile(e), ok=1)
    assert "vanished id proves nothing" in p.stderr, p.stderr


def test_an_interrupted_submission_is_reconciled_and_resumed_without_a_duplicate(e: Env):
    c = chain(e, "intr", [stage("a", [0, 1]), stage("b", [0, 1], after=[{"stage": "a", "cond": "ok", "map": "each"}]), stage("c", [0])])
    e.flag("die_after_sbatch")                                                       # the first sbatch is accepted, then the script dies
    p = e.cq("chain", "submit", c, "--snapshot", snapfile(e), ok=2)
    assert "chain reconcile intr" in p.stderr, p.stderr
    assert len(e.db()["jobs"]) == 1
    p = e.cq("chain", "status", "intr")
    assert "never made" in p.stdout, p.stdout
    p = e.cq("chain", "reconcile", "intr")
    assert "1 submission(s) recorded, 2 never made, 0 ambiguous" in p.stdout, p.stdout
    p = e.cq("chain", "reconcile", "intr", "--resume")
    assert "resumed:" in p.stdout and len(e.db()["jobs"]) == 3, p.stdout
    (b,) = argv_of(e, "intr.b")
    a_job = next(j for j, v in e.db()["jobs"].items() if v["name"] == "cq_intr.a")
    assert opt(b, "--dependency") == f"aftercorr:{a_job}"                           # the recorded parent, still alive
    # an interruption between the .job file and the submissions.tsv line: repaired once, never appended twice
    tsv = e.root / "intr.c" / "submissions.tsv"
    tsv.write_text("")
    e.cq("chain", "reconcile", "intr")
    e.cq("chain", "reconcile", "intr")
    assert len(tsv.read_text().splitlines()) == 1
    e.step()
    s = e.status("intr.a", "intr.b", "intr.c")
    assert all(set(counts(s, n)) == {"done"} for n in s), s
    assert len(e.db()["jobs"]) == 3


def test_dry_run_and_the_python_api(e: Env):
    c = chain(e, "api", [stage("a", [0, 1]), stage("b", [0], after=[{"stage": "a", "cond": "any", "map": "task:1"}])])
    p = e.cq("chain", "submit", c, "--snapshot", snapfile(e), "--dry-run")
    assert "dry run: 2 submission(s)" in p.stdout and "afterany:<0>_1" in p.stdout and not (e.fs / "db.json").exists(), p.stdout
    code = f"""
import json
from clusterq import api
cq = api.connect()
p = cq.plan(json.load(open({str(c)!r})), cq.snapshot({snapfile(e)!r}))
jobs = cq.submit(p)
print(json.dumps({{"jobs": jobs, "status": cq.status(["api.a"])["api.a"]["counts"], "chain": sorted(cq.chain_status("api")["state"])}}))
"""
    out = subprocess.run([PY, "-c", code], capture_output=True, text=True, env=e.env, cwd=e.work)
    assert out.returncode == 0, out.stderr
    got = json.loads(out.stdout)
    assert len(got["jobs"]) == 2 and got["status"]["pending"] == 2 and got["chain"] == [0, 1], got
    bad = chain(e, "bad", [stage("a", [0], receipt="rc/a.json")])
    p = e.cq("chain", "submit", bad, "--snapshot", snapfile(e), ok=1)
    assert "{task} and {restart}" in p.stderr, p.stderr


# ------------------------------------------------------------------ chain retry (design 5.4; DendroGrad friction 20)
def fstage(key, indices, **kw):
    """A stage whose task fails while the file fail/<key>.<task> exists (a crash the person can fix, then retry)."""
    s = stage(key, indices, **kw)
    s["cmd"] = f'[ ! -e fail/{key}.$CLUSTERQ_TASK ] && ' + s["cmd"]
    s["receipt"] = f"rc/{key}/{{task}}.{{attempt}}.{{restart}}.json"
    s["cmd"] = s["cmd"].replace("$CLUSTERQ_TASK.$CLUSTERQ_RESTART.json", "$CLUSTERQ_TASK.$CLUSTERQ_ATTEMPT.$CLUSTERQ_RESTART.json")
    return s


def held_job(e: Env) -> str:
    """A foreign job the fake never starts until the test lets it (an upstream still queued elsewhere)."""
    sh = e.work / "h.sh"
    sh.write_text("#!/bin/bash\ntrue\n")
    jid = subprocess.run(["sbatch", "--parsable", "-J", "held", "-o", str(e.work / "h_%A_%a.out"), str(sh)],
                         capture_output=True, text=True, env=e.env, cwd=e.work, check=True).stdout.strip()
    e.flag("hold", jid)
    return jid


def test_a_retry_resubmits_the_failed_task_and_what_ended_with_it_never_what_is_still_queued(e: Env):
    ext = held_job(e)
    (e.work / "fail").mkdir()
    (e.work / "fail" / "train.1").write_text("x")
    c = chain(e, "f20", [
        fstage("train", [0, 1, 2], requeue="resumable"),
        fstage("screen", [0, 1, 2], after=[{"stage": "train", "cond": "ok", "map": "each"}, {"job": ext, "cond": "any"}]),
        fstage("judge", [0, 1, 2], after=[{"stage": "screen", "cond": "ok", "map": "each"}]),
    ])
    e.cq("chain", "submit", c, "--snapshot", snapfile(e))
    e.step()
    s = e.status("f20.train", "f20.screen", "f20.judge")
    assert counts(s, "f20.train") == {"done": 2, "failed": 1} and counts(s, "f20.screen") == {"blocked": 1, "pending": 2}, s
    assert counts(s, "f20.judge") == {"blocked": 1, "pending": 2}, s
    n = len(e.db()["jobs"])
    (e.work / "fail" / "train.1").unlink()
    p = e.cq("chain", "retry", "f20", "train", "--snapshot", snapfile(e), "--dry-run")
    assert "f20.train tasks 1; f20.screen tasks 1; f20.judge tasks 1" in p.stdout and "attempt 2" in p.stdout, p.stdout
    assert len(e.db()["jobs"]) == n                                                  # a dry run submits nothing
    p = e.cq("chain", "retry", "f20", "train", "--snapshot", snapfile(e))
    db = e.db()["jobs"]
    new = {v["name"]: (j, v) for j, v in db.items() if int(j) >= 1000 + n - 1 and v["name"] != "held"}
    assert sorted(new) == ["cq_f20.judge", "cq_f20.screen", "cq_f20.train"] and len(db) == n + 3, (p.stdout, sorted(new))
    assert all(opt(v["argv"], "--array") == "1" and "CLUSTERQ_ATTEMPT=2" in opt(v["argv"], "--export") for _, v in new.values())
    tj, sj = new["cq_f20.train"][0], new["cq_f20.screen"][0]
    assert opt(new["cq_f20.screen"][1]["argv"], "--dependency") == f"aftercorr:{tj},afterany:{ext}"
    assert opt(new["cq_f20.judge"][1]["argv"], "--dependency") == f"aftercorr:{sj}"
    s = e.status("f20.train", "f20.screen", "f20.judge")
    assert counts(s, "f20.train") == {"done": 2, "pending": 1} and counts(s, "f20.screen") == {"pending": 3}, s
    e.cq("chain", "retry", "f20", "train", "--snapshot", snapfile(e), "--tasks", "1", ok=1)   # in flight now: refused
    (e.fs / "hold").unlink()
    e.step()
    s = e.status("f20.train", "f20.screen", "f20.judge")
    assert all(set(counts(s, k)) == {"done"} for k in s), s
    assert len(e.db()["jobs"]) == n + 3                                              # screen 0 and 2 ran once, in their first job
    assert (e.work / "rc" / "judge" / "1.2.0.json").exists() and (e.work / "rc" / "judge" / "0.1.0.json").exists()
    p = e.cq("chain", "reconcile", "f20")
    assert "6 submission(s) recorded, 0 never made, 0 ambiguous" in p.stdout, p.stdout
    e.cq("chain", "status", "f20", "--check", ok=0)
    p = e.cq("chain", "retry", "f20", "train", "--snapshot", snapfile(e))
    assert "nothing to retry" in p.stdout


def test_a_retry_re_pins_a_later_task_still_pending_on_the_failed_one(e: Env):
    ext = held_job(e)
    (e.work / "fail").mkdir()
    (e.work / "fail" / "shard.1").write_text("x")
    c = chain(e, "rp", [
        fstage("plan", [0]),
        fstage("shard", [0, 1, 2], after=[{"stage": "plan", "cond": "ok", "map": "task:0"}]),
        fstage("combine", [0], after=[{"stage": "plan", "cond": "ok", "map": "task:0"}, {"stage": "shard", "cond": "any", "map": "all"},
                                      {"job": ext, "cond": "any"}]),
    ])
    e.cq("chain", "submit", c, "--snapshot", snapfile(e))
    e.step()
    s = e.status("rp.shard", "rp.combine")
    assert counts(s, "rp.shard") == {"done": 2, "failed": 1} and counts(s, "rp.combine") == {"pending": 1}, s
    comb = next(j for j, v in e.db()["jobs"].items() if v["name"] == "cq_rp.combine")
    (e.work / "fail" / "shard.1").unlink()
    p = e.cq("chain", "retry", "rp", "shard", "--snapshot", snapfile(e))
    assert "rp.shard tasks 1" in p.stdout and "rp.combine" not in p.stdout.split("\n")[0], p.stdout
    new = next(j for j, v in e.db()["jobs"].items() if v["name"] == "cq_rp.shard" and opt(v["argv"], "--array") == "1")
    assert f"REPIN {comb} afterany:{new},afterany:{ext}" in p.stdout, p.stdout       # the old shard job ended: not waited on
    assert e.db()["jobs"][comb]["deps"] == f"afterany:{new},afterany:{ext}"
    (e.fs / "hold").unlink()
    e.step()
    s = e.status("rp.plan", "rp.shard", "rp.combine")
    assert all(set(counts(s, k)) == {"done"} for k in s), s
    db = e.db()["jobs"]
    assert db[comb]["tasks"]["0"]["start"] >= db[new]["tasks"]["1"]["end"]          # the combine waited for the retried shard


def test_a_retry_refuses_a_task_whose_other_parent_failed_and_honours_offsets_and_new_resources(e: Env):
    snap = snapfile(e, config="MaxArraySize = 4\nPreemptType = preempt/qos\nPriorityFlags = MAX_TRES\n")
    (e.work / "fail").mkdir()
    for f in ("a.9", "b.2"):
        (e.work / "fail" / f).write_text("x")
    c = chain(e, "off", [
        fstage("a", list(range(10))),
        fstage("b", [0, 1, 2]),
        fstage("c", [9], after=[{"stage": "a", "cond": "ok", "map": "each"}, {"stage": "b", "cond": "ok", "map": "task:2"}]),
    ])
    e.cq("chain", "submit", c, "--snapshot", snap)
    e.step()
    (e.work / "fail" / "a.9").unlink()
    p = e.cq("chain", "retry", "off", "c", "--snapshot", snap, "--tasks", "9", ok=1)
    assert "off.c task 9 needs off.a task 9, which is failed" in p.stderr, p.stderr
    p = e.cq("chain", "retry", "off", "a", "--snapshot", snap, "--dry-run")         # c 9 also waits on b 2 (failed): left out
    assert "off.a tasks 9\n" in p.stdout and "off.c task 9 also waits on off.b task 2, which is failed" in p.stdout, p.stdout
    (e.work / "fail" / "b.2").unlink()
    p = e.cq("chain", "retry", "off", "b", "--snapshot", snap)                       # likewise from b's side
    assert "off.b tasks 2\n" in p.stdout and "off.c task 9 also waits on off.a task 9" in p.stdout, p.stdout
    e.step()
    p = e.cq("chain", "retry", "off", "a", "--snapshot", snap, "--mem", "200M")
    assert "off.a tasks 9; off.c tasks 9" in p.stdout, p.stdout                      # b 2 is done now: c 9 comes along
    (a,) = [v["argv"] for j, v in e.db()["jobs"].items() if v["name"] == "cq_off.a" and "CLUSTERQ_ATTEMPT=2" in opt(v["argv"], "--export")]
    assert opt(a, "--array") == "0" and opt(a, "--export").endswith("CLUSTERQ_OFFSET=9") and opt(a, "--mem") == "200M", a   # its own chunk
    e.step()
    s = e.status("off.a", "off.b", "off.c")
    assert all(set(counts(s, k)) == {"done"} for k in s), s
    assert (e.work / "rc" / "a" / "9.2.0.json").exists() and (e.work / "rc" / "c" / "9.2.0.json").exists()


def test_a_pipeline_on_the_login_node_submits_from_the_profile_alone_with_bash_here(e: Env):
    (e.home / ".config" / "clusterq" / "config.toml").unlink()                       # no user config on the login node
    c = chain(e, "lg", [stage("a", [0, 1])])
    code = f"""
import json
from clusterq import api
cq = api.connect_profile("examples/ss-labs", root={str(e.home / "cqroot")!r})
assert cq.cfg.host == "local" and cq.cfg.name == "elsc"
p = cq.plan(json.load(open({str(c)!r})), cq.snapshot({snapfile(e)!r}))
print(json.dumps(cq.submit(p)))
"""
    out = subprocess.run([PY, "-c", code], capture_output=True, text=True, env=e.env, cwd=e.work)
    assert out.returncode == 0, out.stderr
    assert len(json.loads(out.stdout)) == 1 and (e.home / "cqroot" / "runs" / "lg.a" / "job.sh").exists()
    assert not (e.fs / "ssh.log").exists()                                           # bash here, no ssh
    out = subprocess.run([PY, "-c", "from clusterq import api; api.connect_profile('nope')"], capture_output=True, text=True, env=e.env)
    assert out.returncode != 0 and "no profile 'nope'" in out.stderr


def test_example_preview_is_offline(tmp_path):
    from pathlib import Path

    examples = Path(__file__).resolve().parents[1] / "examples"
    env = Env(tmp_path, profile="elsc")
    marker = tmp_path / "ssh-called"
    ssh = env.bin / "ssh"
    ssh.unlink()
    ssh.write_text(f'#!/bin/sh\ntouch "{marker}"\nexit 125\n')
    ssh.chmod(0o755)
    result = env.cq("chain", "submit", examples / "chain.json", "--dry-run",
                    "--snapshot", examples / "snapshot_elsc.txt")
    assert not marker.exists()
    assert "exp1.train" in result.stdout and "exp1.report" in result.stdout
    assert "nothing submitted" in result.stdout


def test_a_task_slurm_dropped_unstarted_after_its_upstream_failed_is_blocked_not_unresolved_and_retry_takes_it(e: Env):
    (e.work / "fail").mkdir()
    (e.work / "fail" / "up.0").write_text("x")
    c = chain(e, "nb", [fstage("up", [0, 1]), fstage("down", [0, 1], after=[{"stage": "up", "cond": "ok", "map": "each"}])])
    e.cq("chain", "submit", c, "--snapshot", snapfile(e))
    e.step()
    dn = holding(e, "nb.down", 0)
    with_db = e.db()
    del with_db["jobs"][dn]["tasks"]["0"]                       # neither squeue nor sacct lists element 0 (no accounting row)
    (e.fs / "db.json").write_text(json.dumps(with_db))
    s = e.status("nb.up", "nb.down")
    assert counts(s, "nb.down") == {"pending": 1, "done": 1} and "settling" in next(
        t for t in s["nb.down"]["tasks"] if t["index"] == 0)["reason"], s["nb.down"]
    time.sleep(2.5)                                              # SETTLE (2 s) in test_clusterq
    s = e.status("nb.up", "nb.down")
    t0 = next(t for t in s["nb.down"]["tasks"] if t["index"] == 0)
    assert counts(s, "nb.down") == {"blocked": 1, "done": 1}, s["nb.down"]
    assert t0["reason"] == "upstream nb.up task 0 failed; never started (Slurm keeps no record of it)", t0
    e.cq("chain", "status", "nb", "--check", ok=3)               # a failure, not 6 (unresolved)
    (e.work / "fail" / "up.0").unlink()
    p = e.cq("chain", "retry", "nb", "up", "--snapshot", snapfile(e), "--dry-run")
    assert "nb.up tasks 0" in p.stdout and "nb.down tasks 0" in p.stdout and "unresolved" not in p.stderr, p.stdout + p.stderr
    e.cq("chain", "retry", "nb", "up", "--snapshot", snapfile(e))
    e.step()
    s = e.status("nb.up", "nb.down")
    assert counts(s, "nb.up") == {"done": 2} and counts(s, "nb.down") == {"done": 2}, s


def test_a_task_slurm_does_not_know_stays_unresolved_when_no_upstream_failed(e: Env):
    c = chain(e, "nu", [stage("up", [0, 1]), stage("down", [0, 1], after=[{"stage": "up", "cond": "ok", "map": "each"}])])
    e.cq("chain", "submit", c, "--snapshot", snapfile(e))
    e.step()
    dn = holding(e, "nu.down", 0)
    db = e.db()
    del db["jobs"][dn]["tasks"]["0"]
    (e.fs / "db.json").write_text(json.dumps(db))
    time.sleep(2.5)
    s = e.status("nu.down")
    t0 = next(t for t in s["nu.down"]["tasks"] if t["index"] == 0)
    assert counts(s, "nu.down") == {"unresolved": 1, "done": 1} and "Slurm does not know job" in t0["reason"], s
    e.cq("chain", "status", "nu", "--check", ok=6)


# ---- derive() on the "Slurm shows nothing" branch, replayed from rows (no fake Slurm): blocked only when nothing at all is visible
def _dropped(sacct=(), recs=None, pin=None):
    from clusterq import slurm, state
    run = state.Run("down")
    run.exists = True
    run.spec = {"indices": [0]}
    run.subs = [{"job": "22", "attempt": 1, "indices": [0], "epoch": 10, "token": "t"}]
    run.pins["t"] = [dict({"cond": "each", "up": "up", "index": 0, "job": "21", "status": "failed"}, **(pin or {}))]
    run.recs.update(recs or {})
    sq, sa = slurm.slurm_tables({"squeue": [], "sacct": list(sacct)})
    state.derive(run, sq, sa, 400.0, 300.0)
    return run.tasks[0]


_ROW = "22_0|{state}|0:0|00:00:01|||00:10:00|1|00:00:00|n1|15|16"


@pytest.mark.parametrize("sacct, recs", [
    ([_ROW.format(state="SOMETHING_NEW")], None),                                   # an unrecognised accounting state
    ([_ROW.format(state="")], None),                                                # a blank state with times
    (["22_0.batch|COMPLETED|0:0|00:00:01|10M||00:10:00|1|00:00:00|n1|15|16"], None),   # a lone step row
    ([], {(0, "22", 0): {"end": {"status": "done", "start": "15", "end": "16"}}}),     # a wrapper end alone
    ([], {(0, "22", 0): {"start": {"start": "15"}}}),                               # a wrapper start alone
], ids=["unrecognised state", "blank state with times", "lone .batch row", "wrapper end alone", "wrapper start alone"])
def test_any_trace_of_an_execution_keeps_a_dropped_task_unresolved(sacct, recs):
    t = _dropped(sacct, recs)
    assert t["state"] == "unresolved" and "never started" not in t["reason"], t


def test_a_dropped_task_with_no_trace_and_a_failed_upstream_is_blocked():
    t = _dropped()
    assert t["state"] == "blocked" and t["reason"] == "upstream up task 0 failed; never started (Slurm keeps no record of it)", t


def test_an_upstream_pin_with_no_record_is_blocked_but_the_reason_says_it_is_inferred():
    t = _dropped(pin={"status": "none"})
    assert t["state"] == "blocked" and "no record visible (inferred: it never ran)" in t["reason"], t


@pytest.mark.parametrize("pin", [{"cond": "any"}, {"cond": "each", "index": 1}, {"status": "started"}, {"status": "done"}],
                         ids=["any pin", "each pin of another index", "upstream still running", "upstream done"])
def test_a_dropped_task_stays_unresolved_when_its_pin_does_not_block_it(pin):
    t = _dropped(pin=pin)
    assert t["state"] == "unresolved" and "Slurm does not know job 22_0" in t["reason"], t
