"""Displacement (src/clusterq/displace.py): a whole-node request under a QOS that pushes others' running jobs off is
refused on every way in (submit, retry, chain submit, chain retry) unless --may-displace; other submissions get one note
only when the partition has no free room; `status` looks back once at others' jobs preempted at a run's start.
Runs against the fake Slurm and ssh (tests/fakeslurm.py)."""

from __future__ import annotations

import json
import time

import pytest
from test_chain import chain, snapfile, stage
from test_clusterq import Env
from test_lanes import CONFIG, QOS, part, text

from clusterq import displace as D
from clusterq import snapshot as S


@pytest.fixture
def e(tmp_path):
    return Env(tmp_path)


def jobs(e: Env) -> dict:
    return e.db()["jobs"] if (e.fs / "db.json").exists() else {}


def submit(e: Env, name, *extra, ok=True, cmd=("true",)):
    return e.cq("submit", "--name", name, "--cwd", e.work, *extra, "--", *cmd, ok=ok)


# the lab profile's default partition is ss.q under ss-cpu, which preempts killable-qos
WHOLE = [["--slurm-arg=--exclusive"], ["--slurm-arg=--exclusive=user"], ["--slurm-arg=--exclusi"],
         ["--mem", "0"], ["--slurm-arg=--mem=0"], ["--slurm-arg=--mem-per-cpu", "--slurm-arg=0"]]


@pytest.mark.parametrize("flags", WHOLE, ids=[" ".join(f) for f in WHOLE])
def test_a_whole_node_request_under_a_preempting_qos_is_refused_and_nothing_reaches_slurm(e: Env, flags):
    p = submit(e, "w", *flags, ok=1)
    assert "not submitted: this job asks for whole nodes" in p.stderr, p.stderr
    assert "QOS ss-cpu may push other people's running jobs off them (it preempts killable-qos" in p.stderr, p.stderr
    assert "add --qos killable-qos" in p.stderr and "--may-displace" in p.stderr and "hours from now" in p.stderr, p.stderr
    assert not jobs(e) and not (e.root / "w").exists()


def test_the_ways_out_work_and_the_permission_is_recorded_and_inherited_by_a_retry(e: Env):
    submit(e, "gentle", "--slurm-arg=--exclusive", "--qos", "killable-qos")          # pushes nobody off
    submit(e, "late", "--slurm-arg=--exclusive", "--slurm-arg=--qos=killable-qos")   # the raw argument wins on sbatch's line
    p = submit(e, "forced", "--slurm-arg=--exclusive", "--slurm-arg=--qos=ss-cpu", "--qos", "killable-qos", ok=1)
    assert "QOS ss-cpu" in p.stderr, p.stderr
    submit(e, "yes", "--slurm-arg=--exclusive", "--may-displace", cmd=("false",))
    assert (e.root / "yes" / "may_displace").read_text().strip() and not (e.root / "gentle" / "may_displace").exists()
    assert "--exclusive" in jobs(e)["1002"]["argv"]
    e.step()
    out = e.cq("status", "yes").stdout
    assert "submitted with --may-displace" in out, out
    assert json.loads(e.cq("status", "--json", "yes").stdout)[0]["may_displace"]
    e.cq("retry", "yes")                                                             # inherits it
    assert len((e.root / "yes" / "may_displace").read_text().splitlines()) == 2


def test_a_retry_of_a_run_without_the_permission_is_refused_when_the_cluster_would_now_displace(e: Env):
    e.flag("sacctmgr_qos", "ss-cpu||cluster|||\nkillable-qos||cluster|||\n")         # ss-cpu preempted nobody then
    submit(e, "r", "--slurm-arg=--exclusive", cmd=("false",))
    e.step()
    (e.fs / "sacctmgr_qos").unlink()
    p = e.cq("retry", "r", ok=1)
    assert "not submitted: this job asks for whole nodes" in p.stderr, p.stderr
    assert len(jobs(e)) == 1
    e.cq("retry", "r", "--may-displace")
    assert len(jobs(e)) == 2 and (e.root / "r" / "may_displace").exists()


def test_the_login_shells_variables_and_a_partition_that_gives_whole_nodes_count_too(e: Env):
    e.env["SBATCH_EXCLUSIVE"] = ""
    p = submit(e, "v", ok=1)
    assert "SBATCH_EXCLUSIVE in the cluster's shell" in p.stderr, p.stderr
    del e.env["SBATCH_EXCLUSIVE"]
    e.flag("partitions", "PartitionName=ss.q AllowQos=ALL OverSubscribe=EXCLUSIVE State=UP\n")
    p = submit(e, "x", ok=1)
    assert "partition ss.q gives a job its whole nodes" in p.stderr, p.stderr


def test_slurms_default_qos_is_judged_when_none_is_asked_for(tmp_path):
    e = Env(tmp_path, profile="elsc")                  # no partition, no QOS: Slurm's default partition is elscn.q
    e.flag("sacctmgr_assoc", "cluster|ss-labs||killable-qos|killable-qos\ncluster|ss-labs|elscn.q|elsc-qos,killable-qos|elsc-qos\n")
    p = submit(e, "d", "--slurm-arg=--exclusive", ok=1)
    assert "its QOS elsc-qos may push" in p.stderr, p.stderr
    e.flag("sacctmgr_assoc", "cluster|ss-labs||killable-qos|killable-qos\ncluster|ss-labs|elscn.q|elsc-qos,killable-qos|killable-qos\n")
    submit(e, "d", "--slurm-arg=--exclusive")


def test_a_header_in_the_persons_script_never_reaches_sbatch(e: Env):
    (e.work / "s.sh").write_text("#!/bin/bash\n#SBATCH --exclusive\ntrue\n")
    submit(e, "h", cmd=("bash", "s.sh"))
    assert not any("exclusive" in a for a in jobs(e)["1000"]["argv"])


def test_an_unreadable_cluster_refuses_whole_nodes_and_only_warns_otherwise(e: Env):
    e.flag("fail_snapshot")
    p = submit(e, "u", "--slurm-arg=--exclusive", ok=2)
    assert "could not read the cluster's preemption settings" in p.stderr and not jobs(e), p.stderr
    p = submit(e, "plain")
    assert "WARNING: could not check" in p.stderr and len(jobs(e)) == 1, p.stderr
    submit(e, "u", "--slurm-arg=--exclusive", "--may-displace")


def test_the_note_comes_only_when_there_is_no_free_room_and_others_can_be_pushed_off(e: Env):
    busy = "fakenode1|ss.q|64/0/0/64|256000|200000|(null)|gpu:0|avx|alloc|\n"
    others = "killable-qos|fakenode1\nkillable-qos|fakenode1\nss-cpu|fakenode1\nkillable-qos|elsewhere\n"
    e.flag("others", others)
    assert "note:" not in submit(e, "free").stderr
    e.flag("sinfo", busy)
    p = submit(e, "full", "--array", "0-3")
    line = [x for x in p.stderr.splitlines() if "note:" in x]
    assert len(line) == 1 and "ss.q has free room for 0 of 4 task(s) now" in line[0], p.stderr
    assert "2 running job(s) of others on its nodes" in line[0], line            # not ss-cpu's, not the other node's
    assert "note:" not in submit(e, "gentle", "--qos", "killable-qos").stderr    # pushes nobody off
    e.flag("others", "ss-cpu|fakenode1\n")
    assert "note:" not in submit(e, "nobody").stderr                             # nobody there it could push off


def snap_of(**kw) -> S.Snapshot:
    return S.parse(text(**kw))


def test_the_rule_reads_slurms_tables_not_names():
    s = snap_of()
    assert D.assess(s, D.request_of_submit({"partition": "gpu.q", "qos": "gpu-qos", "mem": "0"}, [])).refuses
    assert not D.assess(s, D.request_of_submit({"partition": "gpu.q", "qos": "killable-qos", "mem": "0"}, [])).refuses
    off = snap_of(config=CONFIG.replace("preempt/qos", "preempt/none"))
    assert not D.assess(off, D.request_of_submit({"partition": "gpu.q", "qos": "gpu-qos"}, ["--exclusive"])).refuses
    other = snap_of(config=CONFIG.replace("preempt/qos", "preempt/partition_prio"))
    risk = D.assess(other, D.request_of_submit({"partition": "gpu.q", "qos": "gpu-qos"}, ["--exclusive"]))
    assert risk.refuses and "clusterq cannot tell" in D.refusal(other, D.request_of_submit({}, []), risk)
    gentle = snap_of(qos=QOS.replace("killable-qos||cluster", "killable-qos||off"))
    assert not D.assess(gentle, D.request_of_submit({"partition": "gpu.q", "qos": "gpu-qos"}, ["--exclusive"])).refuses


def test_sbatch_spellings():
    got = D.sbatch_options(["-p", "a", "--qo=b", "-qc", "--exclusive", "--mem", "0", "--q=x", "--exclu=y", "-N2"])
    assert got == {"partition": "a", "qos": "c", "exclusive": "", "mem": "0", "nodes": "2"}


# ------------------------------------------------------------------ chains
def test_a_chain_that_takes_whole_nodes_is_refused_before_anything_and_allowed_only_on_request(e: Env):
    c = chain(e, "ch", [stage("a", [0]), stage("b", [0, 1], resources={"cpus": 1, "mem": "0", "time": "10m"})])
    p = e.cq("chain", "submit", c, "--snapshot", snapfile(e), ok=1)
    assert "stage(s) b" in p.stderr and "a memory request of 0" in p.stderr and '"lanes": ["ss.q/killable-qos"]' in p.stderr, p.stderr
    assert not jobs(e) and not (e.home / ".clusterq" / "chains").exists()
    p = e.cq("chain", "submit", c, "--snapshot", snapfile(e), "--dry-run", ok=1)
    assert "not submitted" in p.stderr
    e.cq("chain", "submit", c, "--snapshot", snapfile(e), "--may-displace")
    assert (e.root / "ch.b" / "may_displace").exists() and len(jobs(e)) == 2


def test_a_chain_on_a_partition_of_whole_nodes_and_its_retry(e: Env):
    parts = {p: part(p) for p in ["ss.q", "gpu.q", "ss.gpu", "elscn.q"]}
    whole = {**parts, "ss.q": part("ss.q") + " OverSubscribe=EXCLUSIVE"}
    c = chain(e, "rt", [stage("a", [0], write=False)])
    e.cq("chain", "submit", c, "--snapshot", snapfile(e, parts=parts))
    e.step()
    time.sleep(2.5)
    p = e.cq("chain", "retry", "rt", "a", "--snapshot", snapfile(e, parts=whole), ok=1)
    assert "not submitted" in p.stderr and len(jobs(e)) == 1, p.stderr
    e.cq("chain", "retry", "rt", "a", "--snapshot", snapfile(e, parts=whole), "--may-displace")
    assert len(jobs(e)) == 2 and (e.root / "rt.a" / "may_displace").exists()


# ------------------------------------------------------------------ after the run
def test_status_looks_back_once_at_others_jobs_preempted_as_its_tasks_started(e: Env):
    submit(e, "past", "--array", "0-1")
    e.step()
    start = int(e.db()["jobs"]["1000"]["tasks"]["0"]["start"])
    rows = [f"7_1|other|killable-qos|{start - 31}|fakenode1",     # counted: within KillWait + BatchStartTimeout before
            f"7_2|other|killable-qos|{start}|fakenode1",          # counted
            f"7_3|other|killable-qos|{start - 3000}|fakenode1",   # long before
            f"7_4|other|ss-cpu|{start}|fakenode1",                # a QOS this run cannot preempt
            f"7_5|tester|killable-qos|{start}|fakenode1",         # one's own
            f"7_6|other|killable-qos|{start}|elsewhere"]          # another node
    e.flag("preempted", "\n".join(rows) + "\n")
    out = e.cq("status", "past").stdout
    assert "others preempted at its start: 2 job(s) of others were preempted on its node(s) within 40 s" in out, out
    calls = len((e.fs / "ssh.log").read_text().splitlines())
    out = e.cq("status", "past").stdout                                        # kept: asked once
    assert "2 job(s) of others" in out and len((e.fs / "ssh.log").read_text().splitlines()) == calls + 1, out
    submit(e, "kind", "--qos", "killable-qos")
    e.step()
    assert "others preempted" not in e.cq("status", "kind").stdout
