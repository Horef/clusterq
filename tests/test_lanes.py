"""Lanes (src/clusterq/lanes.py, snapshot.py, the lane readers of slurm.py): DendroGrad's tests/test_pools.py cases
(0c5ef8d) ported to clusterq's snapshot text, the rules of docs/design.md section 3 (revision 2, and 0.4: ownership per user or pinned by a lab,
killable by evidence, borrowing with a deadline, submission budgets, partition QOS, array size, explicit requeue), and
the sanitized ELSC text of 2026-12-18 (tests/data/elsc_2026-12-18_snapshot.txt, aliased groups, partitions, QOS, jobs and nodes) under the shipped profile (own partitions from the associations) and the lab example (pinned). Synthetic text is shaped like ELSC's output: plumbing, not a cluster run."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

from site_fixture import aliased_profile

from clusterq import lanes as L
from clusterq import snapshot as S
from clusterq.common import UsageError
from clusterq.slurm import billing_weights, expand_hosts, gres_request

HERE = Path(__file__).resolve().parent
WEIGHTS = "CPU=8.0,Mem=1.0G,GRES/gpu:rtx2080ti=80,GRES/gpu:rtx6000ada=200,GRES/gpu:rtxpro6000=500"
SINFO = """\
g1|gpu.q|28/228/0/256|1527000|983040|gpu:rtxpro6000:8(S:0-1)|gpu:rtxpro6000:3(IDX:1-2,7)|avx,rtxpro|mix|
g2|gpu.q|0/0/256/256|1330000|0|gpu:rtxpro6000:7|gpu:rtxpro6000:0(IDX:N/A)|avx,rtxpro|drain|
g3|gpu.q|42/22/0/64|763000|116000|gpu:rtx2080ti:7|gpu:rtx2080ti:7(IDX:0-6)|avx,RTX2080Ti|mix|
a1|ss.gpu|32/32/0/64|506000|196608|gpu:rtx6000ada:4|gpu:rtx6000ada:4(IDX:0-3)|avx,RTX6000ada|mix|
c1|ss.q|40/24/0/64|256000|64000|(null)|gpu:0|avx|mix|
c2|ss.q|64/0/0/64|256000|256000|(null)|gpu:0|avx|alloc|
c3|ss.q|0/64/0/64|256000|0|(null)|gpu:0|avx|idle*|
e1|elscn.q|0/64/0/64|256000|0|(null)|gpu:0|avx,new|idle|
e42|elscn.q|0/32/0/32|128000|0|(null)|gpu:0|avx,old|idle|
h1|lab-b.gpu|0/64/0/64|500000|0|gpu:rtxpro6000:8|gpu:rtxpro6000:0|avx|idle|
b1|lab-a.q|0/128/0/128|506000|0|(null)|gpu:0|avx|idle|
n1|new.q|0/64/0/64|256000|0|(null)|gpu:0|avx|idle|
"""
QOS = """\
normal|killable-qos|requeue|||
gpu-qos|killable-qos|requeue|billing=1600,gres/gpu=4|1500|
ss-gpu|killable-qos|cluster|gres/gpu=4||
killable-qos||cluster|gres/gpu=8||
ss-cpu|killable-qos|cluster|||
elsc-qos|killable-qos|requeue|billing=2800|1500|2400
lab-b-gpu|killable-qos|cluster|||
lab-a-qos|killable-qos|requeue|||
new-qos||cluster|||
"""
ASSOC = """\
cluster|ss-labs||killable-qos
cluster|ss-labs|elscn.q|elsc-qos,killable-qos
cluster|ss-labs|ss.q|killable-qos,ss-cpu
cluster|ss-labs|ss.gpu|killable-qos,ss-gpu
cluster|ss-labs|gpu.q|gpu-qos,killable-qos
cluster|ss-labs|new.q|new-qos
"""
SQUEUE = """\
900|0|gpu.q|gpu-qos|RUNNING|8|gres:gpu:rtxpro6000:1|48G|1|None|cpu=8,mem=48G,node=1,billing=500,gres/gpu=1,gres/gpu:rtxpro6000=1|
901|N/A|gpu.q|gpu-qos|PENDING|8|gres:gpu:rtxpro6000:1|48G|1|Dependency|cpu=8,mem=48G,node=1,billing=500,gres/gpu=1,gres/gpu:rtxpro6000=1|
"""


def part(name, qos="N/A", allow_qos="ALL", deny_accounts=None, state="UP", mode="REQUEUE"):
    return (f"PartitionName={name} AllowGroups=ALL AllowAccounts=ALL AllowQos={allow_qos}"
            + (f" DenyAccounts={deny_accounts}" if deny_accounts else "")
            + f" QoS={qos} MaxTime=7-00:00:00 PreemptMode={mode} State={state} TRESBillingWeights={WEIGHTS}")


PARTS = ["gpu.q", "ss.gpu", "ss.q", "elscn.q", "lab-b.gpu", "lab-a.q", "new.q"]
CONFIG = """\
JobRequeue              = 1
MaxArraySize            = 1001
PreemptMode             = REQUEUE
PreemptType             = preempt/qos
PriorityFlags           = MAX_TRES
"""


def text(*, sinfo=SINFO, qos=QOS, assoc=ASSOC, squeue=SQUEUE, parts=None, config=CONFIG, res="No reservations in the system"):
    parts = parts if parts is not None else {p: part(p) for p in PARTS}
    return "\n".join(["@@FORMAT 1", "@@NOW 1797620196", "@@GROUPS lab", "@@SINFO", sinfo.rstrip("\n"), "@@QOS", qos.rstrip("\n"),
                      "@@ASSOC", assoc.rstrip("\n"), "@@SQUEUE", squeue.rstrip("\n"), "@@PART", *parts.values(), "@@CONFIG",
                      config.rstrip("\n"), "@@RES", res, "@@END"]) + "\n"


def profile(name: str) -> dict:
    return tomllib.loads(aliased_profile((HERE.parent / "src" / "clusterq" / "profiles" / f"{name}.toml").read_text()))["clusters"]["elsc"]


def snap(**kw):
    return S.parse(text(**kw))


def policy(**over):
    c = {"partitions": {"gpu.q": {"qos": "gpu-qos"}, "ss.gpu": {"qos": "ss-gpu"}, "ss.q": {"qos": "ss-cpu"},
                        "elscn.q": {"qos": "elsc-qos", "exclude": "e[42-42]"}},
         "lanes": {"own": ["gpu.q", "ss.gpu", "ss.q", "elscn.q"], "borrow": True, "borrow_grace_s": 120,
                   "borrow_owner": {"lab-b.gpu": "lab-b-gpu", "lab-a.q": "lab-a-qos"}}}
    c["lanes"].update(over)
    return L.Policy.from_config(c)


GPU = L.Lane("gpu.q", "gpu-qos", "own", "ss-labs")
ADA = L.Lane("ss.gpu", "ss-gpu", "own", "ss-labs")
KILL = L.Lane("gpu.q", "killable-qos", "own-killable", "ss-labs")
PRO = L.TaskSpec(8, 48 * 1024, 1, "rtxpro6000", 4 * 3600)
ADA_T = L.TaskSpec(8, 48 * 1024, 1, "rtx6000ada", 4 * 3600)


# ---------------------------------------------------------------------------------------------------------------------- reading
def test_the_readers_parse_the_clusters_text():
    s = snap()
    g1 = next(n for n in s.nodes if n.name == "g1")
    assert (g1.cpus_idle, g1.cpus_total, g1.gpus_total, g1.gpus_used, g1.usable) == (228, 256, {"rtxpro6000": 8}, {"rtxpro6000": 3}, True)
    assert not next(n for n in s.nodes if n.name == "g2").usable and next(n for n in s.nodes if n.name == "c2").usable
    assert not next(n for n in s.nodes if n.name == "c3").usable                 # idle* = not responding (Astra 9)
    assert s.qos["gpu-qos"]["tres"] == {"billing": 1600.0, "gres/gpu": 4.0} and s.qos["gpu-qos"]["jobs"] == 1500
    assert s.qos["elsc-qos"]["submit"] == 2400 and s.qos["killable-qos"]["mode"] == "cluster" and "killable-qos" in s.qos["ss-cpu"]["preempt"]
    assert s.jobs[0]["gpu_type"] == "rtxpro6000" and s.jobs[0]["mem_mb"] == 48 * 1024 and s.jobs[0]["alloc"]["billing"] == 500
    assert s.jobs[1]["reason"] == "Dependency" and s.jobs[1]["task"] == "N/A"
    assert s.partitions["gpu.q"]["weights"]["gres/gpu:rtxpro6000"] == 500 and s.partitions["gpu.q"]["weights"]["mem"] == 1.0 and s.max_tres
    assert s.max_array_size == 1001 and s.now == 1797620196 and S.parse(s.text).id == s.id
    assert expand_hosts("elscn-[42-44,49],x1") == {"elscn-42", "elscn-43", "elscn-44", "elscn-49", "x1"}
    assert [gres_request(g) for g in (None, "gpu", "gpu:2", "gpu:rtxpro6000:1")] == [(0, None), (1, None), (2, None), (1, "rtxpro6000")]


def test_a_partial_or_failed_read_is_refused():
    from clusterq.common import Unreachable
    with pytest.raises(Unreachable, match="cut short"):
        S.parse(text().replace("@@END\n", ""))
    with pytest.raises(Unreachable, match="sacctmgr qos"):
        S.parse(text().replace("@@QOS", "@@QOS\n@@ERR sacctmgr qos exit 1"))
    with pytest.raises(UsageError, match="format"):
        S.parse(text().replace("@@FORMAT 1", "@@FORMAT 9"))
    with pytest.raises(UsageError, match="squeue row"):
        S.parse(text(squeue="900|0|gpu.q"))


def test_billing_follows_the_partitions_weights_as_slurm_does():
    w = billing_weights(WEIGHTS)
    assert L.billing(PRO, w, True) == 500 and L.billing(ADA_T, w, True) == 200        # MAX_TRES (observed Ada billing was 200)
    assert L.billing(L.TaskSpec(64, 4 * 1024, 0, None, 60), w, True) == 512            # a CPU job bills its cores
    assert L.billing(ADA_T, w, False) == 64 + 48 + 200                                  # without MAX_TRES: the sum
    assert billing_weights("Mem=1")["mem"] == 1024                                      # a bare memory weight is per MB (Astra 9)
    assert L.billing(L.TaskSpec(4, 1024, 0, None, 60), {}, True) == 4                   # no weights: Slurm bills CPUs
    assert L.billing(L.TaskSpec(1, 1024, 1, None, 60), w, True) == 500                  # untyped GPU: the dearest type


# ---------------------------------------------------------------------------------------------------------------------- choosing (DendroGrad's cases)
def test_tasks_start_where_they_can_now_non_killable_first_and_the_rest_queue_by_ceiling():
    a = L.Allocator(snap())
    assert a.held["gpu-qos"]["billing"] == 500 and a.held["gpu-qos"]["jobs"] == 1     # running counts; waiting on a dependency does not
    assert a.submitted["gpu-qos"] == 2                                                  # ... but both count against MaxSubmitPU
    got = a.place([GPU, ADA, KILL], PRO, list(range(8)), requeue="resumable")
    by = {p.lane: p for p in got}
    # gpu-qos: (1600 - 500) // 500 = 2 now; ss.gpu has no RTX PRO; killable: g1's other 3 idle RTX PRO (one node, two lanes)
    assert (by[GPU].now, by[KILL].now) == (2, 3) and ADA not in by
    # the 3 left queue by ceiling (gpu-qos 3 by billing, killable 8 by g1): shares 9/11 and 24/11 -> 1 and 2, contiguous blocks
    assert by[GPU].indices == [0, 1, 5] and by[KILL].indices == [2, 3, 4, 6, 7]
    assert (by[GPU].ceiling, by[KILL].ceiling) == (3, 8) and "billing=1600" in by[GPU].why and by[GPU].why.startswith("estimate")
    assert a.place([GPU, KILL], PRO, [10], requeue="resumable")[0].now == 0             # the allocator remembers this submission


def test_a_lane_that_can_never_run_the_task_gets_nothing_and_when_none_can_the_submission_is_refused():
    a = L.Allocator(snap())
    got = a.place([ADA, GPU], PRO, [0, 1], requeue="never")
    assert [p.lane for p in got] == [GPU] and got[0].indices == [0, 1]
    assert a.ceiling(ADA, PRO)[1] == "no usable node of ss.gpu with rtxpro6000 GPUs"
    with pytest.raises(UsageError, match="no lane can ever run"):
        a.place([ADA], PRO, [0], requeue="never")


def test_cpu_lanes_follow_idle_cores_exclusions_and_constraints():
    d = L.derive(snap(), policy())
    ssq, elscn = (next(ln for ln in d.lanes if ln.name == n) for n in ("ss.q/ss-cpu", "elscn.q/elsc-qos"))
    t = L.TaskSpec(16, 8 * 1024, 0, None, 3600)
    got = L.Allocator(snap()).place([ssq, elscn], t, list(range(6)), requeue="never")
    # ss.q: c1 has 24 idle cores (1 task), c2 none, c3 not responding; elscn.q: e1 64 idle (4 tasks); e42 excluded
    assert [(p.lane.name, p.now) for p in got] == [("ss.q/ss-cpu", 1), ("elscn.q/elsc-qos", 4)] and sum(len(p.indices) for p in got) == 6
    old = L.Lane("elscn.q", "elsc-qos", "own", "ss-labs")
    o = L.Allocator(snap()).place([old], L.TaskSpec(16, 8 * 1024, 0, None, 3600, "old"), [0, 1, 2], requeue="never")
    assert o[0].now == 2 and o[0].ceiling == 2                                          # only e42 has the feature: 32 cores


# ---------------------------------------------------------------------------------------------------------------------- lanes from policy and evidence
def test_lanes_are_derived_owned_by_policy_killable_by_evidence():
    d = L.derive(snap(), policy())
    tiers = {ln.name: ln.tier for ln in d.lanes}
    assert tiers == {"gpu.q/gpu-qos": "own", "ss.gpu/ss-gpu": "own", "ss.q/ss-cpu": "own", "elscn.q/elsc-qos": "own",
                     "gpu.q/killable-qos": "own-killable", "ss.gpu/killable-qos": "own-killable", "ss.q/killable-qos": "own-killable",
                     "elscn.q/killable-qos": "own-killable", "lab-b.gpu/killable-qos": "borrowed", "lab-a.q/killable-qos": "borrowed"}
    assert [ln.name for ln in d.lanes][:4] == ["gpu.q/gpu-qos", "ss.gpu/ss-gpu", "ss.q/ss-cpu", "elscn.q/elsc-qos"]   # profile order
    assert ("new.q", "*", "not own and not in the config's borrow_owner") in d.dropped                 # pinned: an association never promotes
    assert next(ln for ln in d.lanes if ln.name == "elscn.q/elsc-qos").exclude == "e[42-42]"
    off = L.derive(snap(), policy(borrow=False))
    assert not [ln for ln in off.lanes if ln.tier == "borrowed"] and any("borrowing is off" in w for _, _, w in off.dropped)


def test_unverified_preemption_or_access_drops_the_lane_with_why():
    s = snap(config=CONFIG.replace("preempt/qos", "preempt/partition_prio"))
    d = L.derive(s, policy())
    assert all(ln.tier == "own" for ln in d.lanes) and any("not preempt/qos" in w for _, _, w in d.dropped)
    s = snap(qos=QOS.replace("killable-qos||cluster|", "killable-qos||cancel|"))
    assert any("would be cancel preempted" in w for _, _, w in L.derive(s, policy()).dropped)
    s = snap(qos=QOS.replace("lab-b-gpu|killable-qos|", "lab-b-gpu||"))
    assert any(p == "lab-b.gpu" and "does not list killable-qos" in w for p, _, w in L.derive(s, policy()).dropped)
    parts = {p: part(p) for p in PARTS}
    parts["ss.gpu"] = part("ss.gpu", allow_qos="ss-gpu")
    parts["lab-a.q"] = part("lab-a.q", deny_accounts="ss-labs")
    parts["lab-b.gpu"] = part("lab-b.gpu", state="DOWN")
    d = L.derive(snap(parts=parts), policy())
    why = {f"{p}/{q}": w for p, q, w in d.dropped}
    assert "does not allow QOS" in why["ss.gpu/killable-qos"] and "closed to account" in why["lab-a.q/killable-qos"]
    assert "state DOWN" in why["lab-b.gpu/killable-qos"]
    with pytest.raises(UsageError, match="not available"):
        L.restrict(d, ["ss.gpu/killable-qos"])


def test_the_policy_is_checked():
    assert (L.Policy.from_config({}).own, L.Policy.from_config({}).borrow) == (None, False)   # no [lanes]: derived, no borrowing
    with pytest.raises(UsageError, match="borrow_grace_s"):
        policy(borrow_grace_s=None)
    with pytest.raises(UsageError, match="normal QOS"):
        L.Policy.from_config({"partitions": {}, "lanes": {"own": ["ss.q"], "borrow": False}})


def test_own_partitions_come_from_the_users_associations_unless_a_lab_pins_them():
    d = L.derive(snap(), L.Policy.from_config({"lanes": {"borrow_owner": {"lab-b.gpu": "lab-b-gpu", "lab-a.q": "lab-a-qos"}}}))
    assert d.ownership.own == ["elscn.q", "ss.q", "ss.gpu", "gpu.q", "new.q"] and not d.ownership.pinned   # associations' order
    assert d.ownership.normal["ss.q"] == ["ss-cpu"] and "nothing preempts ss-cpu" in d.ownership.why["ss.q"]
    assert any("without a partition makes no partition own" in n for n in d.ownership.notes)
    tiers = {ln.name: ln.tier for ln in d.lanes}
    assert tiers["new.q/new-qos"] == "own" and tiers["ss.q/killable-qos"] == "own-killable" and "borrowed" not in tiers.values()
    assert any(p == "lab-b.gpu" and "borrowing is off" in w for p, _, w in d.dropped)
    assert [ln.name for ln in d.lanes][:2] == ["elscn.q/elsc-qos", "ss.q/ss-cpu"]
    pinned = L.derive(snap(), policy())
    assert pinned.ownership.pinned and "new.q" not in pinned.ownership.own
    assert any(n.startswith("new.q") and "lanes.own is pinned" in n for n in pinned.ownership.notes)
    # an association whose every QOS something preempts makes no partition own (it is killable there, not owned)
    s = snap(assoc=ASSOC + "cluster|ss-labs|lab-a.q|killable-qos\n")
    o = L.derive(s, L.Policy.from_config({})).ownership
    assert "lab-a.q" not in o.own and any(n.startswith("lab-a.q") and "preempted" in n for n in o.notes)
    with pytest.raises(UsageError, match="no own partition.*lanes.own"):          # only partition-less associations: refuse
        L.derive(snap(assoc="cluster|students||killable-qos\n"), L.Policy.from_config({}))
    with pytest.raises(UsageError, match="no own partition"):
        L.derive(snap(), policy(never=["gpu.q", "ss.gpu", "ss.q", "elscn.q"]))


# ---------------------------------------------------------------------------------------------------------------------- limits
def test_a_partition_qos_limits_every_lane_on_that_partition():
    parts = {p: part(p) for p in PARTS}
    parts["ss.gpu"] = part("ss.gpu", qos="ss-gpu")                     # as on ELSC: ss.gpu's partition QOS is ss-gpu (4 GPUs)
    sinfo = SINFO.replace("a1|ss.gpu|32/32/0/64|506000|196608|gpu:rtx6000ada:4|gpu:rtx6000ada:4(IDX:0-3)",
                          "a1|ss.gpu|0/64/0/64|506000|0|gpu:rtx6000ada:16|gpu:rtx6000ada:0")
    s = snap(parts=parts, sinfo=sinfo)
    kill = L.Lane("ss.gpu", "killable-qos", "own-killable", "ss-labs")
    assert L.Allocator(s).ceiling(kill, ADA_T)[0] == 4                 # killable-qos alone would allow 8
    got = L.Allocator(s).place([ADA, kill], ADA_T, list(range(6)), requeue="resumable")
    assert sum(p.now for p in got) == 4                                # the two lanes share ss-gpu's 4


def test_the_submission_budget_counts_pending_elements_and_refuses_before_placing():
    squeue = SQUEUE + "".join(f"950|{i}|elscn.q|elsc-qos|PENDING|1|N/A|1G|1|Priority|cpu=1,mem=1G,node=1,billing=8|\n" for i in range(8))
    s = snap(squeue=squeue, qos=QOS.replace("elsc-qos|killable-qos|requeue|billing=2800|1500|2400", "elsc-qos|killable-qos|requeue|billing=2800|1500|10"))
    elscn = L.Lane("elscn.q", "elsc-qos", "own", "ss-labs")
    t = L.TaskSpec(1, 1024, 0, None, 3600)
    assert L.Allocator(s).submit_room(elscn) == (2, "elsc-qos MaxSubmitPU=10, 8 submitted")
    with pytest.raises(UsageError, match="MaxSubmitPU=10"):
        L.Allocator(s).place([elscn], t, list(range(5)), dependent=True, requeue="never")
    ssq = L.Lane("ss.q", "ss-cpu", "own", "ss-labs")
    got = L.Allocator(s).place([elscn, ssq], t, list(range(5)), dependent=True, requeue="never")
    assert {p.lane.name: len(p.indices) for p in got} == {"elscn.q/elsc-qos": 2, "ss.q/ss-cpu": 3}


def test_array_size_and_reservations():
    L.check_array(list(range(1001)), snap())
    with pytest.raises(UsageError, match="MaxArraySize=1001 allows 0..1000"):
        L.check_array([0, 1001], snap())
    s = snap(res="ReservationName=maint StartTime=1 EndTime=2 Nodes=e1 Users=root Accounts=(null) State=ACTIVE")
    elscn = L.Lane("elscn.q", "elsc-qos", "own", "ss-labs")
    assert L.Allocator(s).ceiling(elscn, L.TaskSpec(16, 8 * 1024, 0, None, 60))[0] == 2      # e1 reserved: e42 only


# ---------------------------------------------------------------------------------------------------------------------- tiers, requeue, borrowing
def test_killable_and_borrowed_lanes_only_for_requeue_safe_work_and_borrowed_only_to_start_now():
    d = L.derive(snap(), policy())
    pro_lanes = [ln for ln in d.lanes if ln.partition in ("gpu.q", "lab-b.gpu")]
    never = L.Allocator(snap()).place(pro_lanes, PRO, list(range(12)), requeue="never")
    assert {p.lane.tier for p in never} == {"own"}
    got = L.Allocator(snap()).place(pro_lanes, PRO, list(range(20)), requeue="resumable")
    by = {p.lane.name: p for p in got}
    # own gpu-qos 2 now, own-killable 3 now (g1), borrowed lab-b.gpu 8 now (killable-qos 8 GPUs: 3 taken -> 5 more); rest queue on own
    assert by["lab-b.gpu/killable-qos"].now == len(by["lab-b.gpu/killable-qos"].indices) == 5
    assert sum(len(p.indices) for p in got) == 20
    dep = L.Allocator(snap()).place(pro_lanes, PRO, list(range(4)), requeue="resumable", dependent=True)
    assert all(p.lane.tier != "borrowed" and p.now == 0 for p in dep)
    thr = L.Allocator(snap()).place(pro_lanes, PRO, list(range(10)), requeue="resumable", throttle=2)
    assert sum(p.now for p in thr) == 2 and all(p.lane.tier != "borrowed" for p in thr)


def test_sbatch_args_are_explicit_about_requeue_time_and_the_borrowing_deadline():
    t = L.TaskSpec(2, 1024, 0, None, 90.5 * 60)
    own = L.Lane("ss.q", "ss-cpu", "own", "ss-labs", "elscn-[42-49]")
    assert L.sbatch_args(own, t, requeue="never", grace_s=None) == ["-p", "ss.q", "--qos", "ss-cpu", "--account", "ss-labs",
                                                                     "--exclude", "elscn-[42-49]", "--no-requeue", "-t", "91"]
    b = L.Lane("lab-a.q", "killable-qos", "borrowed", "ss-labs")
    assert L.sbatch_args(b, t, requeue="resumable", grace_s=120)[-4:] == ["--requeue", "-t", "91", f"--deadline=now+{91 * 60 + 120}"]
    with pytest.raises(UsageError, match="requeue-safe"):
        L.sbatch_args(b, t, requeue="never", grace_s=120)
    with pytest.raises(UsageError, match="grace"):
        L.sbatch_args(b, t, requeue="restart", grace_s=None)
    with pytest.raises(UsageError, match="no default"):
        L.Allocator(snap()).place([own], t, [0], requeue="")


# ---------------------------------------------------------------------------------------------------------------------- sanitized site snapshot
def test_the_sanitized_elsc_text_of_2026_12_18():
    s = S.parse((HERE / "data" / "elsc_2026-12-18_snapshot.txt").read_text())
    d = L.derive(s, L.Policy.from_config(profile("examples/ss-labs")))          # the lab's example: the 0.2-0.3 policy
    assert [(ln.tier, ln.name) for ln in d.lanes] == [
        ("own", "ss.q/ss-cpu"), ("own", "gpu.q/gpu-qos"), ("own", "ss.gpu/ss-gpu"), ("own", "elscn.q/elsc-qos"),
        ("own-killable", "ss.q/killable-qos"), ("own-killable", "gpu.q/killable-qos"), ("own-killable", "ss.gpu/killable-qos"),
        ("own-killable", "elscn.q/killable-qos"),
        ("borrowed", "lab-a.q/killable-qos"), ("borrowed", "lab-a.gpu/killable-qos"), ("borrowed", "lab-b.gpu/killable-qos")]
    assert len(s.jobs) == 48 and s.partition_qos("ss.gpu") == "ss-gpu" and s.max_array_size == 1001
    with pytest.raises(UsageError, match="no lane can ever run"):          # every RTX PRO node drained or draining that day
        L.Allocator(s).place(d.lanes, PRO, [0], requeue="resumable")
    ada = L.Allocator(s).place(d.lanes, ADA_T, list(range(8)), requeue="resumable")
    assert {p.lane.name for p in ada} == {"ss.gpu/ss-gpu", "ss.gpu/killable-qos"} and all(p.ceiling == 4 for p in ada)
    cpu = L.TaskSpec(2, 8 * 1024, 0, None, 7200)
    assert {p.lane.tier for p in L.Allocator(s).place(d.lanes, cpu, list(range(400)), requeue="never")} == {"own"}
    got = L.Allocator(s).place(d.lanes, cpu, list(range(400)), requeue="resumable")
    borrowed = [p for p in got if p.lane.tier == "borrowed"]
    assert borrowed and all(p.now == len(p.indices) for p in borrowed)      # on another lab's partition only what starts now
    assert all(p.lane.partition != "lab-a.gpu" for p in got)               # a GPU-only partition takes no CPU task


def test_the_shipped_profile_on_the_sanitized_elsc_text_derives_the_same_own_lanes_and_borrows_nothing():
    s = S.parse((HERE / "data" / "elsc_2026-12-18_snapshot.txt").read_text())
    d = L.derive(s, L.Policy.from_config(profile("elsc")))
    assert d.ownership.own == ["elscn.q", "ss.q", "ss.gpu", "gpu.q"] and not d.ownership.pinned
    assert {ln.name for ln in d.lanes if ln.tier == "own"} == {"ss.q/ss-cpu", "gpu.q/gpu-qos", "ss.gpu/ss-gpu", "elscn.q/elsc-qos"}
    assert {ln.tier for ln in d.lanes} == {"own", "own-killable"}
    assert {p for p, _, w in d.dropped if "borrowing is off" in w} == {"lab-a.q", "lab-a.gpu", "lab-b.gpu"}


def test_explicit_lanes_with_their_own_gres_place_as_dendrogrades_pools_did():
    # DendroGrad's legacy lane list: gpu.q RTX PRO, ss.gpu Ada, gpu.q killable RTX PRO (each lane its own gres); its numbers
    d = L.derive(snap(), policy())
    by_name = {ln.name: ln for ln in d.lanes}
    gpu = by_name["gpu.q/gpu-qos"].with_overrides(gres="gpu:rtxpro6000:1")
    ada = by_name["ss.gpu/ss-gpu"].with_overrides(gres="gpu:rtx6000ada:1")
    kill = by_name["gpu.q/killable-qos"].with_overrides(gres="gpu:rtxpro6000:1")
    t = L.TaskSpec(8, 48 * 1024, 0, None, 4 * 3600)
    got = {p.lane: p for p in L.Allocator(snap()).place([gpu, ada, kill], t, list(range(8)), requeue="resumable")}
    assert (got[gpu].now, got[ada].now, got[kill].now) == (2, 0, 3)
    assert got[gpu].indices == [0, 1, 5] and got[ada].indices == [6] and got[kill].indices == [2, 3, 4, 7]   # pools.py's result
    assert "--gres=gpu:rtx6000ada:1" in L.sbatch_args(ada, t, requeue="never", grace_s=None)
