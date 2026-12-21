"""Offline tests of clusterq against a fake Slurm and a fake ssh (tests/fakeslurm.py).

Each case gets a temp HOME (the fake cluster's home and the client's), a fake bin dir first on PATH and a profile
(by default the lab example profiles/examples/ss-labs.toml, the policy these cases were written for; `Env(tmp,
profile="elsc")` for the shipped one) with host 'fakehost' (every call goes through the fake ssh, so quoting is tested)
and short poll/settle times. Never touches a real cluster.

Run: python3 -m pytest -q   (add -k substring to select)
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from site_fixture import aliased_profile

HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "src"
FAKE = HERE / "fakeslurm.py"
PY = sys.executable
SETTLE = 2


class Env:
    def __init__(self, tmp: Path, host: str = "fakehost", profile: str = "examples/ss-labs"):
        self.tmp = tmp
        self.home = tmp / "home"
        self.work = self.home / "work"
        self.fs = tmp / "fs"
        self.bin = tmp / "bin"
        self.work.mkdir(parents=True)
        (self.home / ".config" / "clusterq").mkdir(parents=True)
        subprocess.run([PY, str(FAKE), "install", str(self.bin)], check=True)
        hc = self.bin / "hc"
        hc.write_text(f'#!/bin/sh\n[ -f "{tmp}/hc_fail" ] && exit 1\nprintf "%s\\n" "$*" >> "{tmp}/hc.log"\n')
        hc.chmod(0o755)
        prof = (SRC / "clusterq" / "profiles" / f"{profile}.toml").read_text()
        prof = prof.replace('host = "elsc-cluster"', f'host = "{host}"').replace("min_poll_s = 60", "min_poll_s = 0.2") \
            .replace("max_poll_s = 900", "max_poll_s = 0.5").replace("settle_s = 300", f"settle_s = {SETTLE}") \
            .replace("call_timeout_s = 120", "call_timeout_s = 30")
        (self.home / ".config" / "clusterq" / "config.toml").write_text(prof)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("XDG_", "SLURM_", "CLUSTERQ_"))}
        self.env.update(HOME=str(self.home), FAKESLURM_DIR=str(self.fs), USER="tester",
                        PATH=f"{self.bin}:/usr/bin:/bin:/usr/sbin:/sbin", PYTHONPATH=str(SRC))  # never the person's real hc or ssh
        self.root = self.home / ".clusterq" / "runs"

    def cq(self, *args, ok=True, cwd=None, timeout=60):
        p = subprocess.run([PY, "-m", "clusterq", *map(str, args)], capture_output=True, text=True, env=self.env,
                           cwd=cwd or self.work, timeout=timeout)
        if ok is True and p.returncode != 0:
            raise AssertionError(f"clusterq {' '.join(map(str, args))} -> {p.returncode}\n{p.stdout}\n{p.stderr}")
        if isinstance(ok, int) and ok is not True and p.returncode != ok:
            raise AssertionError(f"clusterq {' '.join(map(str, args))} -> {p.returncode}, wanted {ok}\n{p.stdout}\n{p.stderr}")
        return p

    def step(self, *args):
        subprocess.run([PY, str(FAKE), "step", *args], check=True, env=self.env, cwd=self.work)

    def fake(self, *args):
        subprocess.run([PY, str(FAKE), *args], check=True, env=self.env)

    def db(self):
        return json.loads((self.fs / "db.json").read_text())

    def status(self, *runs):
        p = self.cq("status", "--json", *runs)
        return {r["name"]: r for r in json.loads(p.stdout)}

    def flag(self, name, text=""):
        self.fs.mkdir(exist_ok=True)
        (self.fs / name).write_text(text)


@pytest.fixture
def e(tmp_path):
    return Env(tmp_path)


def counts(s, name):
    return {k: v for k, v in s[name]["counts"].items() if v}


def task(s, name, i):
    return next(t for t in s[name]["tasks"] if t["index"] == i)


# ------------------------------------------------------------------ cases
def test_array_counts_and_check(e: Env):
    (e.work / "items.txt").write_text("alpha\n# a comment\n\nbeta gamma\ndelta\n")
    e.cq("submit", "--name", "arr", "--cwd", e.work, "--each", "items.txt", "--mem", "2G", "--done", "out/{task}.txt",
         "--cmd", 'mkdir -p out; printf "%s" "{item}" > out/$CLUSTERQ_TASK.txt; [ "$CLUSTERQ_TASK" != 1 ]')
    s = e.status("arr")
    assert counts(s, "arr") == {"pending": 3}, s
    e.cq("status", "--check", "arr", ok=5)
    e.step()
    s = e.status("arr")
    assert counts(s, "arr") == {"done": 2, "failed": 1}, s
    assert task(s, "arr", 1)["reason"] == "exit 1", task(s, "arr", 1)
    assert (e.work / "out" / "1.txt").read_text() == "beta gamma"
    e.cq("status", "--check", "arr", ok=3)
    log = (e.fs / "ssh.log").read_text()
    assert "BatchMode=yes" in log and "fakehost" in log, log
    sb = e.db()["jobs"]["1000"]["argv"]
    assert "ss-cpu" in sb and "elscn-[42-49]" in sb and "2G" in sb, sb


def test_done_files_must_be_fresh_regular(e: Env):
    (e.work / "old.txt").write_text("from yesterday")
    os.utime(e.work / "old.txt", (time.time() - 86400, time.time() - 86400))
    (e.work / "adir").mkdir()
    (e.work / "adir" / "x").write_text("x")
    e.cq("submit", "--name", "stale", "--cwd", e.work, "--done", "old.txt", "--", "true")
    e.cq("submit", "--name", "dir", "--cwd", e.work, "--done", "adir", "--", "true")
    e.cq("submit", "--name", "empty", "--cwd", e.work, "--done", "e.txt", "--cmd", ": > e.txt")
    e.cq("submit", "--name", "reuse", "--cwd", e.work, "--done", "old.txt", "--reuse-done", "--", "true")
    e.cq("submit", "--name", "glob", "--cwd", e.work, "--done", "g/*.json", "--cmd", "mkdir -p g; echo 1 > g/a.json")
    e.step()
    s = e.status("stale", "dir", "empty", "reuse", "glob")
    for n in ("stale", "dir", "empty"):
        assert counts(s, n) == {"failed": 1}, (n, s[n])
        assert "done files missing, empty or older" in task(s, n, 0)["reason"], s[n]
    assert counts(s, "reuse") == {"done": 1} and counts(s, "glob") == {"done": 1}, s
    # Slurm saw the wrapper's exit 96, so its own afterok agrees
    assert e.db()["jobs"]["1000"]["tasks"]["0"]["exit"] == "96:0"


def test_quoting_and_names(e: Env):
    (e.work / "items.txt").write_text("it's \"quoted\" $HOME `x`\n")
    e.cq("submit", "--name", "q", "--cwd", e.work, "--each", "items.txt", "--env", "MSG=a b'c\"$d",
         "--", "python3", "-c", "import os,sys; open('o.txt','w').write(sys.argv[1] + '|' + os.environ['MSG'])", "x {item} y")
    e.step()
    assert counts(e.status("q"), "q") == {"done": 1}
    assert (e.work / "o.txt").read_text() == "x it's \"quoted\" $HOME `x` y|a b'c\"$d", (e.work / "o.txt").read_text()
    for bad in ("../x", "a b", "-x", "a;b"):
        p = e.cq("submit", f"--name={bad}", "--cwd", e.work, "--", "true", ok=1)
        assert "--name" in p.stderr, p.stderr
    p = e.cq("submit", "--name", "nocwd", "--", "true", ok=1)
    assert "--cwd" in p.stderr


def test_pipefail_and_setup_failure(e: Env):
    e.cq("submit", "--name", "pipe", "--cwd", e.work, "--cmd", "false | cat")
    e.cq("submit", "--name", "setup", "--cwd", e.work, "--setup", "source /no/such/env", "--", "true")
    e.cq("submit", "--name", "nodir", "--cwd", e.work / "gone", "--", "true", ok=1)
    odd = e.work / 'we"ird $dir'
    odd.mkdir()
    e.cq("submit", "--name", "odd", "--cwd", odd, "--cmd", "pwd > here.txt")
    e.step()
    assert (odd / "here.txt").read_text().strip().endswith('we"ird $dir')
    e.step()
    s = e.status("pipe", "setup")
    assert counts(s, "pipe") == {"failed": 1}, s["pipe"]
    assert "setup line failed" in task(s, "setup", 0)["reason"], s["setup"]


def test_chain_each_blocked_then_explicit_retry(e: Env):
    e.cq("submit", "--name", "up", "--cwd", e.work, "--array", "0-2", "--done", "u{task}",
         "--cmd", '[ "$CLUSTERQ_TASK" = 1 ] && [ ! -f fixed ] && exit 4; echo ok > u$CLUSTERQ_TASK')
    p = e.cq("submit", "--name", "down", "--cwd", e.work, "--array", "0-2", "--after", "up:each",
             "--cmd", 'cat u$CLUSTERQ_TASK > d$CLUSTERQ_TASK', "--done", "d{task}")
    assert "aftercorr:1000" in p.stdout, p.stdout
    e.step()
    s = e.status("up", "down")
    assert counts(s, "up") == {"done": 2, "failed": 1} and counts(s, "down") == {"done": 2, "blocked": 1}, s
    assert "upstream up task 1" in task(s, "down", 1)["reason"], task(s, "down", 1)
    # down cannot be retried while up's task 1 is still failed
    p = e.cq("retry", "down", ok=1)
    assert "retry up" in p.stderr, p.stderr
    (e.work / "fixed").write_text("1")
    p = e.cq("retry", "up")
    assert "tasks 1 as job 1002" in p.stdout and "down" in p.stdout, p.stdout
    p = e.cq("retry", "down")
    assert "afterok:1002" in p.stdout or "aftercorr:1002" in p.stdout, p.stdout
    pins = (e.root / "down" / "pins").iterdir()
    assert any("each up 1 1002" in f.read_text() for f in pins)
    e.step()
    s = e.status("up", "down")
    assert counts(s, "up") == {"done": 3} and counts(s, "down") == {"done": 3}, s
    assert task(s, "up", 1)["attempt"] == 2
    e.cq("status", "--check", "up", "down")


def test_chain_ok_pins_split_retry(e: Env):
    """After a split retry, afterok on the old job would never be satisfied: the chain pins per index."""
    e.cq("submit", "--name", "a", "--cwd", e.work, "--array", "0-2",
         "--cmd", '[ "$CLUSTERQ_TASK" = 2 ] && [ ! -f fixed ] && exit 1; true')
    e.step()
    (e.work / "fixed").write_text("1")
    e.cq("retry", "a")  # job 1001 holds only task 2
    p = e.cq("submit", "--name", "b", "--cwd", e.work, "--after", "a", "--", "true")
    assert "afterok:1001" in p.stdout and "1000" not in p.stdout.split("after")[-1], p.stdout
    pin = next((e.root / "b" / "pins").iterdir()).read_text().split("\n")
    assert "ok a 0 1000" in pin and "ok a 2 1001" in pin, pin
    e.step()
    assert counts(e.status("b"), "b") == {"done": 1}
    # an upstream that already failed is refused for :ok, allowed for :any
    e.cq("submit", "--name", "c", "--cwd", e.work, "--cmd", "exit 2")
    e.step()
    p = e.cq("submit", "--name", "d", "--cwd", e.work, "--after", "c", "--", "true", ok=1)
    assert "retry c" in p.stderr, p.stderr
    e.cq("submit", "--name", "d", "--cwd", e.work, "--after", "c:any", "--", "true")
    p = e.cq("submit", "--name", "e", "--cwd", e.work, "--array", "0-5", "--after", "a:each", "--", "true", ok=1)
    assert "no task of the same index" in p.stderr, p.stderr


def test_hard_kill_oom_timeout(e: Env):
    """No end record (the wrapper killed with the task): Slurm's state decides, with its reason."""
    e.cq("submit", "--name", "k", "--cwd", e.work, "--array", "0-2", "--mem", "1G",
         "--cmd", 'echo 900M > "$FAKESLURM_RSS_FILE"; kill -9 $PPID')
    e.step("--outcome", "k:0=OUT_OF_MEMORY", "--outcome", "k:1=TIMEOUT")
    s = e.status("k")
    assert counts(s, "k") == {"failed": 3}, s
    assert task(s, "k", 0)["reason"].startswith("OUT_OF_MEMORY: MaxRSS 900M of 1.0G"), task(s, "k", 0)
    assert task(s, "k", 1)["reason"].startswith("TIMEOUT"), task(s, "k", 1)
    assert "no end record" in task(s, "k", 2)["reason"], task(s, "k", 2)
    out = e.cq("status", "k").stdout
    assert "retry k --mem 2G" in out and "--time" in out, out
    e.cq("usage", "k")  # no done tasks: says so, exit 0


def test_requeue_old_record_does_not_win(e: Env):
    e.cq("submit", "--name", "rq", "--cwd", e.work, "--done", "r.txt", "--cmd", "echo $SLURM_RESTART_COUNT > r.txt")
    e.step()
    assert counts(e.status("rq"), "rq") == {"done": 1}
    e.fake("requeue", "1000", "0")
    s = e.status("rq")
    assert counts(s, "rq") == {"pending": 1}, s
    e.step()
    s = e.status("rq")
    assert counts(s, "rq") == {"done": 1} and task(s, "rq", 0)["restart"] == 1, s
    assert (e.root / "rq" / "tasks" / "0.1000.0.end").exists() and (e.root / "rq" / "tasks" / "0.1000.1.end").exists()


def test_settling_and_unresolved(e: Env):
    e.cq("submit", "--name", "lag", "--cwd", e.work, "--", "true")
    e.cq("submit", "--name", "norec", "--cwd", e.work, "--", "true")
    e.step()
    e.flag("hide_sacct", "1000\n")
    for f in (e.root / "norec" / "tasks").glob("*.end"):
        f.unlink()
    s = e.status("lag", "norec")
    assert counts(s, "lag") == {"pending": 1} and "settling" in task(s, "lag", 0)["reason"], s["lag"]
    assert counts(s, "norec") == {"pending": 1} and "settling" in task(s, "norec", 0)["reason"], s["norec"]
    time.sleep(SETTLE + 0.5)
    s = e.status("lag", "norec")
    assert counts(s, "lag") == {"unresolved": 1} and counts(s, "norec") == {"unresolved": 1}, s
    e.cq("status", "--check", "lag", "norec", ok=6)
    p = e.cq("retry", "lag")
    assert "nothing to retry" in p.stdout and "unresolved" in p.stderr, p.stdout + p.stderr
    (e.fs / "hide_sacct").unlink()
    assert counts(e.status("lag"), "lag") == {"done": 1}


def test_cancel_and_replace(e: Env):
    e.cq("submit", "--name", "c", "--cwd", e.work, "--array", "0-3", "--", "true")
    e.step("--start-only")
    s = e.status("c")
    assert counts(s, "c") == {"running": 4}, s
    p = e.cq("submit", "--name", "c", "--cwd", e.work, "--replace", "--", "true", ok=1)
    assert "in flight" in p.stderr, p.stderr
    e.cq("cancel", "c", "--tasks", "1,3")
    s = e.status("c")
    assert counts(s, "c") == {"running": 2, "cancelled": 2}, s
    e.cq("cancel", "c")
    assert counts(e.status("c"), "c") == {"cancelled": 4}
    p = e.cq("submit", "--name", "c", "--cwd", e.work, "--", "true", ok=1)
    assert "exists" in p.stderr
    e.cq("submit", "--name", "c", "--cwd", e.work, "--replace", "--", "true")
    assert list((e.root / ".replaced").iterdir())
    e.step()
    assert counts(e.status("c"), "c") == {"done": 1}


def test_lost_reply_never_resubmits(e: Env):
    e.flag("drop_reply", "1")  # the probe goes through, the submission's reply is lost
    p = e.cq("submit", "--name", "lost", "--cwd", e.work, "--", "true", ok=2)
    assert "may have happened" in p.stderr or "reconcile" in p.stderr, p.stderr
    s = e.status("lost")  # the script ran to the end despite the dropped connection
    assert counts(s, "lost") == {"pending": 1}, s
    e.cq("submit", "--name", "lost", "--cwd", e.work, "--", "true", ok=1)
    assert len(e.db()["jobs"]) == 1


def test_intent_without_job_reconcile(e: Env):
    e.flag("die_after_sbatch")
    e.cq("submit", "--name", "half", "--cwd", e.work, "--", "true", ok=2)
    s = e.status("half")
    assert s["half"]["intents"] and counts(s, "half") == {"pending": 1}, s
    p = e.cq("retry", "half", ok=1)
    assert "reconcile" in p.stderr, p.stderr
    p = e.cq("reconcile", "half")
    assert "is job 1000" in p.stdout, p.stdout
    e.step()
    s = e.status("half")
    assert counts(s, "half") == {"done": 1} and not s["half"]["intents"], s
    # a token Slurm never saw: reconcile says so; --forget drops it
    e.cq("submit", "--name", "ghost", "--cwd", e.work, "--", "true")
    (e.root / "ghost" / "subs" / "deadbeef.intent").write_text("2 0 1\n")
    e.cq("reconcile", "ghost", ok=3)
    e.cq("reconcile", "ghost", "--forget", "deadbeef")
    assert not e.status("ghost")["ghost"]["intents"]


def test_lock_refuses_concurrent_mutation(e: Env):
    e.cq("submit", "--name", "l", "--cwd", e.work, "--cmd", "exit 1")
    e.step()
    lk = e.root / "l" / ".lock"
    lk.mkdir()
    (lk / "owner").write_text(f"otherhost 123 {int(time.time())}\n")
    p = e.cq("retry", "l", ok=1)
    assert "locked by otherhost" in p.stderr, p.stderr
    (lk / "owner").write_text(f"otherhost 123 {int(time.time()) - 100000}\n")  # a crashed holder's lock
    e.cq("retry", "l")


def test_unreachable(e: Env):
    e.cq("submit", "--name", "u", "--cwd", e.work, "--", "true")
    e.flag("down")
    p = e.cq("status", "u", ok=2)
    assert "Operation timed out" in p.stderr and "VPN" in p.stderr, p.stderr
    p = e.cq("watch", "u", "--give-up-after", "1", ok=2, timeout=60)
    assert "gave up" in p.stdout, p.stdout
    assert "unreachable" in (e.home / ".cache" / "clusterq" / "STATUS.md").read_text()


def test_watch_notifies_once(e: Env):
    e.cq("submit", "--name", "w", "--cwd", e.work, "--array", "0-1", "--cmd", 'sleep 0.3; [ "$CLUSTERQ_TASK" = 0 ]')
    stop = threading.Event()

    def stepper():
        time.sleep(0.8)
        e.step()

    th = threading.Thread(target=stepper)
    th.start()
    p = e.cq("watch", "w", "--notify", "hc:t99", "--status-file", e.tmp / "st.md", ok=3, timeout=60)
    th.join()
    stop.set()
    msgs = (e.tmp / "hc.log").read_text().splitlines()
    assert sum("failed" in m and "w: 1 task" in m for m in msgs) == 1, msgs
    assert any("finished with failures" in m for m in msgs), msgs
    assert "task 1 failed" in (e.tmp / "st.md").read_text()
    # a restarted watch repeats nothing already delivered
    e.cq("watch", "w", "--notify", "hc:t99", ok=3)
    assert (e.tmp / "hc.log").read_text().splitlines() == msgs
    p = e.cq("watch", "w", "--notify", "hc:t99", "--every", "0.01", ok=1)
    assert "min_poll_s" in p.stderr
    # hc missing from PATH is an error, not a silent fallback
    os.unlink(e.bin / "hc")
    p = e.cq("watch", "w", "--notify", "hc:t99", ok=1)
    assert "not on PATH" in p.stderr


def test_watch_undelivered_retried(e: Env):
    e.cq("submit", "--name", "x", "--cwd", e.work, "--cmd", "exit 1")
    e.step()
    e.flag("../hc_fail")
    p = e.cq("watch", "x", "--notify", "hc:t99", "--status-file", e.tmp / "st.md", ok=3)
    assert "hc send t99 failed" in p.stderr and "Notification errors" in (e.tmp / "st.md").read_text()
    (e.tmp / "hc_fail").unlink()
    e.cq("watch", "x", "--notify", "hc:t99", ok=3)
    assert any("x: 1 task(s) failed" in m for m in (e.tmp / "hc.log").read_text().splitlines())


def test_kind_estimates(e: Env):
    e.cq("submit", "--name", "k1", "--kind", "sim", "--cwd", e.work, "--array", "0-1", "--mem", "8G",
         "--cmd", 'echo 2000M > "$FAKESLURM_RSS_FILE"')
    e.step()
    e.cq("status", "k1")  # finished: usage recorded under the kind
    assert (e.home / ".clusterq" / "kinds" / "sim" / "k1.json").exists()
    out = e.cq("usage", "k1").stdout
    assert "largest MaxRSS 2.0G of 8.0G" in out and "--mem 2500M" in out, out
    p = e.cq("submit", "--name", "k2", "--kind", "sim", "--cwd", e.work, "--", "true")
    assert "--mem 2500M from kind sim" in p.stderr, p.stderr
    assert "2500M" in e.db()["jobs"]["1001"]["argv"]
    p = e.cq("submit", "--name", "k3", "--kind", "sim", "--mem", "1G", "--cwd", e.work, "--", "true")
    assert "likely OUT_OF_MEMORY" in p.stderr, p.stderr


def test_same_rev_and_dirty(e: Env):
    def git(*a, cwd):
        subprocess.run(["git", *a], cwd=cwd, check=True, capture_output=True,
                       env=e.env | {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"})
    remote = e.home / "clone"
    for d in (e.work, remote):
        d.mkdir(exist_ok=True)
        git("init", "-q", cwd=d)
        (d / "f").write_text(str(d))
        git("add", "f", cwd=d)
        git("commit", "-qm", "x", cwd=d)
    p = e.cq("submit", "--name", "r1", "--cwd", remote, "--same-rev", "--", "true", ok=1)
    assert "--same-rev" in p.stderr, p.stderr
    p = e.cq("submit", "--name", "r2", "--cwd", remote, "--", "true")
    assert "WARNING" in p.stderr and "git pull" in p.stderr, p.stderr
    (remote / "f").write_text("edited")
    p = e.cq("submit", "--name", "r3", "--cwd", remote, "--", "true")
    assert "uncommitted" in p.stderr, p.stderr
    e.step()
    s = e.status("r3")
    assert task(s, "r3", 0)["rev"] and task(s, "r3", 0)["rev"] != "none", s


def test_dry_run_no_ssh_and_redacted(e: Env):
    p = e.cq("submit", "--dry-run", "--name", "dr", "--cwd", "~/code/x", "--env", "TOKEN=s3cret", "--gpus", "1",
             "-p", "gpu.q", "--after", "up", "--", "python", "t.py")
    assert "s3cret" not in p.stdout and "<redacted>" in p.stdout, p.stdout
    assert "--qos gpu-qos" in p.stdout and "--gres=gpu:1" in p.stdout and '"$HOME"/code/x' in p.stdout, p.stdout
    assert "nothing was checked on the cluster" in p.stderr
    assert not (e.fs / "ssh.log").exists()


def test_local_host_and_doctor_ls_logs(e: Env):
    cfgp = e.home / ".config" / "clusterq" / "config.toml"
    cfgp.write_text(cfgp.read_text().replace('host = "fakehost"', 'host = "local"'))
    p = e.cq("doctor")
    assert "all checks passed" in p.stdout, p.stdout
    e.cq("submit", "--name", "lg", "--cwd", e.work, "--cmd", "echo hello-from-task; exit 3")
    e.step()
    out = e.cq("logs", "lg", "--failed").stdout
    assert "hello-from-task" in out and "failed (exit 3)" in out, out
    assert "not checked from here yet" in e.cq("ls").stdout
    e.cq("status", "lg")
    assert "lg" in (e.home / ".cache" / "clusterq" / "STATUS.md").read_text()
    p = e.cq("status")  # no names: runs not cached as finished
    assert "no runs" in p.stdout, p.stdout
    assert "lg" in e.cq("status", "--all").stdout


def test_config_errors(e: Env):
    cfgp = e.home / ".config" / "clusterq" / "config.toml"
    cfgp.write_text(cfgp.read_text().replace("settle_s =", "#settle_s ="))
    p = e.cq("status", "x", ok=1)
    assert "lacks settle_s" in p.stderr, p.stderr
    cfgp.unlink()
    p = e.cq("status", ok=8)                                   # no config: its own exit code (was 1)
    assert "clusterq init" in p.stderr
    e.cq("init", "--profile", "elsc")
    e.cq("init", "--profile", "elsc", ok=1)
    (e.work / ".clusterq.toml").write_text('cwd = "~/w"\nbogus = 1\n')
    p = e.cq("status", ok=1)
    assert "unknown keys ['bogus']" in p.stderr, p.stderr


def test_parsers():
    import types

    from clusterq import common, slurm
    c = types.SimpleNamespace(**{**vars(common), **vars(slurm)})
    assert c.expand_indices("0-3,7,10-20:5") == [0, 1, 2, 3, 7, 10, 15, 20]
    assert c.compress_indices([0, 1, 2, 5, 7, 8]) == "0-2,5,7-8"
    assert c.parse_jobid("123_[5-7%2]") == ("123", [5, 6, 7], "")
    assert c.parse_jobid("123_4.batch") == ("123", [4], "batch")
    assert c.parse_jobid("777+0") == ("777", None, "")
    assert abs(c.parse_mem_mb("1048576K") - 1024) < 1e-6 and c.parse_mem_mb("2Gn") == 2048
    assert c.parse_mem_mb("1000Mc", cpus=4) == 4000 and c.parse_mem_mb("8000", bare_unit="M") == 8000
    assert abs(c.parse_mem_mb("1073741824") - 1024) < 1e-6
    assert c.parse_duration_s("1-02:03:04") == 93784 and c.parse_duration_s("05:30.5") == 330.5
    assert c.parse_duration_s("UNLIMITED") is None and c.parse_duration_s("90") == 5400
    assert c.request_time("90m") == "01:30:00" and c.request_time("2d") == "2-00:00:00"
    assert c.request_mem("1.5G") == "1536M" and c.request_mem("8000") == "8000M"
    assert c.parse_record("job=1 status=failed reason=exit 3 and more") == {"job": "1", "status": "failed", "reason": "exit 3 and more"}
    for bad in ("1-", "a", "3-1", "0-9%2"):
        try:
            c.expand_indices(bad)
            raise AssertionError(bad)
        except c.UsageError:
            pass


# ------------------------------------------------------------------ live identity, requeue, adopt (0.2 step A)
def foreign(e: Env, name: str, array: str, body: str) -> str:
    """Submit a job the way another tool would (the fake sbatch directly, no clusterq); returns its job id."""
    sh = e.work / f"{name}.sh"
    sh.write_text("#!/bin/bash\n" + body + "\n")
    p = subprocess.run(["sbatch", "--parsable", "-J", name, "--array", array, "-o", str(e.work / f"{name}_%A_%a.out"), str(sh)],
                       capture_output=True, text=True, env=e.env, cwd=e.work, check=True)
    return p.stdout.strip()


def today() -> str:
    return time.strftime("%Y-%m-%d")


def test_live_requeue_wins_over_stale_or_absent_accounting(e: Env):
    e.cq("submit", "--name", "rq", "--cwd", e.work, "--array", "0-1", "--", "true")
    e.step()
    assert counts(e.status("rq"), "rq") == {"done": 2}
    e.fake("requeue", "1000", "1")                           # back in the queue (PENDING), restart 1
    e.flag("stale_sacct", "1000_1=PREEMPTED")                 # accounting still shows the old ending
    s = e.status("rq")
    assert task(s, "rq", 1)["state"] == "pending", task(s, "rq", 1)
    e.flag("hide_sacct", "1000")                              # or shows nothing at all
    s = e.status("rq")
    assert task(s, "rq", 1)["state"] == "pending" and task(s, "rq", 0)["state"] == "pending", s  # 0: settling, not done
    assert task(s, "rq", 1)["reason"] == "BeginTime", task(s, "rq", 1)   # squeue's own reason: the row was read


def test_requeued_start_hides_older_done_from_the_gate(e: Env):
    e.cq("submit", "--name", "up", "--cwd", e.work, "--array", "0-1", "--", "true")
    e.step()
    e.cq("submit", "--name", "dn", "--cwd", e.work, "--array", "0-1", "--after", "up:each", "--", "true")
    # a requeued execution of up task 1 started (restart 1) after restart 0 wrote done: restart 0's done must not count
    (e.root / "up" / "tasks" / "1.1000.1.start").write_text("job=1000 index=1 restart=1 attempt=1 start=1\n")
    e.step()
    s = e.status("dn")
    assert task(s, "dn", 0)["state"] == "done", s
    assert task(s, "dn", 1)["state"] == "blocked", task(s, "dn", 1)


def test_adopt_glob_group_by_name_denominators_no_collapse(e: Env):
    tr = foreign(e, "dg_b_train", "0-3", "true")
    e.step()
    e.fake("requeue", tr, "1")
    e.fake("requeue", tr, "3")                                # 0 and 2 ended; 1 and 3 back in the queue
    sh1 = foreign(e, "dg_b_judge_shard", "0-2", "true")
    sh2 = foreign(e, "dg_b_judge_shard", "0-2", "true")       # a second run's shards: the same indices
    foreign(e, "other_job", "0", "true")
    p = e.cq("adopt", "b", "--job-name", "dg_b_*", "--group-by", "name")
    assert "adopted b.train: 4 task(s)" in p.stdout, p.stdout    # accounting's 0-3, not squeue's 1,3
    assert f"adopted b.judge_shard: 6 task(s) of job(s) {sh1},{sh2}" in p.stdout, p.stdout
    assert "other" not in p.stdout
    s = e.status("b.train", "b.judge_shard")
    assert counts(s, "b.train") == {"completed": 2, "pending": 2}, s
    assert counts(s, "b.judge_shard") == {"pending": 6}, s
    assert {t["element"] for t in s["b.judge_shard"]["tasks"]} == {f"{j}_{i}" for j in (sh1, sh2) for i in range(3)}
    e.cq("status", "--check", "b.train", ok=5)
    e.step()
    s = e.status("b.train", "b.judge_shard")
    assert counts(s, "b.train") == {"completed": 4} and counts(s, "b.judge_shard") == {"completed": 6}, s
    p = e.cq("status", "--check", "b.train", ok=7)                # completed is not done
    assert "completed, not done" in p.stdout, p.stdout
    e.cq("adopt", "b", "--job-name", "dg_b_*", "--group-by", "name", ok=1)            # all ended: found only with --since
    p = e.cq("adopt", "b", "--job-name", "dg_b_*", "--group-by", "name", "--since", today(), ok=1)
    assert "already adopted" in p.stderr, p.stderr
    p = e.cq("adopt", "b", "--job-name", "dg_b_*", "--group-by", "name", "--since", today(), "--replace")
    assert "adopted b.train: 4 task(s)" in p.stdout and "adopted b.judge_shard: 6 task(s)" in p.stdout, p.stdout
    e.cq("adopt", "none", "--job-name", "nomatch_*", ok=1)                             # zero matches: nothing adopted


def test_adopt_done_files_fresh_settle_and_watch(e: Env):
    (e.work / "out").mkdir()
    old = e.work / "out" / "2.json"
    old.write_text("from an old run")
    os.utime(old, (time.time() - 86400, time.time() - 86400))
    jid = foreign(e, "ext_a", "0-2", 'cd "$HOME/work" && [ "$SLURM_ARRAY_TASK_ID" = 2 ] || echo x > out/$SLURM_ARRAY_TASK_ID.json')
    full = foreign(e, "ext_b", "0-1", 'cd "$HOME/work" && echo x > out/b$SLURM_ARRAY_TASK_ID.json')
    e.cq("adopt", "a", "--jobs", jid, "--done", "out/{task}.json", "--cwd", "~/work")
    e.cq("adopt", "bb", "--jobs", full, "--done", "out/b{task}.json", "--cwd", "~/work", "--since", today())
    e.cq("adopt", "rel", "--jobs", full, "--done", "out/b{task}.json", ok=1)             # relative pattern needs --cwd
    e.step()
    s = e.status("a")
    assert task(s, "a", 0)["state"] == "done" and task(s, "a", 1)["state"] == "done", s
    assert task(s, "a", 2)["state"] in ("pending", "failed"), task(s, "a", 2)       # settles before it fails
    time.sleep(SETTLE + 0.5)
    s = e.status("a")
    assert task(s, "a", 2)["state"] == "failed" and "out/2.json" in task(s, "a", 2)["reason"], task(s, "a", 2)
    assert "heuristic" in e.cq("status", "a").stdout
    e.cq("status", "--check", "a", ok=3)
    e.cq("status", "--check", "bb", ok=0)
    e.cq("watch", "a", "bb", "--notify", "hc:t99", ok=3)
    msgs = (e.tmp / "hc.log").read_text()
    assert "finished with failures" in msgs and "adopted" in msgs, msgs


def test_adopt_purged_accounting_observed_only_and_explicit_ranges(e: Env):
    jid = foreign(e, "gone", "0-1", "true")
    e.cq("adopt", "g", "--jobs", f"{jid}_[0-3]")             # explicit: 0-3 expected, only 0-1 exist
    hid = foreign(e, "hidden", "0-1", "true")
    e.flag("hide_sacct", hid)                                # accounting lists none of its elements
    p = e.cq("adopt", "h", "--jobs", hid)
    assert "observed only, total unknown" in p.stdout, p.stdout
    e.step()
    e.flag("hide_sacct", f"{jid}\n{hid}")                    # now jid's accounting is purged too
    time.sleep(SETTLE + 0.5)
    s = e.status("g", "h")
    assert counts(s, "g") == {"unresolved": 4}, s
    e.cq("status", "--check", "g", ok=6)
    (e.fs / "hide_sacct").write_text(jid)                   # hid's accounting appears: completed, but total unknown
    s = e.status("h")
    assert counts(s, "h") == {"completed": 2}, s
    p = e.cq("status", "--check", "h", ok=6)
    assert "observed only: total unknown" in p.stdout, p.stdout


def test_adopted_runs_refuse_changes(e: Env):
    jid = foreign(e, "ext_c", "0-1", "true")
    e.cq("adopt", "c", "--jobs", jid)
    for args in (("cancel", "c"), ("retry", "c"), ("logs", "c"), ("reconcile", "c")):
        p = e.cq(*args, ok=1)
        assert "adopted" in p.stderr, (args, p.stderr)
    p = e.cq("submit", "--name", "x", "--cwd", e.work, "--after", "c", "--", "true", ok=1)
    assert "adopted" in p.stderr and jid in p.stderr, p.stderr
    p = e.cq("submit", "--name", "c", "--cwd", e.work, "--replace", "--", "true", ok=1)
    assert "adopted" in p.stderr, p.stderr
    e.cq("submit", "--name", "mine", "--cwd", e.work, "--", "true")
    p = e.cq("adopt", "mine", "--jobs", jid, ok=1)
    assert "clusterq submitted" in p.stderr, p.stderr
    assert e.db()["jobs"][jid]["tasks"]["0"]["state"] == "PENDING"     # nothing was cancelled or touched


# ------------------------------------------------------------------ lanes on the command line, explicit requeue (0.2 step B1)
def test_lanes_command_from_a_saved_snapshot_and_explicit_requeue(e: Env):
    config = e.home / ".config/clusterq/config.toml"
    config.write_text(aliased_profile(config.read_text()))
    snap = HERE / "data" / "elsc_2026-12-18_snapshot.txt"
    p = e.cq("lanes", "--snapshot", snap, "--for", "cpus=8 mem=48G gres=gpu:rtx6000ada:1 time=4h", "--tasks", "6",
             "--requeue", "resumable", "--all")
    out = p.stdout
    assert "own           ss.gpu/ss-gpu" in out and "borrowed      lab-b.gpu/killable-qos" in out, out
    assert "ceiling 4 (ss-gpu gres/gpu=4 per user" in out and "--requeue -t 240" in out, out
    assert "placing 6 task(s), requeue resumable" in out and "sbatch -p ss.gpu --qos ss-gpu --account lab-own --exclude node-60" in out, out
    p = e.cq("lanes", "--snapshot", snap, "--for", "cpus=8 mem=48G gres=gpu:rtxpro6000:1 time=4h", "--tasks", "2", ok=1)
    assert "no lane can ever run" in p.stderr, p.stderr
    e.cq("lanes", "--snapshot", snap, "--for", "cpus=8", ok=1)                       # cpus, mem and time are required
    e.cq("submit", "--name", "nr", "--cwd", e.work, "--", "true")
    e.cq("submit", "--name", "rr", "--cwd", e.work, "--requeue", "resumable", "--", "true")
    jobs = e.db()["jobs"]
    assert "--no-requeue" in jobs["1000"]["argv"] and "--requeue" in jobs["1001"]["argv"], jobs


# ------------------------------------------------------------------ any user: the shipped profile (0.4)
def test_the_shipped_profile_takes_own_partitions_from_the_users_associations_and_says_so(tmp_path):
    e = Env(tmp_path, host="local", profile="elsc")
    p = e.cq("doctor")
    assert "own partitions from your associations" in p.stdout and "elscn.q (normal QOS elsc-qos)" in p.stdout, p.stdout
    assert "borrowing: off" in p.stdout and "all checks passed" in p.stdout, p.stdout
    config = e.home / ".config/clusterq/config.toml"
    config.write_text(aliased_profile(config.read_text()))
    snap = HERE / "data" / "elsc_2026-12-18_snapshot.txt"
    out = e.cq("lanes", "--snapshot", snap, "--all").stdout
    assert "borrowing off" in out and "ss.gpu (normal QOS ss-gpu): association" in out and "lab-a.q/killable-qos: borrowing is off" in out, out
    e.flag("sacctmgr_assoc", "cluster|lab-c||killable-qos\n")           # partition-less associations only
    p = e.cq("doctor", ok=2)
    assert "no own partition" in p.stdout and "lanes.own" in p.stdout, p.stdout
    e.cq("submit", "--name", "plain", "--cwd", e.work, "--", "true")
    argv = e.db()["jobs"]["1000"]["argv"]
    assert not {"-p", "--qos", "--exclude"} & set(argv) and "--no-requeue" in argv, argv   # Slurm's default partition and QOS


def test_mail_asks_slurm_for_end_and_fail_mail_to_mail_user_and_retry_keeps_it(e: Env):
    p = e.cq("submit", "--name", "m", "--cwd", e.work, "--mail", "--", "true", ok=1)
    assert "--mail needs mail_user" in p.stderr, p.stderr
    cfgp = e.home / ".config" / "clusterq" / "config.toml"
    cfgp.write_text(cfgp.read_text().replace('mail_user = ""', "mail_user = \"user'1@example.org\""))
    e.cq("submit", "--name", "m", "--cwd", e.work, "--array", "0-2", "--mail", "--", "false")
    argv = e.db()["jobs"]["1000"]["argv"]
    assert "--mail-type=END,FAIL" in argv and argv[argv.index("--mail-user") + 1] == "user'1@example.org", argv
    e.step()
    e.cq("retry", "m")
    argv = e.db()["jobs"]["1001"]["argv"]
    assert "--mail-type=END,FAIL" in argv and argv[argv.index("--mail-user") + 1] == "user'1@example.org", argv
    e.cq("submit", "--name", "q", "--cwd", e.work, "--", "true")
    assert not any(a.startswith("--mail") for a in e.db()["jobs"]["1002"]["argv"])


# ---- sacct rows: an element's own row beats a range / pending-remainder row (observed on ELSC, array 576025)
_SA_OWN = ["576025_0|COMPLETED|0:0|02:20:42|||1-00:00:00|4|00:00:00|n1|1766214253|1766222695",
           "576025_1|COMPLETED|0:0|02:42:24|||1-00:00:00|4|00:00:00|n1|1766214327|1766223471",
           "576025_2|COMPLETED|0:0|02:16:25|||1-00:00:00|4|00:00:00|n1|1766222714|1766230899"]
_SA_RANGE = "576025_[2-3]|CANCELLED by 10647|0:0|00:00:00|||1-00:00:00|4|00:00:00|None assigned|None|1766221416"


def _array_run(sacct_rows):
    from clusterq import slurm, state
    run = state.Run("r")
    run.exists = True
    run.spec = {"indices": [0, 1, 2, 3]}
    run.subs = [{"job": "576025", "attempt": 0, "indices": [0, 1, 2, 3], "epoch": 1766200000, "token": "t"}]
    for i in (0, 1, 2):
        run.recs[(i, "576025", 0)] = {"start": {"start": "1766214253"}, "end": {"status": "done", "end": "1766230899"}}
    sq, sa = slurm.slurm_tables({"squeue": [], "sacct": sacct_rows})
    state.derive(run, sq, sa, 1766300000.0, 60.0)
    return run, sa


@pytest.mark.parametrize("rows", [_SA_OWN + [_SA_RANGE], [_SA_RANGE] + _SA_OWN, [_SA_OWN[2], _SA_RANGE] + _SA_OWN[:2]],
                         ids=["range last", "range first", "range between"])
def test_own_row_beats_range_row(rows):
    run, sa = _array_run(rows)
    assert [run.tasks[i]["state"] for i in range(4)] == ["done", "done", "done", "failed"]
    assert sa[("576025", 2)]["state"] == "COMPLETED" and sa[("576025", 2)]["end"] == 1766230899
    assert sa[("576025", 3)]["state"] == "CANCELLED"       # no own row: the range row speaks for it


def test_range_row_alone_cancels_elements_that_never_started():
    from clusterq import slurm
    _, sa = slurm.slurm_tables({"squeue": [], "sacct": [_SA_RANGE]})
    assert {k: v["state"] for k, v in sa.items()} == {("576025", 2): "CANCELLED", ("576025", 3): "CANCELLED"}
    assert all(v["start"] is None for v in sa.values())


def test_later_row_wins_within_one_kind():
    from clusterq import slurm
    rows = ["9_1|FAILED|1:0|00:01:00|||1:00:00|1|0|n1|100|160", "9_1|COMPLETED|0:0|00:01:00|||1:00:00|1|0|n1|200|260",
            "9_[1-2]|PENDING|0:0|00:00:00|||1:00:00|1|0|None|None|None"]
    _, sa = slurm.slurm_tables({"squeue": [], "sacct": rows})
    assert sa[("9", 1)]["state"] == "COMPLETED" and sa[("9", 2)]["state"] == "PENDING"


def test_no_config_exits_8_and_says_whether_this_looks_like_a_cluster_node(e: Env):
    (e.home / ".config" / "clusterq" / "config.toml").unlink()
    e.env["XDG_CONFIG_HOME"] = str(e.tmp / "empty")            # an empty config folder
    p = e.cq("chain", "status", "x", ok=8)                     # the fake Slurm's sinfo is on PATH: a cluster node
    assert "no clusterq config on this machine" in p.stderr and "looks like a Slurm cluster node" in p.stderr, p.stderr
    assert "says nothing about your jobs" in p.stderr and "clusterq init" in p.stderr and p.stdout == "", p.stderr
    e.cq("status", "--check", ok=8)                            # a health check must not read it as a state (0, 3, 5, 6, 7)
    e.env["PATH"] = "/usr/bin:/bin"                            # no sinfo, no squeue: an ordinary machine
    p = e.cq("chain", "status", "x", ok=8)
    assert "no config at" in p.stderr and "clusterq init" in p.stderr and "Slurm cluster node" not in p.stderr, p.stderr
    e.env["SLURM_JOB_ID"] = "7"                                # inside a job: SLURM_* set
    assert "looks like a Slurm cluster node" in e.cq("ls", ok=8).stderr
    e.env.pop("SLURM_JOB_ID")
    p = e.cq("init", "--profile", "elsc")                      # init on an ordinary machine writes quietly
    assert "cluster node" not in p.stderr, p.stderr
    e.cq("init", "--force", "--profile", "elsc", ok=0)
    e.env["PATH"] = f"{e.bin}:/usr/bin:/bin"
    assert "looks like a Slurm cluster node" in e.cq("init", "--force", "--profile", "elsc").stderr
    assert "8 no clusterq config" in e.cq("--help").stdout
