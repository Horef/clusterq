"""The library entry points: what a project's pipeline calls instead of the command line (docs/design.md 2.1-2.2).

    from clusterq import api
    cq = api.connect()                          # the user config (+ the project's .clusterq.toml); cluster, root, transport
    snap = cq.snapshot()                        # one read of the cluster (or cq.snapshot("saved.txt"))
    p = cq.plan(chain_dict, snap)               # pure: the physical plan (CHAIN.json's format; docs/design.md 2.3)
    jobs = cq.submit(p)                         # one locked mutation; {submission number: job id}
    cq.status(["mychain.train"])                # {run: counts and tasks}, as `clusterq status --json`
    cq.chain_status("mychain")                  # plan, recorded jobs, unsubmitted and ambiguous submissions
    cq.chain_retry("mychain", "train")          # its failed tasks and what ended with them, again; pending children re-pinned
    cq = api.connect_profile("elsc")            # on the login node, without a user config (host "local")

The same validated chain model serves `clusterq chain submit CHAIN.json` and this API. Nothing here polls: `watch` is
the command line's, on the person's machine.
"""

from __future__ import annotations

from pathlib import Path

from . import chain as C
from . import snapshot as S
from .common import UsageError
from .config import Config
from .state import fetch, need, run_json
from .transport import Remote


class Client:
    def __init__(self, cfg: Config, remote: Remote | None = None):
        self.cfg = cfg
        self.remote = remote or Remote(cfg)

    def snapshot(self, path: str | Path | None = None) -> S.Snapshot:
        return S.parse(Path(path).expanduser().read_text()) if path else S.read(self.remote)

    def plan(self, chain: dict, snap: S.Snapshot, *, may_displace: bool = False) -> dict:
        """Refuses a stage that would take whole nodes from others' running jobs, unless `may_displace` (recorded with
        the runs); p["notes"] says when a lane has no free room now and others' jobs may be pushed off."""
        return C.plan(self.cfg, C.load_chain(chain), snap, plan_max_age_s=self._age(), may_displace=may_displace)

    def submit(self, plan: dict) -> dict:
        return C.run_chain_script(self.remote, C.submit_script(self.cfg, plan), plan["chain"])

    def status(self, names: list[str]) -> dict:
        runs, _ = fetch(self.cfg, self.remote, names)
        return {n: run_json(need(runs, n, self.cfg)) for n in names}

    def chain_status(self, name: str) -> dict:
        p, state = C.read_chain_state(self.cfg, self.remote, name)
        return {"plan": p, "state": state}

    def chain_retry(self, name: str, stage: str, *, tasks: list[int] | None = None, force: bool = False,
                    res: dict | None = None, snapshot: str | Path | None = None, dry_run: bool = False,
                    may_displace: bool = False) -> dict:
        """Retry a chain's stage (chain.retry_plan): {"plan": the retry plan or None, "jobs": {sub: job}, "repins": [...]}."""
        p, state = C.read_chain_state(self.cfg, self.remote, name)
        half = [s["k"] for s in p["subs"] if not (state[s["k"]].get("job") and state[s["k"]].get("in_tsv"))]
        if half:
            raise UsageError(f"chain {name}: submissions {half} are not fully recorded: `clusterq chain reconcile {name}` "
                             "(and --resume) before a retry")
        runs, _ = fetch(self.cfg, self.remote, list(p["runs"]))
        rp = C.retry_plan(self.cfg, p, runs, self.snapshot(snapshot), stage, tasks=tasks, force=force, res=res,
                          plan_max_age_s=self._age(), may_displace=may_displace)
        if rp is None or dry_run:
            return {"plan": rp, "jobs": {}, "repins": []}
        jobs, repins = C.run_retry_script(self.remote, C.retry_script(self.cfg, p, rp), name)
        return {"plan": rp, "jobs": jobs, "repins": repins}

    def _age(self) -> float:
        age = self.cfg.c.get("plan_max_age_s")
        if not isinstance(age, (int, float)) or age <= 0:
            raise UsageError(f"clusters.{self.cfg.name}.plan_max_age_s: required for chains (how old a plan's snapshot may "
                             "be when it is submitted); the shipped profile has it")
        return float(age)

    def reconcile(self, name: str, *, resume: bool = False, forget: str | None = None) -> dict:
        p, known, unsubmitted, ambiguous = C.reconcile(self.cfg, self.remote, name, forget=forget)
        out = {"known": known, "unsubmitted": sorted(unsubmitted), "ambiguous": [s["k"] for s in ambiguous], "submitted": {}}
        if resume and unsubmitted:
            if ambiguous:
                raise UsageError(f"chain {name}: submissions {out['ambiguous']} have an intent but no job Slurm knows by its "
                                 "comment; nothing is resumed until they are resolved (wait for accounting, or --forget TOKEN)")
            out["submitted"] = C.run_chain_script(self.remote, C.submit_script(self.cfg, p, known=known, new=False), name)
        return out


def connect(cluster: str | None = None) -> Client:
    return Client(Config(cluster))


def connect_profile(profile: str, cluster: str | None = None, *, host: str = "local", root: str | None = None) -> Client:
    """A client from a shipped profile alone (Config.from_profile): a project's pipeline on the cluster's login node,
    where no user config exists; its runs share the profile's root with the person's own clusterq."""
    return Client(Config.from_profile(profile, cluster, host=host, root=root))
