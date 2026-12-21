"""Configuration: the user config, the project's .clusterq.toml and the shipped profiles."""

from __future__ import annotations

import os
import shutil
import tomllib
from pathlib import Path

from .common import PROJECT_KEYS, REQUIRED_KEYS, NotConfigured, UsageError


# ------------------------------------------------------------------ configuration
def config_dir() -> Path:
    return Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "clusterq"


def cache_dir() -> Path:
    return Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "clusterq"


def profiles_dir() -> Path:
    return Path(__file__).resolve().parent / "profiles"


def find_project_config(start: Path) -> Path | None:
    for d in [start, *start.parents]:
        p = d / ".clusterq.toml"
        if p.is_file():
            return p
    return None


def load_toml(p: Path) -> dict:
    try:
        return tomllib.loads(p.read_text())
    except (OSError, tomllib.TOMLDecodeError) as e:
        raise UsageError(f"{p}: cannot read it ({e}); fix the file or rewrite it with `clusterq init --force`")


def looks_like_slurm_node() -> bool:
    """Evidence that this machine is a Slurm cluster node: sinfo or squeue on PATH, or a SLURM_* variable set."""
    return bool(shutil.which("sinfo") or shutil.which("squeue") or any(k.startswith("SLURM_") for k in os.environ))


NODE_NOTE = ("no clusterq config on this machine, and it looks like a Slurm cluster node: clusterq runs where "
             "`clusterq init` was done (usually your own machine, which reads the cluster over ssh). "
             "This message says nothing about your jobs")


class Config:
    """The settings of one cluster: user config, then the project's .clusterq.toml (flags are applied by callers)."""

    def __init__(self, cluster_flag: str | None):
        up = config_dir() / "config.toml"
        if not up.is_file():
            fix = "run `clusterq init --profile elsc` (or your lab's: --profile PATH)"
            if looks_like_slurm_node():
                raise NotConfigured(f"{NODE_NOTE}. To configure this machine anyway: {fix} (config expected at {up})")
            raise NotConfigured(f"no config at {up}: {fix}")
        user = load_toml(up)
        pp = find_project_config(Path.cwd())
        self.project_path = pp
        proj = load_toml(pp) if pp else {}
        bad = set(proj) - PROJECT_KEYS
        if bad:
            raise UsageError(f"{pp}: unknown keys {sorted(bad)}; allowed: {sorted(PROJECT_KEYS)}")
        clusters = user.get("clusters") or {}
        name = cluster_flag or proj.get("cluster") or user.get("default_cluster")
        if not name and len(clusters) == 1:
            name = next(iter(clusters))
        if not name:
            raise UsageError(f"which cluster? pass --cluster or set default_cluster in {up}")
        if name not in clusters:
            raise UsageError(f"cluster {name!r} is not in {up} (it has: {', '.join(clusters) or 'none'})")
        c = dict(clusters[name])
        missing = [k for k in REQUIRED_KEYS if k not in c]
        if c.get("host") not in (None, "local") and "connect_timeout_s" not in c:
            missing.append("connect_timeout_s")
        if missing:
            raise UsageError(f"{up}: clusters.{name} lacks {', '.join(missing)} (see the profiles in {profiles_dir()})")
        self.name, self.c, self.proj = name, c, proj
        self.root = proj.get("root") or c["root"]
        self.host = c["host"]
        self.settle = float(c["settle_s"])

    @classmethod
    def from_profile(cls, profile: str, cluster: str | None = None, *, host: str = "local", root: str | None = None) -> Config:
        """A cluster's settings from a shipped profile alone, no user config: what a project's pipeline uses on the
        cluster's login node (host "local": the scripts run here with bash, no ssh). `root` replaces the profile's
        state folder (a test's; production keeps the profile's, so the person's laptop clusterq sees the same runs)."""
        p = profiles_dir() / f"{profile}.toml"
        if not p.is_file():
            raise UsageError(f"no profile {profile!r} in {profiles_dir()} (shipped: "
                             f"{', '.join(sorted(str(x.relative_to(profiles_dir()).with_suffix('')) for x in profiles_dir().rglob('*.toml')))})")
        d = load_toml(p)
        clusters = d.get("clusters") or {}
        name = cluster or d.get("default_cluster")
        if name not in clusters:
            raise UsageError(f"profile {profile}: no cluster {name!r} (it has: {', '.join(clusters) or 'none'})")
        self = cls.__new__(cls)
        c = dict(clusters[name], host=host)
        if root:
            c["root"] = root
        missing = [k for k in REQUIRED_KEYS if k not in c]
        if missing:
            raise UsageError(f"profile {profile}: clusters.{name} lacks {', '.join(missing)}")
        self.project_path, self.proj = None, {}
        self.name, self.c = name, c
        self.root, self.host, self.settle = c["root"], host, float(c["settle_s"])
        return self

    def get(self, key, default=None):
        return self.proj[key] if key in self.proj else self.c.get(key, default)

    def partition_opts(self, part: str) -> dict:
        return (self.c.get("partitions") or {}).get(part, {})
