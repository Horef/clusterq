"""Shared pieces of clusterq: errors, task-state names, index lists, sizes and durations, atomic writes."""

from __future__ import annotations

import math
import os
import re
import sys
import time
from pathlib import Path

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
ORDER = ("done", "completed", "failed", "blocked", "cancelled", "unresolved", "running", "pending")
TERMINAL = ("done", "completed", "failed", "blocked", "cancelled", "unresolved")   # completed: adopted runs only (exit 0, nothing to verify)
IN_FLIGHT = ("pending", "running")
# On-disk formats, versioned apart from the package (docs/design.md section 5.4). A reader refuses to change
# state written in a newer format than it writes; files without a version are format 1 (clusterq 0.1).
SPEC_FORMAT = 2          # runs/<run>/spec.json: 2 adds chain, stage, requeue, wrapper_contract
PLAN_FORMAT = 1          # chains/<chain>/plan.json: the immutable physical plan of a chain submission
WRAPPER_CONTRACT = 3     # job.sh: 2 = CLUSTERQ_OFFSET (logical task = array index + offset) and {restart} in done patterns; 3 adds {attempt}
TSV_COLUMNS = 7          # submissions.tsv: job, attempt, indices, epoch, resources, token, offset (0.1 wrote the first six)
REQUIRED_KEYS = ("host", "root", "min_poll_s", "max_poll_s", "call_timeout_s", "settle_s", "headroom_mem", "headroom_time")
PROJECT_KEYS = {"cluster", "cwd", "root", "setup", "env", "partition", "cpus", "mem", "time", "gpus", "qos"}


class UsageError(Exception):
    """Bad usage, bad config or a state that refuses the action (exit 1)."""


class NotConfigured(UsageError):
    """No clusterq config on this machine (exit 8, distinct from every state code): "not asked", never "nothing to report"."""


class Unreachable(Exception):
    """ssh could not reach the cluster, a Slurm tool failed there, or the answer was lost (exit 2)."""


def version() -> str:
    from . import __version__
    return __version__


def warn(msg: str) -> None:
    print(f"clusterq: {msg}", file=sys.stderr, flush=True)


def stamp() -> str:
    return time.strftime("%H:%M:%S")


# ------------------------------------------------------------------ small parsers
def parse_mem_mb(s: str | None, cpus: int = 1, bare_unit: str = "B") -> float | None:
    """Slurm memory strings to MiB: '1234K', '2.5G', '8Gn', '2000Mc' (per CPU). A bare number is bytes (sacct's
    MaxRSS) unless bare_unit says 'M' (ReqMem). None when empty or unparsable."""
    if s is None:
        return None
    s = s.strip()
    if not s:
        return None
    per_cpu = s.endswith("c")
    s = s.rstrip("nc")
    m = re.fullmatch(r"([0-9.]+)([KMGTP]?)", s, re.I)
    if not m:
        return None
    unit = m.group(2).upper() or bare_unit
    v = float(m.group(1)) * {"B": 1 / 2**20, "K": 1 / 1024, "M": 1, "G": 1024, "T": 1024**2, "P": 1024**3}[unit]
    return v * cpus if per_cpu else v


def request_mem(s: str) -> str:
    """Validate a --mem request ('8G', '500M', '8000' = MiB) and return Slurm's integer form."""
    m = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([KMGT]?)", str(s).strip(), re.I)
    if not m:
        raise UsageError(f"--mem {s!r}: use a number with K, M, G or T (e.g. 8G, 500M)")
    num, unit = m.group(1), (m.group(2) or "M").upper()
    if "." in num:
        return f"{math.ceil(float(num) * {'K': 1 / 1024, 'M': 1, 'G': 1024, 'T': 1024**2}[unit])}M"
    return f"{num}{unit}"


def parse_duration_s(s: str | None) -> float | None:
    """Slurm durations ('[D-]HH:MM:SS', 'MM:SS(.fff)', 'MM') to seconds; None for UNLIMITED, Partition_Limit, ''."""
    if s is None:
        return None
    s = s.strip()
    if not s or not s[0].isdigit():
        return None
    days = 0
    if "-" in s:
        d, s = s.split("-", 1)
        days = int(d)
    try:
        parts = [float(p) for p in s.split(":")]
    except ValueError:
        return None
    if len(parts) == 3:
        h, m, sec = parts
    elif len(parts) == 2:
        h, (m, sec) = 0, parts
    else:
        h, m, sec = 0, parts[0], 0  # a bare number is minutes in Slurm
    return days * 86400 + h * 3600 + m * 60 + sec


def fmt_slurm_time(secs: float) -> str:
    secs = int(math.ceil(max(secs, 60) / 60.0) * 60)
    d, r = divmod(secs, 86400)
    h, r = divmod(r, 3600)
    return f"{d}-{h:02d}:{r // 60:02d}:00" if d else f"{h:02d}:{r // 60:02d}:00"


def request_time(s: str) -> str:
    """'90m', '2h', '1d', '1-12:00:00', '02:00:00', '45' (minutes) -> Slurm's time form."""
    s = str(s).strip()
    m = re.fullmatch(r"([0-9.]+)\s*([smhd])", s, re.I)
    if m:
        return fmt_slurm_time(float(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2).lower()])
    if parse_duration_s(s) is None:
        raise UsageError(f"--time {s!r}: use 90m, 2h, 1d, HH:MM:SS or D-HH:MM:SS")
    return s


def fmt_mem(mb: float | None) -> str:
    if mb is None:
        return "?"
    return f"{mb / 1024:.1f}G" if mb >= 1024 else f"{mb:.0f}M"


def fmt_dur(secs: float | None) -> str:
    if secs is None:
        return "-"
    secs = int(secs)
    h, r = divmod(secs, 3600)
    m, s = divmod(r, 60)
    return f"{h}h{m:02d}m" if h else (f"{m}m{s:02d}s" if m else f"{s}s")


def expand_indices(spec: str) -> list[int]:
    """'0-9', '1,3,5-7', '0-20:5' (step) -> sorted unique indices. '%' (a throttle) is refused: use --max-running."""
    if "%" in spec:
        raise UsageError(f"--array {spec!r}: put the throttle in --max-running, not after %")
    out: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        m = re.fullmatch(r"(\d+)(?:-(\d+)(?::(\d+))?)?", part)
        if not m:
            raise UsageError(f"--array {spec!r}: '{part}' is not N, N-M or N-M:STEP")
        a = int(m.group(1))
        b = int(m.group(2)) if m.group(2) else a
        step = int(m.group(3)) if m.group(3) else 1
        if b < a or step < 1:
            raise UsageError(f"--array {spec!r}: empty range '{part}'")
        out.update(range(a, b + 1, step))
    return sorted(out)


def compress_indices(idx) -> str:
    """Indices -> Slurm's '0-4,7,9-10'."""
    idx = sorted(set(idx))
    out, i = [], 0
    while i < len(idx):
        j = i
        while j + 1 < len(idx) and idx[j + 1] == idx[j] + 1:
            j += 1
        out.append(str(idx[i]) if i == j else f"{idx[i]}-{idx[j]}")
        i = j + 1
    return ",".join(out)


def parse_record(line: str) -> dict:
    """'job=1 attempt=1 status=failed rc=3 ... reason=exit 3' -> dict; reason takes the rest of the line."""
    head, sep, reason = line.partition(" reason=")
    rec = {}
    for tok in head.split():
        k, _, v = tok.partition("=")
        rec[k] = v
    if sep:
        rec["reason"] = reason.strip()
    return rec


def dep_string(groups: dict[str, list[str]]) -> str:
    return ",".join(f"{k}:{':'.join(sorted(set(v), key=int))}" for k, v in groups.items() if v)


def write_atomic(p: Path, text: str) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + f".tmp{os.getpid()}")
    tmp.write_text(text)
    os.replace(tmp, p)
