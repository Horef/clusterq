"""The cluster's state for lanes: one read script (light reads, one call) and the Snapshot it parses into.

    snap = snapshot.read(remote)                     # one Transport.run: sinfo, sacctmgr qos/assoc, squeue, scontrol
    snap = snapshot.parse(text)                      # the same from saved text (`clusterq lanes --save FILE`, tests)

The text is kept as Slurm printed it (`Snapshot.text`), so a placement can be re-derived offline exactly from a saved
snapshot (docs/design.md section 2.2). Times are the cluster's epoch (`SLURM_TIME_FORMAT=%s`, `date +%s` there).
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from .common import Unreachable, UsageError
from .slurm import (
    SINFO_FIELDS,
    SQUEUE_LANE_FIELDS,
    Node,
    parse_assoc,
    parse_config,
    parse_jobs,
    parse_partitions,
    parse_qos,
    parse_reservations,
    parse_sinfo,
)

FORMAT = 1   # the snapshot text's own version (independent of the package; design.md section 5.4)

READ_SCRIPT = f"""set -u
export SLURM_TIME_FORMAT=%s
echo "@@FORMAT {FORMAT}"
echo "@@NOW $(date +%s)"
echo "@@GROUPS $(id -Gn 2>/dev/null)"
echo "@@SINFO"; sinfo -h -N -O '{",".join(f"{f}:0|" for f in SINFO_FIELDS)}' || echo "@@ERR sinfo exit $?"
echo "@@QOS"; sacctmgr -nP show qos format=Name,Preempt,PreemptMode,MaxTRESPU,MaxJobsPU,MaxSubmitPU || echo "@@ERR sacctmgr qos exit $?"
echo "@@ASSOC"; sacctmgr -nP show assoc user="$USER" format=Cluster,Account,Partition,QOS || echo "@@ERR sacctmgr assoc exit $?"
echo "@@SQUEUE"; squeue -h -r -u "$USER" -O '{",".join(f"{f}:0|" for f in SQUEUE_LANE_FIELDS)}' || echo "@@ERR squeue exit $?"
echo "@@PART"; scontrol show partition -o || echo "@@ERR scontrol partition exit $?"
echo "@@CONFIG"; scontrol show config | grep -E '^(PriorityFlags|PreemptType|PreemptMode|JobRequeue|MaxArraySize|MaxJobCount|ClusterName) ' || echo "@@ERR scontrol config exit $?"
echo "@@RES"; scontrol show reservation -o 2>&1 || true
echo "@@END"
"""


@dataclass
class Snapshot:
    """What the cluster said at `now` (its epoch): nodes, QOS limits, the user's associations and elements, partitions,
    scheduler settings, reservations; `text` is the raw answer."""

    now: float
    groups: list
    nodes: list
    qos: dict
    assoc: list
    jobs: list
    partitions: dict
    config: dict
    reservations: list
    text: str = field(repr=False, default="")

    @property
    def id(self) -> str:
        return f"{int(self.now)}-{hashlib.sha256(self.text.encode()).hexdigest()[:10]}"

    @property
    def max_tres(self) -> bool:
        return "MAX_TRES" in self.config.get("PriorityFlags", "").upper()

    @property
    def max_array_size(self) -> int | None:
        v = self.config.get("MaxArraySize", "")
        return int(v) if v.isdigit() else None

    def partition_qos(self, partition: str) -> str | None:
        return (self.partitions.get(partition) or {}).get("qos")

    def node(self, name: str) -> list[Node]:
        return [n for n in self.nodes if n.name == name]


def parse(text: str) -> Snapshot:
    """A Snapshot from the read script's answer; a cut answer, a failed tool or an unknown format refuses."""
    if not text.rstrip().endswith("@@END"):
        raise Unreachable("the cluster's answer was cut short (no @@END); try again")
    sec: dict[str, list[str]] = {}
    head: dict[str, str] = {}
    cur = None
    errs = []
    for line in text.splitlines():
        if line.startswith("@@"):
            tag, _, rest = line[2:].partition(" ")
            if tag == "ERR":
                errs.append(rest)
            elif tag in ("FORMAT", "NOW", "GROUPS"):
                head[tag] = rest
            else:
                cur = tag
                sec.setdefault(tag, [])
            continue
        if cur:
            sec[cur].append(line)
    if errs:
        raise Unreachable(f"reading the cluster's state failed: {'; '.join(errs)} (no lanes are chosen from a partial read)")
    if head.get("FORMAT") != str(FORMAT):
        raise UsageError(f"snapshot format {head.get('FORMAT')!r}: this clusterq reads format {FORMAT}")
    j = lambda k: "\n".join(sec.get(k, []))   # noqa: E731
    return Snapshot(now=float(head["NOW"]), groups=head.get("GROUPS", "").split(), nodes=parse_sinfo(j("SINFO")),
                    qos=parse_qos(j("QOS")), assoc=parse_assoc(j("ASSOC")), jobs=parse_jobs(j("SQUEUE")),
                    partitions=parse_partitions(j("PART")), config=parse_config(j("CONFIG")),
                    reservations=parse_reservations(j("RES")), text=text)


def read(remote) -> Snapshot:
    """One call to the cluster (ssh or local) for the whole snapshot."""
    rc, out, err = remote.run(READ_SCRIPT)
    if rc != 0:
        raise Unreachable(f"reading the cluster's state failed (exit {rc}): {err.strip()[-300:]}")
    return parse(out)
