"""Apply the saved snapshot's aliases to a copy of a shipped profile."""

import tomllib
from pathlib import Path


def aliased_profile(text: str) -> str:
    profiles = Path(__file__).resolve().parents[1] / "src/clusterq/profiles"
    lab = tomllib.loads((profiles / "examples/ss-labs.toml").read_text())["clusters"]["elsc"]
    owners = lab["lanes"]["borrow_owner"]
    # The CPU partition and one GPU partition share an owner QOS.
    cpu, = [p for p in owners if p.endswith(".q")]
    shared, = [p for p in owners if p.endswith(".gpu") and owners[p] == owners[cpu]]
    other, = [p for p in owners if owners[p] != owners[cpu]]
    aliases = {cpu: "lab-a.q", shared: "lab-a.gpu", other: "lab-b.gpu",
               owners[cpu]: "lab-a-qos", owners[other]: "lab-b-gpu"}
    for name, alias in aliases.items():
        text = text.replace(f'"{name}"', f'"{alias}"')
    return text.replace("elscn-", "node-")
