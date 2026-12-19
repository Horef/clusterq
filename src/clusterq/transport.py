"""Running a generated bash script on the cluster: over ssh (BatchMode, ControlMaster) or locally; quoting and locks."""

from __future__ import annotations

import secrets
import shlex
import subprocess
import tempfile
from pathlib import Path

from .common import Unreachable
from .config import Config


# ------------------------------------------------------------------ remote shell
def rq(p: str) -> str:
    """Quote a remote path for the shell; a leading ~/ becomes "$HOME"/."""
    if p == "~":
        return '"$HOME"'
    if p.startswith("~/"):
        return '"$HOME"/' + shlex.quote(p[2:])
    return shlex.quote(p)


def heredoc(path_q: str, content: str) -> str:
    """Shell lines that write content to path atomically (a quoted heredoc with a random delimiter)."""
    tag = "CQ_EOF_" + secrets.token_hex(6)
    if not content.endswith("\n"):
        content += "\n"
    return f"cat > {path_q}.tmp.$$ <<'{tag}'\n{content}{tag}\nmv -f {path_q}.tmp.$$ {path_q} || exit 30\n"


def lock_lines(cfg: Config, rdir: str) -> list[str]:
    """Take the run's lock (mkdir is atomic on NFS). A lock is a crashed holder's when its process is gone (same
    login node) or it is older than 10 calls' deadline (another login node)."""
    stale = int(10 * float(cfg.c["call_timeout_s"]))
    return [f'LK="{rdir}/.lock"',
            'if ! mkdir "$LK" 2>/dev/null; then',
            '  read -r oh op t < "$LK/owner" 2>/dev/null || t=""',
            '  dead=0; [ "$oh" = "$(hostname)" ] && [ -n "$op" ] && ! kill -0 "$op" 2>/dev/null && dead=1',
            f'  if [ "$dead" = 1 ] || {{ [ -n "$t" ] && [ $(( $(date +%s) - t )) -gt {stale} ]; }}; then rm -rf "$LK"; mkdir "$LK" || exit 16;',
            '  else echo "the run is locked by $(cat "$LK/owner" 2>/dev/null) (another clusterq is changing it; try again)" >&2; exit 16; fi',
            'fi',
            'echo "$(hostname) $$ $(date +%s)" > "$LK/owner"',
            'trap \'rm -rf "$LK"\' EXIT']


class Remote:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.host = cfg.host

    def run(self, script: str, mutation: bool = False) -> tuple[int, str, str]:
        """Run script with bash on the cluster. A mutation ignores SIGHUP/SIGPIPE so a dropped connection does not
        cut it short; if the answer is lost, Unreachable says the action may have happened."""
        if mutation:
            script = "trap '' HUP PIPE\n" + script
        if self.host == "local":
            cmd = ["bash", "-s"]
        else:
            ctl = Path.home() / ".ssh"
            ctl.mkdir(mode=0o700, exist_ok=True)
            cmd = ["ssh", "-T", "-o", "BatchMode=yes", "-o", f"ConnectTimeout={int(self.cfg.c['connect_timeout_s'])}",
                   "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
                   "-o", "ControlMaster=auto", "-o", f"ControlPath={ctl}/clusterq-%C", "-o", "ControlPersist=600",
                   self.host, "bash -s"]
        deadline = float(self.cfg.c["call_timeout_s"])
        # Output goes to files, not pipes: a ControlPersist master forked by ssh would hold a pipe open.
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
            try:
                p = subprocess.run(cmd, input=script.encode(), stdout=out, stderr=err, timeout=deadline)
            except FileNotFoundError as e:
                raise Unreachable(f"{cmd[0]} not found on this machine ({e})")
            except subprocess.TimeoutExpired:
                raise Unreachable(f"no answer from {self.host} within call_timeout_s={deadline:g}"
                                  + (" (the change may have happened: `clusterq status`/`reconcile` before repeating it)" if mutation else ""))
            out.seek(0)
            err.seek(0)
            o, e = out.read().decode(errors="replace"), err.read().decode(errors="replace")
        if self.host != "local" and p.returncode == 255:
            last = e.strip().splitlines()[-1] if e.strip() else "exit 255"
            raise Unreachable(f"ssh {self.host} failed: {last} (VPN up? key loaded? `clusterq doctor` checks)"
                              + (" - the change may have happened: `clusterq status`/`reconcile` before repeating it" if mutation else ""))
        return p.returncode, o, e
