"""The generated scripts: a task's command, the job wrapper (job.sh), the sbatch line and the submission script."""

from __future__ import annotations

import json
import re
import shlex

from .common import Unreachable, UsageError, compress_indices
from .config import Config, config_dir
from .transport import Remote, heredoc, lock_lines, rq


# ------------------------------------------------------------------ generated scripts
def build_cmd(args) -> str:
    if args.cmd_str and args.command:
        raise UsageError("give the command either with --cmd STRING or after --, not both")
    if args.cmd_str:
        return args.cmd_str.replace("{item}", "$CLUSTERQ_ITEM").replace("{task}", "$CLUSTERQ_TASK")
    argv = list(args.command)
    if argv and argv[0] == "--":
        argv = argv[1:]
    if not argv:
        raise UsageError("no command: `clusterq submit [options] -- CMD ARGS...` or --cmd 'shell string'")
    out = []
    for a in argv:
        if a == "{item}":
            out.append("$CLUSTERQ_ITEM")  # unquoted: a line with several words becomes several arguments
        elif a == "{task}":
            out.append('"$CLUSTERQ_TASK"')
        else:
            out.append(shlex.quote(a).replace("{item}", "'\"$CLUSTERQ_ITEM\"'").replace("{task}", "'\"$CLUSTERQ_TASK\"'"))
    return " ".join(out)


def cmd_sh(name: str, command: str, setup: list[str], env: dict[str, str], redact: bool = False) -> str:
    L = ["#!/bin/bash", f"# clusterq command of run {name} (generated; the wrapper job.sh runs it)", "set -o pipefail",
         'cq_setup_failed() { echo "clusterq: setup line failed: $1" >&2; : > "$CLUSTERQ_RUN/tasks/$CLUSTERQ_EXEC.setupfail"; exit 97; }']
    for k, v in env.items():
        L.append(f"export {k}={'<redacted>' if redact else shlex.quote(v)}")
    for s in setup:
        L.append(f"{s} || cq_setup_failed {shlex.quote(s)}")
    L.append(command)
    return "\n".join(L) + "\n"


def job_sh(name: str, root: str, cwd: str) -> str:
    """The wrapper sbatch runs for every task (docs/design.md section 12)."""
    return f"""#!/bin/bash
# clusterq wrapper of run {name} (generated; do not edit). One start and one end record per execution
# (index, job, requeue count); gate on the pinned upstream executions; run cmd.sh in the working directory;
# done only when the command exits 0 and every done pattern ({{task}}, {{restart}}, {{attempt}}, {{item}} replaced) names a
# regular, non-empty file written by this attempt.
set -u
ROOT={rq(root)}
R="$ROOT/runs/{name}"
T=$(( ${{SLURM_ARRAY_TASK_ID:-0}} + ${{CLUSTERQ_OFFSET:-0}} ))   # the logical task (a remapped array adds its offset)
J="${{SLURM_ARRAY_JOB_ID:-${{SLURM_JOB_ID:-0}}}}"
N="${{SLURM_RESTART_COUNT:-0}}"
A="${{CLUSTERQ_ATTEMPT:-1}}"
S="${{CLUSTERQ_SUB:-}}"
X="$T.$J.$N"
CLUSTERQ_ITEM=""
[ -f "$R/items.txt" ] && CLUSTERQ_ITEM=$(sed -n "$((T + 1))p" "$R/items.txt")
export CLUSTERQ_RUN="$R" CLUSTERQ_RUN_NAME={shlex.quote(name)} CLUSTERQ_TASK="$T" CLUSTERQ_ATTEMPT="$A" CLUSTERQ_ITEM CLUSTERQ_EXEC="$X" CLUSTERQ_RESTART="$N"
rec() {{ printf '%s\\n' "$2" > "$1.tmp.$$" && mv -f "$1.tmp.$$" "$1"; }}
START=$(date +%s)
REV=$(cd {rq(cwd)} 2>/dev/null && git rev-parse --short=12 HEAD 2>/dev/null || echo none)
DIRTY=$(cd {rq(cwd)} 2>/dev/null && git status --porcelain --untracked-files=no 2>/dev/null | head -n 1 | wc -l | tr -d ' ')
rec "$R/tasks/$X.start" "job=$J index=$T restart=$N attempt=$A sub=$S host=$(hostname) start=$START rev=$REV dirty=${{DIRTY:-0}}" || {{ echo "clusterq: cannot write $R/tasks/$X.start" >&2; exit 98; }}
echo "== clusterq: run {name} task $T attempt $A job ${{J}}_$T restart $N on $(hostname) at $(date); code $REV"
finish() {{
  rec "$R/tasks/$X.end" "job=$J index=$T restart=$N attempt=$A status=$1 rc=$2 exit=$3 start=$START end=$(date +%s) reason=$4" || {{ echo "clusterq: cannot write the end record" >&2; exit 98; }}
  echo "== clusterq: task $T attempt $A: $1 (exit $3) $4"
  exit "$3"
}}
if [ -n "$S" ] && [ -s "$R/pins/$S" ]; then
  while read -r cond up i j; do
    [ "$cond" = any ] && continue
    [ "$cond" = each ] && [ "$i" != "$T" ] && continue
    # the highest restart seen in starts AND ends: a requeued execution that only started must not let an older done count
    n=$(cd "$ROOT/runs/$up/tasks" 2>/dev/null && ls -1 "$i.$j".*.start "$i.$j".*.end 2>/dev/null | cut -d. -f3 | sort -n | tail -n 1)
    e="$ROOT/runs/$up/tasks/$i.$j.$n.end"
    if [ -z "$n" ] || [ ! -f "$e" ] || ! grep -q ' status=done ' "$e"; then finish blocked 0 95 "upstream $up task $i (job $j) not done"; fi
  done < "$R/pins/$S"
fi
cd {rq(cwd)} || finish failed 0 94 {shlex.quote("cannot cd to " + cwd)}
sig=""
bash "$R/cmd.sh" &
child=$!
trap 'sig=TERM; kill -TERM "$child" 2>/dev/null' TERM
trap 'sig=INT; kill -INT "$child" 2>/dev/null' INT
wait "$child"; rc=$?
if [ -n "$sig" ]; then wait "$child" 2>/dev/null; rc=$?; [ "$rc" -eq 0 ] && rc=143; finish failed "$rc" "$rc" "signal $sig (time limit or scancel)"; fi
[ -f "$R/tasks/$X.setupfail" ] && finish failed "$rc" "$rc" "a setup line failed (see the log)"
[ "$rc" -ne 0 ] && finish failed "$rc" "$rc" "exit $rc"
mtime() {{ stat -c %Y "$1" 2>/dev/null || stat -f %m "$1"; }}
REUSE=0
[ -f "$R/reuse_done" ] && REUSE=1
miss=""
if [ -s "$R/done" ]; then
  while IFS= read -r p; do
    [ -z "$p" ] && continue
    p="${{p//\\{{task\\}}/$T}}"
    p="${{p//\\{{restart\\}}/$N}}"
    p="${{p//\\{{attempt\\}}/$A}}"
    p="${{p//\\{{item\\}}/$CLUSTERQ_ITEM}}"
    found=0
    OLDIFS=$IFS; IFS=$'\\n'
    for f in $p; do
      if [ -f "$f" ] && [ -s "$f" ] && {{ [ "$REUSE" = 1 ] || [ "$(mtime "$f")" -ge "$START" ]; }}; then found=1; break; fi
    done
    IFS=$OLDIFS
    [ "$found" = 1 ] || miss="$miss $p"
  done < "$R/done"
fi
[ -z "$miss" ] && finish done 0 0 ""
finish failed 0 96 "done files missing, empty or older than this attempt:$miss"
"""


def sbatch_line(cfg: Config, name: str, res: dict, indices: list[int], max_running: int | None, dep: str,
                attempt: int, token: str, mail: bool, extra_args: list[str]) -> str:
    d = f"$ROOT/runs/{name}"
    arr = compress_indices(indices) + (f"%{max_running}" if max_running else "")
    a = ["sbatch", "--parsable", "-J", shlex.quote(f"cq_{name}"), f"--array={arr}", "--comment", f"cq:{token}",
         "-o", f'"{d}/logs/%A_%a.out"', f"--export=ALL,CLUSTERQ_ATTEMPT={attempt},CLUSTERQ_SUB={token}"]
    for flag, key in (("-p", "partition"), ("--qos", "qos"), ("--exclude", "exclude"), ("--mem", "mem"), ("-t", "time")):
        if res.get(key):
            a += [flag, shlex.quote(str(res[key]))]
    if res.get("cpus"):
        a += ["-c", str(int(res["cpus"]))]
    if res.get("gpus"):
        a += [f"--gres=gpu:{int(res['gpus'])}"]
    # explicit either way: ELSC has JobRequeue=1, so a job without the flag is requeued after a node failure
    a.append("--requeue" if res.get("requeue") in ("restart", "resumable") else "--no-requeue")
    if dep:
        a += [f"--dependency={dep}", "--kill-on-invalid-dep=yes"]
    if mail:
        mu = cfg.get("mail_user") or ""
        if not mu:
            raise UsageError(f"--mail needs mail_user in clusters.{cfg.name} of {config_dir() / 'config.toml'}")
        a += ["--mail-type=END,FAIL", "--mail-user", shlex.quote(mu)]
    a += [shlex.quote(x) for x in extra_args]
    a.append(f'"{d}/job.sh"')
    return " ".join(a)


def submit_script(cfg: Config, name: str, files: dict[str, str], sbatch: str, attempt: int, indices: list[int],
                  res: dict, token: str, pins: list[tuple], new_run: bool, expect_rev: str | None,
                  rev_cwd: str | None, replace: bool, may_displace: bool = False) -> str:
    """One locked mutation: (create the run,) write the intent and pins, sbatch, record the job (docs/design.md section 11)."""
    L = ["set -u", f"ROOT={rq(cfg.root)}", f'R="$ROOT/runs/{name}"', 'mkdir -p "$ROOT/runs" || exit 14']
    if new_run:
        if replace:
            L += ['if [ -e "$R" ]; then mkdir -p "$ROOT/runs/.replaced" && '
                  f'mv "$R" "$ROOT/runs/.replaced/{name}.$(date +%s)" || exit 13; fi']
        if expect_rev and rev_cwd:
            c = rq(rev_cwd)
            L += [f'h=$(git -C {c} rev-parse HEAD 2>/dev/null || echo none)',
                  f'if [ "$h" != {shlex.quote(expect_rev)} ]; then echo "{rev_cwd} on the cluster is at $h, '
                  f'this folder at {expect_rev[:12]} (--same-rev)" >&2; exit 12; fi']
        L += [f'mkdir "$R" 2>/dev/null || {{ echo "run {name} exists" >&2; exit 11; }}']
        L += lock_lines(cfg, "$R")
        L += ['mkdir -p "$R/tasks" "$R/logs" "$R/subs" "$R/pins" || exit 14']
        for fname, content in files.items():
            if fname != "spec.json":
                L.append(heredoc(f'"$R/{fname}"', content))
        L.append('chmod +x "$R/job.sh" "$R/cmd.sh"')
        L.append(heredoc('"$R/spec.json"', files["spec.json"]))  # last: its presence marks a complete run folder
    else:
        L += [f'[ -f "$R/spec.json" ] || {{ echo "run {name} is gone" >&2; exit 15; }}']
        L += lock_lines(cfg, "$R")
        L += ['for f in "$R"/subs/*.intent; do [ -f "$f" ] || continue; t=$(basename "$f" .intent); '
              '[ -f "$R/subs/$t.job" ] || { echo "an earlier submission ($t) has no recorded job: clusterq reconcile '
              f'{name}" >&2; exit 17; }}; done']
    L.append(heredoc(f'"$R/pins/{token}"', "".join(" ".join(map(str, p)) + "\n" for p in pins)) if pins else "")
    if may_displace:       # the person's --may-displace, kept with the run: a retry inherits it, status says it
        L.append(f'echo "$(date +%s) {token}" >> "$R/may_displace" || exit 31')
    L += [f'echo "{attempt} {compress_indices(indices)} $(date +%s)" > "$R/subs/{token}.intent" || exit 31',
          f"out=$({sbatch})", "rc=$?",
          f'if [ $rc -ne 0 ]; then echo "sbatch failed ($rc): $out" >&2; rm -f "$R/subs/{token}.intent"; exit 20; fi',
          'jid=${out%%;*}',
          f'printf "%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n" "$jid" {attempt} {shlex.quote(compress_indices(indices))} "$(date +%s)" '
          f'{shlex.quote(json.dumps(res, sort_keys=True))} {token} 0 >> "$R/submissions.tsv" || exit 32',
          f'echo "$jid" > "$R/subs/{token}.job"',
          'echo "@@JOB $jid"']
    return "\n".join(x for x in L if x) + "\n"


# Record a submission's job, idempotently (Astra 7): the .job file, then the submissions.tsv line unless the token is
# already there. An interruption between the two writes, in either order, is repaired by running it again.
RECORD_SH = r"""cq_in_tsv() { awk -F'\t' -v t="$2" '$6 == t { f = 1 } END { exit !f }' "$1/submissions.tsv" 2>/dev/null; }
cq_record() {   # run dir, token, job id
  echo "$3" > "$1/subs/$2.job.tmp.$$" && mv -f "$1/subs/$2.job.tmp.$$" "$1/subs/$2.job" || exit 32
  if ! cq_in_tsv "$1" "$2"; then
    read -r att idx ep off < "$1/subs/$2.intent" || exit 32
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$3" "$att" "$idx" "$ep" "{}" "$2" "${off:-0}" >> "$1/submissions.tsv" || exit 32
  fi
}
"""


def run_submit(remote: Remote, script: str, name: str) -> str:
    rc, out, err = remote.run(script, mutation=True)
    m = re.search(r"@@JOB (\d+)", out)
    if rc == 0 and m:
        return m.group(1)
    msg = err.strip()[-800:] or out.strip()[-300:]
    if rc in (11, 12, 13, 15, 16, 17):
        raise UsageError(msg)
    if rc == 20 or rc == 14:
        raise Unreachable(f"submission refused (exit {rc}): {msg}")
    raise Unreachable(f"submission of {name} ended unclearly (exit {rc}): {msg}. Do not resubmit: "
                      f"`clusterq reconcile {name}` finds a job that reached Slurm")
