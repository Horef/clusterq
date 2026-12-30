# clusterq

<!-- Status: current (verified 2026-12-19: commands checked against the CLI) -->

Run your code on the ELSC cluster from your own computer, and see at a glance how many of your jobs really finished.

You type one command on your laptop; clusterq sends the job to the cluster, and later tells you `10 tasks: 9 done, 1 failed`, with the reason for the failure. No `sbatch` scripts to write.

## Before you start (once)

You need three things. If you already use the cluster from your laptop, you have them.

1. **An ELSC cluster account.** Your PI asks ELSC IT for it.
2. **A password-free ssh connection named `elsc-cluster`.** Follow the ssh steps in ELSC IT's welcome e-mail (an ssh key and a `Host elsc-cluster` entry in `~/.ssh/config`). Check it: `ssh elsc-cluster true` must return without asking anything. Off campus, connect to the HUJI VPN first.
3. **Python 3.11 or newer on your laptop** (`python3 --version`). On Windows, see On Windows below.

### On Windows

clusterq runs inside WSL, Windows' built-in Linux (Ubuntu). Setting it up takes about 10 minutes, once:

1. **Install WSL.** Open PowerShell *as administrator*, run `wsl --install`, restart the computer, then open **Ubuntu** from the Start menu and choose a user name and password. Every command below and in the three steps is typed in that Ubuntu window.
2. **Python and pipx:** `sudo apt update && sudo apt install -y python3 pipx git && pipx ensurepath`, then close and reopen the Ubuntu window.
3. **ssh to the cluster from Ubuntu** (Ubuntu has its own ssh settings, separate from Windows; replace the `<...>` parts with your own):
   ```sh
   ssh-keygen -t ed25519 -C "<your HUJI e-mail>"            # press Enter at every question
   ssh-copy-id <username>@loginserver.elsc.huji.ac.il       # asks your cluster password once
   ```
   Then open `~/.ssh/config` (`nano ~/.ssh/config`) and add the `Host elsc-cluster` entry from ELSC IT's welcome e-mail. Check: `ssh elsc-cluster true` returns without asking anything.
4. **Install clusterq** with `pipx install git+https://github.com/Horef/clusterq.git` (instead of the `pip` line in step 1 below), then continue with `clusterq init --profile elsc` and `clusterq doctor`.

Your Windows files are under `/mnt/c/Users/<you>/` inside Ubuntu, if you keep a list of runs (`--each`) there.

## Three steps

**1. Install and check** (once):

```sh
python3 -m pip install --user git+https://github.com/Horef/clusterq.git
clusterq init --profile elsc
clusterq doctor
```

`doctor` should end with `all checks passed`. If it does not, it says what to fix. (If pip refuses with "externally-managed-environment", install it with `pipx install git+https://github.com/Horef/clusterq.git` instead. If `clusterq` is "not found", use `python3 -m clusterq` in its place.)

**2. Run your code.** Your code must be on the cluster (for example `git clone` it there once). Then, from your laptop:

```sh
clusterq submit --name first --cwd '~/my-project' --mem 4G --time 1h -- python analyse.py
```

`--cwd` is the folder on the cluster where your code is; everything after `--` is the command, exactly as you would type it there. For a GPU add `--gpus 1 -p gpu.q` (a GPU partition; without `-p` the job goes to the default CPU partition and never gets one).

**3. Check it:**

```sh
clusterq status first     # how many tasks are done, failed, running, waiting
clusterq watch first      # wait here until it ends, then print the result
clusterq logs first       # the output of your program
```

That is all you need for one job.

## The next things people need

**Many runs at once** (one per line of a file on your laptop, e.g. one subject or config per line):

```sh
clusterq submit --name sweep --cwd '~/my-project' --each subjects.txt --mem 4G --time 1h -- python analyse.py {item}
```

`{item}` is replaced by the line. Blank lines and lines starting with `#` are skipped. `status sweep` then counts all of them together.

**Something failed:**

```sh
clusterq logs first --failed          # what went wrong
clusterq retry first --mem 8G         # run the failed and cancelled tasks again, here with more memory
clusterq usage first                  # how much memory and time your finished tasks really used
```

**Make "done" mean done.** Add `--done results/out.txt`: a task then counts as done only if your program exited cleanly *and* wrote that file (non-empty, written during this run), so a job that crashed quietly is never counted as a success.

**Other people's jobs.** Where Slurm lets your jobs push others' running jobs off a node, clusterq refuses a request for whole nodes (`--exclusive`, `--mem 0`) unless you say `--may-displace`, and notes when an ordinary job may do it. See [the guide](docs/guide.md#not-pushing-other-people-off-a-node).

**Stop jobs:** `clusterq cancel first`. **See all your runs:** `clusterq ls`.

## Learn more

- [The full guide](docs/guide.md): chains (run B after A), using several partitions, following jobs you submitted without clusterq, lab profiles, every command and option.
- [For cluster admins](docs/for_admins.md): what clusterq does on the login node and what it submits.
- Questions and problems: open an issue on this repository.

