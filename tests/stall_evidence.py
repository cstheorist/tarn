#!/usr/bin/env python3
"""What a process that stopped making progress is doing (#331): its
threads' states and CPU time over a second, the tail of its log and, when
gdb is installed, the stack of every thread and of every Tarantool fiber.

    stall_evidence.py PID [--log FILE] [--gdb-script PATH]

The fibers need Tarantool's gdb extension (tools/tarantool-gdb.py of its
source, which ci/install-tarantool.sh installs as
share/tarantool/tarantool-gdb.py beside the binary). Without it, or without
the right to attach (kernel.yama.ptrace_scope), the threads' stacks or
nothing are shown. Prints to stdout; never fails.
"""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import time

FIBERS = r"""python
import gdb
try:
    fibers = list(Cord().fibers())
except Exception as e:
    fibers = []
    gdb.write('no fibers: %s\n' % e)
for f in fibers:
    gdb.write('--- fiber %d "%s"\n' % (int(f['fid']), f['name'].string()))
    try:
        gdb.execute('tt-fiber %d' % int(f['fid']))
        gdb.execute('bt 30')
    except Exception as e:
        gdb.write('  (%s)\n' % e)
end
"""


def threads(pid):
    out = {}
    for task in sorted(Path(f"/proc/{pid}/task").iterdir(), key=lambda p: int(p.name)):
        try:
            stat = (task / "stat").read_text()
        except OSError:
            continue
        # comm may hold spaces and parentheses: fields start after the last ')'.
        comm = stat[stat.index("(") + 1:stat.rindex(")")]
        fields = stat[stat.rindex(")") + 2:].split()
        out[int(task.name)] = (comm, fields[0], int(fields[11]) + int(fields[12]))
    return out


def gdb_script(given):
    if given:
        return given
    if os.environ.get("TARANTOOL_GDB_PY"):
        return os.environ["TARANTOOL_GDB_PY"]
    tarantool = shutil.which(os.environ.get("TARANTOOL", "tarantool"))
    if tarantool:
        p = Path(tarantool).resolve().parent.parent / "share/tarantool/tarantool-gdb.py"
        if p.is_file():
            return str(p)
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("pid", type=int)
    ap.add_argument("--log")
    ap.add_argument("--gdb-script")
    args = ap.parse_args()
    pid = args.pid
    try:
        os.kill(pid, 0)
    except OSError as e:
        print(f"pid {pid}: not running ({e})")
        return
    try:
        first = threads(pid)
        time.sleep(1)
        second = threads(pid)
        tick = os.sysconf("SC_CLK_TCK")
        print(f"pid {pid}: threads (state, CPU seconds over the last second):")
        for tid, (comm, state, cpu) in second.items():
            busy = (cpu - first.get(tid, (None, None, cpu))[2]) / tick
            print(f"  {tid} {comm}: {state} {busy:.2f}")
    except OSError as e:
        print(f"pid {pid}: threads unavailable ({e})")
    if args.log:
        try:
            lines = Path(args.log).read_text(errors="replace").splitlines()[-20:]
            print(f"last lines of {args.log}:")
            for line in lines:
                print(f"  {line}")
        except OSError as e:
            print(f"{args.log}: {e}")
    gdb = shutil.which("gdb")
    if gdb is None and os.environ.get("GITHUB_ACTIONS") == "true" and shutil.which("sudo"):
        # (A CI runner: worth the half minute, on a failure only.)
        try:
            subprocess.run("sudo -n apt-get install -y -qq gdb > /dev/null 2>&1", shell=True,
                           stdin=subprocess.DEVNULL, timeout=300, check=False)
        except (OSError, subprocess.TimeoutExpired) as e:
            print(f"installing gdb: {e}")
        gdb = shutil.which("gdb")
    if gdb is None:
        print("gdb is not installed: no stacks")
        return
    cmd = [gdb, "-p", str(pid), "-batch", "-nx", "-ex", "set pagination off",
           "-ex", "thread apply all bt 30"]
    script = gdb_script(args.gdb_script)
    if script:
        fibers = Path(f"/tmp/stall-evidence-{os.getpid()}.gdb")
        fibers.write_text(FIBERS)
        cmd += ["-ex", f"source {script}", "-x", str(fibers)]
    else:
        print("Tarantool's gdb extension not found: thread stacks only")
    if os.geteuid() != 0 and shutil.which("sudo"):
        cmd = ["sudo", "-n"] + cmd
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=120, stdin=subprocess.DEVNULL)
        print(r.stdout)
        if r.returncode != 0:
            print(r.stderr[-2000:])
    except (OSError, subprocess.TimeoutExpired) as e:
        print(f"gdb: {e}")
    finally:
        if script:
            fibers.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
