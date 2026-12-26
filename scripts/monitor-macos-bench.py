#!/usr/bin/env python3
"""Run the local campaign awake, with a separate resource and exit-status log."""

import datetime
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import time


MIN_DISK_BYTES = 8 * 1024**3
MAX_SWAP_GROWTH_MIB = 4096
SAMPLE_SECS = 15


def read(*args):
    try:
        return subprocess.check_output(args, text=True, timeout=5, stderr=subprocess.STDOUT).strip()
    except (OSError, subprocess.SubprocessError) as error:
        return f"unavailable: {error}"


def stop(process):
    if process.poll() is not None:
        return
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def main():
    if os.uname().sysname != "Darwin":
        raise SystemExit("This monitor is for the native macOS profile.")
    root = Path(__file__).resolve().parent.parent
    os.chdir(root)
    results = root / "bench-results"
    results.mkdir(exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix="macos-monitor-", dir=results))
    print(f"Resource monitor artifacts: {out}", flush=True)
    target = Path(os.environ.get("CARGO_TARGET_DIR") or "target")
    target.mkdir(parents=True, exist_ok=True)
    process = None
    swap_initial = None
    degraded_samples = 0
    status = 1
    try:
        with (out / "resources.jsonl").open("w", buffering=1) as resources, (out / "campaign.log").open("w") as log:
            while process is None or process.poll() is None:
                pressure = read("sysctl", "-n", "kern.memorystatus_vm_pressure_level")
                memory = read("memory_pressure", "-Q")
                swap = read("sysctl", "-n", "vm.swapusage")
                thermal = read("pmset", "-g", "therm")
                disks = {str(path): shutil.disk_usage(path).free for path in (results, target)}
                resources.write(json.dumps({
                    "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    "free_disk_bytes": disks, "vm_pressure_level": pressure,
                    "memory_pressure": memory, "swap": swap, "thermal": thermal,
                }) + "\n")
                reason = None
                if min(disks.values()) < MIN_DISK_BYTES:
                    reason = "less than 8 GiB free on a benchmark volume"
                elif not pressure.isdecimal() or int(pressure) >= 4:
                    reason = f"critical or unavailable VM pressure level: {pressure}"
                match = re.search(r"\bused\s*=\s*([\d.]+)([MG])\b", swap)
                if match:
                    swap_used = float(match[1]) * (1024 if match[2] == "G" else 1)
                    if swap_initial is None:
                        swap_initial = swap_used
                    elif swap_used - swap_initial >= MAX_SWAP_GROWTH_MIB:
                        reason = "swap usage grew by at least 4 GiB"
                limits = re.findall(r"CPU_(?:Speed|Scheduler)_Limit\s*=\s*(\d+)", thermal)
                degraded = int(pressure) > 1 if pressure.isdecimal() else True
                degraded |= any(int(limit) < 100 for limit in limits)
                degraded_samples = degraded_samples + 1 if degraded else 0
                if degraded_samples >= 2:
                    reason = "sustained warning-level memory pressure or reported CPU throttling"
                if reason:
                    log.write(f"Resource safety stop: {reason}\n")
                    log.flush()
                    break
                if process is None:
                    process = subprocess.Popen(
                        ["caffeinate", "-i", "./scripts/run-bench-campaign.sh", "macos-local"],
                        stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                        start_new_session=True,
                    )
                try:
                    status = process.wait(timeout=SAMPLE_SECS)
                    break
                except subprocess.TimeoutExpired:
                    pass
    finally:
        if process is not None:
            stop(process)
        (out / "exit-status").write_text(f"{status}\n")
    return status


def interrupt(_signal, _frame):
    # Route an operator stop through finally, including when detached.
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
