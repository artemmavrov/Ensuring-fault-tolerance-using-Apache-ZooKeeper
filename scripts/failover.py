import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import psutil
from kazoo.client import KazooClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from hhlake import config, storage


def wait_for(path, marker, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists() and marker in path.read_text(encoding="utf-8"):
            return
        time.sleep(0.05)
    raise TimeoutError(f"{marker} not found in {path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fencing", action="store_true", default=os.getenv("FENCING") == "1")
    args = parser.parse_args()
    mode = "fenced" if args.fencing else "unfenced"
    logs = Path("logs") / mode
    logs.mkdir(parents=True, exist_ok=True)
    shutil.rmtree("state", ignore_errors=True)
    zk = KazooClient(hosts="127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183", timeout=10)
    zk.start()
    if zk.exists("/lab4"):
        zk.delete("/lab4", recursive=True)
    zk.ensure_path("/lab4/election")
    zk.create("/lab4/epoch", b"initial")
    zk.create("/lab4/result", b"empty")
    flag = ["--fencing"] if args.fencing else []
    environment = os.environ.copy()
    environment["LAB4_RUN_ID"] = uuid.uuid4().hex
    processes = []
    handles = []
    try:
        for name in ("primary", "backup"):
            handle = (logs / f"{name}.log").open("w", encoding="utf-8")
            handles.append(handle)
            p = subprocess.Popen([sys.executable, "-u", "coordinator.py", name, *flag], stdout=handle, stderr=subprocess.STDOUT, env=environment)
            processes.append(p)
            if name == "primary":
                wait_for(logs / "primary.log", "CHECKPOINT split=0")
        wait_for(logs / "backup.log", "requested_timeout_ms=")
        stopped = time.time()
        suspended = psutil.Process(processes[0].pid).children(recursive=True) + [psutil.Process(processes[0].pid)]
        for process in suspended:
            process.suspend()
        wait_for(logs / "backup.log", "LEADER epoch=", 45)
        leader_line = next(line for line in (logs / "backup.log").read_text(encoding="utf-8").splitlines() if "LEADER epoch=" in line)
        delay = float(leader_line.split()[0]) - stopped
        wait_for(logs / "backup.log", "WROTE RESULT", 90)
        remaining = 40 - (time.time() - stopped)
        if remaining > 0:
            time.sleep(remaining)
        for process in reversed(suspended):
            process.resume()
        for p in processes:
            if p.wait(timeout=90) != 0:
                raise RuntimeError(f"coordinator exited with {p.returncode}")
        data, stat = zk.get("/lab4/result")
        result_key = json.loads(data)["key"]
        result_bytes = storage.client().get_object(Bucket=config.BUCKET, Key=result_key)["Body"].read()
        (logs / "result.csv").write_bytes(result_bytes)
        summary = f"mode={mode}\npause_timestamp={stopped:.3f}\nfailover_seconds={delay:.3f}\npause_seconds=40\npointer_version={stat.version}\npointer={data.decode()}\n"
        (logs / "summary.txt").write_text(summary, encoding="utf-8")
        print(summary)
    finally:
        for p in processes:
            if p.poll() is None:
                try:
                    psutil.Process(p.pid).resume()
                    p.kill()
                except psutil.Error:
                    pass
        for h in handles:
            h.close()
        zk.stop()
        zk.close()


if __name__ == "__main__":
    main()
