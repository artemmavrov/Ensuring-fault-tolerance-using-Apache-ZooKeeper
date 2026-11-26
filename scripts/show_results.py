import json
import sys
from pathlib import Path

mode = sys.argv[1]
if mode == "ensemble":
    for line in Path("logs/ensemble.txt").read_text(encoding="utf-8").splitlines():
        if line.startswith("zoo"):
            role = next((x for x in ("leader", "follower") if f"Mode: {x}" in line), "unknown")
            print(f"{line.split(':')[0]}: {role}")
        elif any(s in line for s in ("$ ", "two servers:", "one server:", "while client open:", "Created /ephemeral-demo", "after client quit:")):
            print(line)
else:
    directory = Path("logs") / mode
    print(f"mode: {mode}")
    for name in ("primary", "backup"):
        for line in (directory / f"{name}.log").read_text(encoding="utf-8").splitlines():
            if any(s in line for s in ("LEADER epoch", "CHECKPOINT split=0", "RESTORED split=0", "RESULT pairs", "WROTE RESULT", "BadVersionError")):
                print(line)
    for line in (directory / "summary.txt").read_text(encoding="utf-8").splitlines():
        if line.startswith("pointer="):
            pointer = json.loads(line.removeprefix("pointer="))
            print(f"pointer: writer={pointer['writer']} epoch={pointer['epoch']}")
            print(f"key={pointer['key']}")
        else:
            print(line)
