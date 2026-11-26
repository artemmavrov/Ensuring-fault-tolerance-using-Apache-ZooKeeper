import argparse
import json
import logging
import os
import time
from collections import Counter
from pathlib import Path

from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError

from hhlake import config, mapreduce, storage
from hhlake.mr_skills import stack_mapper

ROOT = "/lab4"


def log(message):
    print(f"{time.time():.3f} {message}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("name")
    parser.add_argument("--fencing", action="store_true", default=os.getenv("FENCING") == "1")
    args = parser.parse_args()
    logging.basicConfig(level=logging.ERROR)
    zk = KazooClient(hosts="127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183", timeout=10)
    zk.start(timeout=20)
    log(f"{args.name} session={zk.client_state} requested_timeout_ms=10000")
    lock = zk.Lock(f"{ROOT}/election", args.name)
    lock.acquire()
    _, epoch_stat = zk.get(f"{ROOT}/epoch")
    epoch_stat = zk.set(f"{ROOT}/epoch", args.name.encode(), version=epoch_stat.version)
    epoch = epoch_stat.version
    _, pointer_stat = zk.get(f"{ROOT}/result")
    expected = pointer_stat.version
    log(f"{args.name} LEADER epoch={epoch} expected_pointer_version={expected}")
    directory = Path("state/checkpoints")
    directory.mkdir(parents=True, exist_ok=True)
    size = storage.object_size(config.BUCKET, config.RAW_KEY)
    splits = mapreduce.plan_splits(size, 8 * 1024 * 1024)
    counts = Counter()
    for split in splits:
        path = directory / f"split-{split.index}.json"
        if path.exists():
            rows = json.loads(path.read_text(encoding="utf-8"))
            log(f"{args.name} RESTORED split={split.index}")
        else:
            out = mapreduce.map_task(stack_mapper, config.BUCKET, config.RAW_KEY, size, split, 1, True, False, False)
            rows = [[list(k), v] for k, v in out.partitions[0].items() if len(k) == 2 and k[0] != "#skills"]
            temp = path.with_suffix(f".{args.name}.tmp")
            temp.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
            os.replace(temp, path)
            log(f"{args.name} CHECKPOINT split={split.index}")
            time.sleep(1)
        counts.update({tuple(k): v for k, v in rows})
    baseline = {(r['skill_1'], r['skill_2']): int(r['vacancies']) for r in storage.get_csv('results/mapreduce/pairs.csv')}
    differences = sum(counts.get(k) != baseline.get(k) for k in counts.keys() | baseline.keys())
    log(f"{args.name} RESULT pairs={len(counts)} occurrences={sum(counts.values())} differences={differences}")
    if differences:
        raise RuntimeError("Result differs from lab 3")
    run_id = os.environ["LAB4_RUN_ID"]
    result_key = f"results/lab4/{run_id}/{args.name}.csv"
    storage.put_csv(result_key, ["skill_1", "skill_2", "vacancies"],
                    [(*pair, value) for pair, value in sorted(counts.items())])
    saved = {(r["skill_1"], r["skill_2"]): int(r["vacancies"]) for r in storage.get_csv(result_key)}
    if saved != baseline:
        raise RuntimeError("Stored result differs from lab 3")
    log(f"{args.name} STORED key={result_key} differences=0")
    payload = json.dumps({"writer": args.name, "epoch": epoch, "key": result_key}).encode()
    try:
        if args.fencing:
            transaction = zk.transaction()
            transaction.check(f"{ROOT}/epoch", version=epoch)
            transaction.set_data(f"{ROOT}/result", payload, version=expected)
            outcomes = transaction.commit()
            for outcome in outcomes:
                if isinstance(outcome, Exception):
                    if isinstance(outcome, BadVersionError):
                        raise outcome
                    continue
            if any(isinstance(outcome, Exception) for outcome in outcomes):
                raise RuntimeError(f"Publication transaction failed: {outcomes}")
            stat = outcomes[-1]
        else:
            stat = zk.set(f"{ROOT}/result", payload, version=-1)
        log(f"{args.name} WROTE RESULT pointer_version={stat.version}")
    except BadVersionError:
        log(f"{args.name} BadVersionError stale write rejected epoch={epoch} expected_version={expected}")
    zk.stop()
    zk.close()


if __name__ == "__main__":
    main()
