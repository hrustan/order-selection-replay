#!/usr/bin/env python3
"""Evaluate one shard of the certificate's numerical regions with the authors' engines.

Writes <out>/journal.jsonl, one record per region in the authors' journal format
([cover, index, input sha256, upper endpoint as float.hex, seconds]), and
<out>/shard_report.json.
"""
import argparse
import concurrent.futures as cf
import itertools
import json
import multiprocessing as mp
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

import common


def batches(rows, budget=5.0, cap=64):
    """Group rows into batches of about `budget` estimated seconds, at most `cap` rows each."""
    batch, total = [], 0.0
    for kind, index, row, seconds in rows:
        if batch and (total + seconds > budget or len(batch) >= cap):
            yield batch
            batch, total = [], 0.0
        batch.append((kind, index, row))
        total += seconds
    if batch:
        yield batch


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--package", required=True, help="checkout of the authors' repository")
    parser.add_argument("--shard", type=int, required=True)
    parser.add_argument("--of", type=int, required=True, help="total number of shards (1-256)")
    parser.add_argument("--subset", default="all")
    parser.add_argument("--workers", type=int, default=0, help="worker processes (0 = all CPUs)")
    parser.add_argument("--cxx", default="g++")
    parser.add_argument("--out", required=True)
    parser.add_argument("--commit", default="unknown", help="package commit, recorded in the report")
    args = parser.parse_args()
    if not 0 <= args.shard < args.of <= 256:
        raise SystemExit("need 0 <= shard < of <= 256")
    workers = args.workers or os.cpu_count() or 1
    started = time.monotonic()

    root, E, V = common.load_package(args.package)
    files_checked = V.check_manifest(root)
    covers = V.read_covers(root)
    items = common.select(V, root, covers, args.subset)
    mine = common.assign(V, covers, items, args.of)[args.shard]
    rows = sorted(
        ((k, i, covers[k][i], common.estimated_seconds(V, k, covers[k][i])) for k, i in mine),
        key=lambda r: (-r[3], common.ORDER.index(r[0]), r[1]),
    )

    out = Path(args.out).resolve()
    if out == root or root in out.parents:
        raise SystemExit("output must be outside the package")
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        raise SystemExit("output directory must be empty")

    report = {
        "schema": "sharded_replay_shard_v1",
        "shard": args.shard, "of": args.of, "subset": args.subset,
        "package_commit": args.commit, "package_files_checked": files_checked,
        "regions_in_subset": len(items), "assigned": len(rows),
        "estimated_seconds": sum(r[3] for r in rows), "workers": workers,
        "compiler": subprocess.check_output([args.cxx, "--version"], text=True), "flags": E.FLAGS,
        "platform": {"system": platform.platform(), "machine": platform.machine(), "python": sys.version},
        "started_utc": E.now(), "status": "RUNNING",
    }
    E.save(out / "shard_report.json", report)
    journal_path = out / "journal.jsonl"
    done, worker_engines = 0, {}
    try:
        with journal_path.open("w") as journal:
            if rows:
                include = root / "source/guarded/robust_745"
                builds = [E.build(args.cxx, include / "certification_environment.cpp",
                                  out / "certification_environment.so", include, False, out)]
                for method in E.SOURCES:
                    source = out / (method + "_api.cpp")
                    source.write_text(E.wrapper(method))
                    builds.append(E.build(args.cxx, source, out / (method + ".so"), include,
                                          method in E.POTENTIAL, out))
                hashes = {m: E.sha(out / (m + ".so")) for m in [*E.SOURCES, "certification_environment"]}
                report.update(builds=builds, binary_sha256=hashes)
                E.save(out / "shard_report.json", report)
                work = iter(batches(rows))
                last = time.monotonic()
                with cf.ProcessPoolExecutor(workers, mp_context=mp.get_context("spawn"),
                                            initializer=V.initialize_worker,
                                            initargs=(str(root), str(out), hashes)) as pool:
                    pending = {pool.submit(V.run_batch, b) for b in itertools.islice(work, 2 * workers)}
                    while pending:
                        finished, pending = cf.wait(pending, return_when=cf.FIRST_COMPLETED)
                        for future in finished:
                            result = future.result()
                            worker_engines[str(result["pid"])] = result["engines"]
                            for record in result["records"]:
                                journal.write(json.dumps(record, separators=(",", ":")) + "\n")
                            done += len(result["records"])
                            batch = next(work, None)
                            if batch is not None:
                                pending.add(pool.submit(V.run_batch, batch))
                        if time.monotonic() - last >= 60:
                            journal.flush()
                            print(f"shard {args.shard}: {done}/{len(rows)} regions after "
                                  f"{time.monotonic() - started:.0f}s", flush=True)
                            last = time.monotonic()
    except BaseException as exc:
        report.update(status="FAILED", completed=done, error=repr(exc), elapsed_seconds=time.monotonic() - started)
        E.save(out / "shard_report.json", report)
        raise
    report.update(status="DONE" if done == len(rows) else "INCOMPLETE", completed=done,
                  worker_engines=worker_engines, finished_utc=E.now(),
                  elapsed_seconds=time.monotonic() - started, journal_sha256=E.sha(journal_path))
    E.save(out / "shard_report.json", report)
    print(json.dumps({k: report[k] for k in ("shard", "of", "subset", "assigned", "completed",
                                             "status", "elapsed_seconds")}))
    if report["status"] != "DONE":
        sys.exit(1)


if __name__ == "__main__":
    main()
