#!/usr/bin/env python3
"""Combine shard journals and apply the authors' own final checks.

Re-runs the authors' manifest, kernel and cover-geometry checks, verifies that every
region in the subset came back exactly once with matching inputs and a canonical
endpoint below the certificate threshold, and counts endpoints that match the stored
ones bit for bit. For a complete run (subset "all") it ends with the authors' strict
final inequality (`verify.assemble`) over all freshly computed endpoints.
"""
import argparse
import json
import math
import time
from fractions import Fraction
from pathlib import Path

import common


def merge(args, out):
    started = time.monotonic()
    root, E, V = common.load_package(args.package)
    files_checked = V.check_manifest(root)
    covers = V.read_covers(root)
    kernel = V.verify_kernel(root)
    V.check_geometry(covers)
    expected = common.select(V, root, covers, args.subset)
    wanted = set(expected)

    values = {k: [None] * len(covers[k]) for k in common.ORDER}
    shards = []
    for report_path in sorted(Path(args.shards_dir).glob("*/shard_report.json")):
        rep = json.loads(report_path.read_text())
        name = report_path.parent.name
        E.require(rep.get("schema") == "sharded_replay_shard_v1", f"{name}: unknown report schema")
        E.require(rep["of"] == args.of and rep["subset"] == args.subset, f"{name}: belongs to a different run")
        E.require(rep["status"] == "DONE", f"{name}: shard status {rep['status']}")
        journal = report_path.parent / "journal.jsonl"
        E.require(E.sha(journal) == rep["journal_sha256"], f"{name}: journal hash mismatch")
        count = 0
        with journal.open() as stream:
            for line in stream:
                kind, i, digest, encoded, _seconds = json.loads(line)
                E.require((kind, i) in wanted, f"unexpected region {kind} #{i}")
                E.require(values[kind][i] is None, f"duplicate region {kind} #{i}")
                E.require(digest == E.canonical_hash(covers[kind][i]), f"input mismatch for {kind} #{i}")
                x = float.fromhex(encoded)
                E.require(math.isfinite(x) and x.hex() == encoded and 0 <= Fraction(x) < E.UNIFORM,
                          f"endpoint for {kind} #{i} does not clear the certificate threshold")
                values[kind][i] = encoded
                count += 1
        E.require(count == rep["completed"] == rep["assigned"], f"{name}: journal has {count} records")
        shards.append(rep)
    E.require(sorted(r["shard"] for r in shards) == list(range(args.of)), "missing or duplicate shards")
    missing = [ki for ki in expected if values[ki[0]][ki[1]] is None]
    E.require(not missing, f"{len(missing)} regions missing, e.g. {missing[:3]}")

    stored = V.read_json(root / "results.json.xz")["values"]
    per_cover, largest = {}, None
    for k in common.ORDER:
        mine = [i for kk, i in expected if kk == k]
        per_cover[k] = {"computed": len(mine),
                        "bit_identical_to_stored": sum(values[k][i] == stored[k][i] for i in mine)}
        for i in mine:
            v = Fraction(float.fromhex(values[k][i]))
            if largest is None or v > largest[0]:
                largest = (v, k, i)

    summary = None
    status = "PASS_PARTIAL_SHARDED_REPLAY"
    if args.subset == "all":
        summary = V.assemble(covers, values)
        status = "PASS_COMPLETE_SHARDED_NUMERICAL_REPLAY"
        V.write_results(out / "results.json.xz", V.identities(root), values)

    seconds = [r["elapsed_seconds"] for r in shards]
    return {
        "schema": "sharded_replay_merge_v1", "status": status, "subset": args.subset,
        "package_commit": args.commit, "package_files_checked": files_checked,
        "shards": args.of, "regions": len(expected), "per_cover": per_cover,
        "largest_endpoint": None if largest is None else {
            "cover": largest[1], "index": largest[2], "upper_exact": str(largest[0]),
            "one_minus_upper": float(1 - largest[0])},
        "summary": summary, "kernel": kernel, "geometry_checked": True,
        "compilers": sorted({r["compiler"].splitlines()[0] for r in shards}),
        "identical_binaries_across_shards": len({json.dumps(r.get("binary_sha256"), sort_keys=True)
                                                 for r in shards if r.get("binary_sha256")}) <= 1,
        "platforms": sorted({f"{r['platform']['system']} ({r['platform']['machine']})" for r in shards}),
        "shard_seconds": {"total": sum(seconds), "longest": max(seconds) if seconds else 0},
        "merge_seconds": time.monotonic() - started,
    }


def markdown(report):
    lines = [f"## {report['status']}", "",
             f"- Package: `{report['package_commit'][:12]}` of ahqspxy/order-selection-certificate",
             f"- Subset: `{report['subset']}`: {report['regions']:,} regions across {report['shards']} shards",
             f"- Platform: {'; '.join(report['platforms'])}",
             f"- Compiler: {'; '.join(report['compilers'])}"]
    if report["largest_endpoint"]:
        big = report["largest_endpoint"]
        lines.append(f"- Largest endpoint: {big['cover']} #{big['index']}, U = 1 − {big['one_minus_upper']:.4e}")
    s = report["shard_seconds"]
    lines += [f"- Shard compute: {s['total'] / 3600:.1f} h in total; longest shard {s['longest'] / 60:.0f} min", "",
              "| Cover | Regions | Bit-identical to stored |", "|---|---:|---:|"]
    lines += [f"| {k} | {v['computed']:,} | {v['bit_identical_to_stored']:,} |"
              for k, v in report["per_cover"].items() if v["computed"]]
    if report["summary"]:
        lines += ["", "Final strict inequality (the authors' `assemble`): maximum "
                  f"`{report['summary']['maximum_upper_exact']}`, margin to one "
                  f"`{report['summary']['margin_to_one_exact']}`."]
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--package", required=True)
    parser.add_argument("--shards-dir", required=True)
    parser.add_argument("--of", type=int, required=True)
    parser.add_argument("--subset", default="all")
    parser.add_argument("--out", required=True)
    parser.add_argument("--commit", default="unknown")
    args = parser.parse_args()
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    try:
        report = merge(args, out)
    except BaseException as exc:
        (out / "summary.md").write_text(f"## FAILED\n\n`{exc!r}`\n")
        raise
    (out / "merge_report.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    (out / "summary.md").write_text(markdown(report))
    print(markdown(report))


if __name__ == "__main__":
    main()
