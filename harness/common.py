"""Shared helpers for the sharded replay of the Peng-Tang order-selection certificate.

The authors' verifier modules are imported from a checkout of their repository;
nothing from it is copied here. The cost model below only balances work across
shards and never affects a computed bound.
"""
import heapq
import sys
from pathlib import Path

ORDER = ("boundary", "atlas", "global")

# Seconds per unit of resolution (the scalar resolution for normalized_finite,
# res0 * res1 otherwise), from the authors' verification/engine_check.json timings.
COST_PER_UNIT = {
    "normalized_finite": 0.014 / 25,
    "normalized_dp": 0.032 / (50 * 8),
    "refined_dp": 0.385 / (400 * 32),
    "fasttight": 0.270 / (200 * 1000),
    "jointtight": 0.485 / (200 * 1000),
    "jointtime": 0.192 / (100 * 500),
}
OVERHEAD_SECONDS = 0.002


def load_package(package):
    """Import the authors' `interval_engine` and `verify` modules from <package>/certificate."""
    root = (Path(package) / "certificate").resolve()
    if not (root / "verify.py").is_file():
        raise SystemExit(f"{root} does not look like the certificate package")
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    import interval_engine
    import verify
    return root, interval_engine, verify


def method_of(V, kind, row):
    return V.call_spec(kind, row)[0]


def estimated_seconds(V, kind, row):
    res = row["resolution"]
    units = res if isinstance(res, int) else res[0] * res[1]
    return COST_PER_UNIT[method_of(V, kind, row)] * units + OVERHEAD_SECONDS


def select(V, root, covers, subset):
    """(cover, index) pairs in a subset, in cover order.

    Subsets: all | tight:N (largest stored endpoints) | kind:<cover> | method:<engine>
    """
    every = [(k, i) for k in ORDER for i in range(len(covers[k]))]
    if subset == "all":
        return every
    name, _, arg = subset.partition(":")
    if name == "kind" and arg in ORDER:
        return [(k, i) for k, i in every if k == arg]
    if name == "method" and arg in COST_PER_UNIT:
        return [(k, i) for k, i in every if method_of(V, k, covers[k][i]) == arg]
    if name == "tight" and arg.isdigit() and int(arg) > 0:
        stored = V.read_json(root / "results.json.xz")["values"]
        ranked = sorted(every, key=lambda ki: (-float.fromhex(stored[ki[0]][ki[1]]), ORDER.index(ki[0]), ki[1]))
        return sorted(ranked[: int(arg)], key=lambda ki: (ORDER.index(ki[0]), ki[1]))
    raise SystemExit(f"unknown subset {subset!r}; use all, tight:N, kind:<{'|'.join(ORDER)}> or method:<engine>")


def assign(V, covers, items, shards):
    """Deterministic longest-processing-time-first split of items into `shards` lists."""
    weighted = sorted(
        ((estimated_seconds(V, k, covers[k][i]), ORDER.index(k), i, k) for k, i in items),
        key=lambda t: (-t[0], t[1], t[2]),
    )
    heap = [(0.0, s) for s in range(shards)]
    parts = [[] for _ in range(shards)]
    for seconds, _, i, k in weighted:
        load, s = heapq.heappop(heap)
        parts[s].append((k, i))
        heapq.heappush(heap, (load + seconds, s))
    return parts
