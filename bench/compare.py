"""
Python vs Rust (intent_native) for the intent Kafka worker, on production-shaped traffic (bench/workload.py).

    python bench/compare.py --out bench/results.json        # needs BENCH_MYSQL_HOST for the end-to-end part

1. Per step, in process: the CPU time of each step the extension replaces, Python vs Rust, on the same records.
2. End to end: the worker's real per-batch path (bench/run_worker_path.py) against MySQL, INTENT_NATIVE off vs on,
   in both write modes. Each configuration runs in a fresh process, `--repeats` times; the median is reported.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bench.workload import encoded  # noqa: E402
from pipeline import native  # noqa: E402
from pipeline import intent_kafka_store as store  # noqa: E402
from pipeline.intent_kafka_contract import parse_record  # noqa: E402
from pipeline.intent_kafka_writer import _event_row  # noqa: E402
from pipeline.intent_session_state import seq_entry  # noqa: E402
from pipeline.utm import extract_utm  # noqa: E402


def cpu_us_per_item(fn, items, rounds):
    best = float("inf")
    for _ in range(rounds):
        start = time.process_time()
        for item in items:
            fn(item)
        best = min(best, time.process_time() - start)
    return best / len(items) * 1e6


def steps(records, rounds):
    values = [v for _, v in encoded(records, seed=1)]
    native.ENABLED = False
    messages = [parse_record(v) for v in values]
    rows = [_event_row(m, "5b0e0d4c-6f43-4b8f-9a55-2f8f0b6a1c11", m.identity) for m in messages]
    event_rows = [r for kind, r in rows if kind == "event"]
    chunks_in = [event_rows[i:i + 2000] for i in range(0, len(event_rows), 2000)]

    def bulk(part):
        for chunk in store.bulk_chunks(part):
            store._flatten(chunk)

    cases = {
        "parse_record (decode + validate)": (parse_record, values),
        "_event_row (row tuple + stored JSON)": (lambda m: _event_row(m, "5b0e0d4c-6f43-4b8f-9a55-2f8f0b6a1c11", m.identity), messages),
        "extract_utm": (extract_utm, [m.url for m in messages]),
        "seq_entry (cursor step)": (seq_entry, messages),
        "bulk_chunks + _flatten (per 2000-row batch)": (bulk, chunks_in),
    }
    out = {}
    for name, (fn, items) in cases.items():
        native.ENABLED = False
        py = cpu_us_per_item(fn, items, rounds)
        native.ENABLED = True
        rs = cpu_us_per_item(fn, items, rounds)
        out[name] = {"python_us": round(py, 2), "rust_us": round(rs, 2), "reduction_pct": round((1 - rs / py) * 100, 1),
                     "speedup_x": round(py / rs, 2)}
    native.ENABLED = native.lib is not None
    return out


def end_to_end(records, batch, repeats):
    here = os.path.dirname(os.path.abspath(__file__))
    out = {}
    for mode in ("safe", "batch"):
        for label, flag in (("python", "off"), ("rust", "on")):
            runs = []
            for _ in range(repeats):
                proc = subprocess.run(
                    [sys.executable, os.path.join(here, "run_worker_path.py"), "--records", str(records), "--batch", str(batch),
                     "--write-mode", mode, "--json"],
                    env={**os.environ, "INTENT_NATIVE": flag}, capture_output=True, text=True, check=True)
                runs.append(json.loads([l for l in proc.stdout.splitlines() if l.startswith("{")][-1]))
            out[f"{mode}/{label}"] = {
                "native": runs[0]["native"],
                "cpu_us_per_record": statistics.median(r["cpu_us_per_record"] for r in runs),
                "cpu_s": statistics.median(r["cpu_s"] for r in runs),
                "wall_s": statistics.median(r["wall_s"] for r in runs),
                "max_rss_mb": statistics.median(r["max_rss_mb"] for r in runs),
                "runs_cpu_us_per_record": [r["cpu_us_per_record"] for r in runs],
                "counts": runs[0]["counts"],
            }
        py, rs = out[f"{mode}/python"], out[f"{mode}/rust"]
        out[f"{mode}/change"] = {
            "cpu_reduction_pct": round((1 - rs["cpu_us_per_record"] / py["cpu_us_per_record"]) * 100, 1),
            "wall_reduction_pct": round((1 - rs["wall_s"] / py["wall_s"]) * 100, 1),
            "same_counts": py["counts"] == rs["counts"],
        }
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--step-records", type=int, default=20000)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--e2e-records", type=int, default=20000)
    parser.add_argument("--batch", type=int, default=2000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--out")
    args = parser.parse_args()
    if native.lib is None:
        sys.exit("intent_native is not installed: build native/ first (see native/README.md)")
    result = {"python": sys.version.split()[0], "cpus": os.cpu_count(), "steps": steps(args.step_records, args.rounds)}
    if os.environ.get("BENCH_MYSQL_HOST"):
        result["end_to_end"] = end_to_end(args.e2e_records, args.batch, args.repeats)
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        with open(args.out, "w") as handle:
            handle.write(text + "\n")


if __name__ == "__main__":
    main()
