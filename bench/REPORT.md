# intent-kafka-worker: Rust hot paths, performance report

Date: 2026-12-07. Raw numbers: [`bench/results.json`](results.json). Reproduce: see the end of this file.

## Summary

The CPU-bound, pure-computation steps of `workers/intent_kafka_worker.py` now run in Rust (`native/`, a PyO3
extension loaded by `pipeline/native.py`). Python still owns everything with side effects (transactions, offsets,
DLQ, retries), and each Rust function returns exactly what the Python function returns, or hands the input back to
Python. `INTENT_NATIVE=off` restores the pure-Python path.

| Measure (CPU time per Kafka record, median of 3 runs) | Python | Rust | Change |
|---|---:|---:|---:|
| End to end, `INTENT_WRITE_MODE=batch` | 162.6 µs | 116.2 µs | **−28.5 % CPU** (−12.8 % wall time) |
| End to end, `INTENT_WRITE_MODE=safe` (production today) | 1455.2 µs | 1496.8 µs | **no measurable change** (+2.9 %, inside the ±9 % run-to-run noise) |
| Production today → `batch` + Rust | 1455.2 µs | 116.2 µs | **−92.0 % CPU** |

**What this means for production.** The worker runs in `safe` mode, which issues about 6 SQL statements per event
(119,097 statements for 20,000 events in this benchmark). The steps that moved to Rust cost about 70 µs of its
1,455 µs per event; the other ~95 % is per-statement work in and around the MySQL driver, which no language change in
this process removes, so the Rust code alone does not measurably lower its CPU. The repository's existing `batch` write mode (multi-row statements, already implemented and tested, with an
automatic fallback to `safe` for any batch it cannot handle) cuts CPU per event by 89 %. On top of that, the Rust
steps cut another 28.5 %. **Both together use 92 % less CPU per event than production does today**, which matters
because this container is capped at `cpus: 0.75`.

Switching to `batch` is a configuration change (`INTENT_WRITE_MODE=batch` in the worker's `.env`), not part of this
branch. It deserves its own rollout: try it on one brand first with `INTENT_FAST_PATH_BRANDS=<brand>`.

## Per step (the code that moved to Rust)

CPU time per call on the same 20,000 production-shaped records, best of 5 rounds:

| Step | Python | Rust | CPU reduction | Speed-up |
|---|---:|---:|---:|---:|
| `parse_record`: decode the Kafka record JSON and check the contract | 17.38 µs | 11.26 µs | 35.2 % | 1.54× |
| `_event_row`: build the behavioral_events / click_events row and its stored JSON | 25.24 µs | 4.35 µs | 82.8 % | 5.80× |
| `extract_utm`: utm_* parameters of the page URL | 12.78 µs | 1.36 µs | 89.3 % | 9.39× |
| `seq_entry`: the cursor's step for an event (its UTM lookup is the Rust part) | 13.76 µs | 1.83 µs | 86.7 % | 7.54× |
| `bulk_chunks` + `_flatten`: split and flatten one 2,000-row insert (batch mode) | 8082 µs | 1980 µs | 75.5 % | 4.08× |

`parse_record` gains least: most of its cost is building the Python dicts (`raw`, `click`, `signals`) that the rest of
the pipeline reads, and those have to be Python objects whichever language builds them.

## Correctness

* **Same results, by construction.** Each Rust function either returns the Python function's exact result or
  returns `None`, and the caller then runs the original Python code. A record Rust does not fully understand (a
  timestamp form it does not parse itself, a URL with non-ASCII characters, an exotic JSON number...) is therefore
  handled by Python, exactly as before. On production-shaped traffic Rust handles 100 % of records, rows and URLs.
* **`tests/test_native_equivalence.py`** runs every input through both paths and requires identical `repr()`s
  (which tells `1` from `1.0` and `''` from `None`): production-shaped records plus a seeded fuzzer of malformed and
  edge-case records (unicode whitespace, over-long ids, wrong types, 21 timestamp forms, 27 URL forms, big ints,
  NaN, BOMs, broken UTF-8, duplicate keys, lone surrogates), 9,000 floats chosen to stress shortest-digit formatting,
  and the bulk helpers. An additional 70,540 fuzz cases on three other seeds: 0 mismatches.
* The fuzzer caught one real divergence during development: for some floats that need 17 significant digits, Rust's
  formatter and CPython's `float.__repr__` pick different (equally short) digit strings, which would have changed the
  JSON stored in `raw_payload`. The encoder now asks Python for each float's spelling.
* **Test suite:** 552 passed / 45 skipped, with the Rust path on and off. With a real MySQL 8.0
  (`INTENT_TEST_MYSQL_HOST`): 577 passed, 2 failed, both on and off. The same 2 tests
  (`test_duplicate_insert_reports_zero_rows_and_new_insert_reports_one`,
  `test_unread_result_regression_every_select_is_consumed_even_on_an_unbuffered_cursor`) also fail on untouched
  `master` against the same database, so they are not caused by this change.
* End-to-end runs applied the same counts with and without Rust (20,000 applied, 714 sessions closed).

## Workload

`bench/workload.py` generates deterministic, production-shaped traffic. Its shape comes from statistics of 4,000
records sampled from the production topics on 2026-12-07 (only aggregates were collected, no record content):

| | Production sample | Benchmark |
|---|---|---|
| Event mix | page_viewed 27 %, click 27 %, checkout_started 25 %, product_viewed 19 %, scroll_depth 3 % | same, plus 2 % add-to-cart |
| Record size (median) | events 1,252 B, clicks 2,255 B | events 1,098 B, clicks 2,062 B |
| URLs with utm_ parameters | 75.5 % | 75 % |
| URL length (median) | 188 chars | similar (long fbclid / campaign parameters) |

Visitors produce bursts of events seconds apart; 4 % of gaps exceed the 30-minute session timeout, so sessions close
during the run as they do in production.

## Method and environment

* **Machine:** this local machine. AMD Ryzen 5 4600H (6 cores), 11 GiB RAM, WSL2 (kernel 6.18), Docker 29.10. The
  benchmark container was limited to 2 CPUs (`--cpus=2`), like the production host.
* **Runtime:** `python:3.11-slim` (Python 3.11.18), the base of the production image; mysql-connector-python 26.10
  with its C extension (as in production); Rust 1.100.1, PyO3 0.23, release build with LTO.
* **Database:** MySQL 8.0.46 in a local container (the production databases were not used). The schema is created by
  the pipeline's own `_ensure_*` helpers plus migrations 001, 003 and 004.
* **End to end** (`bench/run_worker_path.py`): 20,000 records in batches of 2,000 through
  `IntentIngestor.process_batch`, the worker's real per-batch path (parse, session state, rows,
  `MySqlIntentStore` over mysql-connector, transactions). Kafka and the DLQ are stubbed, since they are not part of
  per-record CPU. CPU is `time.process_time()` of the worker process; MySQL's own CPU is not included. Each
  configuration runs in a fresh process, 3 times, and the median is reported. Peak memory was 165 MB in every
  configuration.
* **Per step** (`bench/compare.py`): each function on the same inputs, `INTENT_NATIVE` toggled in process, best of
  5 rounds.

### Caveats

* `safe` mode is dominated by round trips to MySQL. Against a remote database (RDS in production) its wall time is
  higher than here and its CPU share even more driver-bound, so the "no change" result for `safe` holds a fortiori.
  The `batch` figures exclude network latency for the same reason.
* WSL2 and Docker add some noise: `safe` runs varied by about ±9 %, `batch` runs by about ±2 %.

## Reproduce

```bash
docker network create intentbench
docker run -d --name intent-bench-mysql --network intentbench -e MYSQL_ROOT_PASSWORD=bench mysql:8.0
# an image with Python 3.11, Rust and maturin, with the repo mounted at /app:
cd native && maturin build --release -o dist && pip install dist/*.whl && cd ..
BENCH_MYSQL_HOST=intent-bench-mysql BENCH_MYSQL_PASSWORD=bench python bench/compare.py --repeats 3 --out bench/results.json
python -m pytest tests/test_native_equivalence.py
```
