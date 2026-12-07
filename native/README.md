# intent_native

Rust (PyO3) versions of the intent Kafka worker's CPU-bound steps. The Python code stays the reference: every
function here returns exactly what its Python counterpart returns, or `None` to hand the input back to Python.

| Rust function | Replaces (Python) | Used by |
|---|---|---|
| `parse_payload` | `intent_kafka_contract.parse_record` (JSON decode + contract checks) | every record |
| `event_row` | `intent_kafka_writer._event_row` (`to_doc` + `_extract_*_event_row`, incl. the stored JSON) | every new event |
| `extract_utm` | `utm.extract_utm` (`urlsplit` + `parse_qsl`) | every row and cursor step |
| `chunk_ends`, `flatten` | `intent_kafka_store.bulk_chunks`, `_flatten` | batch write mode |

Wiring and the on/off switch (`INTENT_NATIVE=off`) are in `pipeline/native.py`. Equivalence with Python is checked by
`tests/test_native_equivalence.py` (production-shaped traffic plus a fuzzer of malformed and edge-case records).

## Build

The Docker images build it (multi-stage, see `Dockerfile.intent-scoring-worker`). Locally, with Python 3.11:

```bash
pip install maturin
cd native && maturin build --release -o dist && pip install dist/*.whl
cargo test --release --no-default-features   # Rust unit tests (links libpython)
```

Without the module installed everything runs in pure Python, unchanged.

## Benchmarks

`bench/compare.py` (see `bench/REPORT.md`).
