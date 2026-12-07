"""
Runs the worker's real per-batch path (IntentIngestor.process_batch -> parse -> session state -> row building
-> MySqlIntentStore over mysql-connector) against a real MySQL, and reports the CPU time this process spent.

    python bench/run_worker_path.py --records 20000 --batch 2000 [--profile out.prof] [--write-mode safe|batch]

Needs BENCH_MYSQL_HOST (and _PORT/_USER/_PASSWORD). Creates and drops its own database.
"""

import argparse
import contextlib
import cProfile
import json
import os
import resource
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import mysql.connector  # noqa: E402

from bench.workload import encoded  # noqa: E402


class Msg:
    __slots__ = ("_t", "_p", "_o", "_v", "_ts")

    def __init__(self, topic, partition, offset, value, ts):
        self._t, self._p, self._o, self._v, self._ts = topic, partition, offset, value, ts

    def topic(self): return self._t
    def partition(self): return self._p
    def offset(self): return self._o
    def value(self): return self._v
    def key(self): return b"k"
    def error(self): return None
    def timestamp(self): return (1, self._ts)


class NoKafka:
    def commit(self, offsets=None, asynchronous=False): pass


class NoDlq:
    def produce(self, *a, on_delivery=None, **k):
        on_delivery(None, None)

    def flush(self, *_): return 0


def settings():
    return {"host": os.environ["BENCH_MYSQL_HOST"], "port": int(os.environ.get("BENCH_MYSQL_PORT", "3306")),
            "user": os.environ.get("BENCH_MYSQL_USER", "root"), "password": os.environ.get("BENCH_MYSQL_PASSWORD", "")}


def create_database():
    from pipeline.intent_events import (_ensure_behavioral_events_table, _ensure_click_events_table,
                                        _ensure_intent_sessions_table)
    from pipeline.intent_kafka_store import apply_migration

    name = f"intent_bench_{uuid.uuid4().hex[:8]}"
    admin = mysql.connector.connect(**settings())
    admin.cursor().execute(f"CREATE DATABASE {name} CHARACTER SET utf8mb4")
    admin.close()
    connection = mysql.connector.connect(database=name, **settings())
    cursor = connection.cursor(buffered=True)
    _ensure_behavioral_events_table(cursor, connection)
    _ensure_click_events_table(cursor, connection)
    _ensure_intent_sessions_table(cursor, connection)
    apply_migration(cursor, connection)
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for migration in ("003_event_utm_columns.sql", "004_session_first_utm.sql"):
        body = "\n".join(l for l in open(os.path.join(here, "migrations", migration)) if not l.strip().startswith("--"))
        for statement in (s.strip() for s in body.split(";") if s.strip()):
            try:
                cursor.execute(statement)
            except mysql.connector.Error:
                pass   # already present (the _ensure_* helpers may have added the column)
    connection.commit()
    connection.close()
    return name


def drop_database(name):
    assert name.startswith("intent_bench_")
    admin = mysql.connector.connect(**settings())
    admin.cursor().execute(f"DROP DATABASE {name}")
    admin.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=20000)
    parser.add_argument("--batch", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--write-mode", default="safe", choices=("safe", "batch"))
    parser.add_argument("--profile")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    from pipeline.intent_kafka_consumer import ConsumerConfig, IntentIngestor
    from pipeline.intent_kafka_db import BrandConnections

    records = [Msg(t, 0, i, v, 1_765_000_000_000 + i) for i, (t, v) in enumerate(encoded(args.records, args.seed))]
    name = create_database()

    @contextlib.contextmanager
    def factory(_brand_index=None):
        connection = mysql.connector.connect(database=name, **settings())
        try:
            yield connection
        finally:
            with contextlib.suppress(Exception):
                if connection.in_transaction:
                    connection.rollback()
            connection.close()

    db = BrandConnections(connection_factory=factory)
    config = ConsumerConfig(events_batch=args.batch, write_mode=args.write_mode)
    ingestor = IntentIngestor(lambda: None, NoDlq(), db, lambda brand: 1, config)
    ingestor.kafka = NoKafka()

    profiler = cProfile.Profile() if args.profile else None
    cpu0, wall0 = time.process_time(), time.perf_counter()
    if profiler:
        profiler.enable()
    for start in range(0, len(records), args.batch):
        assert ingestor.process_batch(records[start:start + args.batch]), "a batch did not fully commit"
    if profiler:
        profiler.disable()
        profiler.dump_stats(args.profile)
    cpu, wall = time.process_time() - cpu0, time.perf_counter() - wall0
    db.close()
    counts = {k: v for k, v in ingestor.stats.items() if k in ("applied", "duplicates", "atc_deduped", "sessions_closed", "records")}
    drop_database(name)
    from pipeline import native
    result = {"native": native.describe(), "records": args.records, "batch": args.batch, "write_mode": args.write_mode,
              "max_rss_mb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1), "cpu_s": round(cpu, 3),
              "wall_s": round(wall, 3), "cpu_us_per_record": round(cpu / args.records * 1e6, 1),
              "records_per_cpu_s": round(args.records / cpu), "counts": counts}
    print(json.dumps(result) if args.json else result)


if __name__ == "__main__":
    main()
