"""
The Rust extension (pipeline/native.py) must never change a result: for every input, the native path returns exactly
what the Python implementation returns (same values, same types, same exception and message).

Two kinds of input: production-shaped traffic (bench/workload.py) and a seeded fuzzer that mutates it into every
unusual form the contract has to survive (unicode whitespace, over-long ids, wrong types, odd timestamps, odd URLs,
extreme numbers, broken JSON...). Results are compared through repr(), which tells 1 from 1.0 and '' from None.

Skipped when the extension is not built (a plain checkout); the Docker image always builds it.
"""

import json
import random

import pytest

from pipeline import native

pytestmark = pytest.mark.skipif(not native.ENABLED, reason="intent_native is not built")

from bench.workload import generate  # noqa: E402
from pipeline import intent_kafka_store as store  # noqa: E402
from pipeline.intent_kafka_contract import InvalidMessage, parse_record  # noqa: E402
from pipeline.intent_kafka_writer import _event_row  # noqa: E402
from pipeline.utm import extract_utm  # noqa: E402

SEED_CASES = 6000


def both(monkeypatch, fn, *args):
    """(native outcome, python outcome) of fn(*args); an outcome is repr(result) or the exception type and text."""
    def run():
        try:
            return repr(fn(*args))
        except Exception as exc:   # the exception is part of the contract
            return f"raised {type(exc).__name__}: {exc}"

    monkeypatch.setattr(native, "ENABLED", True)
    fast = run()
    monkeypatch.setattr(native, "ENABLED", False)
    slow = run()
    monkeypatch.setattr(native, "ENABLED", True)
    return fast, slow


# ---------------- inputs ----------------

WEIRD_TEXT = ["", " ", " ", "　x　", "\x1cid\x1f", "​zero", "tab\tin", "line\nbreak", "emoji 😀",
              "é", " ", "x" * 100, "y" * 101, "é" * 100, "é" * 101, "  padded  ", "null", "0", "\\", '"q"']
WEIRD_VALUES = [None, 0, 1, -1, 1.5, -0.0, 1e16, 1e-7, 123456789012345678901234567890, True, False, [], {}, [1, "a"],
                {"k": "v"}, "12", " 12 ", "1_000", "inf", "nan", "1e400", "abc", ""]
WEIRD_TIMES = ["2026-12-07T10:30:00.000Z", "2026-12-07T10:30:00Z", "2026-12-07T10:30:00.123456Z",
               "2026-12-07T10:30:00.1234567Z", "2026-12-07T10:30:00.1Z", "2026-12-07 10:30:00.000Z", "2026-12-07Z",
               "2026-12-07T10:30Z", "2026-02-29T00:00:00Z", "2024-02-29T00:00:00.000Z", "2026-13-01T00:00:00Z",
               "2026-12-07T24:00:00Z", "2026-12-07T10:30:60Z", "2026-12-07T10:30:00+05:30Z", "2026-12-07T10:30:00",
               "2026-12-07T10:30:00,123Z", "", "Z", 1765100000, None, "2040-01-01T00:00:00.000Z"]
WEIRD_URLS = [
    "https://s.example/p?utm_source=fb&utm_medium=paid",
    "https://s.example/p?UTM_SOURCE=+ig+&utm_source=second",
    "https://s.example/p?utm_source=&utm_source=later",
    "https://s.example/p?utm_campaign=Winter%20Sale%20%7C%2010%25&utm_term=a+b",
    "https://s.example/p?utm_term=%zz%4&utm_content=%",
    "https://s.example/p?utm_source=%ff%fe",
    "https://s.example/p?utm_source=caf%C3%A9",
    "https://s.example/#/route?utm_source=hash&utm_medium=spa",
    "https://s.example/p?utm_source=q#x?utm_source=hash&utm_medium=frag",
    "https://s.example/p#utm_source=notquery",
    "https://[::1]/p?utm_source=v6",
    "https://[bad/p?utm_source=v6",
    "https://s.example/p?utm_source=a\tb",
    "  https://s.example/p?utm_source=lead  ",
    "\x00https://s.example/p?utm_source=ctl",
    "https://s.example/p?utm_source=" + "z" * 300,
    "https://s.example/p?utm_source=" + "é" * 300,
    "https://exämple.com/p?utm_source=idn",
    "https://s.example/p?a=1&&utm_medium&utm_source=x=y",
    "https://s.example/p?utm_source=%E2%80%A8sep%E2%80%A8",
    "https://s.example/p?utm_source=%1Cfs%1F",
    "https://s.example/p?utm%5Fsource=encoded_key",
    "https://s.example/p?u%74m_source=encoded_key2",
    "https://s.example/p",
    "",
    "utm_",
    "?utm_source=bare",
]


def _mutate(rng, msg):
    msg = json.loads(json.dumps(msg))
    for _ in range(rng.randint(1, 4)):
        roll = rng.random()
        if roll < 0.25:
            field = rng.choice(["brand_id", "event_id", "event_name", "actor_id", "client_id", "visitor_id", "url",
                                "referrer", "user_agent", "click_bucket", "type"])
            msg[field] = rng.choice(WEIRD_TEXT + WEIRD_VALUES)
        elif roll < 0.40:
            msg[rng.choice(["occurred_at", "received_at", "client_occurred_at"])] = rng.choice(WEIRD_TIMES)
        elif roll < 0.55:
            msg["url"] = rng.choice(WEIRD_URLS)
        elif roll < 0.75:
            target = msg.setdefault("raw", {}) if isinstance(msg.get("raw"), dict) else msg
            key = rng.choice(["product_id", "variant_id", "product_title", "quantity", "price", "currency",
                              "checkout_total", "percent", "nested", "ünïcode key"])
            target[key] = rng.choice(WEIRD_VALUES + WEIRD_TEXT + [rng.uniform(-1e20, 1e20), rng.random() * 10 ** rng.randint(-30, 30)])
        elif roll < 0.85 and msg.get("type") == "click":
            target = msg[rng.choice(["click", "signals"])] if isinstance(msg.get("click"), dict) and isinstance(msg.get("signals"), dict) else msg
            target[rng.choice(["x", "y", "tag_name", "element_id", "element_value", "href", "url_changed", "ui_changed"])] = rng.choice(WEIRD_VALUES + WEIRD_TEXT)
        elif roll < 0.90:
            msg[rng.choice(["raw", "click", "signals"])] = rng.choice([None, [], "x", 1, {}, {"a": [1, {"b": None}]}])
        elif roll < 0.95:
            msg["schema_version"] = rng.choice([1, 1.0, "1", True, 2, None, 1e0])
        else:
            msg["event_name"], msg["type"] = rng.choice([("click", "event"), ("page_viewed", "click"),
                                                          ("product_added_to_cart", "event"), ("click", "click")])
    return msg


def _encodings(rng, msg):
    text = json.dumps(msg)
    yield text.encode("utf-8")
    if rng.random() < 0.05:
        yield json.dumps(msg, ensure_ascii=False).encode("utf-8")
        yield text.replace('"brand_id"', '"brand_id": "dup", "brand_id"', 1).encode("utf-8")
        yield text.replace("1.5", "NaN").encode("utf-8")
        yield b"\xef\xbb\xbf" + text.encode("utf-8")
        yield text.encode("utf-8")[:-3]
        yield bytearray(text.encode("utf-8"))
        yield text   # a str value
        yield b"[1, 2]"
        yield b"\xff\xfe"
        yield json.dumps({**msg, "event_id": "\ud800lone"}).encode("utf-8")


def _cases(seed=11, count=SEED_CASES):
    rng = random.Random(seed)
    base = [m for _, m in generate(400, seed=seed)]
    for _, m in generate(800, seed=seed + 1):
        yield from _encodings(rng, m)
    for _ in range(count):
        yield from _encodings(rng, _mutate(rng, rng.choice(base)))


# ---------------- tests ----------------

def test_parse_record_is_identical(monkeypatch):
    mismatches, handled = [], 0
    for value in _cases():
        fast, slow = both(monkeypatch, parse_record, value)
        handled += not fast.startswith("raised")
        if fast != slow:
            mismatches.append((value[:300], fast[:300], slow[:300]))
    assert not mismatches, mismatches[:5]
    assert handled > 1000   # the fuzzer still produces plenty of valid records


def test_event_rows_are_identical(monkeypatch):
    rng = random.Random(5)
    mismatches, compared = [], 0
    monkeypatch.setattr(native, "ENABLED", False)
    messages = []
    for value in _cases(seed=23, count=3000):
        try:
            messages.append(parse_record(value))
        except InvalidMessage:
            continue
    for message in messages:
        actor = rng.choice([message.identity, None, " padded ", " ", "x" * 100])
        session = rng.choice(["5b0e0d4c-6f43-4b8f-9a55-2f8f0b6a1c11", " s ", ""])
        fast, slow = both(monkeypatch, _event_row, message, session, actor)
        compared += 1
        if fast != slow:
            mismatches.append((repr(message)[:300], fast[:400], slow[:400]))
    assert not mismatches, mismatches[:5]
    assert compared > 1000


def test_utm_is_identical(monkeypatch):
    rng = random.Random(3)
    urls = list(WEIRD_URLS) + [m["url"] for _, m in generate(2000, seed=9)]
    alphabet = "utm_sourcemdiapgnTERM=&?#%+ 2AaFfé \x1c[]/:.-_"
    for _ in range(20000):
        urls.append("https://s.example/p?" + "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 40))))
    urls += [None, 5, b"https://s.example/?utm_source=bytes"]
    mismatches = [(u, *pair) for u in urls for pair in [both(monkeypatch, extract_utm, u)] if pair[0] != pair[1]]
    assert not mismatches, mismatches[:5]


def test_float_spelling_in_stored_json_is_identical(monkeypatch):
    """json.dumps spells floats with float.__repr__; the Rust encoder must agree on every float, including the
    shortest-digits corner cases."""
    rng = random.Random(17)
    floats = [0.1, 0.2 + 0.1, 1e16, 1e15, 9007199254740993.0, 5e-324, 1.7976931348623157e308, 1e-5, 1e-4, 123456.789,
              -0.0, 2.5e-7, 1 / 3, 100.0, 1e22, 1e21]
    floats += [rng.uniform(-1e6, 1e6) for _ in range(3000)]
    floats += [rng.random() * 10 ** rng.randint(-320, 300) for _ in range(3000)]
    floats += [float.fromhex(f"0x1.{rng.getrandbits(52):013x}p{rng.randint(-1022, 1023)}") for _ in range(3000)]
    monkeypatch.setattr(native, "ENABLED", False)
    template = parse_record(json.dumps({"schema_version": 1, "type": "event", "brand_id": "b", "event_id": "e",
                                        "event_name": "product_viewed", "occurred_at": "2026-12-07T10:00:00.000Z",
                                        "raw": {}}).encode())
    from dataclasses import replace
    mismatches = []
    for f in floats:
        message = replace(template, raw={"price": f, "list": [f, -f], "nested": {"v": f}})
        fast, slow = both(monkeypatch, _event_row, message, "s", "a")
        if fast != slow:
            mismatches.append((f, fast[-200:], slow[-200:]))
    assert not mismatches, mismatches[:5]


def test_bulk_helpers_are_identical(monkeypatch):
    rng = random.Random(29)
    rows = [tuple(rng.choice(["x" * rng.randint(0, 9000), "é" * rng.randint(0, 50), b"b" * rng.randint(0, 99), 7, None, 1.5])
                  for _ in range(rng.randint(1, 30))) for _ in range(3000)]

    def chunks(rows):
        return [list(c) for c in store.bulk_chunks(rows)]

    for size in (0, 1, 2, 199, 200, 201, 3000):
        fast, slow = both(monkeypatch, chunks, rows[:size])
        assert fast == slow, size
        fast, slow = both(monkeypatch, lambda part: chunks(iter(part)), rows[:size])   # an iterator, as some callers pass
        assert fast == slow, size
        fast, slow = both(monkeypatch, store._flatten, rows[:size])
        assert fast == slow, size
    monkeypatch.setattr(store, "BULK_MAX_ROWS", 3)
    monkeypatch.setattr(store, "BULK_MAX_BYTES", 50)
    fast, slow = both(monkeypatch, chunks, rows[:100])
    assert fast == slow
