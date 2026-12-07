"""
Synthetic but production-shaped intent traffic for benchmarks.

The shape (event mix, payload sizes, which fields are set, session lengths, UTM share) follows statistics taken
from the production Kafka topics on 2026-12-07 (bench/REPORT.md, "Workload"); no production record is copied.
Deterministic for a given seed, so two runs (Python vs Rust) process byte-identical records.
"""

import json
import random
from datetime import datetime, timedelta
from typing import Dict, Iterator, List, Tuple

BRAND = "bench_shop"
BASE = datetime(2026, 12, 7, 10, 0, 0)

# (event_name, share of traffic, topic)
EVENT_MIX = (
    ("page_viewed", 0.26, "intent.other"),
    ("click", 0.27, "intent.click"),
    ("checkout_started", 0.24, "intent.checkout"),
    ("product_viewed", 0.18, "intent.other"),
    ("scroll_depth", 0.03, "intent.other"),
    ("product_added_to_cart", 0.02, "intent.atc"),
)
UTM_SHARE = 0.75
USER_AGENTS = (
    "Mozilla/5.0 (Linux; Android 14; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
)
SOURCES = ("facebook", "instagram", "google", "whatsapp", "email", "ig")


def _stamp(at: datetime) -> str:
    return at.strftime("%Y-%m-%dT%H:%M:%S.") + f"{at.microsecond // 1000:03d}Z"


def _url(rng: random.Random, path: str) -> str:
    url = f"https://www.bench-shop.example/{path}"
    if rng.random() < UTM_SHARE:
        url += (f"?utm_source={rng.choice(SOURCES)}&utm_medium=paid&utm_campaign=Winter%20Sale%20%7C%20Prospecting%20{rng.randint(1, 40)}"
                f"&utm_content=ad_{rng.randint(1000, 9999)}&utm_term={rng.randint(10**17, 10**18)}"
                f"&fbclid=IwZXh0bgNhZW0BMABhZGlkAasa{rng.getrandbits(256):064x}_aem_{rng.getrandbits(128):032x}")
        if rng.random() < 0.3:
            url += f"&campaign_id={rng.randint(10**17, 10**18)}&ad_id={rng.randint(10**17, 10**18)}&placement=Instagram_Reels"
    return url


def _raw(rng: random.Random, name: str) -> Dict:
    product = rng.randint(7_000_000_000_000, 7_999_999_999_999)
    variant = product + rng.randint(1, 50)
    if name in ("product_viewed", "product_added_to_cart"):
        return {
            "product_id": f"gid://shopify/Product/{product}",
            "variant_id": f"gid://shopify/ProductVariant/{variant}",
            "product_title": rng.choice(("Oud Wood Eau de Parfum 100ml", "Vitamin C Glow Serum", "Daily Hydrating Face Wash")),
            "variant_title": rng.choice(("100 ml", "50 ml", "Default Title")),
            "quantity": 1 if name == "product_added_to_cart" else None,
            "price": rng.choice((499.0, 899.0, 1299.0, 2499.0)),
            "currency": "INR",
            "product_type": "Fragrance",
            "vendor": "Bench",
            "sku": f"SKU-{variant % 100000}",
        }
    if name.startswith("checkout"):
        out = {"product_id": f"{product}", "variant_id": f"{variant}", "product_title": "Oud Wood Eau de Parfum 100ml",
               "price": rng.choice((499.0, 899.5, 1299.0)), "quantity": rng.randint(1, 3), "source": "gokwik",
               "gokwik_event_id": f"{rng.getrandbits(128):032x}", "gokwik_session_id": f"{rng.getrandbits(128):032x}",
               "cart_token": f"Z2NwLWFzaWEtc291dGgxOjAxSzk{rng.getrandbits(160):040x}?key={rng.getrandbits(128):032x}"}
        if rng.random() < 0.3:
            out["currency"] = "INR"
            out["variant_title"] = "100 ml"
        return out
    if name == "scroll_depth":
        return {"percent": rng.choice((25, 50, 75, 90, 100))}
    return {"page_title": "Bench Shop | Fragrances and skincare", "page_type": rng.choice(("home", "collection", "product"))}


def _message(rng: random.Random, n: int, name: str, actor: str, at: datetime) -> Dict:
    path = rng.choice(("", "collections/all", f"products/item-{rng.randint(1, 400)}", "cart"))
    msg = {
        "schema_version": 1,
        "type": "click" if name == "click" else "event",
        "message_key": f"ev-{n:09d}",
        "brand_id": BRAND,
        "event_id": f"ev-{n:09d}-{rng.getrandbits(32):08x}",
        "event_name": name,
        "actor_id": actor,
        "client_id": actor,
        "visitor_id": f"vis-{actor[4:]}",
        "session_id": None,
        "occurred_at": _stamp(at),
        "received_at": _stamp(at + timedelta(milliseconds=rng.randint(40, 900))),
        "url": _url(rng, path),
        "referrer": rng.choice((None, "https://www.instagram.com/", "https://www.google.com/", "https://l.facebook.com/")),
        "user_agent": rng.choice(USER_AGENTS),
        "session_start": None,
        "session_end": None,
        "session_time_spent": None,
        "raw": _raw(rng, name),
    }
    msg["client_occurred_at"] = msg["occurred_at"]
    if name == "click":
        msg["raw"] = {k: msg[k] for k in ("event_id", "event_name", "occurred_at", "client_id", "visitor_id", "session_id",
                                          "actor_id", "url", "referrer", "user_agent")}
        msg["raw"]["data"] = {"element": {"tag": "BUTTON", "classes": "product-form__submit button button--full-width",
                                          "text": "Add to cart \u2022 Rs. 1,299"}, "page": {"scroll_y": rng.randint(0, 4000)}}
        msg["click"] = {"x": rng.randint(0, 420), "y": rng.randint(0, 3000), "tag_name": rng.choice(("BUTTON", "A", "DIV", "IMG")),
                        "element_id": rng.choice((None, "add-to-cart", "menu-toggle")), "element_name": None,
                        "element_type": rng.choice((None, "submit", "button")),
                        "element_value": rng.choice((None, "Add to cart", "Shop now")),
                        "href": rng.choice((None, "https://www.bench-shop.example/collections/all"))}
        msg["signals"] = {"url_changed": rng.random() < 0.3, "cart_changed": rng.random() < 0.05,
                          "ui_changed": rng.random() < 0.5, "meaningful_scroll": rng.random() < 0.2}
        msg["click_bucket"] = rng.choice(("useful_click", "dead_click"))
    return msg


def generate(count: int, seed: int = 7, actors: int = 0) -> List[Tuple[str, Dict]]:
    """[(topic, message)] in send order. Visitors arrive over time and each produces a short burst of events,
    so a batch holds many actors with sessions of a few to a few dozen events, as in production."""
    rng = random.Random(seed)
    names = [n for n, _, _ in EVENT_MIX]
    weights = [w for _, w, _ in EVENT_MIX]
    topic_of = {n: t for n, _, t in EVENT_MIX}
    actors = actors or max(1, count // 12)
    clock = {f"cid-{a:07d}": BASE + timedelta(seconds=rng.randint(0, 3600)) for a in range(actors)}
    ids = list(clock)
    out = []
    for n in range(count):
        actor = rng.choice(ids)
        # mostly a few seconds apart; now and then the visitor comes back after the 30 min timeout (a new session)
        clock[actor] += timedelta(seconds=rng.randint(2, 90) if rng.random() > 0.04 else rng.randint(2400, 7200))
        name = rng.choices(names, weights)[0]
        out.append((topic_of[name], _message(rng, n, name, actor, clock[actor])))
    return out


def encoded(count: int, seed: int = 7) -> Iterator[Tuple[str, bytes]]:
    for topic, msg in generate(count, seed):
        yield topic, json.dumps(msg, separators=(",", ":")).encode("utf-8")
