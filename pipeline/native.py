"""
The Rust extension (native/, module `intent_native`) for the intent Kafka worker's CPU-bound steps.

Each native function mirrors one Python function and returns either exactly what the Python function returns or
None, meaning "not handled here": the caller then runs its Python code, which stays the reference implementation.
So the extension can make a step faster but can never change its result; tests/test_native_equivalence.py checks
that on production-shaped and adversarial input.

INTENT_NATIVE=off disables it (pure Python, as before). Without the compiled module (a local checkout without a
build) everything runs in Python and nothing else changes.
"""

import logging
import os

logger = logging.getLogger(__name__)

_DISABLED = os.environ.get("INTENT_NATIVE", "on").strip().lower() in ("off", "0", "false", "no")

lib = None
if not _DISABLED:
    try:
        import intent_native as lib  # noqa: F401
    except ImportError:
        lib = None

ENABLED = lib is not None


def describe() -> str:
    if _DISABLED:
        return "off (INTENT_NATIVE=off)"
    return f"on (intent_native {lib.__version__})" if lib is not None else "off (module not installed)"
