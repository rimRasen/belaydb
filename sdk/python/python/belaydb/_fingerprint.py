"""Fingerprints of step arguments (API.md section 3, DECISIONS D121).

The engine stores the fingerprint with a step's outcome and refuses to return
that outcome for a call with another one (G10).

What goes in is part of the database format: a change here makes every run in
flight fail with a DivergenceError. `VERSION` marks the rules used, and a test
pins the resulting bytes.
"""

from __future__ import annotations

import hashlib
import inspect
from typing import Any

VERSION = b"\x01"
# 128 bits. This has to tell apart calls that were swapped by accident, not
# withstand an attacker, who could write to the database file anyway.
_DIGEST_BYTES = 16


def fingerprint(signature: inspect.Signature | None, args: tuple, kwargs: dict) -> bytes | None:
    """The fingerprint of a call, or None if its arguments can't be read.

    Plain data counts by value; any other object only by its class name, since
    neither its repr nor its identity survives a restart.
    """
    if signature is not None:
        try:
            # `f(1, b=2)` and `f(1, 2)` are the same call. Defaults stay out,
            # so that adding an optional parameter does not disturb old runs.
            bound = signature.bind(*args, **kwargs)
            args, kwargs = bound.args, bound.kwargs
        except TypeError:
            pass  # the call itself will raise this
    h = hashlib.sha256()
    try:
        _feed(h, args)
        _feed(h, kwargs)
    except Exception:
        # Circular or absurdly deep data, or a container that raises. The step
        # may well accept it, so go without the check instead of failing it.
        return None
    return VERSION + h.digest()[:_DIGEST_BYTES]


def _feed(h: Any, value: Any) -> None:
    # Every item starts with its kind and length, so that no two different
    # values produce the same bytes. Base-class methods, because a subclass
    # such as an enum may print itself differently.
    if value is None:
        h.update(b"n")
    elif isinstance(value, bool):
        h.update(b"b1" if value else b"b0")
    elif isinstance(value, int):
        _feed_bytes(h, b"i", b"%x" % value)
    elif isinstance(value, float):
        _feed_bytes(h, b"f", float.__repr__(value).encode())
    elif isinstance(value, str):
        _feed_bytes(h, b"s", str.encode(value, "utf-8", "surrogatepass"))
    elif isinstance(value, (bytes, bytearray)):
        _feed_bytes(h, b"y", value)
    elif isinstance(value, (list, tuple)):
        # The same kind: a tuple that went through JSON is a list on resume.
        h.update(b"l%d:" % len(value))
        for item in value:
            _feed(h, item)
    elif isinstance(value, dict):
        h.update(b"d%d:" % len(value))
        entries = [(_digest(k), v) for k, v in value.items()]
        for key, item in sorted(entries, key=lambda e: e[0]):
            h.update(key)
            _feed(h, item)
    else:
        # Without the module: it is `__main__` or not depending on how the
        # program was started.
        _feed_bytes(h, b"o", type(value).__qualname__.encode("utf-8", "surrogatepass"))


def _feed_bytes(h: Any, kind: bytes, data: bytes | bytearray) -> None:
    h.update(b"%s%d:" % (kind, len(data)))
    h.update(data)


def _digest(value: Any) -> bytes:
    h = hashlib.sha256()
    _feed(h, value)
    return h.digest()
