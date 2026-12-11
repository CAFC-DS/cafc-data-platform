"""Stable content hash for FMDB records.

Fields FMDB recomputes on every call (age, years left, currency conversions,
asset URLs) are stripped so only genuine changes produce a new hash.
"""
import hashlib
import json

VOLATILE_KEYS = frozenset({
    "updated", "age", "yearsLeft", "yearsLeftReadable",
    "amountEUR", "amountUSD", "conversionRate", "rateFromDifferentYear",
})
VOLATILE_SUFFIXES = ("Url", "url")


def _strip(value):
    if isinstance(value, dict):
        return {
            k: _strip(v)
            for k, v in value.items()
            if k not in VOLATILE_KEYS and not k.endswith(VOLATILE_SUFFIXES)
        }
    if isinstance(value, list):
        return [_strip(v) for v in value]
    return value


def record_hash(record: dict) -> str:
    payload = json.dumps(
        _strip(record), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
