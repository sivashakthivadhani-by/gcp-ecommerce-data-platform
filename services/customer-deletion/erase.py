"""Pure functions that remove or unlink one customer inside file contents."""

from __future__ import annotations

import re


def mentions(customer_id: str) -> re.Pattern:
    """Matches the id as a whole word, so CUST-1 never matches CUST-12."""
    return re.compile(rf"(?<![\w-]){re.escape(customer_id)}(?![\w-])")


def drop_lines(body: bytes, customer_id: str) -> tuple[bytes, int]:
    """Remove every line about the customer (snapshot CSVs and quarantined records)."""
    pattern = mentions(customer_id)
    lines = body.decode().split("\n")
    kept = [line for line in lines if not pattern.search(line)]
    return "\n".join(kept).encode(), len(lines) - len(kept)


def replace_id(body: bytes, customer_id: str, replacement: str) -> tuple[bytes, int]:
    """Swap the id in raw API responses, so orders stay but no longer point to the person."""
    text, count = mentions(customer_id).subn(replacement, body.decode())
    return text.encode(), count
