"""Cloud Run job entry point. All inputs come from the environment.

The window is always passed in (Airflow derives it from the logical date);
the job never looks at the clock to decide what to extract.
"""

from __future__ import annotations

import os
import sys
import uuid

from extractor import Client, ExtractionError, Settings, extract, log, parse_time
from platformlib.lease import LeaseHeld
from platformlib.objectstore import open_store


def main() -> int:
    env = os.environ
    settings = Settings(
        api_url=env["ORDERS_API_URL"],
        token=env["ORDERS_API_TOKEN"],
        page_size=int(env.get("PAGE_SIZE", "500")),
        rate_limit_rps=float(env.get("RATE_LIMIT_RPS", "2")),
        max_attempts=int(env.get("MAX_ATTEMPTS", "8")),
        request_timeout=float(env.get("REQUEST_TIMEOUT", "20")),
        fail_after_page=int(env.get("FAIL_AFTER_PAGE", "0")),
    )
    run_id = env.get("RUN_ID") or f"manual-{uuid.uuid4().hex[:8]}"
    os.environ["RUN_ID"] = run_id  # so that every log line carries it

    try:
        extract(
            open_store(env["RAW_URI"]),
            Client(settings),
            parse_time(env["WINDOW_START"]),
            parse_time(env["WINDOW_END"]),
            owner=run_id,
            force=env.get("FORCE", "false").lower() == "true",
            crash=lambda: os._exit(137),  # behaves like a kill signal
        )
    except (ExtractionError, LeaseHeld) as exc:
        log.error("extraction failed", extra={"fields": {"error": str(exc)}})
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
