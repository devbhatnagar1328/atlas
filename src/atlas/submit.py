"""Submit deterministic simulator events to the local ingestion API."""

from __future__ import annotations

import argparse
import json
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from atlas.scenarios import SCENARIOS, get_scenario
from atlas.simulator import simulate_scenario


def submit_batch(api_url: str, event_dicts: list[dict], *, retries: int = 3) -> dict:
    body = json.dumps({"events": event_dicts}, separators=(",", ":")).encode("utf-8")
    request = Request(
        f"{api_url.rstrip('/')}/v1/events/batch",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    for attempt in range(retries + 1):
        try:
            with urlopen(request, timeout=20) as response:
                return json.loads(response.read())
        except HTTPError as exc:
            if exc.code < 500 and exc.code != 429:
                detail = exc.read().decode("utf-8", errors="replace")
                raise RuntimeError(f"API returned HTTP {exc.code}: {detail}") from exc
            if attempt == retries:
                raise RuntimeError(f"API returned HTTP {exc.code} after {retries + 1} attempts") from exc
        except URLError as exc:
            if attempt == retries:
                raise RuntimeError(f"could not reach API after {retries + 1} attempts: {exc}") from exc
        time.sleep(min(0.25 * (2**attempt), 2.0))
    raise AssertionError("retry loop exited unexpectedly")


def main() -> None:
    parser = argparse.ArgumentParser(description="Submit one deterministic scenario to ATLAS.")
    parser.add_argument("scenario", choices=sorted(SCENARIOS))
    parser.add_argument("--api-url", default="http://127.0.0.1:8000")
    parser.add_argument("--batch-size", type=int, default=100, choices=range(1, 101))
    args = parser.parse_args()

    events = simulate_scenario(get_scenario(args.scenario))
    total_accepted = 0
    total_duplicates = 0
    for offset in range(0, len(events), args.batch_size):
        batch = events[offset : offset + args.batch_size]
        payloads = [event.model_dump(mode="json") for event in batch]
        result = submit_batch(args.api_url, payloads)
        total_accepted += result["accepted"]
        total_duplicates += result["duplicates"]
        print(
            f"Submitted {min(offset + len(batch), len(events))}/{len(events)} events "
            f"(new={result['accepted']}, duplicate={result['duplicates']})",
            file=sys.stderr,
        )
    print(
        json.dumps(
            {
                "scenario": args.scenario,
                "total": len(events),
                "accepted": total_accepted,
                "duplicates": total_duplicates,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
