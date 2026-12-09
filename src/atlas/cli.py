"""Small command-line interface for inspecting deterministic simulations."""

from __future__ import annotations

import argparse
import os
import sys

from atlas.scenarios import SCENARIOS, get_scenario
from atlas.simulator import simulate_scenario


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a deterministic ATLAS scenario event stream.")
    parser.add_argument("scenario", nargs="?", choices=sorted(SCENARIOS))
    parser.add_argument("--list", action="store_true", help="list available scenario IDs")
    args = parser.parse_args()
    if args.list:
        for scenario_id in sorted(SCENARIOS):
            print(scenario_id)
        return
    if args.scenario is None:
        parser.error("provide a scenario ID or use --list")
    try:
        for event in simulate_scenario(get_scenario(args.scenario)):
            print(event.model_dump_json())
    except BrokenPipeError:
        # A consumer such as ``head`` may close the pipe before the stream ends.
        sys.stdout = open(os.devnull, "w")


if __name__ == "__main__":
    main()
