from pathlib import Path
from pprint import pprint
from time import sleep, monotonic

from swiss_energy_market_analytics.entsoe_client import EntsoeClient
from swiss_energy_market_analytics.polling import run_polling_cycle
from swiss_energy_market_analytics.storage import (
    read_events,
    append_polling_summary,
)
from swiss_energy_market_analytics.tracking import MeasurementTracker


POLL_INTERVAL_SECONDS = 15 * 60
TOTAL_CYCLES = 96


def restore_tracker(path: Path) -> MeasurementTracker:

    tracker = MeasurementTracker()

    if path.exists():
        for event in read_events(path):
            tracker.observe(event)

    return tracker


def main():

    output_dir = Path("data/experiment_24h")

    client = EntsoeClient()

    tracker = restore_tracker(
        output_dir / "measurement_events.jsonl"
    )

    print("Restored unique measurements:",
          tracker.unique_measurements)

    for cycle in range(1, TOTAL_CYCLES + 1):

        started_at = monotonic()

        print(f"\nPolling cycle {cycle}/{TOTAL_CYCLES}")

        result = run_polling_cycle(
            client=client,
            tracker=tracker,
            output_dir=output_dir,
        )

        append_polling_summary(
            summary=result,
            path=output_dir / "polling_summary.jsonl",
        )

        pprint(result)

        if cycle < TOTAL_CYCLES:

            elapsed = monotonic() - started_at

            wait_seconds = max(
                0,
                POLL_INTERVAL_SECONDS - elapsed,
            )

            print(f"\nWaiting {wait_seconds:.1f} seconds")

            sleep(wait_seconds)


if __name__ == "__main__":
    main()