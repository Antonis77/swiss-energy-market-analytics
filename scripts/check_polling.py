from pathlib import Path
from pprint import pprint

from swiss_energy_market_analytics.entsoe_client import EntsoeClient
from swiss_energy_market_analytics.polling import run_polling_cycle
from swiss_energy_market_analytics.tracking import MeasurementTracker
from swiss_energy_market_analytics.storage import (
    append_polling_summary,
)


def main():

    client = EntsoeClient()
    tracker = MeasurementTracker()

    output_dir = Path("data/experiment")

    result = run_polling_cycle(
        client=client,
        tracker=tracker,
        output_dir=output_dir,
    )

    pprint(result)
    append_polling_summary(
    summary=result,
    path=output_dir / "polling_summary.jsonl",
)


if __name__ == "__main__":
    main()