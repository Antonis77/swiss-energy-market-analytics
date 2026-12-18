from collections import Counter
from pathlib import Path

from swiss_energy_market_analytics.storage import (
    read_events,
)
from swiss_energy_market_analytics.tracking import (
    MeasurementTracker,
)


def main():

    path = Path(
        "data/monitoring/measurement_events.jsonl"
    )

    tracker = MeasurementTracker()

    counts = Counter()

    for event in read_events(path):

        classification = tracker.observe(event)

        counts[classification] += 1

    print("Total events:", sum(counts.values()))

    print("New:", counts["new"])
    print("Duplicates:", counts["duplicate"])
    print("Revised:", counts["revised"])

    print(
        "Unique measurements:",
        tracker.unique_measurements,
    )


if __name__ == "__main__":
    main()