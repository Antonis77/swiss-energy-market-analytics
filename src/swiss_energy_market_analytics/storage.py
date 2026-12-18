from pathlib import Path
from collections.abc import Iterator
import csv
import json

from swiss_energy_market_analytics.models import (
    MeasurementEvent,
)
from swiss_energy_market_analytics.serialization import (
    serialize_event,
)

from swiss_energy_market_analytics.serialization import (
    deserialize_event,
)


def append_events(
    events: list[MeasurementEvent],
    path: Path,
) -> int:

    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("a", encoding="utf-8") as file:

        for event in events:
            file.write(serialize_event(event) + "\n")

    return len(events)


def read_events(path: Path) -> Iterator[MeasurementEvent]:

    with path.open("r", encoding="utf-8") as file:

        for line in file:
            if line.strip():
                yield deserialize_event(line)


def append_metrics(
    rows: list[dict],
    path: Path,
) -> int:

    if not rows:
        return 0

    path.parent.mkdir(parents=True, exist_ok=True)

    write_header = (
        not path.exists()
        or path.stat().st_size == 0
    )

    with path.open(
        "a",
        encoding="utf-8",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys()),
        )

        if write_header:
            writer.writeheader()

        writer.writerows(rows)

    return len(rows)


def append_polling_summary(
    summary: dict,
    path: Path,
) -> None:

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(summary) + "\n")