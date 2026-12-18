from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class MeasurementEvent:
    schema_version: int
    event_id: str
    source: str
    dataset: str
    country: str
    production_type: str | None
    country_from: str | None
    country_to: str | None
    interval_start_utc: datetime
    interval_end_utc: datetime
    resolution_minutes: int
    value_mw: float
    ingested_at_utc: datetime


@dataclass
class IngestionResult:
    events: list[MeasurementEvent]
    errors: dict[str, str]