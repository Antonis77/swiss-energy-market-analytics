from azure.eventhub import EventHubProducerClient, EventData
from azure.identity import AzureCliCredential
from azure.core.credentials import TokenCredential

from swiss_energy_market_analytics.config import (
    EVENTHUB_NAMESPACE,
    EVENTHUB_NAME,
)
from swiss_energy_market_analytics.models import MeasurementEvent
from swiss_energy_market_analytics.serialization import serialize_event


class EventHubProducer:

    def __init__(self, credential: TokenCredential | None = None):
        self.credential = (
            credential if credential is not None else AzureCliCredential()
        )

        self.client = EventHubProducerClient(
            fully_qualified_namespace=EVENTHUB_NAMESPACE,
            eventhub_name=EVENTHUB_NAME,
            credential=self.credential,
        )

    def publish(self, events: list[MeasurementEvent]) -> int:
        if not events:
            return 0

        batch = self.client.create_batch()
        published_count = 0

        for event in events:
            payload = serialize_event(event)
            event_data = EventData(payload)

            try:
                batch.add(event_data)

            except ValueError:
                if len(batch) == 0:
                    raise

                self.client.send_batch(batch)
                published_count += len(batch)

                batch = self.client.create_batch()
                batch.add(event_data)

        if len(batch) > 0:
            self.client.send_batch(batch)
            published_count += len(batch)

        return published_count

    def close(self):
        self.client.close()
        self.credential.close()