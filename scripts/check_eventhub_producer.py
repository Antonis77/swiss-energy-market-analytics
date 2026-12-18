import json

from azure.eventhub import EventHubProducerClient, EventData
from azure.identity import AzureCliCredential


def main():
    credential = AzureCliCredential()

    producer = EventHubProducerClient(
        fully_qualified_namespace=(
            "ehns-swiss-energy-dev.servicebus.windows.net"
        ),
        eventhub_name="energy-measurements",
        credential=credential,
    )

    payload = {
        "message": "Hello from Swiss Energy Market Analytics"
    }

    with producer:
        batch = producer.create_batch(partition_id="0")
        batch.add(EventData(json.dumps(payload)))
        producer.send_batch(batch)

    print("Event published successfully")


if __name__ == "__main__":
    main()