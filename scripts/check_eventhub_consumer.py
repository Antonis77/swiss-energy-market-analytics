from azure.eventhub import EventHubConsumerClient
from azure.identity import AzureCliCredential


def on_event(partition_context, event):
    print("Partition:", partition_context.partition_id)
    print("Sequence number:", event.sequence_number)
    print("Offset:", event.offset)
    print("Enqueued time:", event.enqueued_time)
    print("Body:", event.body_as_str())
    print()


def main():
    credential = AzureCliCredential()

    consumer = EventHubConsumerClient(
        fully_qualified_namespace=(
            "ehns-swiss-energy-dev.servicebus.windows.net"
        ),
        eventhub_name="energy-measurements",
        consumer_group="$Default",
        credential=credential,
    )

    with consumer:
        consumer.receive(
            on_event=on_event,
            starting_position="-1",
        )


if __name__ == "__main__":
    main()