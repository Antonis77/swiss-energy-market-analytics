import pytest
from unittest.mock import patch, MagicMock

from swiss_energy_market_analytics.eventhub_producer import (
    EventHubProducer,
)


@pytest.fixture
def producer():
    module = "swiss_energy_market_analytics.eventhub_producer"

    with (
        patch(f"{module}.AzureCliCredential"),
        patch(f"{module}.EventHubProducerClient") as mock_client,
    ):
        instance = EventHubProducer()

        yield instance, mock_client.return_value


def test_publish_empty_events(producer):
    instance, mock_client = producer

    result = instance.publish([])

    assert result == 0

    mock_client.create_batch.assert_not_called()
    mock_client.send_batch.assert_not_called()


def test_publish_single_batch(producer):
    instance, mock_client = producer

    events = [MagicMock(), MagicMock(), MagicMock()]

    mock_batch = MagicMock()
    mock_batch.__len__.return_value = 3

    mock_client.create_batch.return_value = mock_batch

    module = "swiss_energy_market_analytics.eventhub_producer"

    with patch(
        f"{module}.serialize_event",
        return_value='{"value_mw": 7500}',
    ) as mock_serialize:

        result = instance.publish(events)

    assert result == 3

    assert mock_serialize.call_count == 3
    assert mock_batch.add.call_count == 3

    mock_client.create_batch.assert_called_once()
    mock_client.send_batch.assert_called_once_with(mock_batch)


def test_publish_multiple_batches(producer):
    instance, mock_client = producer

    events = [MagicMock(), MagicMock(), MagicMock()]

    first_batch = MagicMock()
    first_batch.__len__.return_value = 2

    second_batch = MagicMock()
    second_batch.__len__.return_value = 1

    first_batch.add.side_effect = [
        None,
        None,
        ValueError("Batch is full"),
    ]

    mock_client.create_batch.side_effect = [
        first_batch,
        second_batch,
    ]

    module = "swiss_energy_market_analytics.eventhub_producer"

    with patch(
        f"{module}.serialize_event",
        return_value='{"value_mw": 7500}',
    ):
        result = instance.publish(events)

    assert result == 3
    assert mock_client.create_batch.call_count == 2
    assert mock_client.send_batch.call_count == 2

    assert first_batch.add.call_count == 3
    assert second_batch.add.call_count == 1

    mock_client.send_batch.assert_any_call(first_batch)
    mock_client.send_batch.assert_any_call(second_batch)


def test_publish_oversized_event(producer):
    instance, mock_client = producer

    events = [MagicMock()]

    mock_batch = MagicMock()
    mock_batch.__len__.return_value = 0

    mock_batch.add.side_effect = ValueError("Event too large")

    mock_client.create_batch.return_value = mock_batch

    module = "swiss_energy_market_analytics.eventhub_producer"

    with patch(
        f"{module}.serialize_event",
        return_value='{"value_mw": 7500}',
    ):
        with pytest.raises(ValueError, match="Event too large"):
            instance.publish(events)

    mock_client.create_batch.assert_called_once()
    mock_batch.add.assert_called_once()
    mock_client.send_batch.assert_not_called()


def test_publish_transmission_failure(producer):
    instance, mock_client = producer

    events = [MagicMock()]

    mock_batch = MagicMock()
    mock_batch.__len__.return_value = 1

    mock_client.create_batch.return_value = mock_batch

    mock_client.send_batch.side_effect = TimeoutError(
        "Transmission failed"
    )

    module = "swiss_energy_market_analytics.eventhub_producer"

    with patch(
        f"{module}.serialize_event",
        return_value='{"value_mw": 7500}',
    ):
        with pytest.raises(TimeoutError, match="Transmission failed"):
            instance.publish(events)

    mock_batch.add.assert_called_once()
    mock_client.send_batch.assert_called_once_with(mock_batch)


def test_injected_credential():
    module = "swiss_energy_market_analytics.eventhub_producer"
    credential = MagicMock()

    with (
        patch(f"{module}.AzureCliCredential") as mock_cli,
        patch(f"{module}.EventHubProducerClient") as mock_client,
    ):
        producer = EventHubProducer(credential=credential)

        assert producer.credential is credential

        mock_cli.assert_not_called()

        assert (
            mock_client.call_args.kwargs["credential"]
            is credential
        )