import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from mqtt_publisher import MQTTPublisher


@pytest.fixture
def publisher(sample_config):
    queue = asyncio.Queue()
    shutdown = asyncio.Event()
    return MQTTPublisher(
        config=sample_config,
        reading_queue=queue,
        shutdown_event=shutdown,
    )


class TestMQTTPublisherInit:
    def test_creates_instance(self, publisher):
        assert publisher is not None
        assert publisher.base_topic == 'rtlamr'

    def test_builds_tls_context_when_enabled(self, sample_config):
        sample_config['mqtt']['tls_enabled'] = True
        sample_config['mqtt']['tls_ca'] = '/etc/ssl/ca.crt'
        queue = asyncio.Queue()
        shutdown = asyncio.Event()
        with patch('ssl.create_default_context') as mock_ssl:
            mock_ctx = MagicMock()
            mock_ssl.return_value = mock_ctx
            pub = MQTTPublisher(config=sample_config, reading_queue=queue, shutdown_event=shutdown)
        assert pub.tls_context is not None

    def test_no_tls_context_when_disabled(self, publisher):
        assert publisher.tls_context is None


class TestMQTTPublisherDiscovery:
    async def test_publish_discovery_all_meters(self, publisher):
        mock_client = AsyncMock()
        await publisher.publish_discovery(mock_client)
        # Should publish one discovery message per meter
        assert mock_client.publish.call_count == len(publisher.meters)

    async def test_discovery_payload_structure(self, publisher):
        mock_client = AsyncMock()
        await publisher.publish_discovery(mock_client)
        call_args = mock_client.publish.call_args_list[0]
        topic = call_args.kwargs.get('topic') or call_args[0][0]
        assert 'homeassistant/device/' in topic
        assert '/config' in topic


class TestMQTTPublisherReadings:
    async def test_publish_reading(self, publisher):
        mock_client = AsyncMock()
        reading = {
            'meter_id': '33333333',
            'consumption': 1978226,
            'message': {'Type': 7, 'TamperPhy': 3},
        }
        await publisher.publish_reading(mock_client, reading)
        # Should publish status, state, and attributes = 3 calls
        assert mock_client.publish.call_count == 3

    async def test_publish_reading_formats_number(self, publisher):
        mock_client = AsyncMock()
        reading = {
            'meter_id': '33333333',
            'consumption': 1978226,
            'message': {'Type': 7},
        }
        await publisher.publish_reading(mock_client, reading)
        # Find the state publish call
        for call in mock_client.publish.call_args_list:
            topic = call.kwargs.get('topic') or call[0][0]
            if '/state' in topic and 'status' not in topic:
                import json
                payload = json.loads(call.kwargs.get('payload') or call[0][1])
                assert payload['reading'] == '001978.226'
                break


def _reading(consumption, meter_id='33333333'):
    return {'meter_id': meter_id, 'consumption': consumption, 'message': {'Type': 7}}


def _state_publishes(client):
    return [
        c for c in client.publish.call_args_list
        if c.kwargs.get('topic', '').endswith('/state')
    ]


class TestMQTTPublisherChangeOnly:
    async def test_unchanged_reading_not_republished(self, publisher):
        client = AsyncMock()
        await publisher.publish_reading(client, _reading(1978226))
        await publisher.publish_reading(client, _reading(1978226))
        assert len(_state_publishes(client)) == 1

    async def test_changed_reading_published(self, publisher):
        client = AsyncMock()
        await publisher.publish_reading(client, _reading(1978226))
        await publisher.publish_reading(client, _reading(1978227))
        assert len(_state_publishes(client)) == 2

    async def test_force_update_publishes_every_reading(self, publisher):
        publisher.meters['33333333']['force_update'] = True
        client = AsyncMock()
        await publisher.publish_reading(client, _reading(1978226))
        await publisher.publish_reading(client, _reading(1978226))
        assert len(_state_publishes(client)) == 2

    async def test_expire_after_heartbeat(self, publisher):
        publisher.meters['33333333']['expire_after'] = 600
        client = AsyncMock()
        with patch('mqtt_publisher.time.monotonic', return_value=1000.0):
            await publisher.publish_reading(client, _reading(1978226))
        # Before half of expire_after: suppressed
        with patch('mqtt_publisher.time.monotonic', return_value=1299.0):
            await publisher.publish_reading(client, _reading(1978226))
        assert len(_state_publishes(client)) == 1
        # At half of expire_after: published to keep the sensor available
        with patch('mqtt_publisher.time.monotonic', return_value=1300.0):
            await publisher.publish_reading(client, _reading(1978226))
        assert len(_state_publishes(client)) == 2

    async def test_meters_tracked_independently(self, publisher):
        client = AsyncMock()
        await publisher.publish_reading(client, _reading(100, meter_id='33333333'))
        await publisher.publish_reading(client, _reading(100, meter_id='22222222'))
        assert len(_state_publishes(client)) == 2

    async def test_republish_last_states(self, publisher):
        import json
        client = AsyncMock()
        await publisher.publish_reading(client, _reading(1978226))
        client.reset_mock()
        await publisher.republish_last_states(client)
        states = _state_publishes(client)
        assert len(states) == 1
        assert states[0].kwargs['topic'] == 'rtlamr/33333333/state'
        assert json.loads(states[0].kwargs['payload'])['reading'] == '001978.226'

    async def test_republish_with_no_readings_publishes_nothing(self, publisher):
        client = AsyncMock()
        await publisher.republish_last_states(client)
        client.publish.assert_not_called()


class _FakeClient:
    """Async context manager standing in for aiomqtt.Client.
    Returns an AsyncMock on enter and never suppresses exceptions on exit."""

    async def __aenter__(self):
        return AsyncMock()

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        return False


class TestMQTTPublisherReconnect:
    async def test_run_survives_mqtt_exception_group(self, sample_config):
        """Publisher.run() must reconnect when _run_connected raises an
        ExceptionGroup wrapping MqttError.

        Reproduces the production crash where Mosquitto restarted mid-session:
            ERROR: Task error: unhandled errors in a TaskGroup (1 sub-exception)
        """
        import aiomqtt

        queue = asyncio.Queue()
        shutdown = asyncio.Event()
        pub = MQTTPublisher(config=sample_config, reading_queue=queue, shutdown_event=shutdown)

        call_count = 0

        async def fake_run_connected(client):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise ExceptionGroup(
                    'unhandled errors in a TaskGroup',
                    [aiomqtt.MqttError('Connection lost')],
                )
            shutdown.set()

        pub._run_connected = fake_run_connected

        with patch('mqtt_publisher.aiomqtt.Client', return_value=_FakeClient()):
            with patch('mqtt_publisher.aiomqtt.Will'):
                try:
                    await asyncio.wait_for(pub.run(), timeout=10.0)
                except (ExceptionGroup, Exception) as e:
                    pytest.fail(f'run() crashed with {type(e).__name__}: {e}')

        assert call_count == 2, f'Expected 2 connection attempts, got {call_count}'


class TestMQTTPublisherStatus:
    async def test_publish_online(self, publisher):
        mock_client = AsyncMock()
        await publisher.publish_status(mock_client, 'online')
        mock_client.publish.assert_called_once()
        call_args = mock_client.publish.call_args
        topic = call_args.kwargs.get('topic') or call_args[0][0]
        assert topic == 'rtlamr/status'
        payload = call_args.kwargs.get('payload') or call_args[0][1]
        assert payload == 'online'
