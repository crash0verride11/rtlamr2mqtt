import os
import pytest
from unittest.mock import patch, MagicMock, AsyncMock
from helpers.usb_utils import load_id_file, find_rtl_sdr_devices, get_device_by_index, tickle_rtl_tcp


class TestLoadIdFile:
    def test_loads_valid_ids(self):
        sdl_file = os.path.join(os.path.dirname(__file__), '..', 'app', 'helpers', 'sdl_ids.txt')
        ids = load_id_file(sdl_file)
        assert len(ids) > 0
        assert '0bda:2838' in ids

    def test_ignores_comments(self):
        sdl_file = os.path.join(os.path.dirname(__file__), '..', 'app', 'helpers', 'sdl_ids.txt')
        ids = load_id_file(sdl_file)
        for device_id in ids:
            assert not device_id.startswith('#')


class TestFindRtlSdrDevices:
    @patch('helpers.usb_utils.usb.core.find')
    def test_finds_matching_device(self, mock_find):
        mock_dev = MagicMock()
        mock_dev.idVendor = 0x0bda
        mock_dev.idProduct = 0x2838
        mock_find.return_value = [mock_dev]
        devices = find_rtl_sdr_devices()
        assert len(devices) == 1

    @patch('helpers.usb_utils.usb.core.find')
    def test_no_devices(self, mock_find):
        mock_find.return_value = []
        devices = find_rtl_sdr_devices()
        assert len(devices) == 0

    @patch('helpers.usb_utils.usb.core.find')
    def test_ignores_non_rtlsdr(self, mock_find):
        mock_dev = MagicMock()
        mock_dev.idVendor = 0xFFFF
        mock_dev.idProduct = 0xFFFF
        mock_find.return_value = [mock_dev]
        devices = find_rtl_sdr_devices()
        assert len(devices) == 0


class TestGetDeviceByIndex:
    @patch('helpers.usb_utils.usb.core.find')
    def test_get_first_device(self, mock_find):
        mock_dev = MagicMock()
        mock_dev.idVendor = 0x0bda
        mock_dev.idProduct = 0x2838
        mock_find.return_value = [mock_dev]
        device = get_device_by_index(0)
        assert device is mock_dev

    @patch('helpers.usb_utils.usb.core.find')
    def test_index_out_of_range(self, mock_find):
        mock_dev = MagicMock()
        mock_dev.idVendor = 0x0bda
        mock_dev.idProduct = 0x2838
        mock_find.return_value = [mock_dev]
        device = get_device_by_index(5)
        assert device is None

    @patch('helpers.usb_utils.usb.core.find')
    def test_no_devices(self, mock_find):
        mock_find.return_value = []
        device = get_device_by_index(0)
        assert device is None


class TestTickleRtlTcp:
    async def test_tickle_sends_commands(self):
        mock_reader = MagicMock()
        mock_writer = MagicMock()
        mock_writer.drain = AsyncMock()
        mock_writer.wait_closed = AsyncMock()

        async def fake_open_connection(host, port):
            return mock_reader, mock_writer

        with patch('helpers.usb_utils.asyncio.open_connection', side_effect=fake_open_connection):
            await tickle_rtl_tcp('127.0.0.1:1234')

        assert mock_writer.write.call_count == 2
        mock_writer.close.assert_called_once()

    async def test_tickle_handles_connection_error(self):
        async def fail_open(*_):
            raise OSError("refused")

        with patch('helpers.usb_utils.asyncio.open_connection', side_effect=fail_open):
            await tickle_rtl_tcp('127.0.0.1:1234')  # should not raise


class TestWaitForDevice:
    async def test_returns_immediately_when_present(self):
        from helpers.usb_utils import wait_for_device
        with patch('helpers.usb_utils.find_rtl_sdr_devices', return_value=[MagicMock()]) as find:
            assert await wait_for_device(0, timeout=1.0, interval=0.01) is True
        assert find.call_count == 1

    async def test_waits_until_device_appears(self):
        from helpers.usb_utils import wait_for_device
        results = [[], [], [MagicMock()]]
        with patch('helpers.usb_utils.find_rtl_sdr_devices', side_effect=results):
            assert await wait_for_device(0, timeout=5.0, interval=0.01) is True

    async def test_times_out(self):
        from helpers.usb_utils import wait_for_device
        with patch('helpers.usb_utils.find_rtl_sdr_devices', return_value=[]):
            assert await wait_for_device(0, timeout=0.05, interval=0.01) is False

    async def test_index_out_of_range_keeps_waiting(self):
        from helpers.usb_utils import wait_for_device
        with patch('helpers.usb_utils.find_rtl_sdr_devices', return_value=[MagicMock()]):
            assert await wait_for_device(1, timeout=0.05, interval=0.01) is False

    async def test_scan_errors_treated_as_absent(self):
        from helpers.usb_utils import wait_for_device
        results = [Exception('usb backend gone'), [MagicMock()]]
        with patch('helpers.usb_utils.find_rtl_sdr_devices', side_effect=results):
            assert await wait_for_device(0, timeout=5.0, interval=0.01) is True

    async def test_stop_event_aborts_wait(self):
        import asyncio
        from helpers.usb_utils import wait_for_device
        stop = asyncio.Event()
        stop.set()
        with patch('helpers.usb_utils.find_rtl_sdr_devices', return_value=[]):
            assert await wait_for_device(0, timeout=60.0, interval=10.0, stop_event=stop) is False


class TestDescribeDeviceNode:
    def _dev(self, bus=1, address=7):
        dev = MagicMock()
        dev.bus, dev.address = bus, address
        return dev

    def test_missing_node(self):
        from helpers.usb_utils import describe_device_node
        with patch('helpers.usb_utils.get_device_by_index', return_value=self._dev()), \
             patch('helpers.usb_utils.os.path.exists', return_value=False), \
             patch('helpers.usb_utils.os.listdir', return_value=['001', '005']):
            msg = describe_device_node(0)
        assert '/dev/bus/usb/001/007 MISSING' in msg
        assert 'nodes in /dev/bus/usb/001: 001, 005' in msg

    def test_existing_node(self):
        from helpers.usb_utils import describe_device_node
        with patch('helpers.usb_utils.get_device_by_index', return_value=self._dev()), \
             patch('helpers.usb_utils.os.path.exists', return_value=True), \
             patch('helpers.usb_utils.os.access', return_value=True), \
             patch('helpers.usb_utils.os.listdir', return_value=['001', '007']):
            msg = describe_device_node(0)
        assert '/dev/bus/usb/001/007 exists (rw)' in msg

    def test_no_device(self):
        from helpers.usb_utils import describe_device_node
        with patch('helpers.usb_utils.get_device_by_index', return_value=None):
            assert 'no RTL-SDR device at index 0' == describe_device_node(0)

    def test_scan_error(self):
        from helpers.usb_utils import describe_device_node
        with patch('helpers.usb_utils.get_device_by_index', side_effect=Exception('no backend')):
            assert 'USB scan failed' in describe_device_node(0)
