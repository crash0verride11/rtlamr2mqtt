import errno
import os
import shutil
import pytest
from unittest.mock import patch, MagicMock, AsyncMock
import helpers.usb_utils as uu
from helpers.usb_utils import load_id_file, find_rtl_sdr_devices, get_device_by_index, tickle_rtl_tcp


class FakeUsb:
    """A fake /sys/bus/usb/devices and /dev/bus/usb in a temp directory."""

    def __init__(self, root):
        self.real = root / 'sys' / 'devices'
        self.sysfs = root / 'sys' / 'bus'
        self.dev = root / 'dev'
        for d in (self.real, self.sysfs, self.dev / '001'):
            d.mkdir(parents=True)

    def plug(self, name, address, vid_pid='0bda:2838', node=True):
        """Add a device, or move an existing one to a new address."""
        vid, pid = vid_pid.split(':')
        d = self.real / name
        d.mkdir(exist_ok=True)
        for attr, value in (('busnum', '1'), ('devnum', str(address)),
                            ('idVendor', vid), ('idProduct', pid)):
            (d / attr).write_text(value + '\n')
        link = self.sysfs / name
        if not link.exists():
            link.symlink_to(d)
        if node:
            self.add_node(address)

    def unplug(self, name):
        (self.sysfs / name).unlink()
        shutil.rmtree(self.real / name)

    def add_node(self, address):
        # /dev/null stands in for the usbfs node: a char device we can open.
        (self.dev / '001' / f'{address:03d}').symlink_to('/dev/null')


@pytest.fixture
def fake_usb(tmp_path):
    fake = FakeUsb(tmp_path)
    with patch.object(uu, '_SYSFS_USB_DEVICES', str(fake.sysfs)), \
         patch.object(uu, '_USBFS_ROOT', str(fake.dev)):
        yield fake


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
    def test_finds_matching_device(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        (fake_usb.sysfs / '1-1.4:1.0').mkdir()  # interfaces are not devices
        [device] = find_rtl_sdr_devices()
        assert (device.name, device.bus, device.address) == ('1-1.4', 1, 31)
        assert device.node.endswith('/001/031')

    def test_no_devices(self, fake_usb):
        assert find_rtl_sdr_devices() == []

    def test_ignores_non_rtlsdr(self, fake_usb):
        fake_usb.plug('1-1', 2, vid_pid='05e3:0608')
        assert find_rtl_sdr_devices() == []

    def test_no_sysfs(self, fake_usb):
        fake_usb.sysfs.rmdir()
        assert find_rtl_sdr_devices() == []

    def test_device_vanishing_mid_scan_is_skipped(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        (fake_usb.real / '1-1.4' / 'idProduct').unlink()
        assert find_rtl_sdr_devices() == []

    def test_sees_new_address_after_reenumeration(self, fake_usb):
        """The 2026-12-17 stall: pyusb kept reporting 31 after the move to 35."""
        fake_usb.plug('1-1.4', 31)
        assert get_device_by_index(0).address == 31
        fake_usb.unplug('1-1.4')
        assert get_device_by_index(0) is None
        fake_usb.plug('1-1.4', 35)
        assert get_device_by_index(0).address == 35

    def test_order_matches_libusb(self, fake_usb):
        """libusb prepends devices while walking them in path order."""
        for name, address in (('1-1.2', 8), ('1-1.10', 9), ('1-1.4', 5)):
            fake_usb.plug(name, address)
        assert [d.name for d in find_rtl_sdr_devices()] == ['1-1.4', '1-1.2', '1-1.10']


class TestGetDeviceByIndex:
    def test_get_first_device(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        assert get_device_by_index(0).name == '1-1.4'

    def test_index_out_of_range(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        assert get_device_by_index(5) is None

    def test_no_devices(self, fake_usb):
        assert get_device_by_index(0) is None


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

    async def test_stop_event_aborts_wait(self):
        import asyncio
        from helpers.usb_utils import wait_for_device
        stop = asyncio.Event()
        stop.set()
        with patch('helpers.usb_utils.find_rtl_sdr_devices', return_value=[]):
            assert await wait_for_device(0, timeout=60.0, interval=10.0, stop_event=stop) is False


class TestDescribeDeviceNode:
    def test_healthy_node(self, fake_usb):
        fake_usb.plug('1-1.4', 35)
        with patch.object(uu.os, 'major', return_value=189), \
             patch.object(uu.os, 'minor', return_value=34):
            msg = uu.describe_device_node(0)
        assert 'bus 1 address 35 (sysfs 1-1.4, iface0 driver none)' in msg
        assert '/001/035 exists (rw), char 189:34 ok, open(O_RDWR) ok' in msg
        assert msg.endswith('/001: 035')

    def test_node_missing_after_reenumeration(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        fake_usb.plug('1-1.4', 35, node=False)
        msg = uu.describe_device_node(0)
        assert 'bus 1 address 35' in msg
        assert '/001/035 MISSING' in msg
        assert msg.endswith('/001: 031')

    def test_open_failure_reports_errno(self, fake_usb):
        fake_usb.plug('1-1.4', 35)
        with patch.object(uu.os, 'open', side_effect=OSError(errno.EPERM, 'not permitted')):
            assert 'open(O_RDWR) FAILED EPERM' in uu.describe_device_node(0)

    def test_device_number_mismatch(self, fake_usb):
        fake_usb.plug('1-1.4', 35)  # the node is really /dev/null
        assert 'MISMATCH (expected 189:34)' in uu.describe_device_node(0)

    def test_reports_interface_driver(self, fake_usb):
        fake_usb.plug('1-1.4', 35)
        iface = fake_usb.sysfs / '1-1.4:1.0'
        iface.mkdir()
        (iface / 'driver').symlink_to('../drivers/dvb_usb_rtl28xxu')
        assert 'iface0 driver dvb_usb_rtl28xxu' in uu.describe_device_node(0)

    def test_no_device(self, fake_usb):
        assert uu.describe_device_node(0) == 'no RTL-SDR device at index 0'


class TestIsDeviceNodeMissing:
    def test_node_present(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        assert uu.is_device_node_missing(0) is False

    def test_node_missing_after_reenumeration(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        fake_usb.plug('1-1.4', 35, node=False)
        assert uu.is_device_node_missing(0) is True

    def test_device_off_the_bus(self, fake_usb):
        assert uu.is_device_node_missing(0) is False


class TestResetUsbDevice:
    def test_resets_current_node(self, fake_usb):
        fake_usb.plug('1-1.4', 31)
        fake_usb.plug('1-1.4', 35)
        with patch.object(uu.os, 'open', return_value=99) as op, \
             patch.object(uu.os, 'close') as close, \
             patch.object(uu.fcntl, 'ioctl') as ioctl:
            assert uu.reset_usb_device(0) is True
        assert op.call_args.args[0].endswith('/001/035')
        ioctl.assert_called_once_with(99, uu._USBDEVFS_RESET, 0)
        close.assert_called_once_with(99)

    def test_missing_node_fails_without_creating_it(self, fake_usb):
        fake_usb.plug('1-1.4', 35, node=False)
        assert uu.reset_usb_device(0) is False
        assert not (fake_usb.dev / '001' / '035').exists()

    def test_no_device(self, fake_usb):
        assert uu.reset_usb_device(0) is False
