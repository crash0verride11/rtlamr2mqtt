"""
Helper functions for USB handling
"""

import asyncio
import errno
import fcntl
import os
import re
import socket
import stat
import logging
from dataclasses import dataclass
from random import randrange
from struct import pack

# Devices are read from sysfs rather than through pyusb/libusb. libusb caches
# its device list per process and refreshes it from udevd hotplug events, which
# don't reach a container, so after the dongle re-enumerates a long-running
# process keeps seeing it at its old address.
_SYSFS_USB_DEVICES = '/sys/bus/usb/devices'
_USBFS_ROOT = '/dev/bus/usb'

# USBDEVFS_RESET ioctl — equivalent to the usbreset utility.
_USBDEVFS_RESET = ord('U') << 8 | 20  # _IO('U', 20) = 21780

logger = logging.getLogger('rtlamr2mqtt')


def load_id_file(sdl_ids_file):
    """
    Load known RTL-SDR device vendor:product IDs from file.
    """
    device_ids = []
    with open(sdl_ids_file, 'r', encoding='utf-8') as f:
        for line in f:
            li = line.strip()
            if re.match(r"^(0[xX])?[A-Fa-f0-9]+:(0[xX])?[A-Fa-f0-9]+$", li):
                device_ids.append(li.lower())
    return device_ids


@dataclass(frozen=True)
class UsbDevice:
    """A USB device as the kernel currently sees it."""
    name: str     # sysfs name: bus-port[.port...], e.g. '1-1.4'
    bus: int
    address: int  # changes every time the device re-enumerates
    vendor_id: int
    product_id: int

    @property
    def node(self):
        """Path of the usbfs node libusb opens for this device."""
        return f'{_USBFS_ROOT}/{self.bus:03d}/{self.address:03d}'


def _read_sysfs(name, attribute):
    with open(f'{_SYSFS_USB_DEVICES}/{name}/{attribute}', encoding='ascii') as f:
        return f.read().strip()


def find_rtl_sdr_devices():
    """
    Find all RTL-SDR devices currently on the USB bus.

    Returns a list of UsbDevice in the order rtl_tcp numbers them (its -d
    index): libusb adds each device to the head of its list while walking them
    in sysfs path order, so the result is in reverse path order.
    """
    sdl_file_path = os.path.join(os.path.dirname(__file__), 'sdl_ids.txt')
    known_ids = {
        tuple(int(part, 16) for part in known.split(':'))
        for known in load_id_file(sdl_file_path)
    }
    try:
        names = os.listdir(_SYSFS_USB_DEVICES)
    except OSError as e:
        logger.debug('Cannot list USB devices: %s', e)
        return []
    found = []
    for name in names:
        if ':' in name:
            continue  # an interface, not a device
        try:
            device = UsbDevice(
                name=name,
                bus=int(_read_sysfs(name, 'busnum')),
                address=int(_read_sysfs(name, 'devnum')),
                vendor_id=int(_read_sysfs(name, 'idVendor'), 16),
                product_id=int(_read_sysfs(name, 'idProduct'), 16),
            )
        except (OSError, ValueError):
            continue  # disappeared while being read
        if (device.vendor_id, device.product_id) in known_ids:
            found.append(device)
    found.sort(
        key=lambda d: os.path.realpath(f'{_SYSFS_USB_DEVICES}/{d.name}').split('/'),
        reverse=True,
    )
    return found


def get_device_by_index(index):
    """
    Get the RTL-SDR device at the given index.
    Returns a UsbDevice, or None if index is out of range.
    """
    devices = find_rtl_sdr_devices()
    if index < len(devices):
        return devices[index]
    return None


async def wait_for_device(device_index, timeout=300.0, interval=1.0, stop_event=None):
    """
    Wait until an RTL-SDR device exists at device_index on the USB bus.

    After a wedge/SIGKILL the dongle can drop off the bus and take minutes to
    re-enumerate. Polling here lets rtl_tcp start as soon as it is back instead
    of burning through rtl_tcp's start retries (and exiting) while it is gone.

    Returns True once the device is present, False on timeout or if stop_event
    is set while waiting.
    """
    loop = asyncio.get_running_loop()
    start = loop.time()
    warned = False
    while True:
        devices = await asyncio.to_thread(find_rtl_sdr_devices)
        if device_index < len(devices):
            if warned:
                logger.info(
                    'RTL-SDR device at index %d is back after %.0fs',
                    device_index, loop.time() - start,
                )
            return True

        elapsed = loop.time() - start
        if elapsed >= timeout:
            logger.error(
                'RTL-SDR device at index %d did not appear within %.0fs (found %d device(s))',
                device_index, timeout, len(devices),
            )
            return False
        if not warned:
            logger.warning(
                'RTL-SDR device at index %d not found on the USB bus (found %d) — '
                'waiting up to %.0fs for it to appear',
                device_index, len(devices), timeout,
            )
            warned = True

        if stop_event is not None:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
                return False  # shutdown requested
            except asyncio.TimeoutError:
                pass
        else:
            await asyncio.sleep(interval)


# Major device number of Linux usbfs nodes (/dev/bus/usb/BBB/DDD).
_USB_DEVICE_MAJOR = 189


def _probe_node(node, bus, address):
    """Stat and actually open a usbfs node; return a short status string."""
    if not os.path.exists(node):
        return f'{node} MISSING'
    parts = [f'{node} exists ({"rw" if os.access(node, os.R_OK | os.W_OK) else "NOT rw"})']

    # The node must be a char device whose number matches this bus/address;
    # a node copied into the container earlier could point at another device.
    try:
        st = os.stat(node)
        expected = (_USB_DEVICE_MAJOR, (bus - 1) * 128 + (address - 1))
        actual = (os.major(st.st_rdev), os.minor(st.st_rdev))
        if not stat.S_ISCHR(st.st_mode):
            parts.append('NOT a char device')
        elif actual == expected:
            parts.append(f'char {actual[0]}:{actual[1]} ok')
        else:
            parts.append(f'char {actual[0]}:{actual[1]} MISMATCH (expected {expected[0]}:{expected[1]})')
    except OSError as e:
        parts.append(f'stat failed ({errno.errorcode.get(e.errno, e.errno)})')

    # A real open exercises what os.access can't: the cgroup device
    # controller and the kernel's usbfs state for the device. libusb's
    # usb_open does the same O_RDWR open.
    try:
        fd = os.open(node, os.O_RDWR | os.O_CLOEXEC)
        os.close(fd)
        parts.append('open(O_RDWR) ok')
    except OSError as e:
        parts.append(f'open(O_RDWR) FAILED {errno.errorcode.get(e.errno, e.errno)} ({e.strerror})')
    return ', '.join(parts)


def _interface_driver(device):
    """Name of the kernel driver bound to interface 0, or 'none'."""
    try:
        return os.path.basename(os.readlink(f'{_SYSFS_USB_DEVICES}/{device.name}:1.0/driver'))
    except OSError:
        return 'none'


def describe_device_node(device_index):
    """
    Describe the RTL-SDR at device_index and its usbfs node, for diagnosing
    rtl_tcp `usb_open error` failures inside a container.

    libusb finds devices through sysfs but opens them through
    /dev/bus/usb/<bus>/<address>. Reports the device's current address and
    interface driver, whether the node exists, whether its char device number
    matches the bus/address, and the result of really opening it.
    """
    device = get_device_by_index(device_index)
    if device is None:
        return f'no RTL-SDR device at index {device_index}'

    bus_dir = os.path.dirname(device.node)
    status = _probe_node(device.node, device.bus, device.address)
    try:
        present = ', '.join(sorted(os.listdir(bus_dir))) or 'none'
    except OSError as e:
        present = f'unreadable ({e.strerror})'
    return (
        f'bus {device.bus} address {device.address} '
        f'(sysfs {device.name}, iface0 driver {_interface_driver(device)}): '
        f'{status}; nodes in {bus_dir}: {present}'
    )


def is_device_node_missing(device_index):
    """
    True if the RTL-SDR is on the bus but this container has no usbfs node for
    its current address. Retrying can't fix that: with `docker --device` the
    nodes are copied once, when the container starts.
    """
    device = get_device_by_index(device_index)
    return device is not None and not os.path.exists(device.node)


def reset_usb_device(device_index):
    """
    Reset the USB device at the given index with the USBDEVFS_RESET ioctl
    (what usbreset and libusb_reset_device use).
    Returns True if the reset succeeded.
    """
    device = get_device_by_index(device_index)
    if device is None:
        logger.warning('No RTL-SDR device found at index %d', device_index)
        return False
    try:
        fd = os.open(device.node, os.O_RDWR | os.O_CLOEXEC)
        try:
            fcntl.ioctl(fd, _USBDEVFS_RESET, 0)
        finally:
            os.close(fd)
    except OSError as e:
        logger.warning('USB reset failed for device %d: %s', device_index, e)
        return False
    logger.info('USB device at index %d reset successfully', device_index)
    return True


async def tickle_rtl_tcp(remote_server):
    """
    Connect to rtl_tcp and change some tuner settings. This has proven to
    reset some receivers that are blocked and producing errors.
    """
    SET_FREQUENCY = 0x01
    SET_SAMPLERATE = 0x02

    parts = remote_server.split(':', 1)
    remote_host = parts[0]
    remote_port = int(parts[1]) if len(parts) > 1 else 1234

    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(remote_host, remote_port),
            timeout=5.0,
        )
        writer.write(pack(">BI", SET_FREQUENCY, int(88e6 + randrange(0, 20) * 1e6)))
        await writer.drain()
        await asyncio.sleep(0.2)
        writer.write(pack(">BI", SET_SAMPLERATE, 2048000))
        await writer.drain()
        writer.close()
        await writer.wait_closed()
    except (OSError, asyncio.TimeoutError) as err:
        logger.debug('Could not tickle rtl_tcp at %s: %s', remote_server, err)