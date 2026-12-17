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
import time
from random import randrange
from struct import pack
import usb.core

# USBDEVFS_RESET ioctl — equivalent to the usbreset utility.
# Operates below libusb and works when libusb_reset_device() itself fails.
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


def find_rtl_sdr_devices():
    """
    Find all connected RTL-SDR devices.
    Returns a list of pyusb device objects.
    """
    sdl_file_path = os.path.join(os.path.dirname(__file__), 'sdl_ids.txt')
    known_ids = load_id_file(sdl_file_path)
    devices_found = []
    for dev in usb.core.find(find_all=True):
        for known_dev in known_ids:
            vid, pid = known_dev.split(':')
            if dev.idVendor == int(vid, 16) and dev.idProduct == int(pid, 16):
                devices_found.append(dev)
                break
    return devices_found


def get_device_by_index(index):
    """
    Get the RTL-SDR device at the given index.
    Returns the pyusb device object, or None if index is out of range.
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
        try:
            devices = await asyncio.to_thread(find_rtl_sdr_devices)
        except Exception as e:  # usb.core.USBError, NoBackendError, ...
            logger.debug('USB device scan failed: %s', e)
            devices = []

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


def _sysfs_summary(device):
    """Sysfs name, devnum and interface-0 driver for a pyusb device."""
    try:
        ports = device.port_numbers
    except Exception:
        ports = None
    if not ports:
        return 'sysfs ?'
    name = f'{device.bus}-{".".join(str(p) for p in ports)}'
    base = f'/sys/bus/usb/devices/{name}'
    parts = [f'sysfs {name}']
    try:
        with open(f'{base}/devnum', encoding='ascii') as f:
            parts.append(f'devnum {f.read().strip()}')
    except OSError:
        parts.append('devnum ?')
    try:
        driver = os.path.basename(os.readlink(f'{base}:1.0/driver'))
    except OSError:
        driver = 'none'
    parts.append(f'iface0 driver {driver}')
    return ', '.join(parts)


def describe_device_node(device_index):
    """
    Describe the RTL-SDR at device_index and its usbfs node, for diagnosing
    rtl_tcp `usb_open error` failures inside a container.

    libusb finds devices through sysfs but opens them through
    /dev/bus/usb/<bus>/<address>. Reports the sysfs view (name, devnum,
    interface driver), whether the node exists, whether its char device
    number matches the bus/address, and the result of really opening it.
    """
    try:
        device = get_device_by_index(device_index)
    except Exception as e:  # usb.core.USBError, NoBackendError, ...
        return f'USB scan failed: {e}'
    if device is None:
        return f'no RTL-SDR device at index {device_index}'

    bus_dir = f'/dev/bus/usb/{device.bus:03d}'
    node = f'{bus_dir}/{device.address:03d}'
    status = _probe_node(node, device.bus, device.address)
    try:
        present = ', '.join(sorted(os.listdir(bus_dir))) or 'none'
    except OSError as e:
        present = f'unreadable ({e.strerror})'
    return (
        f'bus {device.bus} address {device.address} ({_sysfs_summary(device)}): '
        f'{status}; nodes in {bus_dir}: {present}'
    )


def reset_usb_device(device_index):
    """
    Reset the USB device at the given index.
    Tries libusb reset first; falls back to USBDEVFS_RESET ioctl (usbreset-level)
    when the device is too stuck for libusb to reach — e.g. after a SIGKILL left
    the kernel USB driver state corrupted (usb_open error -4, I/O Error on reset).
    Returns True if any reset method succeeded.
    """
    device = get_device_by_index(device_index)
    if device is None:
        logger.warning('No RTL-SDR device found at index %d', device_index)
        return False

    try:
        device.reset()
        logger.info('USB device at index %d reset successfully', device_index)
        return True
    except usb.core.USBError as e:
        logger.warning(
            'libusb reset failed for device %d: %s — trying ioctl reset', device_index, e
        )

    # Fallback: USBDEVFS_RESET ioctl via /dev/bus/usb/<bus>/<address>.
    # This is what the usbreset utility does and works at a lower level than
    # libusb when the kernel driver state is too corrupted for libusb to succeed.
    try:
        dev_path = f'/dev/bus/usb/{device.bus:03d}/{device.address:03d}'
        with open(dev_path, 'wb') as f:
            fcntl.ioctl(f, _USBDEVFS_RESET, 0)
        logger.info('USB device at index %d reset via ioctl', device_index)
        time.sleep(2.0)  # allow the device to re-enumerate
        return True
    except Exception as e:
        logger.warning('ioctl reset also failed for device %d: %s', device_index, e)
        return False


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