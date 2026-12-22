"""
Async meter reader: reads rtlamr output, parses readings, enqueues them.
Handles sleep/wake cycle and process restart on failure.
"""

import asyncio
import logging
import re
import time
from typing import Awaitable, Callable

import helpers.read_output as ro
import helpers.usb_utils as usbutil

logger = logging.getLogger('rtlamr2mqtt')

# If rtlamr produces no output for this many seconds while the process is still
# alive, declare it stuck and restart both rtlamr and rtl_tcp.
_STUCK_TIMEOUT = 600  # 10 minutes

# rtl_tcp prints this when the dongle delivers no samples for 5 seconds; it then
# drops the client (rtlamr exits on EOF) and goes back to listening. Restarting
# rtlamr alone never helps — rtl_tcp has to reopen the device.
_RTLTCP_STALL_MARKER = 'worker cond timeout'

# An rtlamr that dies within this many seconds of starting, without producing a
# reading, counts as a quick death. Repeated quick deaths mean rtl_tcp is
# accepting connections but not streaming samples.
_QUICK_DEATH_WINDOW = 30.0
_QUICK_DEATH_LIMIT = 2

# Attempts at the full rtl_tcp -> tickle -> rtlamr start sequence.
_MAX_START_ATTEMPTS = 3

# rtl_tcp prints this when it can see the dongle but cannot open it, e.g.
# 'usb_open error -4' when the dongle re-enumerated to a new USB address whose
# /dev node this container doesn't have (`docker --device` copies the nodes
# once, at container start). A restart fixes that, so give up quickly and exit
# non-zero.
_RTLTCP_OPEN_FAILURE_MARKER = 'Failed to open rtlsdr device'
_OPEN_FAILURE_LIMIT = 2

# rtl_tcp prints this when the dongle is off the USB bus. It re-enumerates
# within seconds, so poll for it instead of using rtl_tcp's retry backoff. The
# limit only matters if rtl_tcp keeps missing a device that sysfs lists.
_RTLTCP_NO_DEVICE_MARKER = 'No supported devices found'
_NO_DEVICE_LIMIT = 30
_NO_DEVICE_INTERVAL = 1.0

# rtl_tcp prints 'll+, now N' / 'll-, now N' every time its queue of sample
# buffers waiting to be sent to the client (rtlamr) changes length. When rtlamr
# can't keep up (e.g. the host is busy) that is many lines a second, so they
# aren't logged one by one: warn when the backlog gets long and summarise the
# peak at debug level instead. rtl_tcp drops the oldest buffers beyond its
# limit (-n, default 500). Each buffer is librtlsdr's default 262144 bytes of
# 8-bit I/Q, i.e. 131072 samples (about 55ms at rtlamr's 2359296 samples/s).
_RTLTCP_QUEUE_RE = re.compile(r'^ll[+-], now (\d+)$')
_RTLTCP_QUEUE_LIMIT = 500
_RTLTCP_BUFFER_SAMPLES = 131072
_QUEUE_WARN = 100
_QUEUE_SUMMARY_INTERVAL = 600.0
_RTLTCP_SAMPLE_RATE_RE = re.compile(r'^set sample rate (\d+)$')


def is_rtltcp_queue_line(line: str) -> bool:
    """True for rtl_tcp's per-change queue length lines ('ll+, now N')."""
    return _RTLTCP_QUEUE_RE.match(line) is not None


class MeterReader:
    """
    Reads lines from the rtlamr ManagedProcess, parses meter readings,
    and puts them on the reading queue for the MQTT publisher.
    """

    def __init__(
        self,
        config: dict,
        rtlamr,
        rtltcp,
        reading_queue: asyncio.Queue,
        shutdown_event: asyncio.Event,
        is_remote: bool,
        wait_for_device: Callable[[], Awaitable[bool]] | None = None,
    ):
        """
        wait_for_device: optional coroutine function called before (re)starting
        a local rtl_tcp; it should return True once the SDR is present on the
        USB bus, False if it never appears (the reader then shuts down).
        """
        self.config = config
        self.rtlamr = rtlamr
        self.rtltcp = rtltcp
        self.reading_queue = reading_queue
        self.shutdown_event = shutdown_event
        self.is_remote = is_remote
        self.meter_ids = list(config['meters'].keys())
        self.sleep_for = config['general']['sleep_for']
        self.rtltcp_host = config['general']['rtltcp_host']
        self.wait_for_device = wait_for_device

        # Stall / crash-loop tracking
        self._rtltcp_stalled = False
        self._quick_deaths = 0
        self._rtlamr_started_at = time.monotonic()
        self._reading_since_start = False

        # rtl_tcp send-queue tracking (see _RTLTCP_QUEUE_RE)
        self._sample_rate = 2048000  # rtl_tcp's -s until rtlamr sets its own
        self._queue_behind = False   # warned, waiting for the queue to drain
        self._queue_behind_peak = 0
        self._queue_peak = 0         # since the last debug summary
        self._queue_summary_at = time.monotonic()

        if not is_remote:
            rtltcp.on_output = self._on_rtltcp_output
            rtltcp.quiet_output = is_rtltcp_queue_line

    def _on_rtltcp_output(self, line: str):
        """Watch drained rtl_tcp output for the stall marker and send queue."""
        match = _RTLTCP_QUEUE_RE.match(line)
        if match:
            self._on_rtltcp_queue(int(match.group(1)))
            return
        match = _RTLTCP_SAMPLE_RATE_RE.match(line)
        if match:
            self._sample_rate = int(match.group(1)) or self._sample_rate
        elif line.startswith('client accepted'):
            # A new client starts with an empty queue.
            self._queue_behind = False
        if _RTLTCP_STALL_MARKER in line and not self._rtltcp_stalled:
            logger.warning('rtl_tcp reports the SDR stopped streaming samples (%r)', line)
            self._rtltcp_stalled = True

    def _queue_seconds(self, buffers: int) -> float:
        return buffers * _RTLTCP_BUFFER_SAMPLES / self._sample_rate

    def _on_rtltcp_queue(self, length: int):
        """Warn when rtlamr falls well behind rtl_tcp; summarise the peak otherwise."""
        self._queue_peak = max(self._queue_peak, length)
        if self._queue_behind:
            self._queue_behind_peak = max(self._queue_behind_peak, length)
            if length == 0:
                logger.info(
                    'rtlamr caught up with rtl_tcp (backlog peaked at %d buffers, %.1fs of samples)',
                    self._queue_behind_peak, self._queue_seconds(self._queue_behind_peak),
                )
                self._queue_behind = False
        elif length >= _QUEUE_WARN:
            logger.warning(
                'rtlamr is falling behind: %d sample buffers (%.1fs) queued in rtl_tcp, '
                'which drops samples beyond %d — is the host overloaded?',
                length, self._queue_seconds(length), _RTLTCP_QUEUE_LIMIT,
            )
            self._queue_behind = True
            self._queue_behind_peak = length

        now = time.monotonic()
        if now - self._queue_summary_at >= _QUEUE_SUMMARY_INTERVAL:
            logger.debug(
                'rtl_tcp send queue peaked at %d buffers (%.1fs of samples) in the last %.0f min',
                self._queue_peak, self._queue_seconds(self._queue_peak),
                (now - self._queue_summary_at) / 60,
            )
            self._queue_peak = length
            self._queue_summary_at = now

    def _mark_rtlamr_started(self):
        self._rtlamr_started_at = time.monotonic()
        self._reading_since_start = False

    def _record_rtlamr_death(self):
        """Update the consecutive quick-death counter after rtlamr exits."""
        uptime = time.monotonic() - self._rtlamr_started_at
        if uptime < _QUICK_DEATH_WINDOW and not self._reading_since_start:
            self._quick_deaths += 1
        else:
            self._quick_deaths = 0
        return uptime

    async def run(self):
        """
        Main reading loop. Reads from rtlamr, parses, enqueues.
        Handles sleep/wake cycle and process restarts.
        """
        while not self.shutdown_event.is_set():
            meters_seen = set()

            # Read until shutdown or all meters seen (when sleep_for > 0)
            while not self.shutdown_event.is_set():
                try:
                    line = await asyncio.wait_for(
                        self.rtlamr.read_line(),
                        timeout=_STUCK_TIMEOUT,
                    )
                except asyncio.TimeoutError:
                    logger.warning(
                        'No output from rtlamr for %ds — process appears stuck, restarting',
                        _STUCK_TIMEOUT,
                    )
                    await self.rtlamr.stop()
                    if not self.is_remote:
                        await self.rtltcp.stop()
                    if not await self._restart_rtlamr():
                        self.shutdown_event.set()
                        return
                    continue

                if line is None:
                    # Process died or stdout closed
                    if self.shutdown_event.is_set():
                        break
                    if not self.rtlamr.is_alive:
                        if not await self._handle_rtlamr_death():
                            self.shutdown_event.set()
                            return
                    else:
                        # stdout closed but process alive — avoid tight loop
                        await asyncio.sleep(0.1)
                    continue

                if not line:
                    # Empty line
                    continue

                # Parse the line
                reading = ro.get_message_for_ids(line, self.meter_ids)
                if reading is None:
                    continue

                # Enqueue the reading
                try:
                    self.reading_queue.put_nowait(reading)
                except asyncio.QueueFull:
                    # Drop oldest reading to make room
                    try:
                        self.reading_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                    self.reading_queue.put_nowait(reading)
                    logger.warning('Reading queue full, dropped oldest reading')

                self._reading_since_start = True
                self._quick_deaths = 0
                self._rtltcp_stalled = False
                meters_seen.add(reading['meter_id'])
                logger.debug('Meter %s reading: %s', reading['meter_id'], reading['consumption'])

                # Check if all meters have been read (sleep_for mode)
                if self.sleep_for > 0 and meters_seen == set(self.meter_ids):
                    logger.info('All %d meters read', len(self.meter_ids))
                    break

            # Sleep/wake cycle
            if self.sleep_for > 0 and not self.shutdown_event.is_set():
                await self._sleep_cycle()

            # If sleep_for == 0 and we got here, the inner loop broke due to shutdown
            if self.sleep_for == 0:
                break

    async def _handle_rtlamr_death(self) -> bool:
        """
        rtlamr exited unexpectedly. Decide whether rtlamr alone needs a restart
        or whether rtl_tcp has stopped streaming and must be restarted too.
        Returns True on successful recovery, False if unrecoverable.
        """
        uptime = self._record_rtlamr_death()
        if not self.is_remote and self.rtltcp.is_alive and (
            self._rtltcp_stalled or self._quick_deaths >= _QUICK_DEATH_LIMIT
        ):
            reason = (
                'rtl_tcp reported a sample stall' if self._rtltcp_stalled
                else f'{self._quick_deaths} consecutive quick exits'
            )
            logger.warning(
                'rtlamr died after %.1fs (%s) — restarting rtl_tcp', uptime, reason,
            )
            return await self._restart_rtltcp_and_rtlamr(reset_usb=True)

        logger.warning('rtlamr process died after %.1fs, attempting restart', uptime)
        return await self._restart_rtlamr()

    async def _restart_rtlamr(self) -> bool:
        """
        Restart rtlamr, restarting rtl_tcp first if needed.

        With a local rtl_tcp that is still alive, rtlamr gets a single attempt:
        rtlamr only fails to start when rtl_tcp does not answer, so retrying
        rtlamr just wastes minutes. Escalate straight to an rtl_tcp restart
        (with USB reset unless disabled) instead.
        Returns True on success, False if unrecoverable (caller should shut down).
        """
        if self.is_remote:
            if await self.rtlamr.start_with_retry():
                self._mark_rtlamr_started()
                return True
            logger.error('Failed to restart rtlamr, shutting down')
            return False

        if not self.rtltcp.is_alive:
            logger.warning('rtl_tcp also died, restarting both')
            return await self._restart_rtltcp_and_rtlamr(reset_usb=False)

        if await self.rtlamr.start():
            self._mark_rtlamr_started()
            return True

        logger.warning('rtlamr failed to start with rtl_tcp alive — rtl_tcp appears wedged')
        return await self._restart_rtltcp_and_rtlamr(reset_usb=True)

    async def _restart_rtltcp_and_rtlamr(self, reset_usb: bool) -> bool:
        """
        Stop both processes, optionally reset the USB device, wait for the SDR
        to be present on the bus, then start rtl_tcp and rtlamr.
        Returns True on success, False if unrecoverable.
        """
        do_reset = reset_usb and not self.config['general']['disable_usb_reset']
        logger.warning('Restarting rtl_tcp' + (' with USB reset' if do_reset else ''))

        await self.rtlamr.stop()
        if do_reset:
            usbutil.reset_usb_device(self.config['general']['device_id'])
        await self.rtltcp.stop()
        self._quick_deaths = 0

        if await self.start_processes():
            return True
        logger.error(
            'Failed to restart rtl_tcp and rtlamr%s — SDR may be unrecoverable, shutting down',
            ' after USB reset' if do_reset else '',
        )
        return False

    async def _start_rtltcp(self) -> bool:
        """
        Wait for the SDR to be on the USB bus, then start the local rtl_tcp.

        After a USB error the dongle can drop off the bus and come back at new
        addresses several times:
        - off the bus: go back to polling for it;
        - present but not openable: retry, up to _OPEN_FAILURE_LIMIT failures;
        - present but its device node is missing from this container: give up
          at once, since only a container restart can add the node.
        Returns False if unrecoverable without a restart.
        """
        device_id = self.config['general']['device_id']
        open_failures = 0
        no_device_count = 0
        device_gone = False
        node_missing = False

        def give_up(output: list[str]) -> bool:
            nonlocal open_failures, device_gone, node_missing
            if any(_RTLTCP_NO_DEVICE_MARKER in line for line in output):
                device_gone = self.wait_for_device is not None
                return device_gone
            if not any(_RTLTCP_OPEN_FAILURE_MARKER in line for line in output):
                return False
            open_failures += 1
            logger.warning(
                'rtl_tcp could not open the SDR (%d/%d): %s',
                open_failures, _OPEN_FAILURE_LIMIT,
                usbutil.describe_device_node(device_id),
            )
            node_missing = usbutil.is_device_node_missing(device_id)
            return node_missing or open_failures >= _OPEN_FAILURE_LIMIT

        while True:
            if self.wait_for_device is not None and not await self.wait_for_device():
                logger.error('RTL-SDR device is not present on the USB bus')
                return False

            device_gone = False
            if await self.rtltcp.start_with_retry(give_up=give_up):
                return True

            if device_gone and no_device_count < _NO_DEVICE_LIMIT:
                no_device_count += 1
                await asyncio.sleep(_NO_DEVICE_INTERVAL)
                if self.shutdown_event.is_set():
                    return False
                continue
            break

        if node_missing:
            logger.error(
                'The SDR has a new USB address but this container has no device node for it '
                '— exiting so a container restart picks it up. To recover without a restart, '
                'mount /dev/bus/usb as a volume (see the README)',
            )
        elif open_failures >= _OPEN_FAILURE_LIMIT:
            logger.error(
                'rtl_tcp cannot open the SDR — exiting so the container '
                'restarts with fresh USB device nodes',
            )
        else:
            logger.error('rtl_tcp failed to start')
        return False

    async def start_processes(self) -> bool:
        """
        Start rtl_tcp (if local) and rtlamr from a stopped state. Used at
        startup, on wake from sleep, and when recovering from a wedge.

        Sequence per attempt: wait for the SDR on the USB bus, start rtl_tcp,
        tickle it, pause, confirm rtl_tcp survived the tickle (it can crash on
        the tickle's disconnect — a libusb mutex assertion has been observed),
        then start rtlamr. A local rtlamr gets one try per attempt: against a
        freshly started rtl_tcp it only fails if rtl_tcp is bad, so the next
        attempt restarts rtl_tcp instead of retrying rtlamr.
        Returns True on success, False if unrecoverable.
        """
        for attempt in range(1, _MAX_START_ATTEMPTS + 1):
            if not self.is_remote:
                self._rtltcp_stalled = False
                if not self.rtltcp.is_alive and not await self._start_rtltcp():
                    return False

            logger.debug('Tickling rtl_tcp at %s', self.rtltcp_host)
            await usbutil.tickle_rtl_tcp(self.rtltcp_host)
            # Let rtl_tcp finish tearing down the tickle connection (or crash)
            # before checking it and before rtlamr connects.
            await asyncio.sleep(1.0)

            if not self.is_remote and not self.rtltcp.is_alive:
                logger.warning(
                    'rtl_tcp exited after tickle (attempt %d/%d), restarting it',
                    attempt, _MAX_START_ATTEMPTS,
                )
                continue

            if self.is_remote:
                started = await self.rtlamr.start_with_retry()
            else:
                started = await self.rtlamr.start()
            if started:
                if attempt > 1:
                    logger.info('Processes started on attempt %d/%d', attempt, _MAX_START_ATTEMPTS)
                self._mark_rtlamr_started()
                return True

            if self.is_remote:
                return False
            logger.warning(
                'rtlamr failed to start (attempt %d/%d); rtl_tcp alive=%s — restarting rtl_tcp',
                attempt, _MAX_START_ATTEMPTS, self.rtltcp.is_alive,
            )
            await self.rtltcp.stop()

        logger.error('Failed to start processes after %d attempts', _MAX_START_ATTEMPTS)
        return False

    async def _sleep_cycle(self):
        """
        Stop processes, sleep, restart processes.
        """
        logger.info('Stopping processes for sleep cycle')
        await self.rtlamr.stop()
        if not self.is_remote:
            await self.rtltcp.stop()

        logger.info('Sleeping for %d seconds', self.sleep_for)

        # Cancellable sleep
        sleep_task = asyncio.create_task(asyncio.sleep(self.sleep_for))
        shutdown_task = asyncio.create_task(self.shutdown_event.wait())
        done, pending = await asyncio.wait(
            [sleep_task, shutdown_task],
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        if self.shutdown_event.is_set():
            return

        logger.info('Waking up, restarting processes')
        if not await self.start_processes():
            logger.error('Failed to restart processes after sleep, shutting down')
            self.shutdown_event.set()
