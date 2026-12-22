import asyncio
import pytest
from unittest.mock import AsyncMock, patch
from meter_reader import MeterReader


@pytest.fixture
def mock_rtlamr():
    proc = AsyncMock()
    proc.is_alive = True
    proc.start = AsyncMock(return_value=True)
    proc.start_with_retry = AsyncMock(return_value=True)
    proc.stop = AsyncMock()
    return proc


@pytest.fixture
def mock_rtltcp():
    """rtl_tcp mock whose is_alive tracks stop()/start_with_retry()."""
    proc = AsyncMock()
    state = {'alive': True}
    type(proc).is_alive = property(lambda self: state['alive'])

    async def stop():
        state['alive'] = False

    async def start(give_up=None):
        state['alive'] = True
        return True

    proc.stop = AsyncMock(side_effect=stop)
    proc.start_with_retry = AsyncMock(side_effect=start)
    proc.state = state
    return proc


@pytest.fixture
def reader(sample_config, mock_rtlamr, mock_rtltcp):
    queue = asyncio.Queue()
    shutdown = asyncio.Event()
    return MeterReader(
        config=sample_config,
        rtlamr=mock_rtlamr,
        rtltcp=mock_rtltcp,
        reading_queue=queue,
        shutdown_event=shutdown,
        is_remote=False,
    )


SCM_33 = '{"Time":"2025-05-05T21:25:11Z","Offset":0,"Length":0,"Type":"SCM","Message":{"ID":33333333,"Type":7,"TamperPhy":3,"TamperEnc":2,"Consumption":1978226,"ChecksumVal":60151}}'
SCM_22 = '{"Time":"2025-05-05T21:25:11Z","Offset":0,"Length":0,"Type":"SCM","Message":{"ID":22222222,"Type":7,"TamperPhy":0,"TamperEnc":1,"Consumption":9480653,"ChecksumVal":8042}}'


class TestMeterReaderParsing:
    async def test_valid_reading_enqueued(self, reader, mock_rtlamr, sample_rtlamr_scm_line):
        """A valid SCM reading for a configured meter should be put on the queue."""
        call_count = 0
        async def fake_read_line():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return sample_rtlamr_scm_line
            reader.shutdown_event.set()
            return None
        mock_rtlamr.read_line = fake_read_line

        await reader.run()

        assert reader.reading_queue.qsize() == 1
        reading = await reader.reading_queue.get()
        assert reading['meter_id'] == '33333333'
        assert reading['consumption'] == 1978226

    async def test_non_matching_id_not_enqueued(self, reader, mock_rtlamr):
        """Lines for meters not in config should be ignored."""
        non_matching_line = '{"Time":"2025-05-05T21:25:10Z","Offset":0,"Length":0,"Type":"R900","Message":{"ID":9999999,"Unkn1":163,"NoUse":0,"BackFlow":0,"Consumption":100,"Unkn3":0,"Leak":0,"LeakNow":0}}'
        call_count = 0
        async def fake_read_line():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return non_matching_line
            reader.shutdown_event.set()
            return None
        mock_rtlamr.read_line = fake_read_line

        await reader.run()
        assert reader.reading_queue.qsize() == 0

    async def test_non_json_line_ignored(self, reader, mock_rtlamr):
        """Non-JSON lines (rtlamr debug output) should be silently ignored."""
        call_count = 0
        async def fake_read_line():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return 'set freq 912600155'
            reader.shutdown_event.set()
            return None
        mock_rtlamr.read_line = fake_read_line

        await reader.run()
        assert reader.reading_queue.qsize() == 0


class TestMeterReaderSleepCycle:
    async def test_sleep_cycle_when_all_meters_read(self, sample_config, mock_rtlamr, mock_rtltcp):
        """When sleep_for > 0 and all meters read, processes should be stopped then restarted."""
        sample_config['general']['sleep_for'] = 1
        queue = asyncio.Queue()
        shutdown = asyncio.Event()
        reader = MeterReader(
            config=sample_config,
            rtlamr=mock_rtlamr,
            rtltcp=mock_rtltcp,
            reading_queue=queue,
            shutdown_event=shutdown,
            is_remote=False,
        )

        call_count = 0
        cycle_count = 0
        async def fake_read_line():
            nonlocal call_count, cycle_count
            call_count += 1
            if cycle_count == 0:
                if call_count == 1:
                    return SCM_33
                if call_count == 2:
                    return SCM_22
            cycle_count += 1
            shutdown.set()
            return None
        mock_rtlamr.read_line = fake_read_line

        with patch('meter_reader.usbutil.tickle_rtl_tcp'):
            await reader.run()

        assert mock_rtlamr.stop.call_count >= 1
        assert mock_rtltcp.stop.call_count >= 1
        assert queue.qsize() == 2

    async def test_rtltcp_restarts_after_tickle_kill(
        self, sample_config, mock_rtlamr, mock_rtltcp
    ):
        """
        If rtl_tcp dies after the tickle and rtlamr cannot connect, the sleep
        cycle should restart rtl_tcp and retry rtlamr rather than shutting down.
        """
        sample_config['general']['sleep_for'] = 1
        queue = asyncio.Queue()
        shutdown = asyncio.Event()

        rtltcp_start_count = 0
        async def rtltcp_start_with_retry(give_up=None):
            nonlocal rtltcp_start_count
            rtltcp_start_count += 1
            return True
        mock_rtltcp.start_with_retry = rtltcp_start_with_retry

        # is_alive reflects whether rtl_tcp has been started >= 2 times.
        # On the first start the tickle kills it (is_alive=False), forcing a retry.
        # After the second start it stays alive.
        type(mock_rtltcp).is_alive = property(lambda self: rtltcp_start_count >= 2)

        rtlamr_start_count = 0
        async def rtlamr_start():
            nonlocal rtlamr_start_count
            rtlamr_start_count += 1
            return True
        mock_rtlamr.start = rtlamr_start

        call_count = 0
        cycle_done = False
        async def fake_read_line():
            nonlocal call_count, cycle_done
            call_count += 1
            if not cycle_done:
                if call_count == 1:
                    return SCM_33
                if call_count == 2:
                    cycle_done = True
                    return SCM_22
            shutdown.set()
            return None
        mock_rtlamr.read_line = fake_read_line

        reader = MeterReader(
            config=sample_config,
            rtlamr=mock_rtlamr,
            rtltcp=mock_rtltcp,
            reading_queue=queue,
            shutdown_event=shutdown,
            is_remote=False,
        )

        with patch('meter_reader.usbutil.tickle_rtl_tcp'):
            await reader.run()

        assert rtltcp_start_count == 2
        assert rtlamr_start_count >= 1

    async def test_sleep_cycle_shuts_down_when_all_wake_attempts_exhausted(
        self, sample_config, mock_rtlamr, mock_rtltcp
    ):
        """
        If rtl_tcp keeps dying after the tickle across all retry attempts,
        shutdown_event should be set.
        """
        sample_config['general']['sleep_for'] = 1
        queue = asyncio.Queue()
        shutdown = asyncio.Event()

        mock_rtltcp.start_with_retry = AsyncMock(return_value=True)
        type(mock_rtltcp).is_alive = property(lambda self: False)

        call_count = 0
        async def fake_read_line():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return SCM_33
            return SCM_22
        mock_rtlamr.read_line = fake_read_line

        reader = MeterReader(
            config=sample_config,
            rtlamr=mock_rtlamr,
            rtltcp=mock_rtltcp,
            reading_queue=queue,
            shutdown_event=shutdown,
            is_remote=False,
        )

        with patch('meter_reader.usbutil.tickle_rtl_tcp'):
            await reader.run()

        assert shutdown.is_set()


class TestMeterReaderProcessRestart:
    async def test_restart_on_rtlamr_death(self, reader, mock_rtlamr):
        """If rtlamr dies (read_line returns None), it should be restarted."""
        call_count = 0
        async def fake_read_line():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return None  # Simulate process death
            reader.shutdown_event.set()
            return None
        mock_rtlamr.read_line = fake_read_line
        mock_rtlamr.is_alive = False

        await reader.run()

        # rtl_tcp is alive, so rtlamr gets a single quick attempt
        assert mock_rtlamr.start.call_count == 1

    async def test_shutdown_on_failed_restart(self, reader, mock_rtlamr, mock_rtltcp):
        """If rtlamr can't restart even after an rtl_tcp restart, shut down."""
        mock_rtlamr.read_line = AsyncMock(return_value=None)
        mock_rtlamr.is_alive = False
        mock_rtlamr.start = AsyncMock(return_value=False)
        mock_rtlamr.start_with_retry = AsyncMock(return_value=False)

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.reset_usb_device'):
            await reader.run()

        assert reader.shutdown_event.is_set()
        # one rtl_tcp restart per start_processes attempt
        assert mock_rtltcp.start_with_retry.await_count == 3

    async def test_remote_uses_retry_without_rtltcp_restart(self, sample_config, mock_rtlamr, mock_rtltcp):
        """With a remote rtl_tcp there is nothing local to restart."""
        reader = MeterReader(
            config=sample_config, rtlamr=mock_rtlamr, rtltcp=mock_rtltcp,
            reading_queue=asyncio.Queue(), shutdown_event=asyncio.Event(),
            is_remote=True,
        )
        mock_rtlamr.read_line = AsyncMock(return_value=None)
        mock_rtlamr.is_alive = False
        mock_rtlamr.start_with_retry = AsyncMock(return_value=False)

        await reader.run()

        assert reader.shutdown_event.is_set()
        mock_rtltcp.stop.assert_not_awaited()
        mock_rtltcp.start_with_retry.assert_not_awaited()


def _dying_rtlamr(reader, mock_rtlamr, deaths):
    """read_line returns None (process death) `deaths` times, then shuts down."""
    count = 0
    async def fake_read_line():
        nonlocal count
        count += 1
        if count > deaths:
            reader.shutdown_event.set()
        return None
    mock_rtlamr.read_line = fake_read_line
    mock_rtlamr.is_alive = False


class TestMeterReaderStallRecovery:
    async def test_registers_rtltcp_output_hook(self, reader, mock_rtltcp):
        assert mock_rtltcp.on_output == reader._on_rtltcp_output

    async def test_stall_marker_triggers_immediate_rtltcp_restart(
        self, reader, mock_rtlamr, mock_rtltcp
    ):
        """After rtl_tcp prints 'worker cond timeout', the next rtlamr death restarts rtl_tcp."""
        reader._on_rtltcp_output('worker cond timeout')
        _dying_rtlamr(reader, mock_rtlamr, deaths=1)

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.reset_usb_device') as reset:
            await reader.run()

        mock_rtltcp.stop.assert_awaited()
        mock_rtltcp.start_with_retry.assert_awaited_once()
        mock_rtlamr.start.assert_awaited_once()   # only via start_processes
        mock_rtlamr.start_with_retry.assert_not_awaited()
        reset.assert_called_once_with(0)
        assert reader._rtltcp_stalled is False

    async def test_registers_quiet_filter_for_queue_lines(self, reader, mock_rtltcp):
        from meter_reader import is_rtltcp_queue_line
        assert mock_rtltcp.quiet_output is is_rtltcp_queue_line
        assert is_rtltcp_queue_line('ll+, now 17')
        assert is_rtltcp_queue_line('ll-, now 0')
        assert not is_rtltcp_queue_line('worker cond timeout')

    async def test_unrelated_rtltcp_output_ignored(self, reader):
        reader._on_rtltcp_output('client accepted! localhost 40000')
        assert reader._rtltcp_stalled is False

    async def test_repeated_quick_deaths_restart_rtltcp(self, reader, mock_rtlamr, mock_rtltcp):
        """rtlamr dying quickly twice in a row escalates to an rtl_tcp restart."""
        _dying_rtlamr(reader, mock_rtlamr, deaths=2)

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.reset_usb_device'):
            await reader.run()

        # first death: plain rtlamr restart; second: rtl_tcp restart + rtlamr
        assert mock_rtlamr.start.await_count == 2
        mock_rtltcp.start_with_retry.assert_awaited_once()

    async def test_slow_death_does_not_escalate(self, reader, mock_rtlamr, mock_rtltcp):
        """rtlamr deaths long after startup are restarted individually."""
        _dying_rtlamr(reader, mock_rtlamr, deaths=3)
        clock = iter(range(0, 10_000, 100))  # 100s between each monotonic() call

        with patch('meter_reader.time.monotonic', side_effect=lambda: next(clock)):
            await reader.run()

        assert mock_rtlamr.start.await_count == 3
        mock_rtltcp.start_with_retry.assert_not_awaited()

    async def test_reading_clears_stall_state(self, reader, mock_rtlamr):
        reader._on_rtltcp_output('worker cond timeout')
        reader._quick_deaths = 1
        lines = iter([SCM_33])
        async def fake_read_line():
            try:
                return next(lines)
            except StopIteration:
                reader.shutdown_event.set()
                return None
        mock_rtlamr.read_line = fake_read_line

        await reader.run()

        assert reader._rtltcp_stalled is False
        assert reader._quick_deaths == 0

    async def test_rtlamr_start_failure_escalates_without_retries(
        self, reader, mock_rtlamr, mock_rtltcp
    ):
        """With rtl_tcp alive, one failed rtlamr start goes straight to an rtl_tcp restart."""
        _dying_rtlamr(reader, mock_rtlamr, deaths=1)
        mock_rtlamr.start = AsyncMock(side_effect=[False, True])

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.reset_usb_device') as reset:
            await reader.run()

        assert mock_rtlamr.start.await_count == 2
        mock_rtltcp.start_with_retry.assert_awaited_once()
        mock_rtlamr.start_with_retry.assert_not_awaited()
        reset.assert_called_once()

    async def test_usb_reset_skipped_when_disabled(self, sample_config, mock_rtlamr, mock_rtltcp):
        sample_config['general']['disable_usb_reset'] = True
        reader = MeterReader(
            config=sample_config, rtlamr=mock_rtlamr, rtltcp=mock_rtltcp,
            reading_queue=asyncio.Queue(), shutdown_event=asyncio.Event(),
            is_remote=False,
        )
        reader._on_rtltcp_output('worker cond timeout')
        _dying_rtlamr(reader, mock_rtlamr, deaths=1)

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.reset_usb_device') as reset:
            await reader.run()

        reset.assert_not_called()
        mock_rtltcp.start_with_retry.assert_awaited_once()

    async def test_failure_message_omits_usb_reset_when_disabled(
        self, sample_config, mock_rtlamr, mock_rtltcp, caplog
    ):
        sample_config['general']['disable_usb_reset'] = True
        reader = MeterReader(
            config=sample_config, rtlamr=mock_rtlamr, rtltcp=mock_rtltcp,
            reading_queue=asyncio.Queue(), shutdown_event=asyncio.Event(),
            is_remote=False,
        )
        reader._on_rtltcp_output('worker cond timeout')
        _dying_rtlamr(reader, mock_rtlamr, deaths=1)
        mock_rtltcp.start_with_retry = AsyncMock(return_value=False)

        with patch('meter_reader.usbutil.tickle_rtl_tcp'):
            await reader.run()

        assert reader.shutdown_event.is_set()
        assert 'Failed to restart rtl_tcp and rtlamr — SDR may be unrecoverable' in caplog.text
        assert 'USB reset' not in caplog.text

    async def test_waits_for_device_before_restarting_rtltcp(
        self, sample_config, mock_rtlamr, mock_rtltcp
    ):
        order = []
        async def wait_for_device():
            order.append('wait')
            return True
        async def rtltcp_start(give_up=None):
            order.append('rtl_tcp')
            mock_rtltcp.state['alive'] = True
            return True
        mock_rtltcp.start_with_retry = rtltcp_start
        reader = MeterReader(
            config=sample_config, rtlamr=mock_rtlamr, rtltcp=mock_rtltcp,
            reading_queue=asyncio.Queue(), shutdown_event=asyncio.Event(),
            is_remote=False, wait_for_device=wait_for_device,
        )
        reader._on_rtltcp_output('worker cond timeout')
        _dying_rtlamr(reader, mock_rtlamr, deaths=1)

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.reset_usb_device'):
            await reader.run()

        assert order == ['wait', 'rtl_tcp']

    async def test_shuts_down_when_device_never_returns(
        self, sample_config, mock_rtlamr, mock_rtltcp
    ):
        reader = MeterReader(
            config=sample_config, rtlamr=mock_rtlamr, rtltcp=mock_rtltcp,
            reading_queue=asyncio.Queue(), shutdown_event=asyncio.Event(),
            is_remote=False, wait_for_device=AsyncMock(return_value=False),
        )
        reader._on_rtltcp_output('worker cond timeout')
        _dying_rtlamr(reader, mock_rtlamr, deaths=1)

        with patch('meter_reader.usbutil.reset_usb_device'):
            await reader.run()

        assert reader.shutdown_event.is_set()
        mock_rtltcp.start_with_retry.assert_not_awaited()


class TestStartProcesses:
    async def test_startup_from_stopped(self, reader, mock_rtlamr, mock_rtltcp):
        mock_rtltcp.state['alive'] = False
        with patch('meter_reader.usbutil.tickle_rtl_tcp') as tickle:
            assert await reader.start_processes() is True
        mock_rtltcp.start_with_retry.assert_awaited_once()
        tickle.assert_awaited_once()
        mock_rtlamr.start.assert_awaited_once()

    async def test_restarts_rtltcp_when_tickle_crashes_it(self, reader, mock_rtlamr, mock_rtltcp):
        """rtl_tcp dying on the tickle disconnect (libusb assertion) is retried, not fatal."""
        mock_rtltcp.state['alive'] = False
        tickles = 0
        async def tickle(_host):
            nonlocal tickles
            tickles += 1
            if tickles == 1:
                mock_rtltcp.state['alive'] = False   # crash on first tickle
        with patch('meter_reader.usbutil.tickle_rtl_tcp', side_effect=tickle):
            assert await reader.start_processes() is True
        assert mock_rtltcp.start_with_retry.await_count == 2
        mock_rtlamr.start.assert_awaited_once()

    async def test_gives_up_after_max_attempts(self, reader, mock_rtlamr, mock_rtltcp):
        mock_rtltcp.state['alive'] = False
        mock_rtlamr.start = AsyncMock(return_value=False)
        with patch('meter_reader.usbutil.tickle_rtl_tcp'):
            assert await reader.start_processes() is False
        assert mock_rtlamr.start.await_count == 3
        assert mock_rtltcp.start_with_retry.await_count == 3

    async def test_rtltcp_start_failure_is_fatal(self, reader, mock_rtlamr, mock_rtltcp):
        mock_rtltcp.state['alive'] = False
        mock_rtltcp.start_with_retry = AsyncMock(return_value=False)
        with patch('meter_reader.usbutil.tickle_rtl_tcp'):
            assert await reader.start_processes() is False
        mock_rtlamr.start.assert_not_awaited()

    async def test_remote_uses_rtlamr_retry(self, sample_config, mock_rtlamr, mock_rtltcp):
        reader = MeterReader(
            config=sample_config, rtlamr=mock_rtlamr, rtltcp=mock_rtltcp,
            reading_queue=asyncio.Queue(), shutdown_event=asyncio.Event(),
            is_remote=True,
        )
        with patch('meter_reader.usbutil.tickle_rtl_tcp'):
            assert await reader.start_processes() is True
        mock_rtlamr.start_with_retry.assert_awaited_once()
        mock_rtltcp.start_with_retry.assert_not_awaited()


class TestRtlamrReadyPattern:
    @pytest.mark.parametrize('line', [
        '21:49:56.641522 main.go:125: GainCount: 29',                       # <= v0.9.4
        'time=2026-12-14T00:02:21.247Z level=INFO source=rtlamr@v0.9.7/main.go:148 msg=rtl_tcp GainCount=29',  # >= v0.9.5
    ])
    def test_matches_old_and_slog_formats(self, line):
        from rtlamr2mqtt import RTLAMR_READY_PATTERN
        assert RTLAMR_READY_PATTERN in line


OPEN_FAIL_OUTPUT = [
    'Found 1 device(s):',
    '0:  , , SN:',
    'Using device 0: Generic RTL2832U',
    'usb_open error -4',
    'Failed to open rtlsdr device #0.',
]


NO_DEVICE_OUTPUT = ['No supported devices found.']


class TestRtltcpOpenFailure:
    async def test_gives_up_after_two_open_failures(self, reader, mock_rtlamr, mock_rtltcp, caplog):
        """usb_open failures stop rtl_tcp retries after 2 attempts and log the device node."""
        mock_rtltcp.state['alive'] = False
        verdicts = []
        async def start_with_retry(give_up=None):
            # Simulate ManagedProcess: first attempt + retries, asking give_up each time.
            for _ in range(6):
                verdict = give_up(OPEN_FAIL_OUTPUT)
                verdicts.append(verdict)
                if verdict:
                    return False
            return False
        mock_rtltcp.start_with_retry = start_with_retry

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.is_device_node_missing', return_value=False), \
             patch('meter_reader.usbutil.describe_device_node',
                   return_value='bus 1 address 7: open(O_RDWR) FAILED') as describe:
            assert await reader.start_processes() is False

        assert verdicts == [False, True]
        assert describe.call_count == 2
        assert 'open(O_RDWR) FAILED' in caplog.text
        assert 'exiting so the container restarts' in caplog.text
        mock_rtlamr.start.assert_not_awaited()

    async def test_other_failures_do_not_give_up(self, reader, mock_rtltcp):
        """Unrelated failures use the normal retries and don't count as open failures."""
        mock_rtltcp.state['alive'] = False
        verdicts = []
        async def start_with_retry(give_up=None):
            for output in (['bind error'], OPEN_FAIL_OUTPUT, ['bind error'], OPEN_FAIL_OUTPUT):
                verdicts.append(give_up(output))
            return False
        mock_rtltcp.start_with_retry = start_with_retry

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader.usbutil.is_device_node_missing', return_value=False), \
             patch('meter_reader.usbutil.describe_device_node', return_value='x'):
            assert await reader.start_processes() is False

        # an unrelated failure in between doesn't reset the count
        assert verdicts == [False, False, False, True]

    async def test_missing_node_gives_up_at_once(self, reader, mock_rtltcp, caplog):
        """No node for the dongle's new address: only a container restart helps."""
        mock_rtltcp.state['alive'] = False
        verdicts = []
        async def start_with_retry(give_up=None):
            verdicts.append(give_up(OPEN_FAIL_OUTPUT))
            return False
        mock_rtltcp.start_with_retry = start_with_retry

        with patch('meter_reader.usbutil.is_device_node_missing', return_value=True), \
             patch('meter_reader.usbutil.describe_device_node', return_value='x'):
            assert await reader.start_processes() is False

        assert verdicts == [True]
        assert 'no device node for it' in caplog.text

    def _scripted_starts(self, mock_rtltcp, outputs):
        """start_with_retry that fails with each output in turn, then succeeds."""
        outputs = list(outputs)
        async def start_with_retry(give_up=None):
            while outputs:
                if give_up(outputs.pop(0)):
                    return False
            mock_rtltcp.state['alive'] = True
            return True
        mock_rtltcp.state['alive'] = False
        mock_rtltcp.start_with_retry = AsyncMock(side_effect=start_with_retry)

    async def test_dongle_off_the_bus_waits_instead_of_backing_off(self, reader, mock_rtltcp):
        """2026-12-17: open failure, gone, gone, then back at a new address."""
        reader.wait_for_device = AsyncMock(return_value=True)
        self._scripted_starts(mock_rtltcp, [OPEN_FAIL_OUTPUT, NO_DEVICE_OUTPUT, NO_DEVICE_OUTPUT])

        with patch('meter_reader.usbutil.tickle_rtl_tcp'), \
             patch('meter_reader._NO_DEVICE_INTERVAL', 0), \
             patch('meter_reader.usbutil.is_device_node_missing', return_value=False), \
             patch('meter_reader.usbutil.describe_device_node', return_value='x'):
            assert await reader.start_processes() is True

        assert reader.wait_for_device.await_count == 3
        assert mock_rtltcp.start_with_retry.await_count == 3

    async def test_no_device_polling_is_bounded(self, reader, mock_rtltcp):
        """sysfs lists a device rtl_tcp never finds: eventually give up."""
        reader.wait_for_device = AsyncMock(return_value=True)
        self._scripted_starts(mock_rtltcp, [NO_DEVICE_OUTPUT] * 100)

        with patch('meter_reader._NO_DEVICE_INTERVAL', 0):
            assert await reader.start_processes() is False

        assert mock_rtltcp.start_with_retry.await_count == 31

    async def test_shutdown_stops_no_device_polling(self, reader, mock_rtltcp):
        reader.wait_for_device = AsyncMock(return_value=True)
        self._scripted_starts(mock_rtltcp, [NO_DEVICE_OUTPUT] * 100)
        reader.shutdown_event.set()

        with patch('meter_reader._NO_DEVICE_INTERVAL', 0):
            assert await reader.start_processes() is False

        assert mock_rtltcp.start_with_retry.await_count == 1


class TestRtltcpSendQueue:
    """rtl_tcp's 'll+, now N' lines: warn on a long backlog, summarise otherwise."""

    def _feed(self, reader, *lengths):
        for n in lengths:
            reader._on_rtltcp_output(f'll{"+" if n else "-"}, now {n}')

    async def test_short_backlogs_are_silent(self, reader, caplog):
        caplog.set_level('DEBUG', logger='rtlamr2mqtt')
        self._feed(reader, *range(1, 18), 0, *range(1, 10), 0)
        assert caplog.text == ''

    async def test_long_backlog_warns_once_and_reports_catch_up(self, reader, caplog):
        caplog.set_level('INFO', logger='rtlamr2mqtt')
        reader._on_rtltcp_output('set sample rate 2359296')
        self._feed(reader, *range(1, 151), 120, 0)
        warnings = [r for r in caplog.records if r.levelname == 'WARNING']
        assert len(warnings) == 1
        assert '100 sample buffers (5.6s)' in warnings[0].getMessage()
        assert 'caught up with rtl_tcp (backlog peaked at 150 buffers, 8.3s' in caplog.text

    async def test_new_client_resets_backlog_state(self, reader, caplog):
        caplog.set_level('INFO', logger='rtlamr2mqtt')
        self._feed(reader, 100)
        reader._on_rtltcp_output('client accepted! localhost 55462')
        self._feed(reader, 1, 0)
        assert 'caught up' not in caplog.text
        self._feed(reader, 100)
        assert sum(r.levelname == 'WARNING' for r in caplog.records) == 2

    async def test_periodic_debug_summary_of_peak(self, reader, caplog):
        caplog.set_level('DEBUG', logger='rtlamr2mqtt')
        reader._on_rtltcp_output('set sample rate 2359296')
        self._feed(reader, 17, 0)
        reader._queue_summary_at -= 601
        self._feed(reader, 3)
        assert 'send queue peaked at 17 buffers (0.9s of samples) in the last 10 min' in caplog.text
        assert reader._queue_peak == 3
