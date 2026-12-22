import asyncio
import os
import pytest
from process_manager import ManagedProcess


@pytest.fixture
def mock_script_dir():
    return os.path.join(os.path.dirname(__file__), '..', 'mock')


class TestManagedProcessStart:
    async def test_start_with_ready_pattern(self, mock_script_dir):
        proc = ManagedProcess(
            name='rtl_tcp',
            command=[os.path.join(mock_script_dir, 'rtl_tcp')],
            ready_pattern='listening...',
            ready_timeout=10.0,
        )
        result = await proc.start()
        assert result is True
        assert proc.is_alive is True
        await proc.stop()

    async def test_start_timeout(self, tmp_path):
        # Script that never prints the ready pattern
        script = tmp_path / 'slow.sh'
        script.write_text('#!/bin/bash\nwhile true; do sleep 1; done\n')
        script.chmod(0o755)
        proc = ManagedProcess(
            name='slow',
            command=[str(script)],
            ready_pattern='READY',
            ready_timeout=1.0,
        )
        result = await proc.start()
        assert result is False
        assert proc.is_alive is False

    async def test_start_process_exits_early(self, tmp_path):
        script = tmp_path / 'fail.sh'
        script.write_text('#!/bin/bash\necho "error"\nexit 1\n')
        script.chmod(0o755)
        proc = ManagedProcess(
            name='fail',
            command=[str(script)],
            ready_pattern='READY',
            ready_timeout=5.0,
        )
        result = await proc.start()
        assert result is False


class TestManagedProcessStop:
    async def test_stop_terminates(self, mock_script_dir):
        proc = ManagedProcess(
            name='rtl_tcp',
            command=[os.path.join(mock_script_dir, 'rtl_tcp')],
            ready_pattern='listening...',
            ready_timeout=10.0,
        )
        await proc.start()
        await proc.stop()
        assert proc.is_alive is False

    async def test_stop_when_not_started(self):
        proc = ManagedProcess(
            name='test',
            command=['echo', 'hello'],
            ready_pattern='hello',
            ready_timeout=5.0,
        )
        # Should not raise
        await proc.stop()


class TestManagedProcessReadLine:
    async def test_read_lines_from_mock_rtlamr(self, mock_script_dir):
        proc = ManagedProcess(
            name='rtlamr',
            command=[os.path.join(mock_script_dir, 'rtlamr')],
            ready_pattern='GainCount:',
            ready_timeout=10.0,
        )
        await proc.start()
        # Read a few lines — the mock outputs JSON lines after the header
        lines_read = []
        for _ in range(3):
            line = await proc.read_line()
            if line is not None:
                lines_read.append(line)
        assert len(lines_read) > 0
        await proc.stop()

    async def test_read_line_returns_none_after_exit(self, tmp_path):
        script = tmp_path / 'quick.sh'
        script.write_text('#!/bin/bash\necho "READY"\necho "line1"\n')
        script.chmod(0o755)
        proc = ManagedProcess(
            name='quick',
            command=[str(script)],
            ready_pattern='READY',
            ready_timeout=5.0,
        )
        await proc.start()
        # Read until we get None (process exited)
        lines = []
        for _ in range(10):
            line = await proc.read_line()
            if line is None:
                break
            lines.append(line)
        assert 'line1' in lines
        assert proc.is_alive is False


class TestManagedProcessRetry:
    async def test_start_with_retry_succeeds(self, mock_script_dir):
        proc = ManagedProcess(
            name='rtl_tcp',
            command=[os.path.join(mock_script_dir, 'rtl_tcp')],
            ready_pattern='listening...',
            ready_timeout=10.0,
            max_retries=3,
            backoff=[0.1, 0.2, 0.3],
        )
        result = await proc.start_with_retry()
        assert result is True
        await proc.stop()

    async def test_on_retry_callback_called(self, tmp_path):
        script = tmp_path / 'fail.sh'
        script.write_text('#!/bin/bash\nexit 1\n')
        script.chmod(0o755)
        callback_count = 0
        def on_retry():
            nonlocal callback_count
            callback_count += 1
        proc = ManagedProcess(
            name='fail',
            command=[str(script)],
            ready_pattern='READY',
            ready_timeout=1.0,
            max_retries=3,
            backoff=[0.1, 0.1, 0.1],
            on_retry=on_retry,
        )
        result = await proc.start_with_retry()
        assert result is False
        assert callback_count == 3

    async def test_on_retry_not_called_on_first_attempt(self, mock_script_dir):
        callback_count = 0
        def on_retry():
            nonlocal callback_count
            callback_count += 1
        proc = ManagedProcess(
            name='rtl_tcp',
            command=[os.path.join(mock_script_dir, 'rtl_tcp')],
            ready_pattern='listening...',
            ready_timeout=10.0,
            on_retry=on_retry,
        )
        result = await proc.start_with_retry()
        assert result is True
        assert callback_count == 0
        await proc.stop()

    async def test_start_with_retry_exhausted(self, tmp_path):
        script = tmp_path / 'fail.sh'
        script.write_text('#!/bin/bash\nexit 1\n')
        script.chmod(0o755)
        proc = ManagedProcess(
            name='fail',
            command=[str(script)],
            ready_pattern='READY',
            ready_timeout=1.0,
            max_retries=2,
            backoff=[0.1, 0.1],
        )
        result = await proc.start_with_retry()
        assert result is False


class TestManagedProcessRestart:
    async def test_restart(self, mock_script_dir):
        proc = ManagedProcess(
            name='rtl_tcp',
            command=[os.path.join(mock_script_dir, 'rtl_tcp')],
            ready_pattern='listening...',
            ready_timeout=10.0,
        )
        await proc.start()
        assert proc.is_alive is True
        result = await proc.restart()
        assert result is True
        assert proc.is_alive is True
        await proc.stop()


class TestManagedProcessDrain:
    async def test_drain_keeps_pipe_from_blocking_child(self, tmp_path):
        """
        A drained process can write far more than a pipe buffer (64 KiB) after
        becoming ready without blocking, and every line reaches on_output.
        """
        done_file = tmp_path / 'done'
        script = tmp_path / 'chatty.sh'
        script.write_text(
            '#!/bin/bash\n'
            'echo READY\n'
            'for i in $(seq 1 5000); do echo "line $i padding padding padding padding"; done\n'
            f'touch {done_file}\n'
            'echo FINISHED\n'
            'while true; do sleep 1; done\n'
        )
        script.chmod(0o755)
        seen = []
        proc = ManagedProcess(
            name='chatty',
            command=[str(script)],
            ready_pattern='READY',
            ready_timeout=5.0,
            drain_output=True,
            on_output=seen.append,
        )
        assert await proc.start() is True
        for _ in range(100):
            if 'FINISHED' in seen:
                break
            await asyncio.sleep(0.05)
        assert done_file.exists()
        assert 'FINISHED' in seen
        assert len(seen) == 5001
        await proc.stop()
        assert proc._drain_task is None

    async def test_on_output_exception_does_not_stop_drain(self, tmp_path):
        script = tmp_path / 'two.sh'
        script.write_text('#!/bin/bash\necho READY\necho one\necho two\nsleep 5\n')
        script.chmod(0o755)
        seen = []
        def on_output(line):
            seen.append(line)
            raise RuntimeError('boom')
        proc = ManagedProcess(
            name='two', command=[str(script)], ready_pattern='READY',
            ready_timeout=5.0, drain_output=True, on_output=on_output,
        )
        assert await proc.start() is True
        for _ in range(100):
            if len(seen) == 2:
                break
            await asyncio.sleep(0.05)
        assert seen == ['one', 'two']
        await proc.stop()

    async def test_quiet_lines_reach_on_output_but_are_not_logged(self, tmp_path, caplog):
        script = tmp_path / 'q.sh'
        script.write_text('#!/bin/bash\necho READY\necho "ll+, now 1"\necho keep\nsleep 5\n')
        script.chmod(0o755)
        seen = []
        proc = ManagedProcess(
            name='q', command=[str(script)], ready_pattern='READY', ready_timeout=5.0,
            drain_output=True, on_output=seen.append,
            quiet_output=lambda line: line.startswith('ll'),
        )
        caplog.set_level('DEBUG', logger='rtlamr2mqtt')
        assert await proc.start() is True
        for _ in range(100):
            if len(seen) == 2:
                break
            await asyncio.sleep(0.05)
        await proc.stop()
        assert seen == ['ll+, now 1', 'keep']
        assert 'q: keep' in caplog.text
        assert 'll+' not in caplog.text

    async def test_no_drain_by_default(self, mock_script_dir):
        proc = ManagedProcess(
            name='rtl_tcp',
            command=[os.path.join(mock_script_dir, 'rtl_tcp')],
            ready_pattern='listening...',
            ready_timeout=10.0,
        )
        assert await proc.start() is True
        assert proc._drain_task is None
        await proc.stop()


class TestManagedProcessGiveUp:
    async def test_give_up_stops_retries(self, tmp_path):
        script = tmp_path / 'openfail.sh'
        script.write_text('#!/bin/bash\necho "usb_open error -4"\nexit 1\n')
        script.chmod(0o755)
        seen = []
        def give_up(output):
            seen.append(list(output))
            return len(seen) >= 2
        proc = ManagedProcess(
            name='openfail', command=[str(script)], ready_pattern='READY',
            ready_timeout=2.0, max_retries=5, backoff=[0.01],
        )
        assert await proc.start_with_retry(give_up=give_up) is False
        assert len(seen) == 2          # 2 attempts, not 6
        assert seen[0] == ['usb_open error -4']

    async def test_last_output_records_startup_lines(self, mock_script_dir):
        proc = ManagedProcess(
            name='rtl_tcp',
            command=[os.path.join(mock_script_dir, 'rtl_tcp')],
            ready_pattern='listening...',
            ready_timeout=10.0,
        )
        assert await proc.start() is True
        assert proc.last_output[-1] == 'listening...'
        await proc.stop()


class TestManagedProcessEnv:
    async def test_env_passed_to_child(self, tmp_path):
        script = tmp_path / 'env.sh'
        script.write_text('#!/bin/bash\necho "LIBUSB_DEBUG=$LIBUSB_DEBUG PATH_SET=${PATH:+yes}"\necho READY\nsleep 5\n')
        script.chmod(0o755)
        proc = ManagedProcess(
            name='env', command=[str(script)], ready_pattern='READY',
            ready_timeout=5.0, env={'LIBUSB_DEBUG': '1'},
        )
        assert await proc.start() is True
        # inherited environment (PATH) is kept alongside the extra variable
        assert proc.last_output[0] == 'LIBUSB_DEBUG=1 PATH_SET=yes'
        await proc.stop()
