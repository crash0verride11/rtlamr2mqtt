"""
Generic async subprocess manager with ready detection, retry, and clean shutdown.
"""

import asyncio
import os
import signal
import logging
from typing import Callable
from shutil import which

logger = logging.getLogger('rtlamr2mqtt')

# Cache stdbuf path at module load time
_stdbuf_path = which('stdbuf')


class ManagedProcess:
    """
    Manages an external process with:
    - Async start with ready-pattern detection
    - Timeout on ready wait
    - Retry with configurable backoff
    - Clean shutdown (SIGTERM -> SIGKILL)
    - Async line reading, or (drain_output=True) continuous background draining
      of stdout after startup so the child can never block on a full pipe
    """

    def __init__(
        self,
        name: str,
        command: list[str],
        ready_pattern: str,
        ready_timeout: float = 30.0,
        max_retries: int = 5,
        backoff: list[float] | None = None,
        on_retry: Callable | None = None,
        drain_output: bool = False,
        on_output: Callable[[str], None] | None = None,
        quiet_output: Callable[[str], bool] | None = None,
        env: dict[str, str] | None = None,
    ):
        self.name = name
        self.command = command
        self.ready_pattern = ready_pattern
        self.ready_timeout = ready_timeout
        self.max_retries = max_retries
        self.backoff = backoff if backoff is not None else [2, 5, 10, 20, 30]
        self.on_retry = on_retry
        # When drain_output is set, a background task keeps reading stdout after
        # the ready pattern is seen, logging each line and passing it to
        # on_output. Use this for processes whose output is never consumed via
        # read_line() (e.g. rtl_tcp): an unread 64 KiB pipe eventually fills and
        # the child blocks forever on its next write. Do not call read_line()
        # on a drained process.
        self.drain_output = drain_output
        self.on_output = on_output
        # Drained lines for which quiet_output returns True still go to
        # on_output but aren't logged, for chatty output the callback summarises.
        self.quiet_output = quiet_output
        # Extra environment variables for the child (merged over os.environ).
        self.env = env
        self._process: asyncio.subprocess.Process | None = None
        self._drain_task: asyncio.Task | None = None
        # Output lines seen during the most recent start() attempt.
        self.last_output: list[str] = []

    @property
    def is_alive(self) -> bool:
        return self._process is not None and self._process.returncode is None

    async def start(self) -> bool:
        """
        Start the process and wait for the ready pattern in stdout.
        Returns True if the process started and is ready, False otherwise.
        """
        if self.is_alive:
            await self.stop()
        await self._cancel_drain()

        # Prepend stdbuf for line-buffered output if available
        full_command = list(self.command)
        if _stdbuf_path:
            full_command = [_stdbuf_path, '-oL'] + full_command

        logger.info('Starting %s: %s', self.name, ' '.join(full_command))

        try:
            self._process = await asyncio.create_subprocess_exec(
                *full_command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                start_new_session=True,
                env={**os.environ, **self.env} if self.env else None,
            )
        except Exception as e:
            logger.error('Failed to launch %s: %s', self.name, e)
            self._process = None
            return False

        # Wait for ready pattern with timeout
        startup_lines: list[str] = []
        self.last_output = startup_lines
        try:
            ready = await asyncio.wait_for(
                self._wait_for_ready(startup_lines),
                timeout=self.ready_timeout,
            )
            if ready:
                logger.info('%s is ready', self.name)
                if self.drain_output:
                    self._drain_task = asyncio.create_task(
                        self._drain(self._process), name=f'{self.name}-drain',
                    )
            return ready
        except asyncio.TimeoutError:
            logger.error(
                '%s did not become ready within %.1fs (waiting for %r)',
                self.name, self.ready_timeout, self.ready_pattern,
            )
            if startup_lines:
                logger.error(
                    '%s last output before timeout:\n  %s',
                    self.name, '\n  '.join(startup_lines[-20:]),
                )
            else:
                logger.error('%s produced no output before timeout', self.name)
            await self.stop()
            return False

    async def _wait_for_ready(self, startup_lines: list[str]) -> bool:
        """
        Read stdout lines until the ready pattern is found or the process exits.
        Lines are appended to startup_lines so the caller can inspect them on
        timeout.
        """
        while True:
            if self._process.stdout is None:
                return False

            line_bytes = await self._process.stdout.readline()
            if not line_bytes:
                # EOF — process exited
                logger.error('%s exited before becoming ready (exit code: %s)',
                             self.name, self._process.returncode)
                return False

            line = line_bytes.decode('utf-8', errors='replace').strip()
            if line:
                startup_lines.append(line)
                logger.debug('%s: %s', self.name, line)
            if self.ready_pattern in line:
                return True

    async def _drain(self, process: asyncio.subprocess.Process):
        """
        Continuously read a running process's stdout until EOF, logging each
        line at debug level and forwarding it to on_output.
        """
        stdout = process.stdout
        if stdout is None:
            return
        while True:
            try:
                line_bytes = await stdout.readline()
            except ValueError:
                # Line longer than the StreamReader limit; the buffer has been
                # discarded, so keep draining.
                continue
            except Exception as e:  # pragma: no cover - defensive
                logger.warning('Stopped draining %s output: %s', self.name, e)
                return
            if not line_bytes:
                return  # EOF — process exited
            line = line_bytes.decode('utf-8', errors='replace').strip()
            if not line:
                continue
            if not self._is_quiet(line):
                logger.debug('%s: %s', self.name, line)
            if self.on_output:
                try:
                    self.on_output(line)
                except Exception as e:
                    logger.warning('on_output callback for %s failed: %s', self.name, e)

    def _is_quiet(self, line: str) -> bool:
        if self.quiet_output is None:
            return False
        try:
            return bool(self.quiet_output(line))
        except Exception as e:
            logger.warning('quiet_output callback for %s failed: %s', self.name, e)
            return False

    async def _cancel_drain(self):
        task, self._drain_task = self._drain_task, None
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    async def stop(self):
        """
        Stop the process. Sends SIGTERM, waits 5 seconds, then SIGKILL (and
        waits up to 5 more seconds).
        """
        if self._process is None:
            await self._cancel_drain()
            return

        if self._process.returncode is not None:
            # Already exited
            self._process = None
            await self._cancel_drain()
            return

        logger.info('Stopping %s (pid %d)', self.name, self._process.pid)

        try:
            # Signal the entire process group (includes stdbuf child)
            os.killpg(self._process.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(self._process.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                logger.warning('%s did not exit after SIGTERM, sending SIGKILL', self.name)
                try:
                    os.killpg(self._process.pid, signal.SIGKILL)
                except (ProcessLookupError, BrokenPipeError):
                    self._process.kill()
                # Cap post-SIGKILL wait; a process in kernel D-state (stuck I/O)
                # will never exit.
                try:
                    await asyncio.wait_for(self._process.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    logger.error(
                        '%s did not die after SIGKILL — may be stuck in kernel D-state. Continuing shutdown.',
                        self.name,
                    )
        except (ProcessLookupError, BrokenPipeError):
            pass  # Already dead

        # Cancel the drain only after the process is gone so its shutdown
        # output is still read (and logged) while it exits.
        await self._cancel_drain()
        logger.info('%s stopped', self.name)
        self._process = None

    async def restart(self) -> bool:
        """
        Stop then start the process.
        """
        await self.stop()
        return await self.start()

    async def start_with_retry(
        self, give_up: Callable[[list[str]], bool] | None = None,
    ) -> bool:
        """
        Try to start the process, retrying with backoff on failure.

        give_up: optional predicate called with the output of a failed attempt
        (see last_output) before each retry; returning True stops retrying.
        Returns True if the process started successfully, False if all retries
        are exhausted or give_up asked to stop.
        """
        if await self.start():
            return True

        for attempt in range(self.max_retries):
            if give_up is not None and give_up(self.last_output):
                logger.warning('%s: not retrying', self.name)
                return False
            delay = self.backoff[min(attempt, len(self.backoff) - 1)]
            logger.warning(
                '%s failed to start, retry %d/%d in %.1fs',
                self.name, attempt + 1, self.max_retries, delay,
            )
            if self.on_retry:
                try:
                    self.on_retry()
                except Exception as e:
                    logger.warning('on_retry callback for %s failed: %s', self.name, e)
            await asyncio.sleep(delay)
            if await self.start():
                return True

        logger.error('%s failed to start after %d retries', self.name, self.max_retries)
        return False

    async def read_line(self) -> str | None:
        """
        Read one line from the process stdout.
        Returns the stripped line string, or None if the process has exited / stdout closed.
        """
        if self._process is None or self._process.stdout is None:
            return None

        try:
            line_bytes = await self._process.stdout.readline()
        except Exception as e:
            logger.error('Error reading from %s: %s', self.name, e)
            return None

        if not line_bytes:
            # EOF
            return None

        return line_bytes.decode('utf-8', errors='replace').strip()

    async def wait_for_exit(self):
        """
        Wait for the process to exit. Used during intentional shutdown.
        """
        if self._process is not None and self._process.returncode is None:
            await self._process.wait()
