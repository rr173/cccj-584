import logging
import os
import queue
import sys
import threading
import warnings
from collections.abc import AsyncGenerator, Callable, Generator
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio

from ._rust_notify import RustNotify
from .filters import DefaultFilter

__all__ = (
    'Change',
    'FileChange',
    'RootStatus',
    'RootWatchMode',
    'WatchController',
    'awatch',
    'watch',
)
logger = logging.getLogger('watchfiles.main')


class Change(IntEnum):
    """
    Enum representing the type of change that occurred.
    """

    added = 1
    """A new file or directory was added."""
    modified = 2
    """A file or directory was modified, can be either a metadata or data change."""
    deleted = 3
    """A file or directory was deleted."""

    def raw_str(self) -> str:
        return self.name


FileChange = tuple[Change, str]
"""
A tuple representing a file change, first element is a [`Change`][watchfiles.Change] member, second is the path
of the file or directory that changed.
"""

QueueMessage = tuple[str, str, Any]
"""A `(root_path, kind, payload)` message passed from a per-root watcher thread to the async loop."""

if TYPE_CHECKING:
    import asyncio
    from typing import Protocol

    import trio
    from typing_extensions import Self

    AnyEvent = anyio.Event | asyncio.Event | trio.Event

    class AbstractEvent(Protocol):
        def is_set(self) -> bool: ...


def watch(
    *paths: Path | str,
    watch_filter: Callable[['Change', str], bool] | None = DefaultFilter(),  # noqa: B008
    debounce: int = 1_600,
    step: int = 50,
    stop_event: 'AbstractEvent | None' = None,
    rust_timeout: int = 5_000,
    yield_on_timeout: bool = False,
    debug: bool | None = None,
    raise_interrupt: bool = True,
    force_polling: bool | None = None,
    poll_delay_ms: int = 300,
    recursive: bool = True,
    ignore_permission_denied: bool | None = None,
) -> Generator[set[FileChange], None, None]:
    """
    Watch one or more paths and yield a set of changes whenever files change.

    The paths watched can be directories or files, directories are watched recursively - changes in subdirectories
    are also detected.

    #### Force polling

    Notify will fall back to file polling if it can't use file system notifications, but we also force Notify
    to use polling if the `force_polling` argument is `True`; if `force_polling` is unset (or `None`), we enable
    force polling thus:

    * if the `WATCHFILES_FORCE_POLLING` environment variable exists and is not empty:
        * if the value is `false`, `disable` or `disabled`, force polling is disabled
        * otherwise, force polling is enabled
    * otherwise, we enable force polling only if we detect we're running on WSL (Windows Subsystem for Linux)

    It is also possible to change the poll delay between iterations, it can be changed to maintain a good response time
    and an appropiate CPU consumption using the `poll_delay_ms` argument, we change poll delay thus:

    * if file polling is enabled and the `WATCHFILES_POLL_DELAY_MS` env var exists and it is numeric, we use that
    * otherwise, we use the argument value

    Args:
        *paths: filesystem paths to watch.
        watch_filter: callable used to filter out changes which are not important, you can either use a raw callable
            or a [`BaseFilter`][watchfiles.BaseFilter] instance,
            defaults to an instance of [`DefaultFilter`][watchfiles.DefaultFilter]. To keep all changes, use `None`.
        debounce: maximum time in milliseconds to group changes over before yielding them.
        step: interval in milliseconds between checks for new changes; once at least one change has been
            detected, changes are yielded if no further changes are detected within this interval.
        stop_event: event to stop watching, if this is set, the generator will stop iteration,
            this can be anything with an `is_set()` method which returns a bool, e.g. `threading.Event()`.
        rust_timeout: maximum time in milliseconds to wait in the rust code for changes, `0` means no timeout.
        yield_on_timeout: if `True`, the generator will yield upon timeout in rust even if no changes are detected.
        debug: whether to print information about all filesystem changes in rust to stdout, if `None` will use the
            `WATCHFILES_DEBUG` environment variable.
        raise_interrupt: whether to re-raise `KeyboardInterrupt`s, or suppress the error and just stop iterating.
        force_polling: See [Force polling](#force-polling) above.
        poll_delay_ms: delay between polling for changes, only used if `force_polling=True`.
        recursive: if `True`, watch for changes in sub-directories recursively, otherwise watch only for changes in the
            top-level directory, default is `True`.
        ignore_permission_denied: if `True`, will ignore permission denied errors, otherwise will raise them by default.
            Setting the `WATCHFILES_IGNORE_PERMISSION_DENIED` environment variable will set this value too.

    Yields:
        The generator yields sets of [`FileChange`][watchfiles.main.FileChange]s.

    ```py title="Example of watch usage"
    from watchfiles import watch

    for changes in watch('./first/dir', './second/dir', raise_interrupt=False):
        print(changes)
    ```
    """
    force_polling = _default_force_polling(force_polling)
    poll_delay_ms = _default_poll_delay_ms(poll_delay_ms)
    ignore_permission_denied = _default_ignore_permission_denied(ignore_permission_denied)
    debug = _default_debug(debug)
    with RustNotify(
        [str(p) for p in paths], debug, force_polling, poll_delay_ms, recursive, ignore_permission_denied
    ) as watcher:
        while True:
            raw_changes = watcher.watch(debounce, step, rust_timeout, stop_event)
            if raw_changes == 'timeout':
                if yield_on_timeout:
                    yield set()
                else:
                    logger.debug('rust notify timeout, continuing')
            elif raw_changes == 'signal':
                if raise_interrupt:
                    raise KeyboardInterrupt
                else:
                    logger.warning('KeyboardInterrupt caught, stopping watch')
                    return
            elif raw_changes == 'stop':
                return
            else:
                changes = _prep_changes(raw_changes, watch_filter)
                if changes:
                    _log_changes(changes)
                    yield changes
                else:
                    logger.debug('all changes filtered out, raw_changes=%s', raw_changes)


async def awatch(  # C901
    *paths: Path | str,
    watch_filter: Callable[[Change, str], bool] | None = DefaultFilter(),  # noqa: B008
    debounce: int = 1_600,
    step: int = 50,
    stop_event: 'AnyEvent | None' = None,
    rust_timeout: int | None = None,
    yield_on_timeout: bool = False,
    debug: bool | None = None,
    raise_interrupt: bool | None = None,
    force_polling: bool | None = None,
    poll_delay_ms: int = 300,
    recursive: bool = True,
    ignore_permission_denied: bool | None = None,
    controller: 'WatchController | None' = None,
) -> AsyncGenerator[set[FileChange], None]:
    """
    Asynchronous equivalent of [`watch`][watchfiles.watch] using threads to wait for changes.
    Arguments match those of [`watch`][watchfiles.watch] except `stop_event`.

    All async methods use [anyio](https://anyio.readthedocs.io/en/latest/) to run the event loop.

    Unlike [`watch`][watchfiles.watch] `KeyboardInterrupt` cannot be suppressed by `awatch` so they need to be caught
    where `asyncio.run` or equivalent is called.

    Args:
        *paths: filesystem paths to watch.
        watch_filter: matches the same argument of [`watch`][watchfiles.watch].
        debounce: matches the same argument of [`watch`][watchfiles.watch].
        step: matches the same argument of [`watch`][watchfiles.watch].
        stop_event: `anyio.Event` which can be used to stop iteration, see example below.
        rust_timeout: matches the same argument of [`watch`][watchfiles.watch], except that `None` means
            use `1_000` on Windows and `5_000` on other platforms thus helping with exiting on `Ctrl+C` on Windows,
            see [#110](https://github.com/samuelcolvin/watchfiles/issues/110).
        yield_on_timeout: matches the same argument of [`watch`][watchfiles.watch].
        debug: matches the same argument of [`watch`][watchfiles.watch].
        raise_interrupt: This is deprecated, `KeyboardInterrupt` will cause this coroutine to be cancelled and then
            be raised by the top level `asyncio.run` call or equivalent, and should be caught there.
            See [#136](https://github.com/samuelcolvin/watchfiles/issues/136)
        force_polling: if true, always use polling instead of file system notifications, default is `None` where
            `force_polling` is set to `True` if the `WATCHFILES_FORCE_POLLING` environment variable exists.
        poll_delay_ms: delay between polling for changes, only used if `force_polling=True`.
            `poll_delay_ms` can be changed via the `WATCHFILES_POLL_DELAY_MS` environment variable.
        recursive: if `True`, watch for changes in sub-directories recursively, otherwise watch only for changes in the
            top-level directory, default is `True`.
        ignore_permission_denied: if `True`, will ignore permission denied errors, otherwise will raise them by default.
            Setting the `WATCHFILES_IGNORE_PERMISSION_DENIED` environment variable will set this value too.
        controller: an optional [`WatchController`][watchfiles.WatchController] which enables querying and
            changing, while the process keeps running, how each individual root is watched (native notifications
            or polling), pausing and resuming polling, and waiting for a root to become usable again. Each
            root keeps its own independent watcher, so switching one root never interrupts notifications for
            the other roots.

    Yields:
        The generator yields sets of [`FileChange`][watchfiles.main.FileChange]s.

    ```py title="Example of awatch usage"
    import asyncio
    from watchfiles import awatch


    async def main():
        async for changes in awatch('./first/dir', './second/dir'):
            print(changes)


    if __name__ == '__main__':
        try:
            asyncio.run(main())
        except KeyboardInterrupt:
            print('stopped via KeyboardInterrupt')
    ```

    ```py title="Example of awatch usage with a stop event"
    import asyncio
    from watchfiles import awatch


    async def main():
        stop_event = asyncio.Event()

        async def stop_soon():
            await asyncio.sleep(3)
            stop_event.set()

        stop_soon_task = asyncio.create_task(stop_soon())

        async for changes in awatch('/path/to/dir', stop_event=stop_event):
            print(changes)

        # cleanup by awaiting the (now complete) stop_soon_task
        await stop_soon_task


    asyncio.run(main())
    ```
    """
    if raise_interrupt is not None:
        warnings.warn(
            'raise_interrupt is deprecated, KeyboardInterrupt will cause this coroutine to be cancelled and then '
            'be raised by the top level asyncio.run call or equivalent, and should be caught there. See #136.',
            DeprecationWarning,
        )

    if stop_event is None:
        stop_event_: AnyEvent = anyio.Event()
    else:
        stop_event_ = stop_event

    force_polling = _default_force_polling(force_polling)
    poll_delay_ms = _default_poll_delay_ms(poll_delay_ms)
    ignore_permission_denied = _default_ignore_permission_denied(ignore_permission_denied)
    debug = _default_debug(debug)

    if controller is None:
        async for changes in _awatch_legacy(
            paths,
            watch_filter=watch_filter,
            debounce=debounce,
            step=step,
            stop_event=stop_event_,
            rust_timeout=rust_timeout,
            yield_on_timeout=yield_on_timeout,
            debug=debug,
            force_polling=force_polling,
            poll_delay_ms=poll_delay_ms,
            recursive=recursive,
            ignore_permission_denied=ignore_permission_denied,
        ):
            yield changes
    else:
        async with MultiRootWatch(
            paths,
            watch_filter=watch_filter,
            debounce=debounce,
            step=step,
            stop_event=stop_event_,
            rust_timeout=rust_timeout,
            yield_on_timeout=yield_on_timeout,
            debug=debug,
            force_polling=force_polling,
            poll_delay_ms=poll_delay_ms,
            recursive=recursive,
            ignore_permission_denied=ignore_permission_denied,
        ) as manager:
            controller._attach(manager)
            try:
                async for changes in manager:
                    yield changes
            finally:
                controller._detach(manager)


async def _awatch_legacy(
    paths: tuple[Path | str, ...],
    *,
    watch_filter: Callable[[Change, str], bool] | None,
    debounce: int,
    step: int,
    stop_event: 'AnyEvent',
    rust_timeout: int | None,
    yield_on_timeout: bool,
    debug: bool,
    force_polling: bool,
    poll_delay_ms: int,
    recursive: bool,
    ignore_permission_denied: bool,
) -> AsyncGenerator[set[FileChange], None]:
    with RustNotify(
        [str(p) for p in paths], debug, force_polling, poll_delay_ms, recursive, ignore_permission_denied
    ) as watcher:
        timeout = _calc_async_timeout(rust_timeout)
        CancelledError = anyio.get_cancelled_exc_class()

        while True:
            async with anyio.create_task_group() as tg:
                try:
                    raw_changes = await anyio.to_thread.run_sync(watcher.watch, debounce, step, timeout, stop_event)
                except (CancelledError, KeyboardInterrupt):
                    stop_event.set()
                    # suppressing KeyboardInterrupt wouldn't stop it getting raised by the top level asyncio.run call
                    raise
                tg.cancel_scope.cancel()

            if raw_changes == 'timeout':
                if yield_on_timeout:
                    yield set()
                else:
                    logger.debug('rust notify timeout, continuing')
            elif raw_changes == 'stop':
                return
            elif raw_changes == 'signal':
                # in theory the watch thread should never get a signal
                raise RuntimeError('watch thread unexpectedly received a signal')
            else:
                changes = _prep_changes(raw_changes, watch_filter)
                if changes:
                    _log_changes(changes)
                    yield changes
                else:
                    logger.debug('all changes filtered out, raw_changes=%s', raw_changes)


class RootWatchMode:
    """
    String constants describing how a root is watched, returned by
    [`WatchController.status`][watchfiles.WatchController.status] and accepted by
    [`WatchController.set_mode`][watchfiles.WatchController.set_mode].
    """

    native = 'native'
    """Native file system notifications (inotify/FSEvents/ReadDirectoryChangesW)."""

    poll = 'poll'
    """Periodic directory scans (`PollWatcher`)."""


@dataclass(frozen=True)
class RootStatus:
    """
    Runtime status of a single watched root.

    Attributes:
        path: the root path as passed to [`awatch`][watchfiles.awatch].
        mode: one of [`RootWatchMode`][watchfiles.RootWatchMode], the backend currently in effect.
        paused: whether directory reads are currently paused, which is only possible while polling.
        active: whether the root has proven itself usable since its last mode change or resume;
            see [`WatchController.wait_until_active`][watchfiles.WatchController.wait_until_active].
    """

    path: str
    mode: str
    paused: bool
    active: bool


class WatchController:
    """
    Runtime handle for an [`awatch`][watchfiles.awatch] call watching several roots.

    Pass an instance as the `controller` argument of `awatch`. While the service process keeps
    running and the original `async for` subscription stays open, the on-call operator can:

    * list the watched roots and query how each one is currently watched
      ([`statuses`][watchfiles.WatchController.statuses], [`status`][watchfiles.WatchController.status]);
    * switch a single root between native notifications and polling
      ([`set_mode`][watchfiles.WatchController.set_mode] / [`use_polling`][watchfiles.WatchController.use_polling]
      / [`use_native_notifications`][watchfiles.WatchController.use_native_notifications]), without
      rebuilding the watchers of the other roots;
    * wait until a switched or resumed root has proven itself usable
      ([`wait_until_active`][watchfiles.WatchController.wait_until_active]);
    * pause and resume the directory reads of a polling root
      ([`pause_polling`][watchfiles.WatchController.pause_polling],
      [`resume_polling`][watchfiles.WatchController.resume_polling]), used to simulate or recover
      from a volume whose reads are temporarily unavailable.

    All methods are coroutine-safe: blocking work (watcher (re)construction, directory snapshots)
    runs in worker threads, so the event loop and the watchers of healthy roots keep running.
    """

    def __init__(self) -> None:
        self._manager: MultiRootWatch | None = None

    def _attach(self, manager: 'MultiRootWatch') -> None:
        if self._manager is not None:
            raise RuntimeError('a WatchController can only be attached to one awatch() at a time')
        self._manager = manager

    def _detach(self, manager: 'MultiRootWatch') -> None:
        if self._manager is manager:
            self._manager = None

    def _require_manager(self) -> 'MultiRootWatch':
        manager = self._manager
        if manager is None:
            raise RuntimeError(
                'this WatchController is not attached to a running awatch(); '
                'pass it to awatch(..., controller=...) and iterate before calling it'
            )
        return manager

    async def statuses(self) -> tuple[RootStatus, ...]:
        """Return the current [`RootStatus`][watchfiles.RootStatus] of every watched root."""
        return await self._require_manager().statuses()

    async def status(self, path: Path | str) -> RootStatus:
        """Return the current [`RootStatus`][watchfiles.RootStatus] of one watched root."""
        return await self._require_manager().status(str(path))

    async def set_mode(self, path: Path | str, mode: str) -> RootStatus:
        """
        Switch one root to `mode` ([`RootWatchMode.native`][watchfiles.RootWatchMode] or
        [`RootWatchMode.poll`][watchfiles.RootWatchMode]).

        The replacement watcher is built before the old one is dropped, and other roots are not
        touched. On success the root is marked inactive until its new backend proves itself usable;
        await [`wait_until_active`][watchfiles.WatchController.wait_until_active] to observe when
        notifications flow again.
        """
        if mode not in (RootWatchMode.native, RootWatchMode.poll):
            raise ValueError(f'mode must be {RootWatchMode.native!r} or {RootWatchMode.poll!r}, got {mode!r}')
        return await self._require_manager().set_mode(str(path), mode)

    async def use_polling(self, path: Path | str) -> RootStatus:
        """Switch one root to directory polling; equivalent to `set_mode(path, RootWatchMode.poll)`."""
        return await self.set_mode(path, RootWatchMode.poll)

    async def use_native_notifications(self, path: Path | str) -> RootStatus:
        """Switch one root back to native file notifications."""
        return await self.set_mode(path, RootWatchMode.native)

    async def pause_polling(self, path: Path | str) -> None:
        """
        Pause directory reads of a root that is polling.

        The poll watcher thread is stopped until [`resume_polling`][watchfiles.WatchController.resume_polling]
        is called, so the root produces no notifications meanwhile. Native watchers cannot be paused.
        """
        await self._require_manager().pause_polling(str(path))

    async def resume_polling(self, path: Path | str) -> None:
        """
        Resume a paused polling root.

        The new poll watcher takes a fresh directory snapshot, so the next scans deliver the net
        additions, modifications and deletions that settled while reads were paused; intermediate
        states that disappeared before the resume are not replayed.
        """
        await self._require_manager().resume_polling(str(path))

    async def wait_until_active(self, path: Path | str, *, timeout: float | None = None) -> RootStatus:
        """
        Wait until the root's current backend has proven itself usable.

        A root counts as active once either a change from it has been delivered after its last
        switch/resume, or a full poll interval plus a scan has elapsed without backend errors
        (in native mode, the watcher being constructed successfully counts immediately).

        Args:
            path: the watched root path.
            timeout: maximum time to wait in seconds; `None` waits indefinitely.

        Raises:
            TimeoutError: if the root does not become active in time.
        """
        return await self._require_manager().wait_until_active(str(path), timeout=timeout)


class MultiRootWatch:
    """
    Owns one `RustNotify` containing an independent watcher per root, one blocking watcher thread
    per root feeding a queue, and the async loop that re-yields merged change sets to the
    `awatch` subscriber. All mutation goes through `RustNotify`'s per-root methods so a switch on
    one root never stops another root's watcher thread.
    """

    def __init__(
        self,
        paths: tuple[Path | str, ...],
        *,
        watch_filter: Callable[[Change, str], bool] | None,
        debounce: int,
        step: int,
        stop_event: 'AnyEvent',
        rust_timeout: int | None,
        yield_on_timeout: bool,
        debug: bool,
        force_polling: bool,
        poll_delay_ms: int,
        recursive: bool,
        ignore_permission_denied: bool,
    ) -> None:
        self._str_paths = tuple(str(p) for p in paths)
        if len(set(self._str_paths)) != len(self._str_paths):
            raise ValueError('awatch paths must be unique')
        self._watch_filter = watch_filter
        self._debounce = debounce
        self._step = step
        self._stop_event = stop_event
        self._yield_on_timeout = yield_on_timeout
        self._poll_delay_ms = poll_delay_ms

        # short per-watcher timeout: even if one root's reads are paused, healthy roots are
        # drained often. `0` means no timeout, so fall back to the default cap rather than
        # busy-spinning the worker thread.
        timeout = _calc_async_timeout(rust_timeout)
        self._thread_timeout = min(timeout, 200) if timeout > 0 else 200

        self._watcher = RustNotify(
            list(self._str_paths),
            debug,
            force_polling,
            poll_delay_ms,
            recursive,
            ignore_permission_denied,
        )
        self._queues: dict[str, queue.Queue[tuple[str, Any]]] = {p: queue.Queue() for p in self._str_paths}
        self._threads: dict[str, threading.Thread] = {}
        # thread-level shutdown, separate from the async `stop_event` so worker threads can
        # block on it with a timeout
        self._thread_stop = threading.Event()
        # mode/paused state is owned by rust; `_active` tracks usability proven at runtime
        self._active: dict[str, bool] = {p: True for p in self._str_paths}
        self._lock = threading.Lock()
        self._closed = False

    async def __aenter__(self) -> 'Self':
        return self

    async def __aexit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        # stop the blocking watch() calls via both stop events, then close the rust watchers
        self._thread_stop.set()
        self._stop_event.set()
        for thread in self._threads.values():
            thread.join(timeout=2 * (self._thread_timeout / 1000) + 1)
        self._watcher.close()

    def _start_thread(self, path: str) -> None:
        thread = threading.Thread(
            target=self._watch_loop,
            args=(path,),
            name=f'watchfiles-awatch-{path}',
            daemon=True,
        )
        self._threads[path] = thread
        thread.start()

    def _watch_loop(self, path: str) -> None:
        q = self._queues[path]
        while not self._thread_stop.is_set():
            try:
                raw_changes = self._watcher.watch(self._debounce, self._step, self._thread_timeout, self._thread_stop)
            except Exception as exc:  # noqa: BLE001 - forward any backend error to the async loop
                q.put(('error', exc))
                return
            if raw_changes == 'stop':
                return
            if raw_changes == 'signal':
                q.put(('error', RuntimeError('watch thread unexpectedly received a signal')))
                return
            if raw_changes == 'timeout':
                q.put(('timeout', None))
            else:
                q.put(('changes', raw_changes))

    async def __aiter__(self) -> AsyncGenerator[set[FileChange], None]:
        for path in self._str_paths:
            self._start_thread(path)
        try:
            while True:
                if self._stop_event.is_set():
                    return
                # block off-loop so a paused root's empty queue cannot stall other roots
                message = await anyio.to_thread.run_sync(self._next_message)
                if message is None:
                    return
                path, kind, payload = message
                if kind == 'error':
                    raise payload
                if kind == 'timeout':
                    if self._yield_on_timeout:
                        yield set()
                    else:
                        logger.debug('rust notify timeout on %s, continuing', path)
                    continue
                changes = _prep_changes(payload, self._watch_filter)
                if changes:
                    self._mark_active_from_changes(payload)
                    _log_changes(changes)
                    yield changes
                else:
                    logger.debug('all changes filtered out, raw_changes=%s', payload)
        finally:
            self.close()

    def _next_message(self) -> 'QueueMessage | None':
        """Round-robin drain of the per-root queues so every root gets serviced promptly."""
        while not self._thread_stop.is_set():
            for path, q in self._queues.items():
                try:
                    message = q.get_nowait()
                except queue.Empty:
                    continue
                kind, payload = message
                return path, kind, payload
            if self._closed:
                return None
            self._thread_stop.wait(timeout=self._step / 1000)
        return None

    # -- runtime control, invoked from the controller via worker threads -----------------------

    def _snapshot(self, path: str) -> RootStatus:
        mode = self._watcher.watch_mode(path)
        paused = self._watcher.is_polling_paused(path)
        with self._lock:
            active = self._active[path]
        return RootStatus(path=path, mode=mode, paused=paused, active=active)

    async def statuses(self) -> tuple[RootStatus, ...]:
        snapshots = []
        for path in self._str_paths:
            snapshots.append(await anyio.to_thread.run_sync(self._snapshot, path))
        return tuple(snapshots)

    async def status(self, path: str) -> RootStatus:
        self._check_path(path)
        return await anyio.to_thread.run_sync(self._snapshot, path)

    def _set_mode_sync(self, path: str, mode: str) -> RootStatus:
        actual = self._watcher.set_watch_mode(path, mode == RootWatchMode.poll)
        with self._lock:
            # native mode is usable as soon as the watcher exists; polling proves itself on a scan
            self._active[path] = actual == RootWatchMode.native
        return self._snapshot(path)

    async def set_mode(self, path: str, mode: str) -> RootStatus:
        self._check_path(path)
        return await anyio.to_thread.run_sync(self._set_mode_sync, path, mode)

    def _pause_sync(self, path: str) -> None:
        self._watcher.pause_polling(path)
        with self._lock:
            self._active[path] = False

    async def pause_polling(self, path: str) -> None:
        self._check_path(path)
        await anyio.to_thread.run_sync(self._pause_sync, path)

    def _resume_sync(self, path: str) -> RootStatus:
        self._watcher.resume_polling(path)
        with self._lock:
            self._active[path] = False
        return self._snapshot(path)

    async def resume_polling(self, path: str) -> None:
        self._check_path(path)
        await anyio.to_thread.run_sync(self._resume_sync, path)

    def _check_path(self, path: str) -> None:
        if path not in self._queues:
            raise ValueError(f'path {path!r} is not being watched by this awatch()')

    def _mark_active_from_changes(self, raw_changes: set[tuple[int, str]]) -> None:
        with self._lock:
            for path in self._str_paths:
                if not self._active[path] and any(
                    changed == path or changed.startswith(path.rstrip('/') + '/') for _, changed in raw_changes
                ):
                    self._active[path] = True

    async def wait_until_active(self, path: str, *, timeout: float | None) -> RootStatus:
        self._check_path(path)
        deadline = None if timeout is None else anyio.current_time() + timeout
        # one poll interval plus one scan/step slop is enough for a healthy poll watcher to prove
        # itself; native watchers report active immediately after construction
        poll_probe = max(self._poll_delay_ms, self._step) / 1000 + self._step / 1000
        while True:
            status = await self.status(path)
            if status.active:
                return status
            if status.mode == RootWatchMode.poll and not status.paused:
                if deadline is not None and anyio.current_time() + poll_probe >= deadline:
                    # wait out the caller's deadline instead of overrunning it with a full probe
                    await anyio.sleep_until(deadline)
                    status = await self.status(path)
                    if status.active:
                        return status
                    raise TimeoutError(f'root {path!r} did not become active within {timeout} seconds')
                # a full interval elapsed without backend errors: the scan worked
                await anyio.sleep(poll_probe)
                with self._lock:
                    self._active[path] = True
                return self._snapshot(path)
            if deadline is not None and anyio.current_time() >= deadline:
                raise TimeoutError(f'root {path!r} did not become active within {timeout} seconds')
            await anyio.sleep(self._step / 1000)


def _prep_changes(
    raw_changes: set[tuple[int, str]], watch_filter: Callable[[Change, str], bool] | None
) -> set[FileChange]:
    # if we wanted to be really snazzy, we could move this into rust
    changes = {(Change(change), path) for change, path in raw_changes}
    if watch_filter:
        changes = {c for c in changes if watch_filter(c[0], c[1])}
    return changes


def _log_changes(changes: set[FileChange]) -> None:
    if logger.isEnabledFor(logging.INFO):  # pragma: no branch
        count = len(changes)
        plural = '' if count == 1 else 's'
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug('%d change%s detected: %s', count, plural, changes)
        else:
            logger.info('%d change%s detected', count, plural)


def _calc_async_timeout(timeout: int | None) -> int:
    """
    see https://github.com/samuelcolvin/watchfiles/issues/110
    """
    if timeout is None:
        if sys.platform == 'win32':
            return 1_000
        else:
            return 5_000
    else:
        return timeout


def _default_force_polling(force_polling: bool | None) -> bool:
    """
    See docstring for `watch` above for details.

    See samuelcolvin/watchfiles#167 and samuelcolvin/watchfiles#187 for discussion and rationale.
    """
    if force_polling is not None:
        return force_polling
    env_var = os.getenv('WATCHFILES_FORCE_POLLING')
    if env_var:
        return env_var.lower() not in {'false', 'disable', 'disabled'}
    else:
        return _auto_force_polling()


def _default_poll_delay_ms(poll_delay_ms: int) -> int:
    """
    See docstring for `watch` above for details.
    """
    env_var = os.getenv('WATCHFILES_POLL_DELAY_MS')
    if env_var and env_var.isdecimal():
        return int(env_var)
    else:
        return poll_delay_ms


def _default_debug(debug: bool | None) -> bool:
    if debug is not None:
        return debug
    env_var = os.getenv('WATCHFILES_DEBUG')
    return bool(env_var)


def _auto_force_polling() -> bool:
    """
    Whether to auto-enable force polling, it should be enabled automatically only on WSL.

    See samuelcolvin/watchfiles#187 for discussion.
    """
    import platform

    uname = platform.uname()
    return 'microsoft-standard' in uname.release.lower() and uname.system.lower() == 'linux'


def _default_ignore_permission_denied(ignore_permission_denied: bool | None) -> bool:
    if ignore_permission_denied is not None:
        return ignore_permission_denied
    env_var = os.getenv('WATCHFILES_IGNORE_PERMISSION_DENIED')
    return bool(env_var)
