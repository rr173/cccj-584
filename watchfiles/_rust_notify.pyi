from typing import Literal, Protocol

from typing_extensions import Self

__all__ = 'RustNotify', 'WatchfilesRustInternalError'

__version__: str
"""The package version as defined in `Cargo.toml`, modified to match python's versioning semantics."""

class AbstractEvent(Protocol):
    def is_set(self) -> bool: ...

class RustNotify:
    """
    Interface to the Rust [notify](https://crates.io/crates/notify) crate which does
    the heavy lifting of watching for file changes and grouping them into events.
    """

    def __init__(
        self,
        watch_paths: list[str],
        debug: bool,
        force_polling: bool,
        poll_delay_ms: int,
        recursive: bool,
        ignore_permission_denied: bool,
    ) -> None:
        """
        Create a new `RustNotify` instance and start a thread to watch for changes.

        `FileNotFoundError` is raised if any of the paths do not exist.

        Args:
            watch_paths: file system paths to watch for changes, can be directories or files
            debug: if true, print details about all events to stderr
            force_polling: if true, always use polling instead of file system notifications
            poll_delay_ms: delay between polling for changes, only used if `force_polling=True`
            recursive: if `True`, watch for changes in sub-directories recursively, otherwise watch only for changes in
                the top-level directory, default is `True`.
            ignore_permission_denied: if `True`, permission denied errors are ignored while watching changes.
        """
    def watch(
        self,
        debounce_ms: int,
        step_ms: int,
        timeout_ms: int,
        stop_event: AbstractEvent | None,
    ) -> set[tuple[int, str]] | Literal['signal', 'stop', 'timeout']:
        """
        Watch for changes.

        This method will wait `timeout_ms` milliseconds for changes, but once a change is detected,
        it will group changes and return in no more than `debounce_ms` milliseconds.

        The GIL is released during a `step_ms` sleep on each iteration to avoid
        blocking python.

        Args:
            debounce_ms: maximum time in milliseconds to group changes over before returning.
            step_ms: interval in milliseconds between checks for new changes; once at least one change
                has been detected, changes are yielded if no further changes are detected within this interval.
            timeout_ms: maximum time in milliseconds to wait for changes before returning,
                `0` means wait indefinitely, `debounce_ms` takes precedence over `timeout_ms` once
                a change is detected.
            stop_event: event to check on every iteration to see if this function should return early.
                The event should be an object which has an `is_set()` method which returns a boolean.

        Returns:
            See below.

        Return values have the following meanings:

        * Change details as a `set` of `(event_type, path)` tuples, the event types are ints which match
          [`Change`][watchfiles.Change], `path` is a string representing the path of the file that changed
        * `'signal'` string, if a signal was received
        * `'stop'` string, if the `stop_event` was set
        * `'timeout'` string, if `timeout_ms` was exceeded
        """
    def watch_mode(self, path: str) -> str:
        """
        Return the watch mode currently in effect for one watched root, either `'native'` or
        `'poll'`. A native watcher that could not be created falls back to `'poll'`.

        Raises:
            ValueError: if `path` is not one of the watched roots.
        """
    def watch_modes(self) -> list[tuple[str, str]]:
        """Return `(path, mode)` pairs for every watched root."""
    def set_watch_mode(self, path: str, force_polling: bool) -> str:
        """
        Replace the watcher of a single root at runtime, returning the mode now in effect
        (`'native'` or `'poll'`). The replacement is built before the old watcher is dropped and
        other roots keep their watcher threads throughout. Events already queued by the old
        watcher, together with the fresh snapshot taken by the new one, ensure the net stable
        changes are still delivered.

        Raises:
            ValueError: if `path` is not one of the watched roots.
            RuntimeError: if the watcher has been closed.
        """
    def pause_polling(self, path: str) -> None:
        """
        Stop the poll thread of a root that is polling, so its directory reads and notifications
        pause until [`resume_polling`][watchfiles._rust_notify.RustNotify.resume_polling] is
        called. Native watchers cannot be paused.

        Raises:
            ValueError: if `path` is not one of the watched roots.
            RuntimeError: if the root uses native notifications or the watcher is closed.
        """
    def resume_polling(self, path: str) -> None:
        """
        Recreate a paused polling watcher. It takes a fresh directory snapshot, so the next
        scans emit the net additions, modifications and deletions that settled while reads were
        paused; intermediate states that disappeared are not replayed.
        """
    def is_polling_paused(self, path: str) -> bool:
        """Whether directory reads of a polling root are currently paused."""
    def __enter__(self) -> Self:
        """
        Does nothing, but allows `RustNotify` to be used as a context manager.

        !!! note

            The watching thead is created when an instance is initiated, not on `__enter__`.
        """
    def __exit__(self, *args: object) -> None:
        """
        Calls [`close`][watchfiles._rust_notify.RustNotify.close].
        """
    def close(self) -> None:
        """
        Stops the watching thread. After `close` is called, the `RustNotify` instance can no
        longer be used, calls to [`watch`][watchfiles._rust_notify.RustNotify.watch] will raise a `RuntimeError`.

        !!! note

            `close` is not required, just deleting the `RustNotify` instance will kill the thread
            implicitly.

            As per [#163](https://github.com/samuelcolvin/watchfiles/issues/163) `close()` is only required because
            in the event of an error, the traceback in `sys.exc_info` keeps a reference to `watchfiles.watch`'s
            frame, so you can't rely on the `RustNotify` object being deleted, and thereby stopping
            the watching thread.
        """

class WatchfilesRustInternalError(RuntimeError):
    """
    Raised when RustNotify encounters an unknown error.

    If you get this a lot, please check [github](https://github.com/samuelcolvin/watchfiles/issues) issues
    and create a new issue if your problem is not discussed.
    """
