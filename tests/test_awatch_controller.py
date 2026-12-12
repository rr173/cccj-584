"""
End-to-end tests for `awatch(..., controller=WatchController())`: runtime per-root mode
switching, paused-read reconciliation, healthy-root isolation and subscription continuity.
"""

from __future__ import annotations

import time
from itertools import pairwise
from pathlib import Path

import anyio
import pytest

from watchfiles import Change, RootWatchMode, WatchController, awatch

pytestmark = pytest.mark.filterwarnings('error')


def _change_paths(changes: set) -> set[str]:
    return {path for _, path in changes}


async def test_controller_reports_roots_and_modes(tmp_path: Path):
    bad = tmp_path / 'bad'
    good = tmp_path / 'good'
    bad.mkdir()
    good.mkdir()
    controller = WatchController()

    async with anyio.create_task_group() as tg:

        async def consume():
            async for _ in awatch(bad, good, controller=controller, rust_timeout=200):
                pass

        tg.start_soon(consume)
        # wait for the subscription to start
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        statuses = {s.path: s for s in await controller.statuses()}
        assert set(statuses) == {str(bad), str(good)}
        assert all(s.mode == RootWatchMode.native for s in statuses.values())
        assert all(s.active and not s.paused for s in statuses.values())

        tg.cancel_scope.cancel()


async def test_controller_not_attached_raises():
    controller = WatchController()
    with pytest.raises(RuntimeError, match='not attached'):
        await controller.statuses()


async def test_switch_single_root_to_polling_and_back(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    controller = WatchController()
    received: list[set] = []

    async with anyio.create_task_group() as tg:

        async def consume():
            async for changes in awatch(
                root, controller=controller, watch_filter=None, rust_timeout=200, poll_delay_ms=100
            ):
                received.append(changes)

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        status = await controller.use_polling(root)
        assert status.mode == RootWatchMode.poll
        assert status.paused is False
        assert (await controller.status(root)).mode == RootWatchMode.poll

        status = await controller.wait_until_active(root, timeout=5)
        assert status.active is True

        status = await controller.use_native_notifications(root)
        assert status.mode == RootWatchMode.native
        # native watchers are usable immediately after construction
        assert (await controller.wait_until_active(root, timeout=5)).active is True

        tg.cancel_scope.cancel()


async def test_changes_still_delivered_to_same_subscription_after_switch(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    controller = WatchController()
    received: list[set] = []

    async with anyio.create_task_group() as tg:

        async def consume():
            async for changes in awatch(
                root, controller=controller, watch_filter=None, rust_timeout=200, poll_delay_ms=100
            ):
                received.append(changes)

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        await controller.use_polling(root)
        await controller.wait_until_active(root, timeout=5)
        (root / 'polled.txt').write_text('x')

        # let the polling backend actually deliver this change before switching again
        poll_deadline = time.monotonic() + 5
        seen_polled: set[str] = set()
        while time.monotonic() < poll_deadline and str(root / 'polled.txt') not in seen_polled:
            await anyio.sleep(0.05)
            seen_polled = {p for batch in received for p in _change_paths(batch)}
        assert str(root / 'polled.txt') in seen_polled

        await controller.use_native_notifications(root)
        # write only once the native watcher is in place
        (root / 'native_again.txt').write_text('y')

        deadline = time.monotonic() + 5
        seen_paths: set[str] = set()
        while time.monotonic() < deadline and str(root / 'native_again.txt') not in seen_paths:
            await anyio.sleep(0.05)
            seen_paths |= {p for batch in received for p in _change_paths(batch)}

        assert str(root / 'polled.txt') in seen_paths
        assert str(root / 'native_again.txt') in seen_paths
        tg.cancel_scope.cancel()


async def test_switching_one_root_does_not_report_other_root(tmp_path: Path):
    a = tmp_path / 'a'
    b = tmp_path / 'b'
    a.mkdir()
    b.mkdir()
    controller = WatchController()
    received: list[set] = []

    async with anyio.create_task_group() as tg:

        async def consume():
            async for changes in awatch(
                a, b, controller=controller, watch_filter=None, rust_timeout=200, poll_delay_ms=100
            ):
                received.append(changes)

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        await controller.use_polling(a)
        await controller.wait_until_active(a, timeout=5)
        # write only in b, which was never switched
        (b / 'only_b.txt').write_text('x')
        await anyio.sleep(0.6)

        all_paths = [p for batch in received for p in _change_paths(batch)]
        assert str(b / 'only_b.txt') in all_paths
        assert not any(str(a) in p for p in all_paths)

        tg.cancel_scope.cancel()


async def test_pause_resume_reconciles_stable_state(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    keep = root / 'keep.txt'
    keep.write_text('v1')
    gone = root / 'gone.txt'
    gone.write_text('bye')
    controller = WatchController()
    received: list[set] = []

    async with anyio.create_task_group() as tg:

        async def consume():
            async for changes in awatch(
                root, controller=controller, watch_filter=None, rust_timeout=200, poll_delay_ms=100
            ):
                received.append(changes)

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        await controller.use_polling(root)
        await controller.wait_until_active(root, timeout=5)
        await controller.pause_polling(root)
        assert (await controller.status(root)).paused is True

        transient = root / 'transient.txt'
        transient.write_text('a')
        transient.unlink()
        keep.write_text('v2' * 100)
        gone.unlink()
        new = root / 'new.txt'
        new.write_text('n')

        await controller.resume_polling(root)
        status = await controller.wait_until_active(root, timeout=5)
        assert status.paused is False

        deadline = time.monotonic() + 5
        seen: set[tuple[Change, str]] = set()
        while time.monotonic() < deadline:
            await anyio.sleep(0.05)
            seen = {c for batch in received for c in batch}
            paths = {p for _, p in seen}
            if {str(keep), str(gone), str(new)}.issubset(paths):
                break

        paths = {p for _, p in seen}
        assert str(keep) in paths
        assert str(gone) in paths
        assert str(new) in paths
        assert str(transient) not in paths
        assert (Change.deleted, str(gone)) in seen
        assert (Change.added, str(new)) in seen

        tg.cancel_scope.cancel()


async def test_healthy_root_keeps_delivering_while_other_root_paused(tmp_path: Path):
    """
    Acceptance scenario: the problem root's directory reads are paused (polling), while a
    healthy root keeps receiving a new file every 300ms. End-to-end notification latency on
    the healthy root must stay well under 1.2s on Linux.
    """
    problem = tmp_path / 'problem'
    healthy = tmp_path / 'healthy'
    problem.mkdir()
    healthy.mkdir()
    controller = WatchController()
    latencies: list[float] = []
    stop = anyio.Event()

    async with anyio.create_task_group() as tg:

        async def consume():
            async for changes in awatch(
                problem,
                healthy,
                controller=controller,
                watch_filter=None,
                rust_timeout=200,
                step=25,
                poll_delay_ms=100,
            ):
                # record the arrival time of each healthy-root notification
                for _, path in changes:
                    if path.startswith(str(healthy)):
                        latencies.append(time.monotonic())

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        await controller.use_polling(problem)
        await controller.wait_until_active(problem, timeout=5)
        await controller.pause_polling(problem)
        assert (await controller.status(problem)).paused is True

        async def writer():
            i = 0
            while not stop.is_set():
                (healthy / f'h{i}.txt').write_text(str(i))
                i += 1
                await anyio.sleep(0.3)

        tg.start_soon(writer)
        # keep the problem root paused through several healthy write cycles
        await anyio.sleep(2.0)
        await controller.resume_polling(problem)
        await controller.wait_until_active(problem, timeout=5)
        await anyio.sleep(0.5)
        stop.set()
        tg.cancel_scope.cancel()

    # a new file every 300ms over ~2.5s should produce a steady stream of notifications;
    # a gap at or above 1.2s would mean the paused problem root blocked the healthy root
    assert len(latencies) >= 6, f'expected ~6+ healthy notifications, got {len(latencies)}'
    gaps = [b - a for a, b in pairwise(latencies)]
    assert max(gaps) < 1.2, f'healthy root gap {max(gaps):.2f}s exceeded 1.2s'


async def test_healthy_root_latency_detailed(tmp_path: Path):
    """Stricter variant measuring actual write-to-notification latency per file."""
    problem = tmp_path / 'problem'
    healthy = tmp_path / 'healthy'
    problem.mkdir()
    healthy.mkdir()
    controller = WatchController()
    arrivals: dict[str, float] = {}
    stop = anyio.Event()

    async with anyio.create_task_group() as tg:

        async def consume():
            async for changes in awatch(
                problem,
                healthy,
                controller=controller,
                watch_filter=None,
                rust_timeout=200,
                step=25,
                poll_delay_ms=100,
            ):
                for _, path in changes:
                    if path.startswith(str(healthy)):
                        arrivals[Path(path).name] = time.monotonic()

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        await controller.use_polling(problem)
        await controller.wait_until_active(problem, timeout=5)
        await controller.pause_polling(problem)

        write_times: dict[str, float] = {}

        async def writer():
            i = 0
            while not stop.is_set():
                name = f'k{i}.txt'
                (healthy / name).write_text(str(i))
                write_times[name] = time.monotonic()
                i += 1
                await anyio.sleep(0.3)

        tg.start_soon(writer)
        await anyio.sleep(1.5)
        await controller.resume_polling(problem)
        await anyio.sleep(0.6)
        stop.set()
        tg.cancel_scope.cancel()

    measured = []
    for name, written in write_times.items():
        if name in arrivals:
            measured.append(arrivals[name] - written)
    assert len(measured) >= 4
    assert max(measured) < 1.2, f'latency {max(measured):.2f}s exceeded 1.2s'


async def test_unknown_path_and_bad_mode(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    controller = WatchController()

    async with anyio.create_task_group() as tg:

        async def consume():
            async for _ in awatch(root, controller=controller, rust_timeout=200):
                pass

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        with pytest.raises(ValueError, match='is not being watched'):
            await controller.status(tmp_path / 'nope')
        with pytest.raises(ValueError, match='mode must be'):
            await controller.set_mode(root, 'carrier-pigeon')

        tg.cancel_scope.cancel()


async def test_duplicate_paths_rejected(tmp_path: Path):
    controller = WatchController()
    with pytest.raises(ValueError, match='must be unique'):
        async for _ in awatch(tmp_path, str(tmp_path), controller=controller):
            pass


async def test_worker_timeout_capped_to_keep_event_loop_responsive(tmp_path: Path):
    """`rust_timeout=0` (no timeout) must not make worker threads busy-spin and starve the loop."""
    root = tmp_path / 'root'
    root.mkdir()
    controller = WatchController()

    async with anyio.create_task_group() as tg:

        async def consume():
            async for _ in awatch(root, controller=controller, rust_timeout=0):
                pass

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        assert controller._manager._thread_timeout == 200
        # the loop remains responsive while nothing changes
        await anyio.sleep(0.3)
        tg.cancel_scope.cancel()


async def test_explicit_small_worker_timeout_respected(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    controller = WatchController()

    async with anyio.create_task_group() as tg:

        async def consume():
            async for _ in awatch(root, controller=controller, rust_timeout=100):
                pass

        tg.start_soon(consume)
        for _ in range(50):
            if controller._manager is not None:
                break
            await anyio.sleep(0.02)

        assert controller._manager._thread_timeout == 100
        tg.cancel_scope.cancel()


async def test_external_stop_event_detaches_controller(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    stop = anyio.Event()
    controller = WatchController()

    async with anyio.create_task_group() as tg:

        async def stopper():
            await anyio.sleep(0.3)
            stop.set()

        tg.start_soon(stopper)
        async for _ in awatch(root, controller=controller, stop_event=stop, rust_timeout=200):
            pass

    assert controller._manager is None
