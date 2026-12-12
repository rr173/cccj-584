"""
Tests for per-root runtime switching between native notifications and polling.

These exercise the RustNotify per-root methods directly; the end-to-end behaviour through
`awatch`/`WatchController` lives in `test_awatch_controller.py`.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from watchfiles._rust_notify import RustNotify

skip_unless_linux = pytest.mark.skipif('linux' not in sys.platform, reason='native backend differs off linux')


def _watcher(paths: list[Path], *, force_polling: bool = False, poll_delay_ms: int = 50) -> RustNotify:
    return RustNotify([str(p) for p in paths], False, force_polling, poll_delay_ms, True, False)


def test_watch_mode_and_modes(tmp_path: Path):
    foo = tmp_path / 'foo'
    bar = tmp_path / 'bar'
    foo.mkdir()
    bar.mkdir()
    watcher = _watcher([foo, bar])

    assert watcher.watch_mode(str(foo)) == 'native'
    assert watcher.watch_mode(str(bar)) == 'native'
    assert dict(watcher.watch_modes()) == {str(foo): 'native', str(bar): 'native'}


def test_watch_mode_unknown_path_raises(tmp_path: Path):
    watcher = _watcher([tmp_path])
    with pytest.raises(ValueError, match='is not being watched'):
        watcher.watch_mode(str(tmp_path / 'nope'))


def test_switch_one_root_to_polling_keeps_other_native(tmp_path: Path):
    bad = tmp_path / 'bad'
    good = tmp_path / 'good'
    bad.mkdir()
    good.mkdir()
    watcher = _watcher([bad, good])

    actual = watcher.set_watch_mode(str(bad), True)

    assert actual == 'poll'
    assert watcher.watch_mode(str(bad)) == 'poll'
    assert watcher.watch_mode(str(good)) == 'native'


def test_switch_back_to_native(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root])

    assert watcher.set_watch_mode(str(root), True) == 'poll'
    assert watcher.watch_mode(str(root)) == 'poll'
    assert watcher.set_watch_mode(str(root), False) == 'native'
    assert watcher.watch_mode(str(root)) == 'native'


def test_set_same_mode_is_noop(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root])
    assert watcher.set_watch_mode(str(root), False) == 'native'
    assert watcher.watch_mode(str(root)) == 'native'


def test_set_mode_unknown_path_raises(tmp_path: Path):
    watcher = _watcher([tmp_path])
    with pytest.raises(ValueError, match='is not being watched'):
        watcher.set_watch_mode(str(tmp_path / 'nope'), True)


def test_polling_delivers_changes_after_switch(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root])
    # drain any setup noise
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    watcher.set_watch_mode(str(root), True)
    (root / 'after_switch.txt').write_text('x')

    changes = watcher.watch(200, 25, 1_000, None)
    assert (1, str(root / 'after_switch.txt')) in changes


def test_pause_requires_polling(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root])

    with pytest.raises(RuntimeError, match='native notifications'):
        watcher.pause_polling(str(root))
    assert watcher.is_polling_paused(str(root)) is False


def test_pause_and_resume_polling(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root], force_polling=True, poll_delay_ms=50)
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    watcher.pause_polling(str(root))
    assert watcher.is_polling_paused(str(root)) is True

    # while paused, changes produce no notifications even after several poll intervals
    (root / 'while_paused.txt').write_text('x')
    assert watcher.watch(50, 10, 250, None) == 'timeout'

    watcher.resume_polling(str(root))
    assert watcher.is_polling_paused(str(root)) is False

    # the stable change that settled during the pause is reconciled from the fresh snapshot
    changes = watcher.watch(200, 25, 1_000, None)
    assert (1, str(root / 'while_paused.txt')) in changes


def test_resume_reconciles_add_modify_delete_net_state(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    keep = root / 'keep.txt'
    keep.write_text('v1')
    gone = root / 'gone.txt'
    gone.write_text('bye')
    watcher = _watcher([root], force_polling=True, poll_delay_ms=50)
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    watcher.pause_polling(str(root))
    # intermediate churn: a file that appears and disappears again must not be resurrected
    transient = root / 'transient.txt'
    transient.write_text('a')
    transient.unlink()
    # distinct content (and thus size) so the modification is detectable even with 1s mtimes
    keep.write_text('v2' * 100)
    gone.unlink()
    new = root / 'new.txt'
    new.write_text('n')

    watcher.resume_polling(str(root))
    changes = watcher.watch(300, 25, 2_000, None)
    paths = {path for _, path in changes}

    assert str(keep) in paths
    assert str(gone) in paths
    assert str(new) in paths
    assert str(transient) not in paths
    assert (3, str(gone)) in changes
    assert (1, str(new)) in changes


def test_paused_root_does_not_affect_other_root(tmp_path: Path):
    paused_root = tmp_path / 'paused'
    healthy = tmp_path / 'healthy'
    paused_root.mkdir()
    healthy.mkdir()
    watcher = _watcher([paused_root, healthy], force_polling=True, poll_delay_ms=50)
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    watcher.pause_polling(str(paused_root))
    (healthy / 'alive.txt').write_text('x')

    changes = watcher.watch(300, 25, 2_000, None)
    assert all(str(paused_root) not in path for _, path in changes)
    assert (1, str(healthy / 'alive.txt')) in changes


def test_close_modes_after_close(tmp_path: Path):
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root])
    watcher.close()
    assert repr(watcher) == 'RustNotify(None)'
    with pytest.raises(RuntimeError, match='RustNotify watcher closed'):
        watcher.set_watch_mode(str(root), True)
    with pytest.raises(RuntimeError, match='RustNotify watcher closed'):
        watcher.pause_polling(str(root))


@skip_unless_linux
def test_multi_root_repr_lists_each_root(tmp_path: Path):
    a = tmp_path / 'a'
    b = tmp_path / 'b'
    a.mkdir()
    b.mkdir()
    watcher = _watcher([a, b])
    r = repr(watcher)
    assert r.startswith('RustNotify(')
    # both per-root watchers are represented
    assert r.count('INotifyWatcher') == 2
    watcher.set_watch_mode(str(a), True)
    r = repr(watcher)
    assert 'PollWatcher' in r and 'INotifyWatcher' in r


def test_switch_reconciles_file_present_in_baseline(tmp_path: Path):
    """A file written during the switch window must be reported, not hidden by the new baseline."""
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root])
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    # write immediately before the native->poll swap; the new poll watcher snapshots it as
    # baseline, but the pre-switch snapshot diff must still surface it as an addition
    (root / 'switch_window.txt').write_text('x')
    watcher.set_watch_mode(str(root), True)

    changes = watcher.watch(300, 25, 2_000, None)
    assert (1, str(root / 'switch_window.txt')) in changes


def test_switch_without_changes_reports_nothing(tmp_path: Path):
    """An idle root switched back and forth must not invent changes for other roots or itself."""
    root = tmp_path / 'root'
    other = tmp_path / 'other'
    root.mkdir()
    other.mkdir()
    watcher = _watcher([root, other])
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    watcher.set_watch_mode(str(root), True)
    watcher.set_watch_mode(str(root), False)
    watcher.set_watch_mode(str(other), True)
    watcher.set_watch_mode(str(other), False)

    # nothing changed on disk, so no change events may be synthesized by the switches
    assert watcher.watch(100, 25, 400, None) == 'timeout'


def test_receives_again_after_full_poll_native_cycle(tmp_path: Path):
    """After the volume recovers and the root is switched back, native notifications flow again."""
    root = tmp_path / 'root'
    root.mkdir()
    watcher = _watcher([root])
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    # problem window: poll, pause (reads unavailable), resume, then recover to native
    watcher.set_watch_mode(str(root), True)
    watcher.pause_polling(str(root))
    (root / 'during_outage.txt').write_text('x')
    watcher.resume_polling(str(root))
    # the outage change is reconciled on resume
    reconciled = watcher.watch(300, 25, 2_000, None)
    assert (1, str(root / 'during_outage.txt')) in reconciled

    # back to native after the volume recovers; new native events must still arrive
    assert watcher.set_watch_mode(str(root), False) == 'native'
    (root / 'after_recovery.txt').write_text('y')
    changes = watcher.watch(300, 25, 2_000, None)
    assert (1, str(root / 'after_recovery.txt')) in changes


def test_pause_is_per_root_and_does_not_touch_other_baseline(tmp_path: Path):
    """Pausing one root's reads must not alter another root's ability to attribute changes."""
    a = tmp_path / 'a'
    b = tmp_path / 'b'
    a.mkdir()
    b.mkdir()
    watcher = _watcher([a, b], force_polling=True, poll_delay_ms=50)
    assert watcher.watch(50, 10, 100, None) == 'timeout'

    watcher.pause_polling(str(a))
    (b / 'b_only.txt').write_text('x')
    changes = watcher.watch(300, 25, 2_000, None)
    assert (1, str(b / 'b_only.txt')) in changes
    # nothing from the paused root leaks through
    assert not any(str(a) in p for _, p in changes)

    # resuming a still reports its own settled change and b keeps its separate watcher
    (a / 'a_only.txt').write_text('z')
    watcher.resume_polling(str(a))
    changes = watcher.watch(300, 25, 2_000, None)
    assert (1, str(a / 'a_only.txt')) in changes
    assert not any(str(b) in p for _, p in changes)
