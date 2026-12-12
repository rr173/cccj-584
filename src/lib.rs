extern crate notify;
extern crate pyo3;

use std::collections::{HashMap, HashSet};
use std::io::ErrorKind as IOErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::thread::sleep;
use std::time::{Duration, Instant};

use pyo3::exceptions::{PyFileNotFoundError, PyOSError, PyPermissionError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::{create_exception, intern};

use notify::event::{Event, EventKind, ModifyKind, RenameMode};
use notify::{
    Config as NotifyConfig, ErrorKind as NotifyErrorKind, EventHandler, PollWatcher, RecommendedWatcher, RecursiveMode,
    Result as NotifyResult, Watcher,
};

create_exception!(
    _rust_notify,
    WatchfilesRustInternalError,
    PyRuntimeError,
    "Internal or filesystem error."
);

// these need to match `watchfiles/main.py::Change`
const CHANGE_ADDED: u8 = 1;
const CHANGE_MODIFIED: u8 = 2;
const CHANGE_DELETED: u8 = 3;

/// File system notification backend used by a single watched root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchMode {
    /// Native OS file system notifications (inotify/FSEvents/ReadDirectoryChangesW).
    Native,
    /// Periodic directory scanning via `PollWatcher`.
    Poll,
}

impl WatchMode {
    fn label(self) -> &'static str {
        match self {
            WatchMode::Native => "native",
            WatchMode::Poll => "poll",
        }
    }
}

/// One concrete notify watcher.
enum BackendWatcher {
    Poll(PollWatcher),
    Recommended(RecommendedWatcher),
}

impl std::fmt::Debug for BackendWatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BackendWatcher::Poll(w) => w.fmt(f),
            BackendWatcher::Recommended(w) => w.fmt(f),
        }
    }
}

/// Everything we keep per watched root, allowing its backend to be swapped at runtime
/// without touching the other roots.
#[derive(Debug)]
struct RootWatch {
    path: String,
    mode: WatchMode,
    recursive: bool,
    watcher: Option<BackendWatcher>,
    /// Mutable per-root state shared with the event handler (an `Arc` so the watcher thread
    /// can keep updating it after this `RootWatch` is rebuilt).
    state: SharedRootState,
}

/// Per-root mutable state, owned jointly by `RustNotify` and the root's notify event handler.
#[derive(Debug)]
struct RootState {
    /// Directory state notifications have already accounted for. The event handler advances it
    /// on every delivered change, and switch/resume reconciliation diffs a fresh scan against
    /// it, so a change landing in any coverage gap (a mode switch or a polling pause) is
    /// reported exactly once instead of being hidden by a freshly built watcher's baseline.
    baseline: HashMap<PathBuf, SnapshotEntry>,
}

type SharedRootState = std::sync::Arc<Mutex<RootState>>;

/// Minimal file state used to diff a paused polling root against the directory at resume time.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SnapshotEntry {
    is_dir: bool,
    modified_secs: i64,
    len: u64,
}

impl SnapshotEntry {
    fn from_metadata(metadata: &std::fs::Metadata) -> Self {
        SnapshotEntry {
            is_dir: metadata.is_dir(),
            modified_secs: metadata
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0),
            len: metadata.len(),
        }
    }
}

/// Recursively (or just the root itself when non-recursive) snapshot a path the same way
/// `PollWatcher` would, following no symlinks. A missing root yields an empty snapshot.
fn snapshot_tree(root: &str, recursive: bool) -> HashMap<PathBuf, SnapshotEntry> {
    let root_path = Path::new(root);
    let mut snapshot = HashMap::new();
    let push = |snapshot: &mut HashMap<PathBuf, SnapshotEntry>, path: &Path| {
        if let Ok(metadata) = std::fs::symlink_metadata(path) {
            snapshot.insert(path.to_path_buf(), SnapshotEntry::from_metadata(&metadata));
        }
    };

    if !recursive {
        push(&mut snapshot, root_path);
        return snapshot;
    }

    push(&mut snapshot, root_path);
    let mut stack = vec![root_path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            push(&mut snapshot, &path);
            // match notify's non-symlink-following recursive walk
            if matches!(std::fs::symlink_metadata(&path), Ok(m) if m.is_dir()) {
                stack.push(path);
            }
        }
    }
    snapshot
}

/// Emit the net difference between two directory snapshots into an already locked change set.
/// Intermediate states that appeared and disappeared between the snapshots are absent from
/// both maps and are therefore not reported, matching the contract that only stable
/// add/modify/delete states need to be delivered.
fn emit_snapshot_diff(
    before: &HashMap<PathBuf, SnapshotEntry>,
    after: &HashMap<PathBuf, SnapshotEntry>,
    emitted: &mut HashSet<(u8, String)>,
) {
    for (path, new_entry) in after {
        let path_string = path.to_string_lossy().to_string();
        match before.get(path) {
            None => {
                emitted.insert((CHANGE_ADDED, path_string));
            }
            Some(old_entry) if old_entry != new_entry => {
                emitted.insert((CHANGE_MODIFIED, path_string));
            }
            _ => {}
        }
    }
    for path in before.keys() {
        if !after.contains_key(path) {
            emitted.insert((CHANGE_DELETED, path.to_string_lossy().to_string()));
        }
    }
}

/// Lock the shared change set and a root's state (always in that order, matching the event
/// handler) so reconciliation is atomic with the notifications it supplements.
fn reconcile_into(state: &SharedRootState, after: &HashMap<PathBuf, SnapshotEntry>, changes: &SharedChanges) {
    let mut emitted = changes.lock().unwrap();
    let mut state = state.lock().unwrap();
    emit_snapshot_diff(&state.baseline, after, &mut emitted);
    state.baseline = after.clone();
}

/// Handler shared by every per-root watcher, feeding the single change/error set that
/// `watch()` drains. Cloning it shares the same underlying state.
#[derive(Clone)]
struct ChangeHandler {
    changes: SharedChanges,
    error: SharedError,
    debug: bool,
    state: SharedRootState,
}

type SharedChanges = std::sync::Arc<Mutex<HashSet<(u8, String)>>>;
type SharedError = std::sync::Arc<Mutex<Option<String>>>;

impl EventHandler for ChangeHandler {
    fn handle_event(&mut self, res: NotifyResult<Event>) {
        let ChangeHandler {
            changes, error, debug, ..
        } = self;
        match res {
            Ok(event) => {
                if let Some(path_buf) = event.paths.first() {
                    let path = match path_buf.to_str() {
                        Some(s) => s.to_string(),
                        None => {
                            let msg = format!("Unable to decode path {:?} to string", path_buf);
                            *error.lock().unwrap() = Some(msg);
                            return;
                        }
                    };
                    let change = match event.kind {
                        EventKind::Create(_) => CHANGE_ADDED,
                        EventKind::Modify(ModifyKind::Metadata(_))
                        | EventKind::Modify(ModifyKind::Data(_))
                        | EventKind::Modify(ModifyKind::Other)
                        | EventKind::Modify(ModifyKind::Any) => {
                            // these events sometimes happen when creating files and deleting them, hence these checks
                            let changes = changes.lock().unwrap();
                            if changes.contains(&(CHANGE_DELETED, path.clone()))
                                || changes.contains(&(CHANGE_ADDED, path.clone()))
                            {
                                // file was already deleted or file was added in this batch, ignore this event
                                return;
                            } else {
                                CHANGE_MODIFIED
                            }
                        }
                        EventKind::Modify(ModifyKind::Name(RenameMode::From)) => CHANGE_DELETED,
                        EventKind::Modify(ModifyKind::Name(RenameMode::To)) => CHANGE_ADDED,
                        // RenameMode::Both duplicates RenameMode::From & RenameMode::To
                        EventKind::Modify(ModifyKind::Name(RenameMode::Both)) => return,
                        EventKind::Modify(ModifyKind::Name(_)) => {
                            // On macOS the modify name event is triggered when a file is renamed,
                            // but no information about whether it's the src or dst path is available.
                            // Hence we have to check if the file exists instead.
                            if Path::new(&path).exists() {
                                CHANGE_ADDED
                            } else {
                                CHANGE_DELETED
                            }
                        }
                        EventKind::Remove(_) => CHANGE_DELETED,
                        event_kind => {
                            if *debug {
                                eprintln!(
                                    "raw-event={:?} event.kind={:?} no change detected",
                                    event_kind, event_kind
                                );
                            }
                            return;
                        }
                    };
                    if *debug {
                        eprintln!("raw-event={:?} change={:?}", event, change);
                    }
                    self.record_change(change, &path);
                } else if *debug {
                    eprintln!("raw-event={:?} no paths found", event);
                }
            }
            Err(e) => {
                if *debug {
                    eprintln!("raw-error={:?} error.kind={:?} error.paths={:?}", e, e.kind, e.paths);
                }
                // see https://github.com/samuelcolvin/watchfiles/issues/282
                // if we have IO errors from files not found, we return "file deleted", rather than the error
                if let NotifyErrorKind::Io(io_error) = &e.kind {
                    if io_error.kind() == IOErrorKind::NotFound {
                        for p in &e.paths {
                            self.record_change(CHANGE_DELETED, &p.to_string_lossy());
                        }
                        return;
                    }
                }
                *error.lock().unwrap() = Some(format!("error in underlying watcher: {}", e));
            }
        }
    }
}

impl ChangeHandler {
    /// Record a delivered change and advance the root baseline under the same lock so the two
    /// always agree; switch/pause reconciliation can then diff without re-reporting this change.
    fn record_change(&self, change: u8, path: &str) {
        let mut changes = self.changes.lock().unwrap();
        changes.insert((change, path.to_string()));
        let mut state = self.state.lock().unwrap();
        let path_buf = PathBuf::from(path);
        match change {
            CHANGE_DELETED => {
                state.baseline.remove(&path_buf);
            }
            _ => match std::fs::symlink_metadata(&path_buf) {
                Ok(metadata) => {
                    state.baseline.insert(path_buf, SnapshotEntry::from_metadata(&metadata));
                }
                // a delete racing the metadata read: treat it as removed from the baseline
                Err(_) => {
                    state.baseline.remove(&path_buf);
                }
            },
        }
    }
}

fn map_watch_error(error: notify::Error) -> PyErr {
    let err_string = error.to_string();
    match error.kind {
        NotifyErrorKind::PathNotFound => return PyFileNotFoundError::new_err(err_string),
        // on Windows, we get a Generic with this message when the path does not exist
        NotifyErrorKind::Generic(ref err) if err.as_str() == "Input watch path is neither a file nor a directory." => {
            return PyFileNotFoundError::new_err(err_string);
        }
        NotifyErrorKind::Io(ref io_error) => match io_error.kind() {
            IOErrorKind::NotFound => return PyFileNotFoundError::new_err(err_string),
            IOErrorKind::PermissionDenied => return PyPermissionError::new_err(err_string),
            _ => (),
        },
        _ => (),
    };
    PyOSError::new_err(format!("{} ({:?})", err_string, error))
}

/// Register `path` on a freshly created watcher, mapping notify errors to python exceptions.
fn register_path(
    watcher: &mut dyn Watcher,
    path: &str,
    recursive: bool,
    ignore_permission_denied: bool,
) -> PyResult<()> {
    let mode = if recursive {
        RecursiveMode::Recursive
    } else {
        RecursiveMode::NonRecursive
    };
    if let Err(err) = watcher.watch(Path::new(path), mode) {
        let err = map_watch_error(err);
        if !ignore_permission_denied {
            return Err(err);
        }
    }
    Ok(())
}

/// Build a concrete watcher for one root in the requested mode. `PollWatcher` takes an initial
/// snapshot during construction, so replacing a broken native watcher with it reconciles the
/// directory state on the next rescan without replaying intermediate states.
fn build_backend(
    mode: WatchMode,
    path: &str,
    handler: ChangeHandler,
    debug: bool,
    poll_delay_ms: u64,
    recursive: bool,
    ignore_permission_denied: bool,
) -> PyResult<(BackendWatcher, WatchMode)> {
    macro_rules! make_poll {
        () => {{
            if !Path::new(path).exists() {
                return Err(PyFileNotFoundError::new_err("No such file or directory"));
            }
            let config = NotifyConfig::default().with_poll_interval(Duration::from_millis(poll_delay_ms));
            let mut watcher = PollWatcher::new(handler.clone(), config)
                .map_err(|e| WatchfilesRustInternalError::new_err(format!("Error creating poll watcher: {e}")))?;
            register_path(&mut watcher, path, recursive, ignore_permission_denied)?;
            if debug {
                eprintln!("watcher: {:?}", watcher);
            }
            (BackendWatcher::Poll(watcher), WatchMode::Poll)
        }};
    }

    match mode {
        WatchMode::Poll => Ok(make_poll!()),
        WatchMode::Native => {
            match RecommendedWatcher::new(handler.clone(), NotifyConfig::default()) {
                Ok(mut watcher) => {
                    register_path(&mut watcher, path, recursive, ignore_permission_denied)?;
                    if debug {
                        eprintln!("watcher: {:?}", watcher);
                    }
                    Ok((BackendWatcher::Recommended(watcher), WatchMode::Native))
                }
                Err(error) => match &error.kind {
                    // see https://github.com/samuelcolvin/watchfiles/issues/167
                    // we callback to PollWatcher
                    NotifyErrorKind::Io(io_error) if io_error.raw_os_error() == Some(38) => {
                        if debug {
                            eprintln!(
                                "IO error using recommend watcher: {:?}, falling back to PollWatcher",
                                io_error
                            );
                        }
                        Ok(make_poll!())
                    }
                    _ => Err(WatchfilesRustInternalError::new_err(format!(
                        "Error creating recommended watcher: {}",
                        error
                    ))),
                },
            }
        }
    }
}

#[pyclass]
struct RustNotify {
    changes: SharedChanges,
    error: SharedError,
    debug: bool,
    poll_delay_ms: u64,
    ignore_permission_denied: bool,
    roots: Mutex<HashMap<String, RootWatch>>,
    closed: AtomicBool,
}

#[pymethods]
impl RustNotify {
    #[new]
    fn py_new(
        watch_paths: Vec<String>,
        debug: bool,
        force_polling: bool,
        poll_delay_ms: u64,
        recursive: bool,
        ignore_permission_denied: bool,
    ) -> PyResult<Self> {
        let changes: SharedChanges = std::sync::Arc::new(Mutex::new(HashSet::new()));
        let error: SharedError = std::sync::Arc::new(Mutex::new(None));

        let requested_mode = if force_polling {
            WatchMode::Poll
        } else {
            WatchMode::Native
        };

        let mut roots = HashMap::with_capacity(watch_paths.len());
        for path in watch_paths {
            let state: SharedRootState = std::sync::Arc::new(Mutex::new(RootState {
                baseline: snapshot_tree(&path, recursive),
            }));
            let handler = ChangeHandler {
                changes: changes.clone(),
                error: error.clone(),
                debug,
                state: state.clone(),
            };
            let (watcher, actual_mode) = build_backend(
                requested_mode,
                &path,
                handler,
                debug,
                poll_delay_ms,
                recursive,
                ignore_permission_denied,
            )?;
            roots.insert(
                path.clone(),
                RootWatch {
                    state,
                    path,
                    mode: actual_mode,
                    recursive,
                    watcher: Some(watcher),
                },
            );
        }

        Ok(RustNotify {
            changes,
            error,
            debug,
            poll_delay_ms,
            ignore_permission_denied,
            roots: Mutex::new(roots),
            closed: AtomicBool::new(false),
        })
    }

    /// Watch mode currently in use for a root: `"native"` or `"poll"`.
    fn watch_mode(&self, path: &str) -> PyResult<String> {
        let roots = self.roots.lock().unwrap();
        match roots.get(path) {
            Some(root) => Ok(root.mode.label().to_string()),
            None => Err(PyValueError::new_err(format!("path {path:?} is not being watched"))),
        }
    }

    /// All watched roots with their current mode, as `(path, mode)` pairs.
    fn watch_modes(&self) -> Vec<(String, String)> {
        self.roots
            .lock()
            .unwrap()
            .values()
            .map(|root| (root.path.clone(), root.mode.label().to_string()))
            .collect()
    }

    /// Replace the watcher of a single root at runtime. Other roots keep their watcher
    /// threads and therefore keep delivering notifications throughout.
    ///
    /// Returns the mode now in effect (a native watcher that cannot be created falls back
    /// to polling).
    fn set_watch_mode(&self, path: &str, force_polling: bool) -> PyResult<String> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(PyRuntimeError::new_err("RustNotify watcher closed"));
        }
        let mut roots = self.roots.lock().unwrap();
        let root = roots
            .get_mut(path)
            .ok_or_else(|| PyValueError::new_err(format!("path {path:?} is not being watched")))?;

        let requested_mode = if force_polling {
            WatchMode::Poll
        } else {
            WatchMode::Native
        };
        if root.mode == requested_mode && root.watcher.is_some() {
            return Ok(root.mode.label().to_string());
        }

        let handler = ChangeHandler {
            changes: self.changes.clone(),
            error: self.error.clone(),
            debug: self.debug,
            state: root.state.clone(),
        };
        // build the replacement before dropping the old watcher so a failed build leaves
        // the existing watcher in place. The new watcher takes its own baseline during
        // construction, so anything already on disk at that point is invisible to it; the
        // reconciliation below covers that coverage gap against the handler-maintained baseline.
        let (watcher, actual_mode) = build_backend(
            requested_mode,
            &root.path,
            handler,
            self.debug,
            self.poll_delay_ms,
            root.recursive,
            self.ignore_permission_denied,
        )?;
        // Drop the old watcher before reconciling so it cannot emit concurrently;
        // `reconcile_into` takes the changes lock then the state lock, matching the handler.
        root.watcher = None;
        let after = snapshot_tree(&root.path, root.recursive);
        reconcile_into(&root.state, &after, &self.changes);
        root.watcher = Some(watcher);
        root.mode = actual_mode;
        Ok(actual_mode.label().to_string())
    }

    /// Pause directory reads for a polling watcher.
    ///
    /// The poll thread is stopped and its `PollWatcher` (which owns the last directory
    /// snapshot) is dropped, so no further reads or notifications are produced for the root
    /// until [`RustNotify::resume_polling`] is called. Native watchers cannot be paused.
    fn pause_polling(&self, path: &str) -> PyResult<()> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(PyRuntimeError::new_err("RustNotify watcher closed"));
        }
        let mut roots = self.roots.lock().unwrap();
        let root = roots
            .get_mut(path)
            .ok_or_else(|| PyValueError::new_err(format!("path {path:?} is not being watched")))?;
        match root.mode {
            WatchMode::Native => Err(PyRuntimeError::new_err(format!(
                "path {path:?} is using native notifications, only polling watchers can be paused"
            ))),
            WatchMode::Poll => {
                // Drop the PollWatcher which stops its scan thread; the root remains marked as
                // polling so resuming recreates it. The handler-owned baseline is left
                // untouched: it is the last state notifications have accounted for, and resume
                // reconciles everything that settled since then against it.
                root.watcher = None;
                Ok(())
            }
        }
    }

    /// Resume a previously paused polling watcher.
    ///
    /// A fresh `PollWatcher` is created and takes an immediate snapshot, so subsequent
    /// rescans emit the net additions, modifications and deletions that settled while reads
    /// were paused. Intermediate states that no longer exist are not replayed.
    fn resume_polling(&self, path: &str) -> PyResult<()> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(PyRuntimeError::new_err("RustNotify watcher closed"));
        }
        let mut roots = self.roots.lock().unwrap();
        let root = roots
            .get_mut(path)
            .ok_or_else(|| PyValueError::new_err(format!("path {path:?} is not being watched")))?;
        if root.watcher.is_some() {
            return Ok(());
        }
        if root.mode != WatchMode::Poll {
            return Err(PyRuntimeError::new_err(format!(
                "path {path:?} is not a paused polling watcher"
            )));
        }
        let handler = ChangeHandler {
            changes: self.changes.clone(),
            error: self.error.clone(),
            debug: self.debug,
            state: root.state.clone(),
        };
        let (watcher, mode) = build_backend(
            WatchMode::Poll,
            &root.path,
            handler,
            self.debug,
            self.poll_delay_ms,
            root.recursive,
            self.ignore_permission_denied,
        )?;
        // The fresh PollWatcher snapshots the current tree as its own baseline and will not
        // report anything already present; reconcile against the handler-maintained baseline
        // so the net adds/modifies/deletes of the pause are delivered, then advance it.
        let after = snapshot_tree(&root.path, root.recursive);
        reconcile_into(&root.state, &after, &self.changes);
        root.watcher = Some(watcher);
        root.mode = mode;
        Ok(())
    }

    /// Whether directory reads of a polling root are currently paused.
    fn is_polling_paused(&self, path: &str) -> PyResult<bool> {
        let roots = self.roots.lock().unwrap();
        let root = roots
            .get(path)
            .ok_or_else(|| PyValueError::new_err(format!("path {path:?} is not being watched")))?;
        Ok(root.watcher.is_none())
    }

    fn watch(
        &self,
        py: Python,
        debounce_ms: u64,
        step_ms: u64,
        timeout_ms: u64,
        stop_event: Py<PyAny>,
    ) -> PyResult<Py<PyAny>> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(PyRuntimeError::new_err("RustNotify watcher closed"));
        }
        let stop_event_is_set: Option<Bound<PyAny>> = match stop_event.is_none(py) {
            true => None,
            false => Some(stop_event.getattr(py, intern!(py, "is_set"))?.into_bound(py)),
        };

        let mut max_debounce_time: Option<Instant> = None;
        let step_time = Duration::from_millis(step_ms);
        let mut last_size: usize = 0;
        let max_timeout_time: Option<Instant> = match timeout_ms {
            0 => None,
            _ => Some(Instant::now() + Duration::from_millis(timeout_ms)),
        };
        loop {
            py.detach(|| sleep(step_time));
            match py.check_signals() {
                Ok(_) => (),
                Err(_) => {
                    self.clear();
                    return Ok(intern!(py, "signal").as_any().to_owned().unbind());
                }
            };

            if let Some(error) = self.error.lock().unwrap().as_ref() {
                self.clear();
                return Err(WatchfilesRustInternalError::new_err(error.clone()));
            }

            if let Some(is_set) = &stop_event_is_set {
                if is_set.call0()?.is_truthy()? {
                    if self.debug {
                        eprintln!("stop event set, stopping...");
                    }
                    self.clear();
                    return Ok(intern!(py, "stop").as_any().to_owned().unbind());
                }
            }

            let size = self.changes.lock().unwrap().len();
            if size > 0 {
                if size == last_size {
                    break;
                }
                last_size = size;

                let now = Instant::now();
                if let Some(max_time) = max_debounce_time {
                    if now > max_time {
                        break;
                    }
                } else {
                    max_debounce_time = Some(now + Duration::from_millis(debounce_ms));
                }
            } else if let Some(max_time) = max_timeout_time {
                if Instant::now() > max_time {
                    // Do not clear `changes`: per-root watchers share this set, and a timeout
                    // of one root must not discard events delivered by another root.
                    return Ok(intern!(py, "timeout").as_any().to_owned().unbind());
                }
            }
        }
        let py_changes = {
            let mut locked_changes = self.changes.lock().unwrap();
            let py_changes = locked_changes.to_owned().into_pyobject(py)?.into_any().unbind();
            // Clear the changes while holding the lock
            locked_changes.clear();
            py_changes
        };
        Ok(py_changes)
    }

    /// https://github.com/PyO3/pyo3/issues/1205#issuecomment-1164096251 for advice on `__enter__`
    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn close(&self) {
        // dropping each per-root watcher stops its notification thread
        self.roots.lock().unwrap().values_mut().for_each(|root| {
            root.watcher = None;
        });
        self.closed.store(true, Ordering::Relaxed);
    }

    fn __exit__(&self, _exc_type: Py<PyAny>, _exc_value: Py<PyAny>, _traceback: Py<PyAny>) {
        self.close();
    }

    fn __repr__(&self) -> PyResult<String> {
        if self.closed.load(Ordering::Relaxed) {
            return Ok("RustNotify(None)".to_string());
        }
        let roots = self.roots.lock().unwrap();
        let inner: Vec<String> = roots
            .values()
            .map(|root| match &root.watcher {
                Some(watcher) => format!("{:?}", watcher),
                None => format!("Paused {{ root: {:?}, mode: {} }}", root.path, root.mode.label()),
            })
            .collect();
        Ok(format!("RustNotify({})", inner.join(", ")))
    }
}

impl RustNotify {
    fn clear(&self) {
        self.changes.lock().unwrap().clear();
    }
}

#[pymodule(gil_used = false)]
fn _rust_notify(py: Python, m: &Bound<PyModule>) -> PyResult<()> {
    let mut version = env!("CARGO_PKG_VERSION").to_string();
    // cargo uses "1.0-alpha1" etc. while python uses "1.0.0a1", this is not full compatibility,
    // but it's good enough for now
    // see https://docs.rs/semver/1.0.9/semver/struct.Version.html for rust spec
    // see https://peps.python.org/pep-0440/ for python spec
    // it seems the dot after "alpha/beta" e.g. "-alpha.1" is not necessary, hence why this works
    version = version.replace("-alpha", "a").replace("-beta", "b");
    m.add("__version__", version)?;
    m.add(
        "WatchfilesRustInternalError",
        py.get_type::<WatchfilesRustInternalError>(),
    )?;
    m.add_class::<RustNotify>()?;
    Ok(())
}
