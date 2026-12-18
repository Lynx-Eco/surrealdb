use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use surrealkv::Tree;
use tokio::runtime::Runtime;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::error;

use super::TARGET;
use crate::commit_marks::CommitMarks;

/// Background flusher for periodically syncing the Write-Ahead Log (WAL) to disk.
///
/// A task on the runtime SurrealKV's own background tasks run on syncs SurrealKV's WAL and value
/// log once an interval, when something was committed since the last sync that succeeded
/// ([`CommitMarks`]); a tick on a store with nothing committed syncs nothing. The sync itself is
/// blocking file I/O and runs on the shared blocking pool, as the commit pipeline's own syncs do,
/// so the task holds a worker of the runtime only to decide.
///
/// ## Configuration
///
/// Background flushing is configured via the `sync` query parameter on the connection string:
/// - `surrealkv:///path?sync=200ms` -- flush every 200 milliseconds
/// - `surrealkv:///path?sync=1s` -- flush every second
///
/// ## Durability
///
/// When background flushing is enabled:
/// - Transaction commits are written to the WAL in memory buffers
/// - The background task periodically flushes and syncs these buffers to disk
/// - **Data committed between flushes may be lost** in the event of a system crash or power failure
/// - Write operations are faster due to reduced fsync overhead
///
/// A commit is synced by the first tick after its commit call returned, or, for a commit whose
/// caller stopped waiting for it, within the settling ticks of [`CommitMarks`]. The task holds the
/// tree weakly: a datastore dropped without `shutdown` is not kept open by it, and the task ends
/// on its next tick.
pub(super) struct BackgroundFlusher {
	/// Shared state for signalling shutdown to the background task
	stop: Arc<StopSignal>,
	/// Task handle
	handle: Mutex<Option<JoinHandle<()>>>,
}

/// Shared state for signalling shutdown to the background task
struct StopSignal {
	flag: AtomicBool,
	notify: Notify,
}

impl StopSignal {
	fn raise(&self) {
		self.flag.store(true, Ordering::Release);
		// A permit is kept when the task is not waiting, so its next wait ends at once.
		self.notify.notify_one();
	}
}

impl BackgroundFlusher {
	/// Starts the flusher of `db` on `runtime`, syncing every `interval` when `marks` say a
	/// commit is unsynced.
	pub fn new(
		runtime: &Runtime,
		db: Weak<Tree>,
		marks: Arc<CommitMarks>,
		interval: Duration,
	) -> Self {
		let stop = Arc::new(StopSignal {
			flag: AtomicBool::new(false),
			notify: Notify::new(),
		});
		let signal = Arc::clone(&stop);
		let handle = runtime.spawn(async move {
			loop {
				// Wait for the interval, or for the shutdown signal
				let stopped =
					tokio::time::timeout(interval, signal.notify.notified()).await.is_ok();
				if stopped || signal.flag.load(Ordering::Acquire) {
					break;
				}
				// Nothing committed since the last sync that succeeded
				let Some(seen) = marks.sync_due() else {
					continue;
				};
				// The datastore was dropped without a shutdown
				let Some(db) = db.upgrade() else {
					break;
				};
				// Flush and sync the WAL and the value log, off the runtime's workers. The task
				// keeps its own reference until the sync returns, so that a tree whose datastore
				// was dropped meanwhile is dropped here, on a runtime that can close it, and not
				// on the pool's thread.
				let syncing = Arc::clone(&db);
				match affinitypool::spawn(move || syncing.flush_wal(true)).await {
					Ok(()) => marks.synced(seen),
					Err(err) => error!(target: TARGET, "Failed to flush WAL: {err}"),
				}
				drop(db);
			}
		});
		Self {
			stop,
			handle: Mutex::new(Some(handle)),
		}
	}

	/// Shutdown the background flusher, waiting for a sync it is running to end.
	pub async fn shutdown(&self) {
		self.stop.raise();
		let handle = self.handle.lock().take();
		if let Some(handle) = handle {
			let _ = handle.await;
		}
	}
}

impl Drop for BackgroundFlusher {
	fn drop(&mut self) {
		self.stop.raise();
	}
}
