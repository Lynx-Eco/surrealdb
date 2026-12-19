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
/// log once an interval while dirty ([`CommitMarks`]). A clean store waits without a timer.
/// The sync runs on the shared blocking pool, as the commit pipeline's own syncs do, so the task
/// holds a worker of the runtime only to decide.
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
/// tree weakly. Dropping the flusher also wakes the task on a clean store.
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
	marks: Arc<CommitMarks>,
}

impl StopSignal {
	fn new(marks: Arc<CommitMarks>) -> Self {
		// Record timestamps even before the runtime first polls the task.
		marks.clock();
		Self {
			flag: AtomicBool::new(false),
			notify: Notify::new(),
			marks,
		}
	}

	fn raise(&self) {
		self.flag.store(true, Ordering::Release);
		// Wake either wait, including a task just about to park.
		self.marks.clock().wake.notify_one();
		self.notify.notify_one();
	}

	async fn next_tick(&self, interval: Duration) -> bool {
		loop {
			let wake = self.marks.clock().wake.notified();
			if self.flag.load(Ordering::Acquire) {
				return false;
			}
			if let Some(first) = self.marks.pending_since() {
				// Only shutdown interrupts this deadline. Later commits share it.
				let stop = self.notify.notified();
				let stopped = match first.checked_add(interval) {
					Some(deadline) => tokio::time::timeout_at(deadline, stop).await,
					// Preserve Tokio's handling of intervals outside the clock's range.
					None => tokio::time::timeout(interval, stop).await,
				};
				return stopped.is_err() && !self.flag.load(Ordering::Acquire);
			}
			// A stored permit may belong to an already synced mark. Recheck the counters.
			wake.await;
		}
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
		let stop = Arc::new(StopSignal::new(marks));
		let signal = Arc::clone(&stop);
		let handle = runtime.spawn(async move {
			while signal.next_tick(interval).await {
				let Some(seen) = signal.marks.sync_due() else {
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
					Ok(()) => signal.marks.synced(seen),
					Err(err) => {
						signal.marks.retry();
						error!(target: TARGET, "Failed to flush WAL: {err}");
					}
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

#[cfg(test)]
mod tests {
	use std::pin::pin;
	use std::task::{Context, Poll, Waker};

	use tokio::time::Instant;

	use super::*;
	use crate::commit_marks::SETTLE_TICKS;

	const INTERVAL: Duration = Duration::from_secs(3600);

	#[test]
	fn clean_wait_needs_no_timer_and_shutdown_interrupts_it() {
		let signal = StopSignal::new(Arc::default());
		// Leave a stale notification. Poll without a runtime so arming any timer would panic.
		signal.marks.begin().finish();
		signal.marks.synced(signal.marks.sync_due().expect("dirty"));
		let mut wait = pin!(signal.next_tick(INTERVAL));
		let mut cx = Context::from_waker(Waker::noop());
		assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending);
		signal.raise();
		assert_eq!(wait.poll(&mut cx), Poll::Ready(false));
	}

	#[tokio::test]
	async fn a_mark_before_parking_leaves_a_permit_and_shutdown_interrupts_the_deadline() {
		let signal = StopSignal::new(Arc::default());
		let marks = &signal.marks;
		let wake = marks.clock().wake.notified();
		assert_eq!(marks.pending_since(), None);
		marks.begin().finish();
		let mut cx = Context::from_waker(Waker::noop());
		assert!(pin!(wake).poll(&mut cx).is_ready());
		let mut wait = pin!(signal.next_tick(INTERVAL));
		assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending);
		signal.raise();
		assert_eq!(wait.poll(&mut cx), Poll::Ready(false));
	}

	#[test]
	fn only_the_first_mark_starts_an_interval_even_during_sync() {
		let signal = StopSignal::new(Arc::default());
		let marks = &signal.marks;
		marks.begin().finish();
		let before_poll = Instant::now();
		let first = marks.pending_since().expect("first mark");
		assert!(first <= before_poll);
		for _ in 0..10 {
			marks.begin().finish();
			assert_eq!(marks.pending_since(), Some(first));
		}
		let seen = marks.sync_due().expect("dirty");
		let during = Instant::now();
		marks.begin().finish();
		let before_completion = Instant::now();
		marks.synced(seen);
		let next = marks.pending_since().expect("racing mark");
		assert!((during..=before_completion).contains(&next));
	}

	#[test]
	fn parking_checks_preserve_every_settling_tick_and_a_failed_last_tick_retries() {
		let signal = StopSignal::new(Arc::default());
		let marks = &signal.marks;
		drop(marks.begin());
		for tick in 1..=SETTLE_TICKS {
			assert!(marks.pending_since().is_some());
			let seen = marks.sync_due().expect("settling");
			if tick == SETTLE_TICKS {
				marks.retry();
			} else {
				marks.synced(seen);
			}
		}
		assert!(marks.pending_since().is_some());
		marks.synced(marks.sync_due().expect("retry"));
		assert_eq!(marks.pending_since(), None);
	}
}
