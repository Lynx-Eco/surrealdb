use std::fmt::Display;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use surrealkv::Tree;
use tokio::runtime::Runtime;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{error, info};

use super::TARGET;
use crate::commit_marks::CommitMarks;

/// The longest wait between two tries of a sync that keeps failing, unless the interval is longer.
const RETRY_MAX: Duration = Duration::from_secs(30);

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
///
/// SurrealKV refuses every later sync of a log segment whose fsync failed, until a commit replaces
/// the segment. So after a failed sync the task waits twice as long each time, up to
/// [`RETRY_MAX`], and a commit during that wait brings the next try back to one interval after it.
/// The first failure and the recovery are logged, not each try.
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

	/// The wait after a failed sync: `delay`, or one interval after a commit that marks before
	/// `delay` is over.
	async fn next_retry(&self, interval: Duration, delay: Duration) -> bool {
		let interrupted = tokio::time::timeout(delay, async {
			loop {
				let wake = self.marks.clock().wake.notified();
				if self.flag.load(Ordering::Acquire) || self.marks.marked_since_sync() {
					return;
				}
				wake.await;
			}
		})
		.await;
		match interrupted {
			// It reads the commit's time, or the stop.
			Ok(()) => self.next_tick(interval).await,
			Err(_) => !self.flag.load(Ordering::Acquire),
		}
	}

	/// Runs `sync` at each due tick until the stop, or until `sync` answers `None`: the datastore
	/// was dropped without a shutdown.
	async fn run<E, F>(&self, interval: Duration, mut sync: impl FnMut() -> F)
	where
		E: Display,
		F: Future<Output = Option<Result<(), E>>>,
	{
		let mut failures = 0u32;
		loop {
			let due = if failures == 0 {
				self.next_tick(interval).await
			} else {
				self.next_retry(interval, retry_delay(interval, failures)).await
			};
			if !due {
				return;
			}
			let Some(seen) = self.marks.sync_due() else {
				continue;
			};
			match sync().await {
				Some(Ok(())) => {
					self.marks.synced(seen);
					if failures > 0 {
						info!(target: TARGET, "Flushed WAL again after {failures} failed tries");
						failures = 0;
					}
				}
				Some(Err(err)) => {
					self.marks.retry();
					if failures == 0 {
						error!(target: TARGET, "Failed to flush WAL, trying again: {err}");
					}
					failures = failures.saturating_add(1);
				}
				None => return,
			}
		}
	}
}

/// The wait after the `failures`th failed sync in a row.
fn retry_delay(interval: Duration, failures: u32) -> Duration {
	interval.saturating_mul(2u32.saturating_pow(failures)).min(RETRY_MAX.max(interval))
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
			let sync = || {
				let db = db.upgrade();
				async move {
					let db = db?;
					// Flush and sync the WAL and the value log, off the runtime's workers. The
					// task keeps its own reference until the sync returns, so that a tree whose
					// datastore was dropped meanwhile is dropped here, on a runtime that can close
					// it, and not on the pool's thread.
					let syncing = Arc::clone(&db);
					let synced = affinitypool::spawn(move || syncing.flush_wal(true)).await;
					drop(db);
					Some(synced)
				}
			};
			signal.run(interval, sync).await;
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

	/// The interval an iPhone opens its store with.
	const TICK: Duration = Duration::from_millis(200);

	/// The flusher's loop over a scripted sync, with the time of each try.
	struct Scripted {
		signal: Arc<StopSignal>,
		healthy: Arc<AtomicBool>,
		tries: Arc<Mutex<Vec<Instant>>>,
		task: JoinHandle<()>,
	}

	impl Scripted {
		fn start() -> Self {
			let signal = Arc::new(StopSignal::new(Arc::default()));
			let healthy = Arc::new(AtomicBool::new(false));
			let tries = Arc::new(Mutex::new(Vec::new()));
			let task = tokio::spawn({
				let (signal, healthy, tries) =
					(Arc::clone(&signal), Arc::clone(&healthy), Arc::clone(&tries));
				async move {
					let sync = || {
						tries.lock().push(Instant::now());
						let healthy = healthy.load(Ordering::Acquire);
						async move {
							Some(if healthy {
								Ok(())
							} else {
								Err("refused")
							})
						}
					};
					signal.run(TICK, sync).await;
				}
			});
			Self {
				signal,
				healthy,
				tries,
				task,
			}
		}

		/// The waits before each try since the last call, the first counted from `from`.
		fn waits(&self, mut from: Instant) -> Vec<Duration> {
			std::mem::take(&mut *self.tries.lock())
				.into_iter()
				.map(|at| at - std::mem::replace(&mut from, at))
				.collect()
		}
	}

	/// The timer fires within a millisecond after its deadline.
	#[track_caller]
	fn assert_waits(waits: &[Duration], expected_ms: &[u64]) {
		assert_eq!(waits.len(), expected_ms.len(), "{waits:?}");
		for (wait, expected) in waits.iter().zip(expected_ms) {
			let expected = Duration::from_millis(*expected);
			assert!(
				*wait >= expected && *wait <= expected + Duration::from_millis(2),
				"{waits:?} against {expected_ms:?}"
			);
		}
	}

	/// WHY: a log segment whose fsync failed refuses every later sync until a commit replaces it.
	/// An idle store tried it five times a second for ever. The tries must grow apart and stop at
	/// the longest wait, not end: an error that passes by itself is healed by a later try.
	#[tokio::test(start_paused = true)]
	async fn failed_syncs_of_an_idle_store_grow_apart_and_a_success_ends_them() {
		let flusher = Scripted::start();
		let start = Instant::now();
		flusher.signal.marks.begin().finish();
		tokio::time::sleep(Duration::from_secs(100)).await;
		assert_waits(
			&flusher.waits(start),
			&[200, 400, 800, 1_600, 3_200, 6_400, 12_800, 25_600, 30_000],
		);

		flusher.healthy.store(true, Ordering::Release);
		tokio::time::sleep(Duration::from_secs(3600)).await;
		assert_eq!(flusher.tries.lock().len(), 1, "one try succeeds and the store is clean");
		assert_eq!(flusher.signal.marks.pending_since(), None);

		// The next failure starts from the short wait again.
		flusher.tries.lock().clear();
		flusher.healthy.store(false, Ordering::Release);
		let start = Instant::now();
		flusher.signal.marks.begin().finish();
		tokio::time::sleep(Duration::from_secs(1)).await;
		assert_waits(&flusher.waits(start), &[200, 400]);
	}

	/// WHY: only a commit replaces the refused segment, so a commit during a long wait must be
	/// synced one interval later, as on a healthy store, or a phone in use would hold unsynced
	/// commits for the length of the wait.
	#[tokio::test(start_paused = true)]
	async fn a_commit_during_the_wait_is_synced_an_interval_later() {
		let flusher = Scripted::start();
		flusher.signal.marks.begin().finish();
		tokio::time::sleep(Duration::from_secs(60)).await;
		flusher.tries.lock().clear();

		flusher.healthy.store(true, Ordering::Release);
		let commit = Instant::now();
		flusher.signal.marks.begin().finish();
		tokio::time::sleep(Duration::from_secs(1)).await;
		assert_waits(&flusher.waits(commit), &[200]);
		assert_eq!(flusher.signal.marks.pending_since(), None, "synced");
	}

	/// WHY: a shutdown must not wait out a retry; the datastore's close then syncs what is left.
	#[tokio::test(start_paused = true)]
	async fn shutdown_interrupts_the_wait_after_a_failed_sync() {
		let flusher = Scripted::start();
		flusher.signal.marks.begin().finish();
		tokio::time::sleep(Duration::from_secs(60)).await;
		flusher.tries.lock().clear();
		let stopped = Instant::now();
		flusher.signal.raise();
		flusher.task.await.expect("the loop ends");
		assert!(stopped.elapsed() < TICK);
		assert!(flusher.tries.lock().is_empty(), "no try after the stop");
	}

	#[test]
	fn an_interval_over_the_longest_wait_is_kept() {
		assert_eq!(retry_delay(INTERVAL, 1), INTERVAL);
		assert_eq!(retry_delay(TICK, u32::MAX), RETRY_MAX);
	}
}
