//! What the interval flusher reads to tell whether anything was committed since its last sync.
//!
//! The flusher of a datastore opened with `sync=<interval>` syncs the WAL and the value log once
//! an interval while dirty. The native task parks on a clean store. To avoid judging the store
//! clean while a commit's record is in the log and unsynced, the flusher follows these rules:
//!
//! - A commit marks itself once its commit call has returned, whatever it returned. By then its
//!   record is in the log's buffers, if it is anywhere, so a tick that reads the mark syncs it.
//! - A tick reads the count of marks before it syncs, and records that count as synced only after
//!   the sync succeeded. A commit that marks while the sync runs, or after the read, leaves the
//!   count above the synced one, so the next tick syncs again. A failed sync records nothing, so
//!   it is tried again: an interval after the next commit, or after a wait that grows with each
//!   failure when none comes.
//! - A commit whose caller stopped waiting for it (its future was dropped inside the commit
//!   call) may still be written to the log afterwards by the engine's commit pipeline, with no
//!   later mark. It marks when it is dropped, and the flusher then syncs on each of the next
//!   [`SETTLE_TICKS`] ticks whatever the count says, which covers the pipeline writing it out.

use std::sync::Arc;
#[cfg(not(target_family = "wasm"))]
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

#[cfg(not(target_family = "wasm"))]
use parking_lot::Mutex;
#[cfg(not(target_family = "wasm"))]
use tokio::sync::Notify;
#[cfg(not(target_family = "wasm"))]
use tokio::time::Instant;

/// The ticks after a commit whose caller stopped waiting for it on which the flusher syncs
/// whatever the count says: 5 s at the 200 ms an iPhone opens its store with.
pub(crate) const SETTLE_TICKS: u32 = 25;

/// The commit marks of one datastore, shared by its transactions and its flusher.
#[derive(Debug, Default)]
pub(crate) struct CommitMarks {
	/// Only native stores with an interval flusher need a clock or a wakeup.
	#[cfg(not(target_family = "wasm"))]
	clock: OnceLock<FlushClock>,
	/// Commits whose commit call has ended, or was abandoned by its caller
	commits: AtomicU64,
	/// The value of `commits` the last sync that succeeded covers
	synced: AtomicU64,
	/// Ticks left on which the flusher syncs whatever the count says
	settling: AtomicU32,
	/// Syncs that succeeded
	syncs: AtomicU64,
}

#[cfg(not(target_family = "wasm"))]
#[derive(Debug, Default)]
pub(super) struct FlushClock {
	/// The first mark since the last sync *started*, including marks during its I/O.
	first: Mutex<Option<Instant>>,
	pub(super) wake: Notify,
}

impl CommitMarks {
	#[cfg(not(target_family = "wasm"))]
	pub(super) fn clock(&self) -> &FlushClock {
		self.clock.get_or_init(FlushClock::default)
	}

	/// Check without spending a settling tick. Retries and the settling tail start a new
	/// interval after I/O unless a racing commit already started one sooner.
	#[cfg(not(target_family = "wasm"))]
	pub(super) fn pending_since(&self) -> Option<Instant> {
		let mut first = self.clock().first.lock();
		if self.commits.load(Ordering::Acquire) != self.synced.load(Ordering::Acquire)
			|| self.settling.load(Ordering::Acquire) > 0
		{
			Some(*first.get_or_insert_with(Instant::now))
		} else {
			None
		}
	}

	/// Whether a commit marked since the last sync started. Unlike [`CommitMarks::pending_since`]
	/// it starts no interval, so the next mark still wakes the flusher.
	#[cfg(not(target_family = "wasm"))]
	pub(super) fn marked_since_sync(&self) -> bool {
		self.clock().first.lock().is_some()
	}

	/// A mark for a commit about to be handed to the engine. Call [`CommitMark::finish`] once the
	/// commit call has returned; dropping it unfinished marks the commit as abandoned.
	pub(crate) fn begin(self: &Arc<Self>) -> CommitMark {
		CommitMark {
			marks: Arc::clone(self),
			finished: false,
		}
	}

	/// The count a sync that starts now covers, when one is due: some commit marked since the last
	/// sync that succeeded, or an abandoned commit is settling. `None` when the log is clean.
	pub(crate) fn sync_due(&self) -> Option<u64> {
		// Take the timestamp and count together. A later mark must start its own interval.
		#[cfg(not(target_family = "wasm"))]
		let _guard = self.clock.get().map(|clock| {
			let mut first = clock.first.lock();
			*first = None;
			first
		});
		let seen = self.commits.load(Ordering::Acquire);
		let settling = self.settling.load(Ordering::Acquire);
		if settling > 0 {
			// A store of `SETTLE_TICKS` meanwhile wins over this decrement, as it should.
			let _ = self.settling.compare_exchange(
				settling,
				settling - 1,
				Ordering::AcqRel,
				Ordering::Relaxed,
			);
			return Some(seen);
		}
		(seen != self.synced.load(Ordering::Acquire)).then_some(seen)
	}

	/// Even a failure on the last settling tick must get another timed attempt.
	#[cfg(not(target_family = "wasm"))]
	pub(super) fn retry(&self) {
		self.settling.fetch_max(1, Ordering::AcqRel);
	}

	/// Records that a sync begun after [`CommitMarks::sync_due`] answered `seen` succeeded.
	pub(crate) fn synced(&self, seen: u64) {
		self.synced.store(seen, Ordering::Release);
		self.syncs.fetch_add(1, Ordering::AcqRel);
	}

	/// The syncs that succeeded so far.
	#[cfg_attr(not(test), allow(dead_code))]
	pub(crate) fn syncs(&self) -> u64 {
		self.syncs.load(Ordering::Acquire)
	}

	/// The commits marked so far.
	#[cfg_attr(not(test), allow(dead_code))]
	pub(crate) fn commits(&self) -> u64 {
		self.commits.load(Ordering::Acquire)
	}
}

/// One commit's mark: counted when it is finished or dropped.
#[derive(Debug)]
pub(crate) struct CommitMark {
	marks: Arc<CommitMarks>,
	finished: bool,
}

impl CommitMark {
	/// The commit call returned, whatever it returned.
	pub(crate) fn finish(mut self) {
		self.finished = true;
	}
}

impl Drop for CommitMark {
	fn drop(&mut self) {
		let count = || {
			if !self.finished {
				self.marks.settling.store(SETTLE_TICKS, Ordering::Release);
			}
			self.marks.commits.fetch_add(1, Ordering::AcqRel);
		};
		#[cfg(not(target_family = "wasm"))]
		if let Some(clock) = self.marks.clock.get() {
			let mut first = clock.first.lock();
			let wake = first.is_none();
			first.get_or_insert_with(Instant::now);
			count();
			drop(first);
			if wake {
				// One flusher. A mark between its clean check and await leaves a permit.
				clock.wake.notify_one();
			}
			return;
		}
		count();
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// WHY: a tick with nothing committed since the last sync must skip the fsyncs, and a commit
	/// between two ticks must always be synced by the next one.
	#[test]
	fn a_commit_between_two_ticks_is_always_synced_by_the_next() {
		let marks = Arc::new(CommitMarks::default());
		assert_eq!(marks.sync_due(), None, "a fresh store is clean");

		marks.begin().finish();
		let seen = marks.sync_due().expect("a commit makes the log dirty");
		marks.synced(seen);
		assert_eq!(marks.sync_due(), None, "clean after the sync that covers it");
		assert_eq!(marks.syncs(), 1);
	}

	/// WHY: a commit that marks while a sync runs is not covered by that sync: the count the sync
	/// records is the one read before it began, so the next tick syncs again.
	#[test]
	fn a_commit_during_a_sync_keeps_the_log_dirty() {
		let marks = Arc::new(CommitMarks::default());
		marks.begin().finish();
		let seen = marks.sync_due().expect("dirty");
		// The commit lands while the sync of `seen` runs.
		marks.begin().finish();
		marks.synced(seen);
		let again = marks.sync_due().expect("the commit during the sync is still unsynced");
		assert_eq!(again, seen + 1);
		marks.synced(again);
		assert_eq!(marks.sync_due(), None);
	}

	/// WHY: a sync that failed covers nothing: no `synced` is recorded, so the log stays dirty.
	#[test]
	fn a_failed_sync_leaves_the_log_dirty() {
		let marks = Arc::new(CommitMarks::default());
		marks.begin().finish();
		assert!(marks.sync_due().is_some());
		// The sync failed: nothing recorded.
		assert!(marks.sync_due().is_some(), "the next tick tries again");
	}

	/// WHY: a commit whose caller stopped waiting may reach the log after its mark; the flusher
	/// syncs on the next `SETTLE_TICKS` ticks whatever the count says, then goes quiet.
	#[test]
	fn an_abandoned_commit_syncs_for_the_settling_ticks() {
		let marks = Arc::new(CommitMarks::default());
		drop(marks.begin());
		assert_eq!(marks.commits(), 1);
		for tick in 0..SETTLE_TICKS {
			let seen = marks.sync_due().unwrap_or_else(|| panic!("tick {tick} syncs"));
			marks.synced(seen);
		}
		assert_eq!(marks.sync_due(), None, "quiet once settled");
	}
}
