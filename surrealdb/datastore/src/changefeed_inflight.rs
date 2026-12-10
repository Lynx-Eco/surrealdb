// LYNX PATCH (sync-plan D3): this whole file is added by Lynx; it is not part of
// the published 4.0.1 archive.
//! The change-feed versionstamps of commits still under way in this process.
//!
//! [`crate::tx::Transaction::store_changes`] mints a transaction's feed stamp
//! just before the storage commit, so two transactions stamped V1 < V2 can
//! become visible in the order V2, V1. A reader that has read V2 and moved its
//! cursor past it never reads V1. This module lets a reader of the feed bound
//! what it consumes to stamps no commit still under way can land below.
//!
//! The writer, only when it has change-feed or live-event entries to write,
//! takes a reservation R from the same oracle as its stamp and inserts it into
//! a process-global set BEFORE it mints its stamp V (so R < V: the oracle is
//! strictly monotonic within the process). The reservation leaves the set once
//! the storage commit has returned, successful or not, on a cancel, and when
//! the transaction is dropped without either.
//!
//! The reader (Lynx, `db_engine_surrealkv::changefeed_closed_bound`) samples
//! the wall clock w, BEFORE it reads [`changefeed_inflight_floor`], and takes
//! `bound = min(((w - 1) << 16) | 0xFFFF, floor - 1)` (no floor: the first
//! term alone), then reads the feed and consumes only stamps `<= bound`.
//!
//! Why no entry at or below the bound can become visible after the read: the
//! oracle's millisecond part is the wall clock at the moment it mints (HLC:
//! it waits for the clock rather than mint below the last stamp). Suppose an
//! entry V1 <= bound is not visible when the feed is read. V1 <= H_wall means
//! V1's millisecond is below w, so V1 was minted before the clock was sampled
//! (the wall clock not stepping backwards in between). Its reservation R1 < V1
//! was inserted before V1 was minted, hence before the floor was read. V1 is
//! not visible, so its commit had not returned, and R1 was still in the set
//! when the floor was read: floor <= R1, so bound <= R1 - 1 < V1, a
//! contradiction. The one residual case is a backward wall-clock step between
//! the sample and a later mint with no stamp minted near the sample, which can
//! mint a stamp at or below H_wall; Lynx's restart clock covers regressions
//! across restarts, and this in-process case is accepted.
//!
//! The set is a synchronous mutex, never held across an await. Equal stamps
//! are counted, so two reservations of one value are both safe.
//!
//! A reservation leaving the set can make readable an entry already visible
//! above it, of another commit whose count woke the reader while this
//! reservation still held it back. So a reservation that leaves without its
//! commit being counted (a failed, cancelled or dropped transaction, a commit
//! of live-query events alone, the end of an abandoned commit's settle) moves
//! the change-feed count of its datastore and wakes the waiters there
//! ([`crate::triggers::CommitTriggers::changefeed_committed_after`]), as a
//! counted commit does, when the floor was read while it was in the set. A
//! reader is held back by the floor it last read, and the reservation that set
//! that floor was in the set at that read; it wakes the reader as it leaves,
//! counted or not, and the reader's next read sees every reservation then in
//! flight. A reservation no read saw holds back nobody, so its leaving wakes no
//! reader: a commit of live-query events alone, with no reader reading
//! meanwhile, moves nothing.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use crate::triggers::CommitTriggers;

/// The reservations in flight and how often the floor has been read.
struct Inflight {
	/// Every reservation in flight, with how many reservations hold that stamp.
	stamps: BTreeMap<u128, usize>,
	/// How many times [`changefeed_inflight_floor`] has been read, under the
	/// same lock as `stamps`, so a reservation can tell whether a read saw it.
	floor_reads: u64,
}

static INFLIGHT: Mutex<Inflight> = Mutex::new(Inflight {
	stamps: BTreeMap::new(),
	floor_reads: 0,
});

/// The smallest change-feed reservation of a commit still under way in this
/// process, or `None` when no such commit is under way. A feed entry of a
/// commit under way is above it. Read it after sampling the clock bound and
/// before reading the feed (see the module documentation).
pub fn changefeed_inflight_floor() -> Option<u128> {
	let mut inflight = INFLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
	inflight.floor_reads = inflight.floor_reads.wrapping_add(1);
	inflight.stamps.first_key_value().map(|(stamp, _)| *stamp)
}

/// One reservation in the in-flight set, removed when this is dropped.
pub(crate) struct ChangefeedReservation {
	stamp: u128,
	/// [`Inflight::floor_reads`] when the reservation entered the set: it
	/// differs at the leaving when a read of the floor saw the reservation.
	floor_reads_at_take: u64,
	/// The triggers of the datastore whose transaction took the reservation,
	/// whose change-feed waiters its leaving wakes; `None` when the commit that
	/// leaves it is counted, which wakes them itself ([`Self::leave_counted`]).
	wake: Option<Arc<CommitTriggers>>,
}

impl ChangefeedReservation {
	/// Insert `stamp` into the in-flight set until the returned guard drops,
	/// which then wakes the change-feed waiters of `triggers` if a read of the
	/// floor saw the reservation.
	pub(crate) fn take(stamp: u128, triggers: Arc<CommitTriggers>) -> Self {
		let mut inflight = INFLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
		*inflight.stamps.entry(stamp).or_insert(0) += 1;
		Self {
			stamp,
			floor_reads_at_take: inflight.floor_reads,
			wake: Some(triggers),
		}
	}

	/// Leave the in-flight set without waking anyone: the caller counts its
	/// commit next ([`CommitTriggers::changefeed_committed`]), which wakes the
	/// same waiters once, after the reservation has left.
	pub(crate) fn leave_counted(mut self) {
		self.wake = None;
	}
}

impl Drop for ChangefeedReservation {
	fn drop(&mut self) {
		let seen = {
			let mut inflight = INFLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
			if let Some(count) = inflight.stamps.get_mut(&self.stamp) {
				*count -= 1;
				if *count == 0 {
					inflight.stamps.remove(&self.stamp);
				}
			}
			inflight.floor_reads != self.floor_reads_at_take
		};
		// After the set is unlocked: a woken reader reads the floor anew.
		if let Some(triggers) = self.wake.take()
			&& seen
		{
			triggers.changefeed_reservation_left();
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;
	use std::time::Duration;

	use super::{ChangefeedReservation, changefeed_inflight_floor};
	use crate::triggers::CommitTriggers;

	/// A reservation that a read of the floor saw, leaving the set uncounted
	/// (here dropped, as by a cancel, a failed commit, a dropped transaction or
	/// the end of a settle), wakes the change-feed waiters of its datastore; one
	/// left by a counted commit moves nothing itself, as that commit's count
	/// wakes them.
	#[tokio::test]
	async fn a_reservation_leaving_uncounted_wakes_the_change_feed_waiters() {
		let triggers = Arc::new(CommitTriggers::new());
		let seen = triggers.changefeed_commits();
		let reservation = ChangefeedReservation::take(u128::MAX - 13, Arc::clone(&triggers));
		let waiter = {
			let triggers = Arc::clone(&triggers);
			tokio::spawn(async move { triggers.changefeed_committed_after(seen).await })
		};
		tokio::task::yield_now().await;
		assert_eq!(triggers.changefeed_commits(), seen, "taking a reservation moves nothing");
		// A reader reads the floor while the reservation is in the set.
		assert!(changefeed_inflight_floor().is_some());

		drop(reservation);
		let woken = tokio::time::timeout(Duration::from_secs(5), waiter)
			.await
			.expect("the reservation leaving wakes the waiter")
			.expect("the waiter ends");
		assert_eq!(woken, seen + 1);

		let counted = ChangefeedReservation::take(u128::MAX - 13, Arc::clone(&triggers));
		assert!(changefeed_inflight_floor().is_some());
		counted.leave_counted();
		assert_eq!(triggers.changefeed_commits(), seen + 1, "the counted commit wakes them");
	}

	/// A reservation that no read of the floor saw held back no reader, so its
	/// leaving moves nothing: a commit of live-query events alone, with no
	/// reader of the feed reading meanwhile, wakes no reader of the feed.
	#[tokio::test]
	async fn a_reservation_no_read_saw_leaves_without_waking() {
		let triggers = Arc::new(CommitTriggers::new());
		let seen = triggers.changefeed_commits();
		drop(ChangefeedReservation::take(u128::MAX - 17, Arc::clone(&triggers)));
		assert_eq!(triggers.changefeed_commits(), seen, "nobody read the floor it held");
	}
}
