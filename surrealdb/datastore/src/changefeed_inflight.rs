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

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

/// Every reservation in flight, with how many reservations hold that stamp.
static INFLIGHT: Mutex<BTreeMap<u128, usize>> = Mutex::new(BTreeMap::new());

/// The smallest change-feed reservation of a commit still under way in this
/// process, or `None` when no such commit is under way. A feed entry of a
/// commit under way is above it. Read it after sampling the clock bound and
/// before reading the feed (see the module documentation).
pub fn changefeed_inflight_floor() -> Option<u128> {
	let inflight = INFLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
	inflight.first_key_value().map(|(stamp, _)| *stamp)
}

/// One reservation in the in-flight set, removed when this is dropped.
pub(crate) struct ChangefeedReservation {
	stamp: u128,
}

impl ChangefeedReservation {
	/// Insert `stamp` into the in-flight set until the returned guard drops.
	pub(crate) fn take(stamp: u128) -> Self {
		let mut inflight = INFLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
		*inflight.entry(stamp).or_insert(0) += 1;
		Self {
			stamp,
		}
	}
}

impl Drop for ChangefeedReservation {
	fn drop(&mut self) {
		let mut inflight = INFLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
		if let Some(count) = inflight.get_mut(&self.stamp) {
			*count -= 1;
			if *count == 0 {
				inflight.remove(&self.stamp);
			}
		}
	}
}

