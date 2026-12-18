//! Storage memory: the optional capability a backend offers when it holds
//! memory of its own (a block cache, memtables) that an embedding application
//! wants to see in its memory accounting and to have given back on request.

use std::any::Any;
use std::sync::Arc;

use common::future::BoxFut;

use crate::err::Result;

/// What a backend's storage engine holds in memory, as far as the engine
/// reports it. `None` is a figure the engine does not report, which is not
/// the same as nothing held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageMemory {
	/// The bytes the block cache holds now.
	pub block_cache_bytes: Option<u64>,
	/// The most bytes the block cache may hold.
	pub block_cache_capacity: Option<u64>,
	/// The bytes the memtables (the active one and those waiting to be
	/// written out) hold now.
	pub memtable_bytes: Option<u64>,
	/// The size of one memtable. Where a memtable's arena is allocated at its
	/// full size when the memtable is made, this is what the active memtable
	/// takes from the allocator, however little of it is written.
	pub memtable_capacity: Option<u64>,
}

/// What a [`StorageMemoryOps::release_storage_memory`] call did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageRelease {
	/// The block cache was emptied.
	pub block_cache_cleared: bool,
	/// The memtables were written out to tables, so the memory of the
	/// memtables that held data is freed and a fresh, untouched one takes
	/// their place.
	pub memtable_flushed: bool,
}

/// A backend's report of its storage memory and its release of it.
///
/// Both are safe to call at any time while the datastore is open, beside
/// transactions in flight; nothing they do loses or changes data.
pub trait StorageMemoryOps: Any + Send + Sync {
	/// What the storage engine holds in memory now. Cheap: it reads counters
	/// and does no I/O.
	fn storage_memory(&self) -> StorageMemory;

	/// Gives back what the storage engine holds only to save reads: the block
	/// cache, where the engine lets it be emptied, and, when `flush_memtable`
	/// is set, the memtables, written out to tables first. Writing them out is
	/// file I/O, which is why the caller chooses it; the next reads of what was
	/// cached go to disk.
	fn release_storage_memory(&self, flush_memtable: bool) -> BoxFut<'_, Result<StorageRelease>>;
}

/// The [`crate::TransactionBuilder::extension`] key under which a backend
/// publishes its [`StorageMemoryOps`] implementation.
///
/// The newtype is what makes the capability recoverable: `Arc<dyn Any>`
/// downcasts only to a sized type, so a trait object cannot be recovered
/// directly and has to travel inside one.
pub struct StorageMemoryHandle(pub Arc<dyn StorageMemoryOps>);
