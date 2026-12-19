use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::RwLock;

use crate::IndexKeyBase;
use crate::catalog::{DatabaseId, HnswParams, IndexId, NamespaceId, TableId};
use crate::env::IndexEnv;
use crate::trees::hnsw::index::HnswIndex;

/// A thread-safe, shared reference to an [`HnswIndex`].
///
/// The `HnswIndex` itself manages internal concurrency using `RwLock` fields,
/// so the outer `Arc` provides shared ownership without additional locking.
pub type SharedHnswIndex = Arc<HnswIndex>;

pub(crate) type SharedHnswKey = (NamespaceId, DatabaseId, TableId, IndexId);

/// Registry of all active HNSW indexes, keyed by `(NamespaceId, DatabaseId, TableId, IndexId)`.
///
/// Provides shared, concurrent access to HNSW indexes across the system.
/// Indexes are lazily initialized on first access and cached for subsequent use.
pub(crate) struct HnswIndexes(Arc<RwLock<HashMap<SharedHnswKey, SharedHnswIndex>>>);

impl Default for HnswIndexes {
	fn default() -> Self {
		Self(Arc::new(RwLock::new(HashMap::new())))
	}
}

impl HnswIndexes {
	/// Retrieves or lazily creates an HNSW index for the given table and index key.
	///
	/// Uses a double-checked locking pattern: first attempts a read lock lookup,
	/// then falls back to a write lock for creation if the index is not yet cached.
	pub(super) async fn get(
		&self,
		env: &dyn IndexEnv,
		tb: TableId,
		ikb: &IndexKeyBase,
		p: &HnswParams,
		format_version: u16,
	) -> Result<SharedHnswIndex> {
		let key = (ikb.ns(), ikb.db(), tb, ikb.index());
		let h = self.0.read().await.get(&key).cloned();
		if h.as_ref().is_some_and(|h| h.format_version() == format_version) {
			return Ok(h.expect("checked Some"));
		}
		let mut w = self.0.write().await;
		let ix = if let Some(ix) =
			w.get(&key).filter(|ix| ix.format_version() == format_version).map(Arc::clone)
		{
			Some(ix)
		} else {
			w.remove(&key);
			env.index_stores()
				.vector_cache()
				.remove_index(ikb.ns(), ikb.db(), tb, ikb.index(), format_version)
				.await;
			let h = Arc::new(
				HnswIndex::new(
					env.index_stores().vector_cache().clone(),
					&env.tx(),
					ikb.clone(),
					tb,
					p,
					format_version,
				)
				.await?,
			);
			w.insert(key, Arc::clone(&h));
			Some(h)
		};
		Ok(ix.expect("wrapper is always present after creation"))
	}

	/// Returns the cached HNSW index wrapper when one is already resident.
	pub(super) async fn peek(&self, tb: TableId, ikb: &IndexKeyBase) -> Option<SharedHnswIndex> {
		let key = (ikb.ns(), ikb.db(), tb, ikb.index());
		self.0.read().await.get(&key).cloned()
	}

	/// Removes an HNSW index from the registry.
	pub(super) async fn remove(&self, tb: TableId, ikb: &IndexKeyBase) -> Result<()> {
		let key = (ikb.ns(), ikb.db(), tb, ikb.index());
		self.0.write().await.remove(&key);
		Ok(())
	}

	/// Removes every HNSW index from the registry, as [`Self::remove`] removes
	/// one. A caller holding an index keeps it until it lets it go; the next
	/// access of each index builds it again from persisted state.
	pub(super) async fn clear(&self) {
		let removed = std::mem::take(&mut *self.0.write().await);
		drop(removed);
	}

	/// Check exclusivity and unlink under the same lock that hands out search
	/// handles. Free potentially large graphs after releasing that lock.
	pub(super) fn trim(&self, mut excess: u64) -> usize {
		if excess == 0 {
			return 0;
		}
		let Ok(mut indexes) = self.0.try_write() else {
			return 0;
		};
		let removed: Vec<_> = indexes
			.extract_if(|_, index| {
				if excess == 0 {
					return false;
				}
				let Some(index) = Arc::get_mut(index) else {
					return false;
				};
				let bytes = index.idle_graph_bytes();
				excess = excess.saturating_sub(bytes);
				bytes > 0
			})
			.collect();
		drop(indexes);
		removed.len()
	}

	/// How many HNSW indexes the registry holds.
	#[cfg(test)]
	pub(super) async fn len(&self) -> usize {
		self.0.read().await.len()
	}
}
