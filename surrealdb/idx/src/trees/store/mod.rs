use std::path::PathBuf;

#[cfg(diskann)]
pub mod diskann;
pub mod hnsw;
mod mapper;
mod segmenter;

use std::sync::Arc;

use anyhow::Result;

use crate::IndexKeyBase;
#[cfg(diskann)]
use crate::catalog::DiskAnnParams;
use crate::catalog::{
	DatabaseId, HnswParams, Index, IndexDefinition, NamespaceId, TableDefinition, TableId,
};
use crate::env::IndexEnv;
#[cfg(diskann)]
use crate::trees::diskann::cache::DiskAnnCache;
use crate::trees::hnsw::cache::VectorCache;
#[cfg(diskann)]
use crate::trees::store::diskann::{DiskAnnIndexes, SharedDiskAnnIndex};
use crate::trees::store::hnsw::{HnswIndexes, SharedHnswIndex};
use crate::trees::store::mapper::Mappers;
use crate::trees::store::segmenter::Segmenters;

#[derive(Clone)]
pub struct IndexStores(Arc<Inner>);

/// The cache weights and resident graph allocations of an [`IndexStores`]
/// ([`IndexStores::cache_bytes`]).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IndexCacheBytes {
	/// The HNSW vector and document cache (`hnsw_cache_size`).
	pub hnsw: u64,
	/// HNSW graph storage outside the vector cache. Counts allocated layer
	/// and state slots, node map slots (keys and inline sets) and hash-backed
	/// neighbour sets by usable capacity. Excludes allocator and hash table
	/// overhead. Pinned graphs still count after eviction until released.
	pub hnsw_graph: u64,
	/// The graph resolve cache (`graph_resolve_cache_size`).
	pub graph_resolve: u64,
	/// The full-text cache (`fulltext_cache_size`).
	pub fulltext: u64,
}

struct Inner {
	#[cfg(diskann)]
	diskann_indexes: DiskAnnIndexes,
	/// Shared hot graph-data cache for all loaded DiskANN indexes.
	#[cfg(diskann)]
	diskann_cache: DiskAnnCache,
	hnsw_indexes: HnswIndexes,
	mappers: Mappers,
	/// Behind an `Arc` so a derived store can share it. A segmentation
	/// dictionary is the one thing here too expensive to hold a second copy
	/// of, so a store built for a short-lived context keeps its own caches but
	/// borrows these.
	segmenters: Arc<Segmenters>,
	vector_cache: VectorCache,
	/// Doc-ID → record-key cache for numeric adjacency resolution.
	adjacency_resolve: crate::adjacency::AdjacencyResolveCache,
	/// Full-text terms' compacted document sets, shared by read-only queries.
	fulltext: Arc<crate::ft::cache::FullTextCache>,
}

impl IndexStores {
	pub fn new(
		hnsw_cache_size: u64,
		diskann_cache_size: u64,
		adjacency_resolve_cache_size: u64,
		fulltext_cache_size: u64,
		segment_dictionary_path: Option<PathBuf>,
	) -> Self {
		#[cfg(not(diskann))]
		let _ = diskann_cache_size;
		Self(Arc::new(Inner {
			#[cfg(diskann)]
			diskann_indexes: DiskAnnIndexes::default(),
			#[cfg(diskann)]
			diskann_cache: DiskAnnCache::new(diskann_cache_size),
			hnsw_indexes: HnswIndexes::default(),
			mappers: Mappers::default(),
			segmenters: Arc::new(Segmenters::new(segment_dictionary_path)),
			vector_cache: VectorCache::new(hnsw_cache_size),
			adjacency_resolve: crate::adjacency::AdjacencyResolveCache::new(
				adjacency_resolve_cache_size,
			),
			fulltext: Arc::new(crate::ft::cache::FullTextCache::new(fulltext_cache_size)),
		}))
	}

	/// Builds a store for a short-lived context derived from this one: its own
	/// index and vector caches, but this store's segmentation dictionaries.
	///
	/// A context built per unit of work — a LIVE query delivery, say — would
	/// otherwise load its own dictionary and drop it again, so a burst of them
	/// multiplies peak memory by the number in flight and reloads the same
	/// dictionary every time. The per-language lock inside [`Segmenters`] only
	/// coordinates callers sharing one map, so the map itself is what has to be
	/// shared. The other caches stay separate: they are cheap to rebuild, and
	/// isolating them is why such a context exists.
	pub fn derive(
		&self,
		hnsw_cache_size: u64,
		diskann_cache_size: u64,
		adjacency_resolve_cache_size: u64,
		fulltext_cache_size: u64,
	) -> Self {
		#[cfg(not(diskann))]
		let _ = diskann_cache_size;
		Self(Arc::new(Inner {
			#[cfg(diskann)]
			diskann_indexes: DiskAnnIndexes::default(),
			#[cfg(diskann)]
			diskann_cache: DiskAnnCache::new(diskann_cache_size),
			hnsw_indexes: HnswIndexes::default(),
			mappers: Mappers::default(),
			segmenters: Arc::clone(&self.0.segmenters),
			vector_cache: VectorCache::new(hnsw_cache_size),
			adjacency_resolve: crate::adjacency::AdjacencyResolveCache::new(
				adjacency_resolve_cache_size,
			),
			fulltext: Arc::new(crate::ft::cache::FullTextCache::new(fulltext_cache_size)),
		}))
	}

	/// The doc-ID → record-key cache for numeric adjacency resolution.
	pub fn adjacency_resolve(&self) -> &crate::adjacency::AdjacencyResolveCache {
		&self.0.adjacency_resolve
	}

	/// The cache of full-text terms' compacted document sets.
	pub fn fulltext_cache(&self) -> &Arc<crate::ft::cache::FullTextCache> {
		&self.0.fulltext
	}

	pub async fn get_index_hnsw(
		&self,
		env: &dyn IndexEnv,
		tb: TableId,
		ikb: &IndexKeyBase,
		p: &HnswParams,
		format_version: u16,
	) -> Result<SharedHnswIndex> {
		self.0.hnsw_indexes.get(env, tb, ikb, p, format_version).await
	}

	/// Returns the resident HNSW wrapper for an index without loading one.
	pub async fn peek_index_hnsw(
		&self,
		tb: TableId,
		ikb: &IndexKeyBase,
	) -> Option<SharedHnswIndex> {
		self.0.hnsw_indexes.peek(tb, ikb).await
	}

	/// Returns the number of cached HNSW entries tracked for one index at one format version.
	pub fn hnsw_cached_entry_count(
		&self,
		tb: TableId,
		ikb: &IndexKeyBase,
		format_version: u16,
	) -> u64 {
		self.0.vector_cache.entry_count(ikb.ns(), ikb.db(), tb, ikb.index(), format_version)
	}

	/// Returns the process-local DiskANN wrapper for an index, creating it and sharing the cache.
	#[cfg(diskann)]
	pub async fn get_index_diskann(
		&self,
		format_version: u16,
		tb: TableId,
		ikb: &IndexKeyBase,
		p: &DiskAnnParams,
	) -> Result<SharedDiskAnnIndex> {
		self.0.diskann_indexes.get(tb, ikb, p, format_version, self.0.diskann_cache.clone()).await
	}

	/// Returns the resident DiskANN wrapper for an index without loading one.
	#[cfg(diskann)]
	pub async fn peek_index_diskann(
		&self,
		tb: TableId,
		ikb: &IndexKeyBase,
	) -> Option<SharedDiskAnnIndex> {
		self.0.diskann_indexes.peek(tb, ikb).await
	}

	/// Returns the number of cached DiskANN entries resident for one index at one format version.
	#[cfg(diskann)]
	pub fn diskann_cached_entry_count(
		&self,
		tb: TableId,
		ikb: &IndexKeyBase,
		format_version: u16,
	) -> usize {
		self.0.diskann_cache.entry_count(ikb.ns(), ikb.db(), tb, ikb.index(), format_version)
	}

	/// Evict process-local index wrappers and caches for a retired index.
	///
	/// Schema retirements run this once their surrounding transaction commits,
	/// beside aborting any local builder task: a rollback leaves still-valid
	/// wrappers and caches in place, and a concurrent reader loading the index
	/// before commit cannot leave a stale wrapper behind afterwards.
	pub async fn index_removed(
		&self,
		ns: NamespaceId,
		db: DatabaseId,
		tb: &TableDefinition,
		ix: &IndexDefinition,
	) -> Result<()> {
		self.remove_index(ns, db, tb.table_id, ix).await
	}

	async fn remove_index(
		&self,
		ns: NamespaceId,
		db: DatabaseId,
		tb: TableId,
		ix: &IndexDefinition,
	) -> Result<()> {
		if matches!(ix.index, Index::Hnsw(_)) {
			let ikb = IndexKeyBase::new(ns, db, ix.table_name.clone(), ix.index_id);
			let format_version = ix.format_version;
			self.remove_hnsw_index(tb, ikb, format_version).await?;
		}
		#[cfg(diskann)]
		if matches!(ix.index, Index::DiskAnn(_)) {
			let ikb = IndexKeyBase::new(ns, db, ix.table_name.clone(), ix.index_id);
			self.remove_diskann_index(tb, ikb, ix.format_version).await?;
		}
		Ok(())
	}

	/// Evicts the loaded HNSW graph and the element caches for one table index.
	///
	/// The next access rebuilds the wrapper and reloads every layer from
	/// persisted state. This is the only recovery available to a caller whose
	/// write reached the graph and then rolled back: a layer's version is a
	/// counter each writer advances in its own copy as it applies, so two
	/// writers applying the same batch from the same version reach the same
	/// one, and a state check comparing versions cannot tell a rolled-back
	/// topology from the commit that won.
	pub async fn remove_hnsw_index(
		&self,
		tb: TableId,
		ikb: IndexKeyBase,
		format_version: u16,
	) -> Result<()> {
		let removed = self.0.hnsw_indexes.remove(tb, &ikb).await;
		self.0.vector_cache.remove_index(ikb.ns(), ikb.db(), tb, ikb.index(), format_version).await;
		removed
	}

	/// Drops the process-local element caches for one table index at one format
	/// version, leaving any loaded graph in place.
	///
	/// The vector and document caches are keyed by element and carry no
	/// version, so nothing reconciles them against the store; a caller that has
	/// made their contents unreachable must drop them itself. Reach for
	/// [`Self::remove_hnsw_index`] instead whenever the loaded graph is also in
	/// doubt: it drops the wrapper as well, and a graph cannot be validated
	/// against the store by its layer versions alone.
	pub async fn invalidate_hnsw_index_caches(
		&self,
		tb: TableId,
		ikb: &IndexKeyBase,
		format_version: u16,
	) {
		self.0.vector_cache.remove_index(ikb.ns(), ikb.db(), tb, ikb.index(), format_version).await;
	}

	/// Evicts the loaded DiskANN graph and its cached KV-backed graph data for one table index.
	#[cfg(diskann)]
	pub(crate) async fn remove_diskann_index(
		&self,
		tb: TableId,
		ikb: IndexKeyBase,
		format_version: u16,
	) -> Result<()> {
		let removed = self.0.diskann_indexes.remove(tb, &ikb).await;
		self.0
			.diskann_cache
			.remove_index(ikb.ns(), ikb.db(), tb, ikb.index(), format_version)
			.await;
		removed
	}

	/// Drops every entry of the three index caches this store holds: the HNSW
	/// vector and document cache, the full-text cache and the graph resolve
	/// cache. Each is a cache of what the store holds, so the next read of an
	/// entry reads the store; an entry being filled while this runs may land.
	/// The HNSW graphs loaded in memory are left; see
	/// [`Self::evict_hnsw_indexes`].
	pub fn clear_caches(&self) {
		self.0.vector_cache.clear();
		self.0.fulltext.clear();
		self.0.adjacency_resolve.clear();
	}

	/// Bounds each of the three index caches to the given bytes, evicting what
	/// is over it, as the `hnsw_cache_size`, `graph_resolve_cache_size` and
	/// `fulltext_cache_size` settings bound them at open. A full-text cache
	/// opened with a size of zero stays disabled. See
	/// [`crate::ft::cache::FullTextCache::set_capacity`] for a full-text bound
	/// far below the one it was opened with.
	pub fn resize_caches(
		&self,
		hnsw_cache_size: u64,
		graph_resolve_cache_size: u64,
		fulltext_cache_size: u64,
	) {
		self.0.vector_cache.set_capacity(hnsw_cache_size);
		self.0.adjacency_resolve.set_capacity(graph_resolve_cache_size);
		self.0.fulltext.set_capacity(fulltext_cache_size);
	}

	/// The three cache weights and resident HNSW graph bytes. Sampling needs
	/// no graph lock and never loads an index.
	pub fn cache_bytes(&self) -> IndexCacheBytes {
		IndexCacheBytes {
			hnsw: self.0.vector_cache.weight(),
			hnsw_graph: self.0.vector_cache.graph_bytes(),
			graph_resolve: self.0.adjacency_resolve.weight(),
			fulltext: self.0.fulltext.weight(),
		}
	}

	/// Best effort to bring [`IndexCacheBytes::hnsw_graph`] down to `target_bytes`.
	/// Returns the number of idle graphs evicted. Skips a busy registry and
	/// graphs held by searches or writers. The next access reloads the graph
	/// from storage. This changes neither the vector cache bound nor its weight.
	pub fn trim_hnsw_graphs(&self, target_bytes: u64) -> usize {
		let held = self.0.vector_cache.graph_bytes();
		self.0.hnsw_indexes.trim(held.saturating_sub(target_bytes))
	}

	/// Drops every HNSW graph loaded in memory, as [`Self::remove_hnsw_index`]
	/// drops one, and the HNSW cache with them. A query or write under way keeps
	/// the graph it holds until it ends; the next access of each index loads it
	/// again from persisted state, which costs a read of the whole graph.
	pub async fn evict_hnsw_indexes(&self) {
		self.0.hnsw_indexes.clear().await;
		self.0.vector_cache.clear();
	}

	pub fn segmenters(&self) -> &Segmenters {
		&self.0.segmenters
	}

	pub fn mappers(&self) -> &Mappers {
		&self.0.mappers
	}

	pub(crate) fn vector_cache(&self) -> &VectorCache {
		&self.0.vector_cache
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use super::{IndexCacheBytes, IndexStores};
	use crate::catalog::{DatabaseId, NamespaceId, TableId};
	use crate::ft::cache::{StoredDocument, TermScope};
	use crate::val::RecordIdKey;

	/// The store's index caches are cleared and resized through it, and report
	/// what they hold.
	#[tokio::test]
	async fn the_index_caches_clear_and_resize_through_the_store() {
		let stores = IndexStores::new(1024 * 1024, 1024, 1024 * 1024, 1024 * 1024, None);
		assert_eq!(stores.cache_bytes(), IndexCacheBytes::default());
		stores
			.adjacency_resolve()
			.insert((NamespaceId(1), DatabaseId(1), TableId(1), 7), &RecordIdKey::Number(7))
			.unwrap();
		let document = Arc::new(StoredDocument {
			length: Some(3),
			terms: None,
		});
		stores.fulltext_cache().insert_document(&TermScope::for_test(5, 9), 42, document);
		let held = stores.cache_bytes();
		assert!(held.graph_resolve > 0 && held.fulltext > 0, "{held:?}");

		stores.clear_caches();
		assert_eq!(stores.cache_bytes(), IndexCacheBytes::default());

		stores.resize_caches(4096, 4096, 4096);
		stores.evict_hnsw_indexes().await;
		assert_eq!(stores.0.hnsw_indexes.len().await, 0);
	}

	/// A derived store shares its parent's dictionaries, and does not share
	/// everything else by aliasing the whole store.
	///
	/// Contexts built per unit of work derive rather than construct precisely
	/// so that a burst of them cannot each load their own segmentation
	/// dictionary. Nothing else observes that sharing, so nothing else would
	/// notice it being lost.
	#[test]
	fn derive_shares_the_dictionaries_but_not_the_store() {
		let parent = IndexStores::new(1024, 1024, 1024, 1024, None);
		let child = parent.derive(1024, 1024, 1024, 1024);
		assert!(
			!Arc::ptr_eq(&parent.0, &child.0),
			"a derived store must have its own caches, not alias the parent wholesale"
		);
		assert!(
			Arc::ptr_eq(&parent.0.segmenters, &child.0.segmenters),
			"a derived store must share the parent's segmentation dictionaries"
		);
	}
}
