//! Catalog definitions shared by the transactions of one catalog epoch.
//!
//! Where a datastore is its store's sole writer, every transaction that names
//! the same catalog epoch ([`crate::tx::Transaction::catalog_epoch`]) sees the
//! same namespaces, databases and tables, each in the same state: every commit
//! that writes one of their definitions moves the epoch. A definition one such
//! transaction read is therefore the definition every other one would read,
//! and is kept here under the epoch it was read in.
//!
//! An entry of an earlier epoch is never answered again: a transaction asks
//! for one only under the epoch it names, and it names an epoch only while that
//! epoch is the datastore's settled count of catalog commits, which never goes
//! back. So the first entry kept under a newer epoch drops every entry of the
//! older ones at once, and an entry offered under an epoch older than the newest
//! kept is not kept. A transaction still running under an older epoch reads no
//! entry at all (its epoch is no longer the settled one), and what it already
//! took from the cache it holds by its own `Arc`, so nothing it needs is lost.
//! The same holds for the build epoch of the entries that name one. An entry
//! of an older epoch can still be kept by a transaction that asked for its
//! epoch just before a newer entry was kept; it is never answered, and goes
//! with the next newer epoch or the cache's capacity.
//!
//! Only definitions that exist are kept: a lookup that finds nothing reads the
//! store each time. A listing is kept whole, empty or not, since an empty one
//! is what the store holds.
//!
//! A listing is a definition's neighbours, so it is kept under the same
//! contract: whatever adds, removes or rewrites a member moves the epoch.
//!
//! - The tables of a database: every write of a table definition (`DEFINE`, `ALTER` and `REMOVE
//!   TABLE`, and the rewrite of one that registers an event, a view or a live query) is a change of
//!   the `!tb` key, which marks the writing transaction as having changed the catalog
//!   (`Transaction::touches_catalog`), as does the deletion of a range that holds them.
//! - A table's fields, events and the views reading it: a write of a field (`!fd`), an event
//!   (`!ev`) or a view's registration (`!ft`) under a table, and the deletion of a range starting
//!   at the table's root or at one of those prefixes, marks the writing transaction the same way,
//!   whatever path the write takes and whether or not a catalog version is stamped with it.
//!
//! A transaction so marked names no epoch, so it neither reads what it wrote from the epoch nor
//! keeps it there.
//!
//! A table's definition is kept under its ids as well as its names.
//!
//! A table's layouts (its `!mi` ring and `!lg` generations) are kept too, empty
//! ones included. Every write of those keys moves the epoch: a mint
//! (`Transaction::mint_with_body`, reached from a stamped generation's
//! settlement and from the DDL that mints a migration) and a floor move
//! (`Transaction::move_floor`) mark the transaction as having changed the
//! catalog, and the DDL that clears a table's keys (`DEFINE TABLE ... OVERWRITE`,
//! `REMOVE TABLE`) stamps the table. Layouts are never answered to, or kept
//! from, a writeable transaction, whose reads must see its own writes.
//!
//! An index's build state is kept in one form only: that the index is settled online, under the
//! catalog epoch and the build epoch together ([`crate::tx::Transaction::build_epoch`]) and its
//! namespace, database, table and index id. The entry says that the index's durable build state
//! (`!bs`) is `Online` with no build owner, or absent while the catalog still names the index,
//! and nothing else is kept (index ids are never reused and a rename stamps the catalog, so the
//! id alone names the index): a building, closing, failed, replaced or retired index is read from
//! the store each time. Every commit that writes a `!bs` key or a value shape key of an index
//! (`!it`, `!ia`, `!ir`), or deletes a range that may hold one (a phase change, a generation or
//! owner change, a heartbeat, a removal of the index or of its table), moves the build epoch, and a
//! transaction that has itself written one names none. A transaction answers or keeps the entry
//! only while it names both epochs, so the build state it would read is the build state the entry
//! was read from.
//!
//! The value shapes a settled online B-tree index has stored (its `!it` marker, `!ia` and `!ir`
//! keys) are kept per index under the same pair of epochs, and only for an index the online entry
//! above names. Every writer of those keys moves the build epoch by writing them, and the
//! following also hold:
//!
//! - `Transaction::record_index_shapes` for a document write (`!ia`) stamps the table's catalog
//!   version in the same transaction, which moves the catalog epoch.
//! - `Transaction::track_index_shapes` (`!it` and `!ir`, at the beginning of a build) runs in the
//!   builder's transaction after `maintain_build_ownership` has rewritten the index's `!bs` in it,
//!   which moves the build epoch, and after `wipe_index_data` has deleted the index's range, which
//!   holds the same keys.
//! - `Transaction::record_index_shapes` for a build (`!ir`) runs between the `!bs` write that left
//!   `Online` and the one that returns to it, so no entry is kept or served for the index.
//! - A deletion of an index's range is a build's wipe or the cleanup of a retired build, each with
//!   a `!bs` write in the same transaction, or the cleanup of a removed index, which the catalog no
//!   longer names: the removal stamped it, and index ids are never reused.
//!
//! A transaction that has written a shape key of its own neither answers nor keeps shapes from the
//! epochs: a build's recording stamps nothing, so it still names both, and a rollback to a save
//! point could otherwise return its reads to the snapshot's shapes while an enclosing write stands.
//!
//! What a database's catalog state names (its table keys, and the catalog versions proven against
//! them) and which tables its `REFERENCE` fields can target are pure functions of its table
//! definitions (`!tb`), version stamps (`!cv`) and field definitions (`!fd`). They are kept whole
//! under the catalog epoch, on the same contract as the listings above: a write of a table
//! definition marks the writing transaction as having changed the catalog, a stamp writes `!cv`
//! and counts, and a write of a field marks it.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use quick_cache::sync::Cache;
use quick_cache::{Equivalent, UnitWeighter};
use surrealdb_catalog::{DatabaseId, IndexId, NamespaceId};
use surrealdb_strand::TableName;

/// How many definitions the cache keeps, across epochs.
const CAPACITY: usize = 4096;

#[derive(Hash, Eq, PartialEq)]
enum Key {
	Namespace(u64, String),
	Database(u64, String, String),
	Table(u64, String, String, TableName),
	Version(u64, NamespaceId, DatabaseId, TableName),
	Layouts(u64, NamespaceId, DatabaseId, TableName),
	TableById(u64, NamespaceId, DatabaseId, TableName),
	Tables(u64, NamespaceId, DatabaseId),
	Events(u64, NamespaceId, DatabaseId, TableName),
	Fields(u64, NamespaceId, DatabaseId, TableName),
	Views(u64, NamespaceId, DatabaseId, TableName),
	OnlineIndex(u64, u64, NamespaceId, DatabaseId, TableName, IndexId),
	IndexShapes(u64, u64, NamespaceId, DatabaseId, TableName, IndexId),
	CatalogState(u64, NamespaceId, DatabaseId),
	ReferenceTargets(u64, NamespaceId, DatabaseId),
	// LYNX PATCH (t_f293ff7b1907): a value derived from a database's catalog alone.
	Derived(u64, NamespaceId, DatabaseId, &'static str),
}

impl Key {
	/// The catalog epoch the entry was read under, and the build epoch where it
	/// names one.
	fn epochs(&self) -> (u64, Option<u64>) {
		match self {
			Self::Namespace(e, ..)
			| Self::Database(e, ..)
			| Self::Table(e, ..)
			| Self::Version(e, ..)
			| Self::Layouts(e, ..)
			| Self::TableById(e, ..)
			| Self::Tables(e, ..)
			| Self::Events(e, ..)
			| Self::Fields(e, ..)
			| Self::Views(e, ..)
			| Self::CatalogState(e, ..)
			| Self::ReferenceTargets(e, ..)
			| Self::Derived(e, ..) => (*e, None),
			Self::OnlineIndex(e, b, ..) | Self::IndexShapes(e, b, ..) => (*e, Some(*b)),
		}
	}
}

/// A borrowed [`Key`].
#[derive(Hash)]
pub(crate) enum Lookup<'a> {
	Namespace(u64, &'a str),
	Database(u64, &'a str, &'a str),
	Table(u64, &'a str, &'a str, &'a TableName),
	Version(u64, NamespaceId, DatabaseId, &'a TableName),
	Layouts(u64, NamespaceId, DatabaseId, &'a TableName),
	TableById(u64, NamespaceId, DatabaseId, &'a TableName),
	Tables(u64, NamespaceId, DatabaseId),
	Events(u64, NamespaceId, DatabaseId, &'a TableName),
	Fields(u64, NamespaceId, DatabaseId, &'a TableName),
	Views(u64, NamespaceId, DatabaseId, &'a TableName),
	/// An index read as settled online under a catalog epoch and a build epoch.
	OnlineIndex(u64, u64, NamespaceId, DatabaseId, &'a TableName, IndexId),
	/// The value shapes of an index settled online, under a catalog epoch and a build epoch.
	IndexShapes(u64, u64, NamespaceId, DatabaseId, &'a TableName, IndexId),
	/// What identifies the catalog of every table of a database.
	CatalogState(u64, NamespaceId, DatabaseId),
	/// Which tables the `REFERENCE` fields of a database can target.
	ReferenceTargets(u64, NamespaceId, DatabaseId),
	// LYNX PATCH (t_f293ff7b1907):
	/// A value a caller derives from the catalog of a database alone, under the name the caller
	/// keeps it by ([`crate::tx::Transaction::keep_derived`]).
	Derived(u64, NamespaceId, DatabaseId, &'static str),
}

impl Lookup<'_> {
	/// The catalog epoch the lookup names, and the build epoch where it names
	/// one.
	fn epochs(&self) -> (u64, Option<u64>) {
		match self {
			Self::Namespace(e, ..)
			| Self::Database(e, ..)
			| Self::Table(e, ..)
			| Self::Version(e, ..)
			| Self::Layouts(e, ..)
			| Self::TableById(e, ..)
			| Self::Tables(e, ..)
			| Self::Events(e, ..)
			| Self::Fields(e, ..)
			| Self::Views(e, ..)
			| Self::CatalogState(e, ..)
			| Self::ReferenceTargets(e, ..)
			| Self::Derived(e, ..) => (*e, None),
			Self::OnlineIndex(e, b, ..) | Self::IndexShapes(e, b, ..) => (*e, Some(*b)),
		}
	}
}

impl Equivalent<Key> for Lookup<'_> {
	fn equivalent(&self, key: &Key) -> bool {
		match (self, key) {
			(Self::Namespace(e, ns), Key::Namespace(ke, kns)) => e == ke && *ns == kns,
			(Self::Database(e, ns, db), Key::Database(ke, kns, kdb)) => {
				e == ke && *ns == kns && *db == kdb
			}
			(Self::Table(e, ns, db, tb), Key::Table(ke, kns, kdb, ktb)) => {
				e == ke && *ns == kns && *db == kdb && *tb == ktb
			}
			(Self::Version(e, ns, db, tb), Key::Version(ke, kns, kdb, ktb))
			| (Self::Layouts(e, ns, db, tb), Key::Layouts(ke, kns, kdb, ktb)) => {
				e == ke && ns == kns && db == kdb && *tb == ktb
			}
			(Self::TableById(e, ns, db, tb), Key::TableById(ke, kns, kdb, ktb))
			| (Self::Events(e, ns, db, tb), Key::Events(ke, kns, kdb, ktb))
			| (Self::Fields(e, ns, db, tb), Key::Fields(ke, kns, kdb, ktb))
			| (Self::Views(e, ns, db, tb), Key::Views(ke, kns, kdb, ktb)) => {
				e == ke && ns == kns && db == kdb && *tb == ktb
			}
			(Self::Tables(e, ns, db), Key::Tables(ke, kns, kdb))
			| (Self::CatalogState(e, ns, db), Key::CatalogState(ke, kns, kdb))
			| (Self::ReferenceTargets(e, ns, db), Key::ReferenceTargets(ke, kns, kdb)) => {
				e == ke && ns == kns && db == kdb
			}
			(
				Self::OnlineIndex(e, b, ns, db, tb, ix),
				Key::OnlineIndex(ke, kb, kns, kdb, ktb, kix),
			)
			| (
				Self::IndexShapes(e, b, ns, db, tb, ix),
				Key::IndexShapes(ke, kb, kns, kdb, ktb, kix),
			) => e == ke && b == kb && ns == kns && db == kdb && *tb == ktb && ix == kix,
			// LYNX PATCH (t_f293ff7b1907):
			(Self::Derived(e, ns, db, slot), Key::Derived(ke, kns, kdb, kslot)) => {
				e == ke && ns == kns && db == kdb && slot == kslot
			}
			_ => false,
		}
	}
}

impl From<Lookup<'_>> for Key {
	fn from(lookup: Lookup<'_>) -> Self {
		match lookup {
			Lookup::Namespace(e, ns) => Key::Namespace(e, ns.to_owned()),
			Lookup::Database(e, ns, db) => Key::Database(e, ns.to_owned(), db.to_owned()),
			Lookup::Table(e, ns, db, tb) => Key::Table(e, ns.to_owned(), db.to_owned(), tb.clone()),
			Lookup::Version(e, ns, db, tb) => Key::Version(e, ns, db, tb.clone()),
			Lookup::Layouts(e, ns, db, tb) => Key::Layouts(e, ns, db, tb.clone()),
			Lookup::TableById(e, ns, db, tb) => Key::TableById(e, ns, db, tb.clone()),
			Lookup::Tables(e, ns, db) => Key::Tables(e, ns, db),
			Lookup::Events(e, ns, db, tb) => Key::Events(e, ns, db, tb.clone()),
			Lookup::Fields(e, ns, db, tb) => Key::Fields(e, ns, db, tb.clone()),
			Lookup::Views(e, ns, db, tb) => Key::Views(e, ns, db, tb.clone()),
			Lookup::OnlineIndex(e, b, ns, db, tb, ix) => {
				Key::OnlineIndex(e, b, ns, db, tb.clone(), ix)
			}
			Lookup::IndexShapes(e, b, ns, db, tb, ix) => {
				Key::IndexShapes(e, b, ns, db, tb.clone(), ix)
			}
			Lookup::CatalogState(e, ns, db) => Key::CatalogState(e, ns, db),
			Lookup::ReferenceTargets(e, ns, db) => Key::ReferenceTargets(e, ns, db),
			// LYNX PATCH (t_f293ff7b1907):
			Lookup::Derived(e, ns, db, slot) => Key::Derived(e, ns, db, slot),
		}
	}
}

/// The catalog definitions read under each catalog epoch, by the epoch and
/// what names them.
pub(crate) struct EpochCatalog {
	entries: Cache<Key, Arc<dyn std::any::Any + Send + Sync>, UnitWeighter>,
	/// The newest catalog epoch an entry was kept under.
	newest_catalog: AtomicU64,
	/// The newest build epoch an entry was kept under.
	newest_build: AtomicU64,
}

impl Default for EpochCatalog {
	fn default() -> Self {
		Self {
			entries: Cache::with_weighter(CAPACITY, CAPACITY as u64, UnitWeighter),
			newest_catalog: AtomicU64::new(0),
			newest_build: AtomicU64::new(0),
		}
	}
}

impl EpochCatalog {
	/// The definition kept for `lookup`, as a `T`.
	pub(crate) fn get<T: Send + Sync + 'static>(&self, lookup: &Lookup<'_>) -> Option<Arc<T>> {
		self.entries.get(lookup).and_then(|held| held.downcast::<T>().ok())
	}

	/// Keep `value` for `lookup`, unless `lookup` names an epoch older than one
	/// an entry is already kept under. The first entry kept under a newer
	/// catalog or build epoch drops every entry of an older one first (see the
	/// module).
	pub(crate) fn insert<T: Send + Sync + 'static>(&self, lookup: Lookup<'_>, value: Arc<T>) {
		let (catalog, build) = lookup.epochs();
		let kept_catalog = self.newest_catalog.fetch_max(catalog, Ordering::AcqRel);
		let kept_build = build.map(|build| self.newest_build.fetch_max(build, Ordering::AcqRel));
		let newer = catalog > kept_catalog
			|| matches!((build, kept_build), (Some(build), Some(kept)) if build > kept);
		if newer {
			self.drop_older_than(
				self.newest_catalog.load(Ordering::Acquire),
				self.newest_build.load(Ordering::Acquire),
			);
		}
		let older = catalog < kept_catalog
			|| matches!((build, kept_build), (Some(build), Some(kept)) if build < kept);
		if !older {
			self.entries.insert(lookup.into(), value);
		}
	}

	/// Drops every entry kept under a catalog epoch older than `catalog`, or
	/// under a build epoch older than `build`.
	fn drop_older_than(&self, catalog: u64, build: u64) {
		self.entries.retain(|key, _| {
			let (key_catalog, key_build) = key.epochs();
			key_catalog >= catalog && key_build.is_none_or(|key_build| key_build >= build)
		});
	}

	/// Drops every definition kept, of every epoch. A transaction then reads
	/// each from the store, as for an epoch nothing was kept under.
	pub(crate) fn clear(&self) {
		self.entries.clear();
	}

	/// How many definitions are kept, across epochs.
	pub(crate) fn len(&self) -> usize {
		self.entries.len()
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The first entry kept under a newer catalog epoch drops every entry of an older one, and an
	/// entry offered under an older epoch than the newest kept is not kept: neither can be answered
	/// again, and kept they held an older copy of the catalog until the capacity evicted it.
	#[test]
	fn a_newer_catalog_epoch_drops_the_older_entries() {
		let catalog = EpochCatalog::default();
		let (ns, db, tb) = (NamespaceId(1), DatabaseId(1), TableName::from("person"));
		catalog.insert(Lookup::Fields(1, ns, db, &tb), Arc::new(1_u32));
		catalog.insert(Lookup::Tables(1, ns, db), Arc::new(2_u32));
		assert_eq!(catalog.len(), 2);
		catalog.insert(Lookup::Fields(2, ns, db, &tb), Arc::new(3_u32));
		assert_eq!(catalog.len(), 1, "the entries of epoch 1 are dropped");
		assert_eq!(catalog.get::<u32>(&Lookup::Fields(2, ns, db, &tb)).as_deref(), Some(&3));
		assert!(catalog.get::<u32>(&Lookup::Fields(1, ns, db, &tb)).is_none());
		catalog.insert(Lookup::Tables(1, ns, db), Arc::new(4_u32));
		assert_eq!(catalog.len(), 1, "an entry of an older epoch is not kept");
		assert!(catalog.get::<u32>(&Lookup::Tables(1, ns, db)).is_none());
	}

	/// A newer build epoch drops the entries of older build epochs, and leaves the entries that
	/// name no build epoch.
	#[test]
	fn a_newer_build_epoch_drops_the_older_index_entries_only() {
		let catalog = EpochCatalog::default();
		let (ns, db, tb, ix) =
			(NamespaceId(1), DatabaseId(1), TableName::from("person"), IndexId(7));
		catalog.insert(Lookup::Fields(3, ns, db, &tb), Arc::new(1_u32));
		catalog.insert(Lookup::OnlineIndex(3, 5, ns, db, &tb, ix), Arc::new(()));
		catalog.insert(Lookup::OnlineIndex(3, 6, ns, db, &tb, ix), Arc::new(()));
		assert!(catalog.get::<()>(&Lookup::OnlineIndex(3, 5, ns, db, &tb, ix)).is_none());
		assert!(catalog.get::<()>(&Lookup::OnlineIndex(3, 6, ns, db, &tb, ix)).is_some());
		assert!(
			catalog.get::<u32>(&Lookup::Fields(3, ns, db, &tb)).is_some(),
			"an entry that names no build epoch stays"
		);
		catalog.insert(Lookup::IndexShapes(3, 5, ns, db, &tb, ix), Arc::new(2_u32));
		assert!(
			catalog.get::<u32>(&Lookup::IndexShapes(3, 5, ns, db, &tb, ix)).is_none(),
			"an entry of an older build epoch is not kept"
		);
	}

	/// What a reader took from the cache stays its own when a newer epoch drops the entry.
	#[test]
	fn a_dropped_entry_stays_with_its_reader() {
		let catalog = EpochCatalog::default();
		let (ns, db) = (NamespaceId(1), DatabaseId(1));
		catalog.insert(Lookup::Tables(1, ns, db), Arc::new(String::from("one")));
		let held = catalog.get::<String>(&Lookup::Tables(1, ns, db)).expect("kept");
		catalog.insert(Lookup::Tables(2, ns, db), Arc::new(String::from("two")));
		assert!(catalog.get::<String>(&Lookup::Tables(1, ns, db)).is_none());
		assert_eq!(*held, "one");
	}
}
