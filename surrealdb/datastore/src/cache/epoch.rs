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
//! them), which tables its `REFERENCE` fields can target, and those fields themselves (compiled,
//! with no other field of their tables) are pure functions of its table definitions (`!tb`),
//! version stamps (`!cv`) and field definitions (`!fd`). They are kept whole
//! under the catalog epoch, on the same contract as the listings above: a write of a table
//! definition marks the writing transaction as having changed the catalog, a stamp writes `!cv`
//! and counts, and a write of a field marks it.
//!
//! The cache is bounded by count ([`CAPACITY`] definitions, across epochs) unless it is built
//! bounded in bytes ([`EpochCatalog::bounded`]): each entry then weighs an estimate of the memory
//! its definition holds once compiled ([`estimate`]), and the bound can be moved while the cache is
//! in use ([`EpochCatalog::resize`]). Either way, an entry the bound evicts is read from the store
//! again when it is next needed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use quick_cache::sync::{Cache, DefaultLifecycle};
use quick_cache::{DefaultHashBuilder, Equivalent, OptionsBuilder, UnitWeighter, Weighter};
use surrealdb_catalog::{
	DatabaseId, EventDefinition, FieldDefinition, IndexId, NamespaceId, TableDefinition,
};
use surrealdb_strand::TableName;

use crate::values::catalog_version::CatalogObjectKind;

/// How many definitions the cache keeps, across epochs, where it is bounded by count; the
/// estimate of how many it holds where it is bounded in bytes.
const CAPACITY: usize = 8192;

/// The fewest bytes of the bound each shard of a cache bounded in bytes is given. The cache is
/// split into shards, each with its share of the bound, and keeps no entry heavier than about its
/// shard's share: a listing of every table of a database, or the fields of a wide table, has to
/// fit in one.
const MIN_SHARD_BYTES: u64 = 512 * 1024;

/// The most shards a cache bounded in bytes is split into.
const MAX_SHARDS: u64 = 16;

/// What an entry of a cache bounded in bytes is estimated to hold, by what it keeps. The figures
/// are the heap a compiled definition holds, estimated from the compiled catalog of a schema of a
/// few hundred tables; a bound is enforced against them, so they are deliberately not low.
mod weight {
	/// The key, the cache's slot and a value that lists nothing.
	pub(super) const ENTRY: u64 = 256;
	/// A compiled field definition: its kind, its clauses and its permissions.
	pub(super) const FIELD: u64 = 1_800;
	/// A compiled event definition: its `WHEN` and `THEN` clauses.
	pub(super) const EVENT: u64 = 2_048;
	/// A compiled table definition.
	pub(super) const TABLE: u64 = 640;
	/// A table name in a list of names, with its version where the list holds one.
	pub(super) const NAME: u64 = 64;
	/// A value a caller derives from the catalog of a database, which may name every table.
	pub(super) const DERIVED: u64 = 16 * 1024;
}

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
	Function(u64, NamespaceId, DatabaseId, String),
	FunctionSnapshot(u64, NamespaceId, DatabaseId, String),
	Param(u64, NamespaceId, DatabaseId, String),
	ObjectVersion(u64, NamespaceId, DatabaseId, CatalogObjectKind, String, String),
	FunctionMemo(u64, NamespaceId, DatabaseId, u64, String),
	ReferenceFields(u64, NamespaceId, DatabaseId),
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
			| Self::Function(e, ..)
			| Self::FunctionSnapshot(e, ..)
			| Self::Param(e, ..)
			| Self::ObjectVersion(e, ..)
			| Self::FunctionMemo(e, ..)
			| Self::ReferenceFields(e, ..)
			| Self::Derived(e, ..) => (*e, None),
			Self::OnlineIndex(e, b, ..) | Self::IndexShapes(e, b, ..) => (*e, Some(*b)),
		}
	}
}

/// A borrowed [`Key`].
#[derive(Clone, Copy, Hash)]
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
	/// A `DEFINE FUNCTION` read under a catalog epoch.
	Function(u64, NamespaceId, DatabaseId, &'a str),
	/// A compiled `FunctionSnapshot` read under a catalog epoch.
	FunctionSnapshot(u64, NamespaceId, DatabaseId, &'a str),
	/// A `DEFINE PARAM` read under a catalog epoch.
	Param(u64, NamespaceId, DatabaseId, &'a str),
	/// A `CatalogObject` version (`!ov`) proven under a catalog epoch.
	ObjectVersion(u64, NamespaceId, DatabaseId, CatalogObjectKind, &'a str, &'a str),
	/// A pure function-call-graph memo (mutability or effect summary) keyed by
	/// `(epoch, ns, db, tag, name)`.
	FunctionMemo(u64, NamespaceId, DatabaseId, u64, &'a str),
	/// The `REFERENCE` fields of every table of a database, compiled, and no other field
	/// ([`crate::tx::ReferenceFields`]).
	ReferenceFields(u64, NamespaceId, DatabaseId),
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
			| Self::Function(e, ..)
			| Self::FunctionSnapshot(e, ..)
			| Self::Param(e, ..)
			| Self::ObjectVersion(e, ..)
			| Self::FunctionMemo(e, ..)
			| Self::ReferenceFields(e, ..)
			| Self::Derived(e, ..) => (*e, None),
			Self::OnlineIndex(e, b, ..) | Self::IndexShapes(e, b, ..) => (*e, Some(*b)),
		}
	}
}

impl Equivalent<Key> for Lookup<'_> {
	fn equivalent(&self, key: &Key) -> bool {
		match self {
			Self::Namespace(e, ns) => {
				matches!(key, Key::Namespace(ke, kns) if e == ke && *ns == kns)
			}
			Self::Database(e, ns, db) => {
				matches!(key, Key::Database(ke, kns, kdb) if e == ke && *ns == kns && *db == kdb)
			}
			Self::Table(e, ns, db, tb) => {
				matches!(
					key,
					Key::Table(ke, kns, kdb, ktb)
						if e == ke && *ns == kns && *db == kdb && *tb == ktb
				)
			}
			Self::Version(e, ns, db, tb) => {
				matches!(
					key,
					Key::Version(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Layouts(e, ns, db, tb) => {
				matches!(
					key,
					Key::Layouts(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::TableById(e, ns, db, tb) => {
				matches!(
					key,
					Key::TableById(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Tables(e, ns, db) => {
				matches!(key, Key::Tables(ke, kns, kdb) if e == ke && ns == kns && db == kdb)
			}
			Self::Events(e, ns, db, tb) => {
				matches!(
					key,
					Key::Events(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Fields(e, ns, db, tb) => {
				matches!(
					key,
					Key::Fields(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Views(e, ns, db, tb) => {
				matches!(
					key,
					Key::Views(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::OnlineIndex(e, b, ns, db, tb, ix) => {
				matches!(
					key,
					Key::OnlineIndex(ke, kb, kns, kdb, ktb, kix)
						if e == ke && b == kb && ns == kns && db == kdb && *tb == ktb && ix == kix
				)
			}
			Self::IndexShapes(e, b, ns, db, tb, ix) => {
				matches!(
					key,
					Key::IndexShapes(ke, kb, kns, kdb, ktb, kix)
						if e == ke && b == kb && ns == kns && db == kdb && *tb == ktb && ix == kix
				)
			}
			Self::CatalogState(e, ns, db) => {
				matches!(key, Key::CatalogState(ke, kns, kdb) if e == ke && ns == kns && db == kdb)
			}
			Self::ReferenceTargets(e, ns, db) => {
				matches!(
					key,
					Key::ReferenceTargets(ke, kns, kdb) if e == ke && ns == kns && db == kdb
				)
			}
			Self::ReferenceFields(e, ns, db) => {
				matches!(
					key,
					Key::ReferenceFields(ke, kns, kdb) if e == ke && ns == kns && db == kdb
				)
			}
			Self::Function(e, ns, db, fc) => {
				matches!(
					key,
					Key::Function(ke, kns, kdb, kfc)
						if e == ke && ns == kns && db == kdb && *fc == kfc
				)
			}
			Self::FunctionSnapshot(e, ns, db, fc) => {
				matches!(
					key,
					Key::FunctionSnapshot(ke, kns, kdb, kfc)
						if e == ke && ns == kns && db == kdb && *fc == kfc
				)
			}
			Self::Param(e, ns, db, pa) => {
				matches!(
					key,
					Key::Param(ke, kns, kdb, kpa)
						if e == ke && ns == kns && db == kdb && *pa == kpa
				)
			}
			Self::ObjectVersion(e, ns, db, kind, name, sub) => {
				matches!(
					key,
					Key::ObjectVersion(ke, kns, kdb, kkind, kname, ksub)
						if e == ke
							&& ns == kns
							&& db == kdb
							&& kind == kkind
							&& *name == kname
							&& *sub == ksub
				)
			}
			Self::Derived(e, ns, db, slot) => {
				matches!(
					key,
					Key::Derived(ke, kns, kdb, kslot)
						if e == ke && ns == kns && db == kdb && slot == kslot
				)
			}
			Self::FunctionMemo(e, ns, db, tag, fc) => {
				matches!(
					key,
					Key::FunctionMemo(ke, kns, kdb, ktag, kfc)
						if e == ke && ns == kns && db == kdb && tag == ktag && *fc == kfc
				)
			}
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
			Lookup::Function(e, ns, db, fc) => Key::Function(e, ns, db, fc.to_owned()),
			Lookup::FunctionSnapshot(e, ns, db, fc) => {
				Key::FunctionSnapshot(e, ns, db, fc.to_owned())
			}
			Lookup::Param(e, ns, db, pa) => Key::Param(e, ns, db, pa.to_owned()),
			Lookup::ObjectVersion(e, ns, db, kind, name, sub) => {
				Key::ObjectVersion(e, ns, db, kind, name.to_owned(), sub.to_owned())
			}
			Lookup::FunctionMemo(e, ns, db, tag, fc) => {
				Key::FunctionMemo(e, ns, db, tag, fc.to_owned())
			}
			Lookup::ReferenceFields(e, ns, db) => Key::ReferenceFields(e, ns, db),
			// LYNX PATCH (t_f293ff7b1907):
			Lookup::Derived(e, ns, db, slot) => Key::Derived(e, ns, db, slot),
		}
	}
}

/// How many definitions a thread keeps copies of, across catalogs and epochs.
const LOCAL_SLOTS: usize = 64;

/// The estimated bytes `value`, kept for `lookup`, holds: [`weight::ENTRY`], and for a listing
/// the estimate of each definition it lists. A value of a type the lookup does not keep weighs
/// [`weight::ENTRY`] alone.
fn estimate(lookup: &Lookup<'_>, value: &dyn std::any::Any) -> u64 {
	let count = |n: usize| n as u64;
	let listed = match lookup {
		Lookup::Fields(..) => value
			.downcast_ref::<Arc<[FieldDefinition]>>()
			.map(|fields| count(fields.len()) * weight::FIELD),
		Lookup::Events(..) => value
			.downcast_ref::<Arc<[EventDefinition]>>()
			.map(|events| count(events.len()) * weight::EVENT),
		Lookup::Tables(..) => value
			.downcast_ref::<Arc<[TableDefinition]>>()
			.map(|tables| count(tables.len()) * weight::TABLE),
		Lookup::Views(..) => value
			.downcast_ref::<(Arc<[TableDefinition]>, Arc<[TableName]>)>()
			.map(|(views, names)| {
				count(views.len()) * weight::TABLE + count(names.len()) * weight::NAME
			}),
		Lookup::CatalogState(..) => value
			.downcast_ref::<crate::tx::DatabaseCatalogState>()
			.map(|state| count(state.tables.len() + state.versions.len()) * weight::NAME),
		Lookup::ReferenceFields(..) => {
			value.downcast_ref::<crate::tx::ReferenceFields>().map(|read| {
				read.tables
					.iter()
					.map(|(_, fields)| weight::NAME + count(fields.len()) * weight::FIELD)
					.sum::<u64>()
			})
		}
		Lookup::Table(..) | Lookup::TableById(..) => Some(weight::TABLE),
		Lookup::Derived(..) => Some(weight::DERIVED),
		Lookup::Function(..) | Lookup::FunctionSnapshot(..) => Some(weight::DERIVED),
		Lookup::Param(..) => Some(weight::FIELD),
		Lookup::FunctionMemo(..) | Lookup::ObjectVersion(..) => None,
		Lookup::Namespace(..)
		| Lookup::Database(..)
		| Lookup::Version(..)
		| Lookup::Layouts(..)
		| Lookup::OnlineIndex(..)
		| Lookup::IndexShapes(..)
		| Lookup::ReferenceTargets(..) => None,
	};
	weight::ENTRY.saturating_add(listed.unwrap_or(0))
}

/// A kept definition and its weight against the cache's bound: one where the
/// cache is bounded by count, its estimated bytes where it is bounded in bytes.
/// The weight is fixed when the entry is kept, as the cache requires.
#[derive(Clone)]
struct Held {
	value: Arc<dyn std::any::Any + Send + Sync>,
	weight: u64,
}

/// Weighs a [`Held`] by the weight it was kept with.
#[derive(Clone)]
struct HeldWeight;

impl Weighter<Key, Held> for HeldWeight {
	fn weight(&self, _key: &Key, held: &Held) -> u64 {
		held.weight
	}
}

/// The catalog definitions read under each catalog epoch, by the epoch and
/// what names them.
///
/// With a count bound, a definition read through [`Self::get_local`] is also copied into the
/// reading thread, which then answers the same lookup from its copy. A thread
/// keeps a bounded number of copies, and makes at most one for each of them
/// an epoch; a lookup with no room for a copy is answered from the shared
/// entry. A thread that read a definition from the store and kept it through
/// [`Self::insert_local`] holds that allocation in place of a copy. Threads
/// reading the same definition at once then neither probe the shared cache
/// nor count references on one allocation. A copy is answered under the same
/// contract as the entry it was copied from: it names the catalog it was read
/// through and the epoch, and the definition of an epoch never changes.
pub(crate) struct EpochCatalog {
	/// Unique among the catalogs of this process, so that a thread's copies
	/// are answered only through the catalog they were read through.
	id: std::sync::atomic::AtomicU64,
	entries: Cache<Key, Held, HeldWeight>,
	/// The most recent `ReferenceFields` read per database (with the catalog
	/// epoch it was read under), kept across catalog epochs solely as a
	/// `previous` seed for [`crate::tx::Transaction::reference_fields`]: each
	/// table's entry is reused only when its live proven catalog version matches
	/// `previous.state`, so an older seed never answers stale fields. Cleared by
	/// [`Self::clear`] and disabled when bounded to 0 bytes.
	last_reference_fields: Cache<(NamespaceId, DatabaseId), (u64, Arc<crate::tx::ReferenceFields>)>,
	/// Whether each entry weighs its estimated bytes against a bound in bytes,
	/// rather than one against [`CAPACITY`]. Fixed when the cache is built.
	in_bytes: bool,
	/// Whether the cache is currently bounded to 0 bytes (keeps nothing).
	zero_bound: AtomicBool,
	/// The newest catalog epoch an entry was kept under.
	newest_catalog: AtomicU64,
	/// The newest build epoch an entry was kept under.
	newest_build: AtomicU64,
}

fn next_catalog_id() -> u64 {
	static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
	NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

impl Default for EpochCatalog {
	fn default() -> Self {
		Self::bounded(None)
	}
}

/// A thread's copy of a definition, with the catalog and key it was read under.
struct LocalCopy {
	catalog: u64,
	key: Key,
	value: Arc<dyn std::any::Any + Send + Sync>,
}

thread_local! {
	/// This thread's copies, each in the slot its catalog and key hash to.
	static LOCAL: std::cell::RefCell<[Option<LocalCopy>; LOCAL_SLOTS]> =
		const { std::cell::RefCell::new([const { None }; LOCAL_SLOTS]) };
}

impl LocalCopy {
	/// Whether this copy is kept over a copy for `lookup` of `catalog`: it is
	/// a copy of the same catalog at the same epoch or a later one. Epochs only
	/// move forward, so a copy is displaced at most once by each later epoch,
	/// whatever order lookups of earlier epochs arrive in.
	fn kept_over(&self, catalog: u64, lookup: &Lookup<'_>) -> bool {
		self.catalog == catalog && self.key.epochs().0 >= lookup.epochs().0
	}
}

impl EpochCatalog {
	/// A cache bounded to `bytes` of estimated weight, or to [`CAPACITY`]
	/// definitions where `None`. A bound of `0` bytes keeps nothing.
	///
	/// A cache bounded in bytes is split into one shard per [`MIN_SHARD_BYTES`]
	/// of the bound, at most [`MAX_SHARDS`], each holding its share of the
	/// bound, and keeps no entry heavier than about its shard's share; the
	/// split stays as built when [`Self::resize`] moves the bound.
	pub(crate) fn bounded(bytes: Option<u64>) -> Self {
		let entries = match bytes {
			None => Cache::with_weighter(CAPACITY, CAPACITY as u64, HeldWeight),
			Some(bytes) => {
				let shards = (bytes / MIN_SHARD_BYTES).clamp(1, MAX_SHARDS) as usize;
				let options = OptionsBuilder::new()
					.estimated_items_capacity(CAPACITY)
					.weight_capacity(bytes)
					.shards(shards)
					.build()
					.expect("valid epoch catalog options");
				Cache::with_options(
					options,
					HeldWeight,
					DefaultHashBuilder::default(),
					DefaultLifecycle::default(),
				)
			}
		};
		let seed_options = OptionsBuilder::new()
			.estimated_items_capacity(16)
			.weight_capacity(16)
			.shards(1)
			.build()
			.expect("valid reference seed options");
		let last_reference_fields = Cache::with_options(
			seed_options,
			UnitWeighter,
			DefaultHashBuilder::default(),
			DefaultLifecycle::default(),
		);
		Self {
			id: AtomicU64::new(next_catalog_id()),
			entries,
			last_reference_fields,
			in_bytes: bytes.is_some(),
			zero_bound: AtomicBool::new(bytes == Some(0)),
			newest_catalog: AtomicU64::new(0),
			newest_build: AtomicU64::new(0),
		}
	}

	/// The most recent `ReferenceFields` read kept for `ns`/`db`, for
	/// incremental diffing by table catalog version across epoch moves.
	pub(crate) fn last_reference_fields(
		&self,
		ns: NamespaceId,
		db: DatabaseId,
	) -> Option<Arc<crate::tx::ReferenceFields>> {
		if self.zero_bound.load(Ordering::Acquire) {
			return None;
		}
		self.last_reference_fields.get(&(ns, db)).map(|(_, fields)| fields)
	}

	/// Record `fields` as the latest `ReferenceFields` seed for `ns`/`db` if
	/// `catalog` is not older than the newest epoch kept (nor older than an
	/// existing seed for this database) and the cache is not bounded to 0 bytes.
	pub(crate) fn keep_last_reference_fields(
		&self,
		catalog: u64,
		ns: NamespaceId,
		db: DatabaseId,
		fields: &Arc<crate::tx::ReferenceFields>,
	) {
		if self.zero_bound.load(Ordering::Acquire)
			|| catalog < self.newest_catalog.load(Ordering::Acquire)
		{
			return;
		}
		if let Some((prev_epoch, _)) = self.last_reference_fields.get(&(ns, db))
			&& prev_epoch > catalog
		{
			return;
		}
		self.last_reference_fields.insert((ns, db), (catalog, Arc::clone(fields)));
		if self.zero_bound.load(Ordering::Acquire) {
			self.last_reference_fields.clear();
		}
	}

	/// The definition kept for `lookup`, as a `T`.
	pub(crate) fn get<T: Send + Sync + 'static>(&self, lookup: &Lookup<'_>) -> Option<Arc<T>> {
		self.entries.get(lookup).and_then(|held| held.value.downcast::<T>().ok())
	}

	/// The definition kept for `lookup`, as a `T`, answered from this thread's
	/// copy where it holds one, and otherwise copied into this thread from the
	/// shared entry.
	pub(crate) fn get_local<T: Clone + Send + Sync + 'static>(
		&self,
		lookup: &Lookup<'_>,
	) -> Option<Arc<T>> {
		// Thread-local copies would outlive eviction and escape the byte bound.
		if self.in_bytes {
			return self.get(lookup);
		}
		let id = self.id.load(Ordering::Relaxed);
		let slot = self.slot(lookup);
		let held = LOCAL
			.try_with(|local| {
				let local = local.borrow();
				local[slot]
					.as_ref()
					.filter(|copy| copy.catalog == id && lookup.equivalent(&copy.key))
					.and_then(|copy| Arc::clone(&copy.value).downcast::<T>().ok())
			})
			.ok()
			.flatten();
		if held.is_some() {
			return held;
		}
		let shared = self.get::<T>(lookup)?;
		let copied = LOCAL
			.try_with(|local| {
				let mut local = local.borrow_mut();
				let held = &mut local[slot];
				if held.as_ref().is_some_and(|copy| copy.kept_over(id, lookup)) {
					return None;
				}
				let copy = Arc::new(T::clone(&shared));
				*held = Some(LocalCopy {
					catalog: id,
					key: (*lookup).into(),
					value: Arc::clone(&copy) as Arc<dyn std::any::Any + Send + Sync>,
				});
				Some(copy)
			})
			.ok()
			.flatten();
		Some(copied.unwrap_or(shared))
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
			let weight = if self.in_bytes {
				estimate(&lookup, &*value)
			} else {
				1
			};
			self.entries.insert(
				lookup.into(),
				Held {
					value,
					weight,
				},
			);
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
		// Invalidate the per-thread copies introduced in 4.1. Other threads
		// reclaim their slots on reuse. Release this thread's copies now.
		let old = self.id.swap(next_catalog_id(), std::sync::atomic::Ordering::Relaxed);
		let _ = LOCAL.try_with(|local| {
			for slot in local.borrow_mut().iter_mut() {
				if slot.as_ref().is_some_and(|copy| copy.catalog == old) {
					*slot = None;
				}
			}
		});
		self.last_reference_fields.clear();
	}

	/// How many definitions are kept, across epochs.
	pub(crate) fn len(&self) -> usize {
		self.entries.len()
	}

	/// What the kept definitions weigh against the bound: their estimated
	/// bytes where the cache is bounded in bytes, their count otherwise.
	pub(crate) fn weight(&self) -> u64 {
		self.entries.weight()
	}

	/// Whether the cache is bounded in bytes ([`Self::bounded`]).
	pub(crate) fn in_bytes(&self) -> bool {
		self.in_bytes
	}

	/// Bounds a cache built bounded in bytes to `bytes`, evicting what is over
	/// it, and answers `true`. A cache bounded by count is left as it is and
	/// answers `false`: its entries weigh one each, so a bound in bytes cannot
	/// be held against them.
	pub(crate) fn resize(&self, bytes: u64) -> bool {
		if self.in_bytes {
			self.zero_bound.store(bytes == 0, Ordering::Release);
			if bytes == 0 {
				self.last_reference_fields.clear();
			}
			self.entries.set_capacity(bytes);
		}
		self.in_bytes
	}

	/// Keep `value` for `lookup`, and answer this thread's next
	/// [`Self::get_local`] of it with `value` itself, as a copy would be, so a
	/// thread that read a definition from the store is answered the same
	/// allocation until its epoch moves.
	pub(crate) fn insert_local<T: Send + Sync + 'static>(&self, lookup: Lookup<'_>, value: Arc<T>) {
		if self.in_bytes {
			return self.insert(lookup, value);
		}
		let id = self.id.load(Ordering::Relaxed);
		let slot = self.slot(&lookup);
		let _ = LOCAL.try_with(|local| {
			let mut local = local.borrow_mut();
			let held = &mut local[slot];
			if !held.as_ref().is_some_and(|copy| copy.kept_over(id, &lookup)) {
				*held = Some(LocalCopy {
					catalog: id,
					key: lookup.into(),
					value: Arc::clone(&value) as Arc<dyn std::any::Any + Send + Sync>,
				});
			}
		});
		self.insert(lookup, value);
	}

	/// The slot of this thread's copies `lookup` of this catalog is kept in.
	fn slot(&self, lookup: &Lookup<'_>) -> usize {
		use std::hash::{Hash, Hasher};
		let mut hasher = std::hash::DefaultHasher::new();
		self.id.load(std::sync::atomic::Ordering::Relaxed).hash(&mut hasher);
		lookup.hash(&mut hasher);
		(hasher.finish() as usize) % LOCAL_SLOTS
	}
}

#[cfg(test)]
mod local_tests {
	#[test]
	fn a_local_read_respects_the_byte_bound() {
		let catalog = EpochCatalog::bounded(Some(1024));
		let key = Lookup::Namespace(1, "ns");
		catalog.insert_local(key, Arc::new(1_u64));
		assert_eq!(*catalog.get_local::<u64>(&key).unwrap(), 1);
		assert!(catalog.resize(0));
		assert!(catalog.get_local::<u64>(&key).is_none());
		catalog.insert_local(key, Arc::new(2_u64));
		assert!(catalog.get_local::<u64>(&key).is_none());
	}

	use std::sync::Arc;

	use super::{EpochCatalog, Lookup};

	/// A thread answers a lookup from its own copy, which is not the shared
	/// entry, and answers the same copy until the epoch moves.
	#[test]
	fn a_thread_answers_from_its_own_copy_of_the_epoch() {
		let catalog = EpochCatalog::default();
		catalog.insert(Lookup::Namespace(1, "ns"), Arc::new(String::from("one")));
		let shared = catalog.get::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		let first = catalog.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		let again = catalog.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		assert_eq!(*first, "one");
		assert!(!Arc::ptr_eq(&first, &shared), "a copy of its own");
		assert!(Arc::ptr_eq(&first, &again), "answered from the copy");
		assert!(catalog.get_local::<String>(&Lookup::Namespace(2, "ns")).is_none());
	}

	/// A copy is answered only through the catalog it was read through.
	#[test]
	fn a_copy_is_answered_only_through_its_catalog() {
		let first = EpochCatalog::default();
		let second = EpochCatalog::default();
		first.insert(Lookup::Namespace(1, "ns"), Arc::new(String::from("first")));
		second.insert(Lookup::Namespace(1, "ns"), Arc::new(String::from("second")));
		assert_eq!(*first.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept"), "first");
		assert_eq!(
			*second.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept"),
			"second"
		);
		assert_eq!(*first.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept"), "first");
	}

	/// Lookups of one epoch beyond what a thread keeps are answered from the
	/// shared entries, without displacing the copies already made.
	#[test]
	fn lookups_beyond_the_copies_are_answered_from_the_shared_entries() {
		let catalog = EpochCatalog::default();
		let names: Vec<String> = (0..4 * super::LOCAL_SLOTS).map(|n| format!("ns{n}")).collect();
		for name in &names {
			catalog.insert(Lookup::Namespace(1, name), Arc::new(name.clone()));
		}
		for _ in 0..2 {
			for name in &names {
				let held = catalog.get_local::<String>(&Lookup::Namespace(1, name)).expect("kept");
				assert_eq!(&*held, name);
			}
		}
	}

	/// A thread that kept what it read is answered that allocation, not a copy.
	#[test]
	fn a_thread_that_kept_a_definition_is_answered_it() {
		let catalog = EpochCatalog::default();
		let read = Arc::new(String::from("read"));
		catalog.insert_local(Lookup::Namespace(1, "ns"), Arc::clone(&read));
		let held = catalog.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		assert!(Arc::ptr_eq(&held, &read));
		catalog.clear();
		assert!(catalog.get_local::<String>(&Lookup::Namespace(1, "ns")).is_none());
	}

	/// A copy is kept over a lookup of the same catalog at its epoch or an
	/// earlier one, and displaced by a later epoch or another catalog.
	#[test]
	fn a_copy_gives_way_only_to_a_later_epoch_or_another_catalog() {
		let copy = super::LocalCopy {
			catalog: 7,
			key: Lookup::Namespace(5, "ns").into(),
			value: Arc::new(()),
		};
		assert!(copy.kept_over(7, &Lookup::Namespace(5, "other")));
		assert!(copy.kept_over(7, &Lookup::Namespace(4, "ns")));
		assert!(!copy.kept_over(7, &Lookup::Namespace(6, "ns")));
		assert!(!copy.kept_over(8, &Lookup::Namespace(5, "ns")));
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

	/// A cache bounded by count weighs one an entry and cannot take a bound in bytes, as the cache
	/// built by default always did.
	#[test]
	fn a_cache_bounded_by_count_weighs_one_an_entry() {
		let catalog = EpochCatalog::default();
		let (ns, db) = (NamespaceId(1), DatabaseId(1));
		for n in 0..3 {
			catalog.insert(Lookup::Derived(1, ns, DatabaseId(n), "slot"), Arc::new(n));
		}
		catalog.insert(Lookup::Tables(1, ns, db), Arc::new(0_u32));
		assert_eq!(catalog.weight(), 4);
		assert!(!catalog.in_bytes());
		assert!(!catalog.resize(1024), "no bound in bytes is taken");
		assert_eq!(catalog.len(), 4, "nothing is evicted");
	}

	/// A cache bounded in bytes holds no more than its bound of estimated weight, and a smaller
	/// bound set while it is in use evicts what is over it.
	#[test]
	fn a_cache_bounded_in_bytes_holds_its_bound_and_resizes() {
		let catalog = EpochCatalog::bounded(Some(8 * weight::ENTRY));
		assert!(catalog.in_bytes());
		let ns = NamespaceId(1);
		for n in 0..32 {
			catalog.insert(Lookup::Tables(1, ns, DatabaseId(n)), Arc::new(n));
		}
		assert!(catalog.weight() <= 8 * weight::ENTRY, "held {}", catalog.weight());
		assert!(catalog.len() <= 8);
		assert_ne!(catalog.len(), 0, "what fits is kept");
		assert!(catalog.resize(2 * weight::ENTRY));
		assert!(catalog.weight() <= 2 * weight::ENTRY, "held {}", catalog.weight());
		assert!(catalog.len() <= 2);
		let none = EpochCatalog::bounded(Some(0));
		none.insert(Lookup::Tables(1, ns, DatabaseId(1)), Arc::new(1_u32));
		assert_eq!(none.len(), 0, "a bound of 0 bytes keeps nothing");
	}

	/// A listing weighs the estimate of each definition it lists.
	#[test]
	fn a_listing_weighs_what_it_lists() {
		let (ns, db, tb) = (NamespaceId(1), DatabaseId(1), TableName::from("person"));
		let views: (Arc<[TableDefinition]>, Arc<[TableName]>) =
			(Arc::from(Vec::new()), Arc::from(vec![TableName::from("a"), TableName::from("b")]));
		assert_eq!(
			estimate(&Lookup::Views(1, ns, db, &tb), &views),
			weight::ENTRY + 2 * weight::NAME
		);
		let fields: Arc<[FieldDefinition]> = Arc::from(Vec::new());
		assert_eq!(estimate(&Lookup::Fields(1, ns, db, &tb), &fields), weight::ENTRY);
		assert_eq!(
			estimate(&Lookup::Table(1, "ns", "db", &tb), &0_u32),
			weight::ENTRY + weight::TABLE
		);
		assert_eq!(
			estimate(&Lookup::Fields(1, ns, db, &tb), &0_u32),
			weight::ENTRY,
			"an unknown type"
		);
	}

	/// The cross-epoch `ReferenceFields` seed ignores older epochs, clears on `clear` and
	/// `resize(0)`, and keeps nothing when built with a 0-byte bound.
	#[test]
	fn last_reference_fields_respects_clear_zero_bound_and_epoch_order() {
		let (ns, db) = (NamespaceId(1), DatabaseId(1));
		let empty = |name: &str| {
			Arc::new(crate::tx::ReferenceFields {
				state: Arc::new(crate::tx::DatabaseCatalogState {
					tables: vec![TableName::from(name)],
					versions: Vec::new(),
				}),
				tables: Vec::new(),
			})
		};
		let catalog = EpochCatalog::bounded(Some(8 * weight::ENTRY));
		let v1 = empty("one");
		let v2 = empty("two");
		let stale = empty("stale");
		catalog.insert(Lookup::ReferenceFields(1, ns, db), Arc::clone(&v1));
		catalog.keep_last_reference_fields(1, ns, db, &v1);
		assert!(Arc::ptr_eq(&catalog.last_reference_fields(ns, db).unwrap(), &v1));
		catalog.insert(Lookup::ReferenceFields(2, ns, db), Arc::clone(&v2));
		catalog.keep_last_reference_fields(2, ns, db, &v2);
		catalog.keep_last_reference_fields(1, ns, db, &stale);
		assert!(
			Arc::ptr_eq(&catalog.last_reference_fields(ns, db).unwrap(), &v2),
			"an older epoch cannot overwrite a newer seed"
		);
		catalog.clear();
		assert!(catalog.last_reference_fields(ns, db).is_none());
		catalog.keep_last_reference_fields(2, ns, db, &v2);
		assert!(catalog.last_reference_fields(ns, db).is_some());
		assert!(catalog.resize(0));
		assert!(catalog.last_reference_fields(ns, db).is_none());
		catalog.keep_last_reference_fields(2, ns, db, &v2);
		assert!(catalog.last_reference_fields(ns, db).is_none());

		let none = EpochCatalog::bounded(Some(0));
		none.keep_last_reference_fields(1, ns, db, &v1);
		assert!(none.last_reference_fields(ns, db).is_none());
	}
}
