//! The catalog definitions shared by the transactions of one catalog epoch.
//! Every committed change of a namespace, database, user or table definition
//! moves the epoch, and a transaction of the new epoch reads the new
//! definition. A writer is served from them too, until it changes a
//! definition, unless its backend tracks plain reads.

use std::sync::Arc;

use crate::catalog::providers::{DatabaseProvider, NamespaceProvider, TableProvider};
use crate::dbs::Session;
use crate::exec::operators::test_util::TestDb;
use crate::kvs::{Datastore, TransactionType};
use crate::val::TableName;

/// Whether both reads answered the same allocation.
fn shared<T>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
	match (a, b) {
		(Some(a), Some(b)) => Arc::ptr_eq(a, b),
		_ => false,
	}
}

const SETUP: &str = "
	DEFINE TABLE person SCHEMALESS;
	CREATE person:1 SET name = 'ann';
";

/// The catalog epoch a read transaction opened now names.
async fn epoch(ds: &Datastore) -> u64 {
	let txn = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let epoch = txn.catalog_epoch().expect("a memory store is written by its datastore");
	txn.cancel().await.expect("cancelled");
	epoch
}

async fn run(ds: &Datastore, session: &Session, sql: &str) {
	for response in ds.execute(sql, session, None).await.expect("the request runs") {
		response.result.unwrap_or_else(|e| panic!("{sql}: {e}"));
	}
}

#[tokio::test]
async fn each_change_of_a_definition_moves_the_catalog_epoch() {
	let db = TestDb::new(SETUP).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let live = owner.clone().with_rt(true);
	for sql in [
		"DEFINE NAMESPACE OVERWRITE test COMMENT 'one'",
		"DEFINE DATABASE OVERWRITE test COMMENT 'one'",
		"DEFINE NAMESPACE other",
		"REMOVE NAMESPACE other",
		"DEFINE DATABASE other",
		"REMOVE DATABASE other",
		"DEFINE USER u ON ROOT PASSWORD 'p'",
		"REMOVE USER u ON ROOT",
		"DEFINE USER u ON NAMESPACE PASSWORD 'p'",
		"REMOVE USER u ON NAMESPACE",
		"DEFINE USER u ON DATABASE PASSWORD 'p'",
		"REMOVE USER u ON DATABASE",
	] {
		let before = epoch(ds).await;
		run(ds, &owner, sql).await;
		assert!(epoch(ds).await > before, "{sql} moves the catalog epoch");
	}
	let before = epoch(ds).await;
	let id = ds
		.execute("LIVE SELECT * FROM person", &live, None)
		.await
		.expect("the request runs")
		.remove(0)
		.result
		.expect("the live query starts");
	assert!(epoch(ds).await > before, "a live query's registration moves the catalog epoch");
	let before = epoch(ds).await;
	let mut vars = surrealdb_types::Variables::new();
	vars.insert("id", id);
	for response in ds.execute("KILL $id", &live, Some(vars)).await.expect("the request runs") {
		response.result.expect("the live query ends");
	}
	assert!(epoch(ds).await > before, "a live query's end moves the catalog epoch");

	let before = epoch(ds).await;
	run(ds, &owner, "CREATE person:2; UPDATE person:1 SET name = 'bea'; SELECT * FROM person")
		.await;
	assert_eq!(epoch(ds).await, before, "a write of records moves no epoch");
}

#[tokio::test]
async fn a_definition_read_under_an_epoch_is_served_until_it_changes() {
	let db = TestDb::new(SETUP).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let person = TableName::from("person");
	struct Read {
		ns: Option<Arc<crate::catalog::NamespaceDefinition>>,
		db: Option<Arc<crate::catalog::DatabaseDefinition>>,
		tb: Option<Arc<crate::catalog::TableDefinition>>,
	}
	let read = |kind: TransactionType| {
		let person = person.clone();
		async move {
			let txn = ds.transaction(kind).await.expect("a transaction");
			let read = Read {
				ns: txn.get_ns_by_name("test", None).await.expect("read"),
				db: txn.get_db_by_name("test", "test", None).await.expect("read"),
				tb: txn.get_tb_by_name("test", "test", &person, None).await.expect("read"),
			};
			txn.cancel().await.expect("cancelled");
			read
		}
	};
	let comment = |read: &Read| {
		(
			read.ns.as_ref().and_then(|d| d.comment.clone()),
			read.db.as_ref().and_then(|d| d.comment.clone()),
			read.tb.as_ref().and_then(|d| d.comment.clone()),
		)
	};
	let first = read(TransactionType::Read).await;
	let again = read(TransactionType::Read).await;
	assert!(shared(&first.ns, &again.ns), "the namespace is served to the epoch's reads");
	assert!(shared(&first.db, &again.db), "the database is served to the epoch's reads");
	assert!(shared(&first.tb, &again.tb), "the table is served to the epoch's reads");
	let written = read(TransactionType::Write).await;
	assert!(shared(&first.ns, &written.ns), "a writer that changed nothing is served the epoch's");

	run(ds, &owner, "DEFINE NAMESPACE OVERWRITE test COMMENT 'ns'").await;
	assert_eq!(comment(&read(TransactionType::Read).await).0.as_deref(), Some("ns"));
	run(ds, &owner, "DEFINE DATABASE OVERWRITE test COMMENT 'db'").await;
	assert_eq!(comment(&read(TransactionType::Read).await).1.as_deref(), Some("db"));
	run(ds, &owner, "DEFINE TABLE OVERWRITE person SCHEMALESS COMMENT 'tb'").await;
	assert_eq!(comment(&read(TransactionType::Read).await).2.as_deref(), Some("tb"));

	run(ds, &owner, "REMOVE TABLE person").await;
	assert!(read(TransactionType::Read).await.tb.is_none(), "a removed table is not read");
	run(ds, &owner, "REMOVE DATABASE test").await;
	assert!(read(TransactionType::Read).await.db.is_none(), "a removed database is not read");
	run(ds, &owner, "REMOVE NAMESPACE test").await;
	assert!(read(TransactionType::Read).await.ns.is_none(), "a removed namespace is not read");
}

/// A table's layouts are shared by the transactions of an epoch, writers that
/// have written no layouts among them, and read again once a definition moves
/// the epoch.
#[tokio::test]
async fn a_tables_layouts_are_served_to_the_epochs_reads() {
	let db = TestDb::new(
		"DEFINE TABLE pk SCHEMAFULL;
		 DEFINE FIELD name ON pk TYPE string;
		 CREATE pk:1 SET name = 'ann';",
	)
	.await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let pk = TableName::from("pk");
	let read = |kind: TransactionType| {
		let pk = pk.clone();
		async move {
			let txn = ds.transaction(kind).await.expect("a transaction");
			let def = txn.get_db_by_name("test", "test", None).await.expect("read").expect("db");
			let layouts = txn
				.table_layouts(def.namespace_id, def.database_id, &pk, None)
				.await
				.expect("the layouts are read");
			txn.cancel().await.expect("cancelled");
			layouts
		}
	};
	let first = read(TransactionType::Write).await;
	let again = read(TransactionType::Read).await;
	assert!(Arc::ptr_eq(&first, &again), "a writer's read is kept for the epoch");
	assert!(Arc::ptr_eq(&first, &read(TransactionType::Write).await), "a writer is served them");

	run(ds, &owner, "DEFINE FIELD age ON pk TYPE option<int>").await;
	let changed = read(TransactionType::Read).await;
	assert!(
		!Arc::ptr_eq(&first, &changed),
		"a definition moves the epoch the layouts were kept in"
	);
	let stored = read(TransactionType::Write).await;
	assert_ne!(first.head(), changed.head(), "the field's definition minted a generation");
	assert_eq!(changed.head(), stored.head(), "a read of the new epoch reads the new layouts");
	assert_eq!(changed.ring(), stored.ring(), "a read of the new epoch reads the new ring");

	// A migration that only mints, with no definition written, moves the epoch too.
	let cached = read(TransactionType::Read).await;
	assert!(Arc::ptr_eq(&changed, &cached), "the new layouts are served to the epoch's reads");
	run(ds, &owner, "ALTER TABLE pk MIGRATE EXISTING ROWS AS tidy REMOVE UNDECLARED FIELDS").await;
	let migrated = read(TransactionType::Read).await;
	let stored = read(TransactionType::Write).await;
	assert_ne!(cached.head(), migrated.head(), "the migration minted a generation");
	assert_eq!(migrated.head(), stored.head(), "a read after the migration reads its layouts");
	assert_eq!(migrated.ring(), stored.ring(), "a read after the migration reads its ring");
}

/// A writer that mints a generation names no epoch from then on: it reads the
/// layouts it wrote, and the epoch's are untouched by them.
#[tokio::test]
async fn a_writer_reads_the_layouts_it_mints() {
	let db = TestDb::new(
		"DEFINE TABLE pk SCHEMAFULL;
		 DEFINE FIELD name ON pk TYPE string;
		 CREATE pk:1 SET name = 'ann';",
	)
	.await;
	let ds = db.datastore();
	let pk = TableName::from("pk");
	let txn = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let def = txn.get_db_by_name("test", "test", None).await.expect("read").expect("db");
	let (ns, dbid) = (def.namespace_id, def.database_id);
	let shared = txn.table_layouts(ns, dbid, &pk, None).await.expect("the layouts are read");
	assert!(txn.catalog_epoch().is_some(), "a writer that wrote nothing names its epoch");
	txn.mint_next(ns, dbid, &pk, None, &shared).await.expect("a generation is minted");
	assert!(txn.catalog_epoch().is_none(), "a writer that minted names no epoch");
	let own = txn.table_layouts(ns, dbid, &pk, None).await.expect("the layouts are read");
	assert_ne!(own.head(), shared.head(), "the writer reads the generation it minted");
	txn.cancel().await.expect("cancelled");

	let txn = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let after = txn.table_layouts(ns, dbid, &pk, None).await.expect("the layouts are read");
	txn.cancel().await.expect("cancelled");
	assert!(Arc::ptr_eq(&shared, &after), "a cancelled mint leaves the epoch's layouts");
}

#[tokio::test]
async fn a_live_query_registered_after_reads_of_its_table_is_notified() {
	let (send, recv) = crate::channel::bounded(100);
	let ds = Datastore::builder()
		.with_capabilities(crate::dbs::Capabilities::all())
		.with_auth(false)
		.with_notify(send)
		.build_with_path("memory")
		.await
		.expect("a datastore");
	let owner = Session::owner().with_ns("test").with_db("test");
	run(&ds, &owner, "DEFINE NAMESPACE test; DEFINE DATABASE test").await;
	run(&ds, &owner, SETUP).await;
	// Reads that keep the table's definition for the epoch.
	for _ in 0..3 {
		run(&ds, &owner, "SELECT * FROM person:1").await;
	}
	let live = owner.clone().with_rt(true);
	let id = ds
		.execute("LIVE SELECT * FROM person", &live, None)
		.await
		.expect("the request runs")
		.remove(0)
		.result
		.expect("the live query starts");
	for _ in 0..3 {
		run(&ds, &owner, "SELECT * FROM person:1").await;
	}
	run(&ds, &owner, "CREATE person:7").await;
	let notification = tokio::time::timeout(std::time::Duration::from_secs(3), recv.recv())
		.await
		.expect("a notification arrives")
		.expect("the channel is open");
	assert_eq!(notification.action, crate::types::PublicAction::Create);

	let mut vars = surrealdb_types::Variables::new();
	vars.insert("id", id);
	for response in ds.execute("KILL $id", &live, Some(vars)).await.expect("the request runs") {
		response.result.expect("the live query ends");
	}
	for _ in 0..3 {
		run(&ds, &owner, "SELECT * FROM person:1").await;
	}
	run(&ds, &owner, "CREATE person:8").await;
	// The live query's end is announced; a record created after it is not.
	while let Ok(Ok(after)) =
		tokio::time::timeout(std::time::Duration::from_millis(300), recv.recv()).await
	{
		assert_eq!(after.action, crate::types::PublicAction::Killed, "{after:?}");
	}
}

/// What a transaction answers of the listings and definitions an epoch keeps.
struct Listed {
	tb: Arc<crate::catalog::TableDefinition>,
	tb_by_name: Option<Arc<crate::catalog::TableDefinition>>,
	tables: Arc<[crate::catalog::TableDefinition]>,
	fields: Arc<[crate::catalog::FieldDefinition]>,
	events: Arc<[crate::catalog::EventDefinition]>,
	views: Arc<[crate::catalog::TableDefinition]>,
}

async fn listed(txn: &crate::kvs::Transaction) -> Listed {
	let person = TableName::from("person");
	let ns = txn.get_ns_by_name("test", None).await.expect("read").expect("defined").namespace_id;
	let db =
		txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined").database_id;
	Listed {
		tb: txn.get_tb(ns, db, &person, None).await.expect("read").expect("defined"),
		tb_by_name: txn.get_tb_by_name("test", "test", &person, None).await.expect("read"),
		tables: txn.all_tb(ns, db, None).await.expect("read"),
		fields: txn.all_tb_fields(ns, db, &person, None).await.expect("read"),
		events: txn.all_tb_events(ns, db, &person, None).await.expect("read"),
		views: txn.all_tb_views(ns, db, &person, None).await.expect("read"),
	}
}

fn same_listings(a: &Listed, b: &Listed) -> bool {
	Arc::ptr_eq(&a.tb, &b.tb)
		&& shared(&a.tb_by_name, &b.tb_by_name)
		&& Arc::ptr_eq(&a.tables, &b.tables)
		&& Arc::ptr_eq(&a.fields, &b.fields)
		&& Arc::ptr_eq(&a.events, &b.events)
		&& Arc::ptr_eq(&a.views, &b.views)
}

const LISTED: &str = "
	DEFINE FIELD OVERWRITE name ON person TYPE string;
	DEFINE EVENT OVERWRITE seen ON person WHEN true THEN (RETURN 1);
	DEFINE TABLE OVERWRITE people AS SELECT name FROM person;
";

#[tokio::test]
async fn a_writer_that_changed_nothing_is_served_the_listings_of_its_epoch() {
	let db = TestDb::new(SETUP).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	run(ds, &owner, LISTED).await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let first = listed(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert_eq!(first.fields.len(), 1);
	assert_eq!(first.events.len(), 1);
	assert_eq!(first.views.len(), 1);

	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	assert!(same_listings(&first, &listed(&writer).await), "a writer is served the epoch's");
	writer.cancel().await.expect("cancelled");

	// A backend that tracks plain reads keeps the writer's catalog reads real.
	let tracked = ds
		.transaction_at(TransactionType::Write, surrealdb_kvs::Isolation::Serializable)
		.await
		.expect("a transaction");
	let read = listed(&tracked).await;
	assert!(!Arc::ptr_eq(&first.fields, &read.fields), "a tracking writer reads the store");
	assert!(!Arc::ptr_eq(&first.tables, &read.tables), "a tracking writer reads the store");
	tracked.cancel().await.expect("cancelled");
}

/// Copy the stored `name` field of `person` and its `seen` event under the keys `extra`, in
/// `writer`, with no catalog version stamped, and answer the ids.
async fn write_extra_definitions(
	writer: &crate::kvs::Transaction,
	stamp: bool,
) -> (crate::catalog::NamespaceId, crate::catalog::DatabaseId) {
	use std::borrow::Cow;

	use crate::key::schema::{EventKey, FieldKey};
	let person = TableName::from("person");
	let ns = writer.get_ns_by_name("test", None).await.unwrap().unwrap().namespace_id;
	let db = writer.get_db_by_name("test", "test", None).await.unwrap().unwrap().database_id;
	let field = |fd: &'static str| FieldKey {
		ns,
		db,
		tb: Cow::Borrowed(&person),
		fd: Cow::Borrowed(fd),
	};
	let event = |ev: &'static str| EventKey {
		ns,
		db,
		tb: Cow::Borrowed(&person),
		ev: Cow::Borrowed(ev),
	};
	let stored = writer.get_key(&field("name"), None).await.unwrap().expect("a field");
	writer.set_key(&field("extra"), &stored).await.unwrap();
	let stored = writer.get_key(&event("seen"), None).await.unwrap().expect("an event");
	writer.set_key(&event("extra"), &stored).await.unwrap();
	if stamp {
		writer.bump_catalog_version(ns, db, &person).await.unwrap();
	}
	(ns, db)
}

#[tokio::test]
async fn a_writer_reads_the_definitions_it_wrote_and_publishes_none_of_them() {
	let person = TableName::from("person");
	for (stamp, warm) in [(false, true), (false, false), (true, true), (true, false)] {
		let db = TestDb::new(SETUP).await;
		let (ds, owner) = (db.datastore(), TestDb::owner());
		run(ds, &owner, LISTED).await;
		// A new epoch, whose listings are warm or are first read by the writer below.
		run(ds, &owner, "DEFINE FIELD OVERWRITE name ON person TYPE string COMMENT 'y'").await;
		if warm {
			let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
			listed(&reader).await;
			reader.cancel().await.expect("cancelled");
		}

		let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
		let (ns, dbid) = write_extra_definitions(&writer, stamp).await;
		assert!(writer.catalog_epoch().is_none(), "the writer wrote definitions (stamp={stamp})");
		let fields = writer.all_tb_fields(ns, dbid, &person, None).await.unwrap();
		let events = writer.all_tb_events(ns, dbid, &person, None).await.unwrap();
		assert_eq!(fields.len(), 2, "the writer reads its own field (stamp={stamp}, warm={warm})");
		assert_eq!(events.len(), 2, "the writer reads its own event (stamp={stamp}, warm={warm})");
		writer.cancel().await.expect("cancelled");

		let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
		let after = listed(&reader).await;
		reader.cancel().await.expect("cancelled");
		assert_eq!(after.fields.len(), 1, "nothing the writer wrote is served (stamp={stamp})");
		assert_eq!(after.events.len(), 1, "nothing the writer wrote is served (stamp={stamp})");
	}
}

#[tokio::test]
async fn an_epoch_hit_notes_the_catalog_reads_a_store_read_notes() {
	let db = TestDb::new(SETUP).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	run(ds, &owner, LISTED).await;
	let mut recorded = Vec::new();
	for _ in 0..2 {
		let txn = ds.transaction(TransactionType::Write).await.expect("a transaction");
		let recording = txn.record_catalog_reads();
		let read = listed(&txn).await;
		recorded.push((recording.finish(), read.views.len()));
		txn.cancel().await.expect("cancelled");
	}
	assert_eq!(recorded[0], recorded[1], "the second read is served by the epoch");
}

#[tokio::test]
async fn a_writer_does_not_name_the_epoch_after_a_concurrent_definition_commits() {
	let db = TestDb::new(SETUP).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	run(ds, &owner, LISTED).await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let warm = listed(&reader).await;
	reader.cancel().await.expect("cancelled");

	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	run(ds, &owner, "DEFINE FIELD late ON person TYPE int").await;
	assert!(writer.catalog_epoch().is_none(), "the settled count moved under the writer");
	let (ns, dbid) = (warm.tb.namespace_id, warm.tb.database_id);
	let person = TableName::from("person");
	let seen = writer.all_tb_fields(ns, dbid, &person, None).await.expect("read");
	assert_eq!(seen.len(), 1, "the writer reads its own snapshot, not the new epoch's");
	writer.cancel().await.expect("cancelled");
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	assert_eq!(listed(&reader).await.fields.len(), 2);
	reader.cancel().await.expect("cancelled");
}

#[tokio::test]
async fn what_a_writer_reads_is_kept_for_its_epoch_unless_it_changed_the_catalog() {
	let db = TestDb::new(SETUP).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	run(ds, &owner, LISTED).await;

	// A new epoch, whose first reader is a writer.
	run(ds, &owner, "DEFINE FIELD OVERWRITE name ON person TYPE string COMMENT 'a'").await;
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let kept = listed(&writer).await;
	writer.cancel().await.expect("cancelled");
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	assert!(same_listings(&kept, &listed(&reader).await), "a writer's read serves the epoch");
	reader.cancel().await.expect("cancelled");

	// Another, whose first reader stamped a version before it read.
	run(ds, &owner, "DEFINE FIELD OVERWRITE name ON person TYPE string COMMENT 'b'").await;
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let person = TableName::from("person");
	writer.bump_catalog_version(kept.tb.namespace_id, kept.tb.database_id, &person).await.unwrap();
	let read = listed(&writer).await;
	writer.cancel().await.expect("cancelled");
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let later = listed(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert!(!Arc::ptr_eq(&read.fields, &later.fields), "a writer that stamped keeps nothing");
	assert!(!Arc::ptr_eq(&read.tables, &later.tables), "a writer that stamped keeps nothing");
}

/// A writer that read a table's fields commits a key it did not write, after
/// a concurrent `DEFINE FIELD ... ASSERT` committed.
async fn commit_after_concurrent_define(
	ds: &Datastore,
	isolation: surrealdb_kvs::Isolation,
) -> anyhow::Result<()> {
	let owner = TestDb::owner();
	run(ds, &owner, SETUP).await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let warm = listed(&reader).await;
	reader.cancel().await.expect("cancelled");

	let writer = ds.transaction_at(TransactionType::Write, isolation).await.expect("a writer");
	let person = TableName::from("person");
	let (ns, db) = (warm.tb.namespace_id, warm.tb.database_id);
	writer.all_tb_fields(ns, db, &person, None).await.expect("read");
	run(ds, &owner, "DEFINE FIELD guarded ON person TYPE int ASSERT $value > 0").await;
	writer.set(b"/unrelated".to_vec().into(), b"1".to_vec()).await.expect("a write");
	writer.commit().await
}

#[tokio::test]
async fn a_serializable_writer_conflicts_with_a_concurrent_define_field_it_read_around() {
	let db = TestDb::new("").await;
	let outcome =
		commit_after_concurrent_define(db.datastore(), surrealdb_kvs::Isolation::Serializable)
			.await;
	assert!(outcome.is_err(), "the writer's read of the fields conflicts: {outcome:?}");
}

#[tokio::test]
async fn a_snapshot_writer_commits_after_a_concurrent_define_field_it_read_around() {
	let db = TestDb::new("").await;
	let outcome =
		commit_after_concurrent_define(db.datastore(), surrealdb_kvs::Isolation::Snapshot).await;
	assert!(outcome.is_ok(), "plain reads join no conflict set: {outcome:?}");
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn a_surrealkv_writer_commits_after_a_concurrent_define_field_it_read_around() {
	let dir = tempfile::tempdir().expect("a directory");
	let db = TestDb::new_on_surrealkv("", dir.path(), surrealdb_cnf::ConfigMap::empty()).await;
	let outcome =
		commit_after_concurrent_define(db.datastore(), surrealdb_kvs::Isolation::Snapshot).await;
	assert!(outcome.is_ok(), "plain reads join no conflict set: {outcome:?}");
}

const INDEXED: &str = "
	DEFINE TABLE person SCHEMALESS;
	DEFINE INDEX age_idx ON person FIELDS age;
	DEFINE INDEX email_uniq ON person FIELDS email UNIQUE;
	CREATE person:1 SET age = 1, email = 'a@x.io';
";

/// An indexed table that nothing has written or planned over since the index was defined.
const UNSETTLED: &str = "
	DEFINE TABLE person SCHEMALESS;
	DEFINE INDEX age_idx ON person FIELDS age;
";

/// The shapes a transaction answers for the `age_idx` index of `person`, and the index.
async fn age_shapes(
	txn: &crate::kvs::Transaction,
) -> (crate::catalog::IndexId, Arc<surrealdb_datastore::index_shapes::IndexShapes>) {
	let person = TableName::from("person");
	let ns = txn.get_ns_by_name("test", None).await.expect("read").expect("defined").namespace_id;
	let db =
		txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined").database_id;
	let indexes = txn.all_tb_indexes(ns, db, &person, None).await.expect("read");
	let age = indexes.iter().find(|ix| ix.name == "age_idx").expect("defined").index_id;
	let shapes = txn.table_index_shapes(ns, db, &person, &indexes).await.expect("read");
	(age, Arc::clone(shapes.of(age).expect("read for the index")))
}

/// Plan a read over the index, which reads it as settled online and keeps that for the epochs.
async fn settle_online(ds: &Datastore, session: &Session) {
	run(ds, session, "SELECT * FROM person WHERE age = 1").await;
}

#[tokio::test]
async fn the_shapes_of_a_settled_index_are_served_from_its_epochs() {
	let db = TestDb::new(INDEXED).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	settle_online(ds, &owner).await;

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (_, first) = age_shapes(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert!(first.is_tracked(), "the index records the shapes it stores");

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (_, again) = age_shapes(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert!(Arc::ptr_eq(&first, &again), "a reader of the epoch is served the shapes");

	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let (_, served) = age_shapes(&writer).await;
	writer.cancel().await.expect("cancelled");
	assert!(Arc::ptr_eq(&first, &served), "a writer that changed nothing is served the shapes");

	// A backend that tracks plain reads keeps the writer's reads real.
	let tracked = ds
		.transaction_at(TransactionType::Write, surrealdb_kvs::Isolation::Serializable)
		.await
		.expect("a transaction");
	let (_, read) = age_shapes(&tracked).await;
	tracked.cancel().await.expect("cancelled");
	assert!(!Arc::ptr_eq(&first, &read), "a tracking writer reads the store");
}

#[tokio::test]
async fn the_shapes_of_an_index_not_read_as_settled_are_read_from_the_store() {
	let db = TestDb::new(UNSETTLED).await;
	let ds = db.datastore();
	let mut reads = Vec::new();
	for _ in 0..2 {
		let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
		reads.push(age_shapes(&reader).await.1);
		reader.cancel().await.expect("cancelled");
	}
	assert!(!Arc::ptr_eq(&reads[0], &reads[1]), "nothing is kept for an index not known online");
}

#[tokio::test]
async fn a_document_write_that_records_a_shape_moves_the_epoch_the_shapes_are_kept_under() {
	let db = TestDb::new(INDEXED).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	settle_online(ds, &owner).await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (_, before) = age_shapes(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert!(!before.records_all([(0, surrealdb_datastore::index_shapes::ValueShape::Array)]));
	let epoch_before = epoch(ds).await;

	run(ds, &owner, "CREATE person:2 SET age = [1, 2], email = 'b@x.io'").await;
	assert!(epoch(ds).await > epoch_before, "the recording stamps the table's version");
	settle_online(ds, &owner).await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (_, after) = age_shapes(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert!(
		after.records_all([(0, surrealdb_datastore::index_shapes::ValueShape::Array)]),
		"the new shape is read, not the old epoch's"
	);
}

#[tokio::test]
async fn a_writer_that_wrote_a_shape_reads_its_own_after_a_rollback_and_keeps_none() {
	use surrealdb_datastore::index_shapes::{ShapeRecorder, ValueShape};
	let db = TestDb::new(INDEXED).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	settle_online(ds, &owner).await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (age, first) = age_shapes(&reader).await;
	let (ns, dbid) = (
		reader.get_ns_by_name("test", None).await.unwrap().unwrap().namespace_id,
		reader.get_db_by_name("test", "test", None).await.unwrap().unwrap().database_id,
	);
	reader.cancel().await.expect("cancelled");

	// A build's recording stamps no catalog version, so the writer still names its epochs and
	// only what it wrote itself keeps the epoch's shapes from answering for it.
	let person = TableName::from("person");
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let build = |shape| [(0u16, shape)];
	writer
		.record_index_shapes(
			ns,
			dbid,
			&person,
			age,
			&build(ValueShape::Array),
			ShapeRecorder::Build,
		)
		.await
		.unwrap();
	assert!(writer.catalog_epoch().is_some(), "a build's recording stamps no version");
	writer.new_save_point().await.unwrap();
	writer
		.record_index_shapes(
			ns,
			dbid,
			&person,
			age,
			&[(1, ValueShape::Whole)],
			ShapeRecorder::Build,
		)
		.await
		.unwrap();
	writer.rollback_to_save_point().await.unwrap();
	let (_, read) = age_shapes(&writer).await;
	assert!(
		read.records_all(build(ValueShape::Array)),
		"the writer reads the shape it wrote before the save point"
	);
	assert!(
		!read.records_all([(1, ValueShape::Whole)]),
		"the writer does not read the shape its rollback undid"
	);
	writer.cancel().await.expect("cancelled");

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (_, after) = age_shapes(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert!(Arc::ptr_eq(&first, &after), "a writer that wrote shapes keeps none for the epoch");
}

const REFERENCED: &str = "
	DEFINE TABLE person SCHEMALESS;
	DEFINE TABLE refd SCHEMALESS;
	DEFINE FIELD target ON refd TYPE record<person>;
";

/// Whether a transaction's reference purge gate says `person` may have incoming references.
async fn purge_gate(txn: &crate::kvs::Transaction) -> bool {
	let person = TableName::from("person");
	let ns = txn.get_ns_by_name("test", None).await.expect("read").expect("defined").namespace_id;
	let db =
		txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined").database_id;
	txn.table_may_have_incoming_references(ns, db, &person).await.expect("read")
}

async fn catalog_state(
	txn: &crate::kvs::Transaction,
) -> Arc<surrealdb_datastore::tx::DatabaseCatalogState> {
	let ns = txn.get_ns_by_name("test", None).await.expect("read").expect("defined").namespace_id;
	let db =
		txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined").database_id;
	txn.database_catalog_state(ns, db).await.expect("read")
}

#[tokio::test]
async fn a_deletes_catalog_state_is_served_from_the_epoch_until_a_definition_changes() {
	let db = TestDb::new(REFERENCED).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let may = purge_gate(&reader).await;
	let state = catalog_state(&reader).await;
	reader.cancel().await.expect("cancelled");
	assert!(!may, "no reference field targets `person`");

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	assert!(Arc::ptr_eq(&state, &catalog_state(&reader).await), "a reader of the epoch is served");
	reader.cancel().await.expect("cancelled");
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	assert!(Arc::ptr_eq(&state, &catalog_state(&writer).await), "a writer of the epoch is served");
	writer.cancel().await.expect("cancelled");

	// A backend that tracks plain reads keeps the writer's catalog reads real.
	let tracked = ds
		.transaction_at(TransactionType::Write, surrealdb_kvs::Isolation::Serializable)
		.await
		.expect("a transaction");
	let read = catalog_state(&tracked).await;
	tracked.cancel().await.expect("cancelled");
	assert!(!Arc::ptr_eq(&state, &read), "a tracking writer reads the store");

	// A reference field moves the epoch, and the next delete's gate sees it.
	run(ds, &owner, "DEFINE FIELD OVERWRITE target ON refd TYPE record<person> REFERENCE").await;
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let may = purge_gate(&writer).await;
	let after = catalog_state(&writer).await;
	writer.cancel().await.expect("cancelled");
	assert!(may, "a table a reference field targets may have incoming references");
	assert_ne!(*state, *after, "the stamp of the changed table is in the state");
}

#[tokio::test]
async fn a_writer_that_changed_a_field_reads_its_own_catalog_for_its_gate_and_publishes_none() {
	let db = TestDb::new(REFERENCED).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	assert!(!purge_gate(&reader).await);
	reader.cancel().await.expect("cancelled");

	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let sql = "DEFINE FIELD OVERWRITE target ON refd TYPE record<person> REFERENCE";
	let request = crate::kvs::QueryRequest::new(sql, &owner).with_transaction(Arc::clone(&writer));
	for response in ds.run(request).await.expect("the request runs") {
		response.result.expect("the field is defined");
	}
	assert!(
		purge_gate(&writer).await,
		"a writer reads the field it defined, not the epoch's catalog"
	);
	writer.cancel().await.expect("cancelled");

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	assert!(!purge_gate(&reader).await, "nothing the writer wrote is served");
	reader.cancel().await.expect("cancelled");
}

const MANY_TABLES: &str = "
	DEFINE TABLE person SCHEMAFULL;
	DEFINE FIELD name ON person TYPE string;
	DEFINE TABLE plain SCHEMAFULL;
	DEFINE FIELD a ON plain TYPE string;
	DEFINE FIELD b ON plain TYPE option<int> DEFAULT 1;
	DEFINE TABLE refd SCHEMALESS;
	DEFINE FIELD target ON refd TYPE record<person> REFERENCE;
	DEFINE FIELD note ON refd TYPE option<string>;
";

async fn ids(
	txn: &crate::kvs::Transaction,
) -> (crate::catalog::NamespaceId, crate::catalog::DatabaseId) {
	let ns = txn.get_ns_by_name("test", None).await.expect("read").expect("defined").namespace_id;
	let db =
		txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined").database_id;
	(ns, db)
}

/// The read of a database's `REFERENCE` fields compiles the fields of the tables that declare one,
/// and no other table's: every delete plans with it, and compiling the schema of every table there
/// kept every table's compiled fields under the catalog epoch.
#[tokio::test]
async fn the_reference_read_compiles_only_the_tables_that_declare_one() {
	let db = TestDb::quiescent(MANY_TABLES, false).await;
	let ds = db.datastore();
	let (person, plain, refd) =
		(TableName::from("person"), TableName::from("plain"), TableName::from("refd"));

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&reader).await;
	let read = reader.reference_fields(ns, db_id, None).await.expect("read");
	assert!(!reader.holds_fields_for_test(ns, db_id, &plain), "no field of `plain` is compiled");
	assert!(!reader.holds_fields_for_test(ns, db_id, &person), "no field of `person` is compiled");
	assert!(
		!reader.holds_fields_for_test(ns, db_id, &refd),
		"the whole list of `refd` is not kept"
	);
	assert_eq!(read.tables.len(), 1, "one table declares a reference");
	let (table, fields) = &read.tables[0];
	assert_eq!(*table, refd);
	let all = reader.all_tb_fields(ns, db_id, &refd, None).await.expect("read");
	let declared: Vec<_> = all.iter().filter(|field| field.reference.is_some()).cloned().collect();
	assert_eq!(**fields, *declared, "the same definitions as the filtered list");
	assert_eq!(fields.len(), 1);
	reader.cancel().await.expect("cancelled");

	// A list already held is filtered, not compiled again.
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let read = reader.reference_fields(ns, db_id, None).await.expect("read");
	assert_eq!(*read.tables[0].1, *declared);
	reader.cancel().await.expect("cancelled");
}

/// The reference read is kept under the catalog epoch, so another transaction of the epoch (a warm
/// delete) is answered it without reading any table's fields.
#[tokio::test]
async fn the_reference_read_is_shared_by_the_transactions_of_an_epoch() {
	let db = TestDb::quiescent(MANY_TABLES, false).await;
	let ds = db.datastore();
	let first = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&first).await;
	let read = first.reference_fields(ns, db_id, None).await.expect("read");
	first.cancel().await.expect("cancelled");
	let second = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let again = second.reference_fields(ns, db_id, None).await.expect("read");
	assert!(Arc::ptr_eq(&read, &again), "the second transaction is answered the first one's read");
	assert!(
		!second.holds_fields_for_test(ns, db_id, &TableName::from("refd")),
		"and holds no whole field list"
	);
	second.cancel().await.expect("cancelled");
}

/// A delete compiles the fields of the tables its plan reads, and not the schema of every table of
/// the database.
#[tokio::test]
async fn a_delete_compiles_no_field_of_a_table_it_does_not_touch() {
	let db = TestDb::quiescent(MANY_TABLES, false).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let plain = TableName::from("plain");
	run(ds, &owner, "CREATE person:1 SET name = 'ann'").await;
	run(ds, &owner, "DELETE person:1").await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&reader).await;
	assert!(
		!reader.holds_fields_for_test(ns, db_id, &plain),
		"the delete kept no compiled field of `plain` for the epoch"
	);
	reader.cancel().await.expect("cancelled");
}

const WALKED_TABLES: &str = "
	DEFINE TABLE person SCHEMAFULL;
	DEFINE FIELD name ON person TYPE string;
	DEFINE TABLE log SCHEMALESS;
	DEFINE TABLE plain SCHEMAFULL;
	DEFINE FIELD a ON plain TYPE string;
	DEFINE FIELD b ON plain TYPE option<int> DEFAULT 1;
	DEFINE EVENT noted ON plain WHEN $event = 'CREATE' THEN { CREATE log SET at = 1 };
	DEFINE TABLE refd SCHEMALESS;
	DEFINE FIELD target ON refd TYPE record<person> REFERENCE;
";

/// The walk over every table, which a write whose target is evaluated plans with, reads each
/// table's fields and events without keeping them: it visits every table once per catalog epoch,
/// and what it kept was the compiled schema of every table.
#[tokio::test]
async fn the_every_table_walk_keeps_no_compiled_field_or_event() {
	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let ds = db.datastore();
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&reader).await;
	let walked = super::speculate::every_table_reach(&reader, ns, db_id, false)
		.await
		.expect("the catalog reads");
	for name in ["person", "log", "plain", "refd"] {
		let table = TableName::from(name);
		assert!(walked.tables().contains(&table), "the walk visits `{name}`");
		assert!(
			!reader.holds_fields_for_test(ns, db_id, &table),
			"no compiled field list of `{name}` is kept"
		);
		assert!(
			!reader.holds_events_for_test(ns, db_id, &table),
			"no compiled event list of `{name}` is kept"
		);
	}
	reader.cancel().await.expect("cancelled");
}

/// A read that keeps nothing answers what a read that keeps would, and answers a list the
/// transaction already holds without compiling it again.
#[tokio::test]
async fn an_unkept_read_answers_the_kept_list() {
	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let ds = db.datastore();
	let plain = TableName::from("plain");
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&reader).await;
	let compiled = reader.all_tb_fields_unkept(ns, db_id, &plain).await.expect("read");
	let events = reader.all_tb_events_unkept(ns, db_id, &plain).await.expect("read");
	assert_eq!(events.len(), 1, "the one event of `plain`");
	assert!(!reader.holds_fields_for_test(ns, db_id, &plain), "the unkept read kept nothing");
	let kept = reader.all_tb_fields(ns, db_id, &plain, None).await.expect("read");
	assert_eq!(*compiled, *kept, "the same definitions");
	let held = reader.all_tb_fields_unkept(ns, db_id, &plain).await.expect("read");
	assert!(Arc::ptr_eq(&held, &kept), "a list the transaction holds is answered");
	reader.cancel().await.expect("cancelled");
}

/// A delete whose target is evaluated plans with the walk over every table, and leaves no
/// compiled field or event list of a table it does not write.
#[tokio::test]
async fn a_delete_of_an_evaluated_target_keeps_no_other_tables_schema() {
	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let plain = TableName::from("plain");
	run(ds, &owner, "CREATE person:1 SET name = 'ann'").await;
	run(ds, &owner, "FOR $t IN ['person'] { DELETE type::record($t, 1); }").await;
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&reader).await;
	assert!(
		!reader.holds_fields_for_test(ns, db_id, &plain),
		"the delete kept no compiled field of `plain` for the epoch"
	);
	assert!(
		!reader.holds_events_for_test(ns, db_id, &plain),
		"the delete kept no compiled event of `plain` for the epoch"
	);
	reader.cancel().await.expect("cancelled");
}

/// Runs `sql` in `txn`, a transaction the test finishes.
async fn run_in(ds: &Datastore, session: &Session, txn: &Arc<crate::kvs::Transaction>, sql: &str) {
	let mut request = crate::kvs::QueryRequest::new(sql, session);
	request.transaction = Some(Arc::clone(txn));
	for response in ds.run(request).await.expect("the request runs") {
		response.result.unwrap_or_else(|e| panic!("{sql}: {e}"));
	}
}

/// The names a compilation that read `table` takes from the context, as a new transaction
/// resolves them through the kept units.
async fn resolved_names(ds: &Datastore, table: &str) -> String {
	let txn = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let ctx = ds.setup_ctx().expect("ctx").freeze();
	let names =
		super::units::ContextDeps::resolve(&txn, &reads_of(&txn, table).await, &ctx, [].into())
			.await
			.expect("the names resolve");
	txn.cancel().await.expect("cancelled");
	format!("{names:?}")
}

/// A recording of one read of `table`.
async fn reads_of(
	txn: &crate::kvs::Transaction,
	table: &str,
) -> crate::kvs::catalog_reads::CatalogReads {
	let (ns, db) = ids(txn).await;
	let mut reads = crate::kvs::catalog_reads::CatalogReads::default();
	reads.tables.insert((ns, db, TableName::from(table)));
	reads
}

/// Between a write of a table's field and the stamp that follows it, the table still answers the
/// version that names the fields as they were. What is resolved there is kept for no other
/// transaction, so a transaction cancelled there leaves that version's names whole.
#[tokio::test]
async fn nothing_is_kept_by_version_between_a_definition_and_its_stamp() {
	use crate::exec::catalog_deps::CatalogDeps;
	use crate::exec::vm::units::ContextDeps;

	let db = TestDb::quiescent(
		"DEFINE TABLE plain SCHEMAFULL; DEFINE FIELD f ON plain VALUE $value + $floor;",
		false,
	)
	.await;
	let ds = db.datastore();
	let plain = TableName::from("plain");
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let reads = reads_of(&writer, "plain").await;
	let (ns, db_id) = ids(&writer).await;
	let stamped = writer.catalog_version(ns, db_id, &plain).await.expect("read").expect("stamped");
	assert!(!writer.has_unstamped_definitions());

	writer.new_save_point().await.expect("a save point");
	writer
		.del_key(&crate::key::schema::FieldKey {
			ns,
			db: db_id,
			tb: std::borrow::Cow::Borrowed(&plain),
			fd: std::borrow::Cow::Borrowed("f"),
		})
		.await
		.expect("deleted");
	writer.clear_cache();
	assert_eq!(
		writer.catalog_version(ns, db_id, &plain).await.expect("read"),
		Some(stamped),
		"the table answers the version of the field it no longer has"
	);
	assert!(writer.has_unstamped_definitions());
	assert!(CatalogDeps::resolve(&writer, &reads).await.is_none(), "nothing is kept by version");
	let ctx = ds.setup_ctx().expect("ctx").freeze();
	let names = ContextDeps::resolve(&writer, &reads, &ctx, [].into()).await.expect("resolved");
	assert!(!format!("{names:?}").contains("floor"), "the transaction reads its own fields");

	writer.rollback_to_save_point().await.expect("rolled back");
	assert!(!writer.has_unstamped_definitions(), "the rollback undid the write");
	writer.cancel().await.expect("cancelled");
	let names = resolved_names(ds, "plain").await;
	assert!(names.contains("\"floor\""), "the committed version names `$floor`: {names}");
}

/// The definitions a write to a table applies are kept for other transactions under the stamps the
/// table's definition carries, which a field written before them does not move: what a write loads
/// there is kept for no other transaction.
#[tokio::test]
async fn a_write_keeps_no_definitions_before_their_table_is_stamped() {
	let db = TestDb::quiescent(
		"DEFINE TABLE plain SCHEMAFULL; DEFINE FIELD f ON plain TYPE int;",
		false,
	)
	.await;
	let ds = db.datastore();
	let plain = TableName::from("plain");
	let loaded = async |txn: &Arc<crate::kvs::Transaction>| {
		let mut ctx = ds.setup_ctx().expect("ctx");
		ctx.set_transaction(Arc::clone(txn));
		let ctx = ctx.freeze();
		let parent = crate::doc::NsDbCtx {
			ns: txn.get_ns_by_name("test", None).await.expect("read").expect("defined"),
			db: txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined"),
		};
		let (ns, db) = (parent.ns.namespace_id, parent.db.database_id);
		let tb = txn.get_tb(ns, db, &plain, None).await.expect("read").expect("defined");
		let loaded = crate::doc::NsDbTbMutCtx::load(&ctx, &parent, tb, &plain, None).await;
		loaded.expect("loaded").fields.len()
	};
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let (ns, db_id) = ids(&writer).await;
	writer
		.del_key(&crate::key::schema::FieldKey {
			ns,
			db: db_id,
			tb: std::borrow::Cow::Borrowed(&plain),
			fd: std::borrow::Cow::Borrowed("f"),
		})
		.await
		.expect("deleted");
	writer.clear_cache();
	let in_flight = loaded(&writer).await;
	writer.cancel().await.expect("cancelled");
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	assert_eq!(loaded(&reader).await, in_flight + 1, "a later write applies the committed field");
	reader.cancel().await.expect("cancelled");
}

/// Every schema statement stamps each table it changes after its last write of the table's
/// definitions, so a transaction keeps what it compiles again once the statement is done.
#[tokio::test]
async fn a_schema_statement_leaves_no_definition_unstamped() {
	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let (ds, owner) = (db.datastore(), TestDb::owner().with_rt(true));
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	for sql in [
		"DEFINE TABLE made SCHEMAFULL",
		"DEFINE FIELD a ON made TYPE string",
		"DEFINE FIELD OVERWRITE a ON made TYPE string DEFAULT 'x'",
		"DEFINE FIELD list ON made TYPE array<array<int>>",
		"LET $f = 'evaluated'; DEFINE FIELD $f ON made TYPE array<int>",
		"DEFINE FIELD one ON unseen TYPE array<int>",
		"ALTER FIELD a ON made TYPE option<string>",
		"REMOVE FIELD list ON made",
		"DEFINE EVENT e ON made WHEN $event = 'CREATE' THEN { CREATE log SET at = 2 }",
		"ALTER EVENT e ON made COMMENT 'e'",
		"REMOVE EVENT e ON made",
		"DEFINE INDEX i ON made FIELDS a",
		"REBUILD INDEX i ON made",
		"ALTER INDEX i ON made COMMENT 'i'",
		"REMOVE INDEX i ON made",
		"DEFINE TABLE seen AS SELECT a FROM made",
		"CREATE made:1 SET a = 'x', evaluated = []",
		"DEFINE TABLE OVERWRITE seen AS SELECT a, id AS made FROM made",
		"REMOVE TABLE seen",
		"ALTER TABLE made SCHEMALESS",
		"DEFINE TABLE OVERWRITE made SCHEMALESS",
		"DEFINE FIELD maker ON made TYPE option<record<person>> REFERENCE",
		"LIVE SELECT * FROM made",
		"REMOVE TABLE made",
	] {
		run_in(ds, &owner, &writer, sql).await;
		assert!(!writer.has_unstamped_definitions(), "{sql}");
	}
	writer.cancel().await.expect("cancelled");
}

/// Redefining a field checks whether any `MATERIALIZE INTO` clause fills it through the
/// database's `REFERENCE` fields rather than compiling every table's fields, so untouched
/// tables leave no compiled field list behind while destination refusals still fire (both
/// across committed epochs and within the same uncommitted transaction).
#[tokio::test]
async fn define_field_overwrite_compiles_no_other_tables_fields() {
	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let person = TableName::from("person");
	let plain = TableName::from("plain");

	// Checking destination and table-removal guards within an epoch must not compile or keep
	// `plain`'s field list (before this change, both walked `all_tb` + `all_tb_fields` and kept
	// `plain`'s fields under the transaction's epoch).
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&reader).await;
	crate::ddl::materialize::refuse_changing_destination(
		&reader,
		ns,
		db_id,
		&person,
		&crate::expr::Idiom::field("name".to_owned()),
	)
	.await
	.expect("non-materialized field change allowed");
	assert!(
		!reader.holds_fields_for_test(ns, db_id, &plain),
		"refuse_changing_destination kept no compiled field list of untouched `plain`"
	);
	crate::ddl::materialize::refuse_removing_table(&reader, ns, db_id, &person)
		.await
		.expect("non-materialized table removal allowed");
	assert!(
		!reader.holds_fields_for_test(ns, db_id, &plain),
		"refuse_removing_table kept no compiled field list of untouched `plain`"
	);
	reader.cancel().await.expect("cancelled");

	run(ds, &owner, "DEFINE FIELD OVERWRITE name ON person TYPE string").await;

	// Same-transaction uncommitted MATERIALIZE INTO must still refuse altering the destination
	// before commit.
	let same_tx_errs: Vec<String> = ds
		.execute(
			"BEGIN TRANSACTION;
			 DEFINE FIELD tmp_items ON person TYPE option<array<record<refd>>> READONLY;
			 DEFINE FIELD tmp_ref ON refd TYPE option<record<person>> REFERENCE MATERIALIZE INTO person.tmp_items;
			 DEFINE FIELD OVERWRITE tmp_items ON person TYPE option<array<record<refd>>>;
			 COMMIT TRANSACTION;",
			&owner,
			None,
		)
		.await
		.expect("request")
		.into_iter()
		.filter_map(|r| r.result.err().map(|e| e.to_string()))
		.collect();
	assert!(
		same_tx_errs.iter().any(|e| e.contains("MATERIALIZE INTO")),
		"same-transaction redefine of uncommitted materialized destination must fail with MATERIALIZE INTO, got: {same_tx_errs:?}"
	);

	// A committed destination filled by MATERIALIZE INTO is refused on redefine and table removal.
	run(
		ds,
		&owner,
		"DEFINE FIELD items ON person TYPE option<array<record<refd>>> READONLY;
		 DEFINE FIELD OVERWRITE target ON refd TYPE record<person> REFERENCE MATERIALIZE INTO person.items;",
	)
	.await;
	let err = ds
		.execute(
			"DEFINE FIELD OVERWRITE items ON person TYPE option<array<record<refd>>>",
			&owner,
			None,
		)
		.await
		.expect("request")
		.into_iter()
		.find_map(|r| r.result.err())
		.expect("redefining a materialized destination must fail");
	assert!(err.to_string().contains("MATERIALIZE INTO"), "unexpected error: {err}");
	let err = ds
		.execute("REMOVE TABLE person", &owner, None)
		.await
		.expect("request")
		.into_iter()
		.find_map(|r| r.result.err())
		.expect("removing a table with a materialized destination must fail");
	assert!(err.to_string().contains("MATERIALIZE INTO"), "unexpected error: {err}");
}

/// Across catalog epoch moves, `reference_fields` diffs against the previous epoch's seed by
/// each table's proven catalog version, reusing unchanged tables' `Arc<[FieldDefinition]>` and
/// picking up added or removed `REFERENCE` fields; `clear_caches` drops the seed.
#[tokio::test]
async fn reference_fields_diffs_against_previous_epoch_seed() {
	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let refd = TableName::from("refd");

	let first = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&first).await;
	let before = first.reference_fields(ns, db_id, None).await.expect("read");
	first.cancel().await.expect("cancelled");
	let before_refd =
		before.tables.iter().find(|(t, _)| *t == refd).map(|(_, f)| Arc::clone(f)).expect("refd");

	// Moving the epoch by modifying an unrelated table reuses `refd`'s compiled fields.
	run(ds, &owner, "DEFINE FIELD extra ON plain TYPE option<string>").await;
	let second = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let after = second.reference_fields(ns, db_id, None).await.expect("read");
	second.cancel().await.expect("cancelled");
	let after_refd =
		after.tables.iter().find(|(t, _)| *t == refd).map(|(_, f)| Arc::clone(f)).expect("refd");
	assert!(
		Arc::ptr_eq(&before_refd, &after_refd),
		"unchanged `refd` reuses its compiled REFERENCE fields across an unrelated epoch move"
	);

	// Adding a REFERENCE field on `plain` is immediately visible in the next epoch.
	run(ds, &owner, "DEFINE FIELD owner ON plain TYPE option<record<person>> REFERENCE").await;
	let third = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let with_plain = third.reference_fields(ns, db_id, None).await.expect("read");
	third.cancel().await.expect("cancelled");
	assert!(
		with_plain.tables.iter().any(|(t, _)| t.as_str() == "plain"),
		"newly defined REFERENCE field on `plain` is seen"
	);

	// Clearing caches drops the cross-epoch seed too.
	ds.clear_caches().await;
	let fourth = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let fresh = fourth.reference_fields(ns, db_id, None).await.expect("read");
	fourth.cancel().await.expect("cancelled");
	let fresh_refd =
		fresh.tables.iter().find(|(t, _)| *t == refd).map(|(_, f)| Arc::clone(f)).expect("refd");
	assert!(
		!Arc::ptr_eq(&after_refd, &fresh_refd),
		"clear_caches drops the cross-epoch reference seed"
	);
}

/// Runs `change` on `refd` and then, in a transaction of its own, writes the table's definition
/// again with no stamp, as a build that predates catalog versions does: no later transaction
/// reads a proven version of the table.
async fn change_unproven(ds: &Datastore, owner: &Session, change: &str, comment: &str) {
	let refd = TableName::from("refd");
	run(ds, owner, change).await;
	let writer = ds.transaction(TransactionType::Write).await.expect("a transaction");
	let (ns, db_id) = ids(&writer).await;
	let mut def =
		(*writer.get_tb(ns, db_id, &refd, None).await.expect("read").expect("defined")).clone();
	def.comment = Some(comment.to_owned());
	let key = crate::key::schema::TableKey {
		ns,
		db: db_id,
		tb: std::borrow::Cow::Borrowed(&refd),
	};
	writer.set_key(&key, &def.to_stored()).await.expect("written");
	writer.commit().await.expect("committed");
	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let state = reader.database_catalog_state(ns, db_id).await.expect("read");
	assert!(state.tables.contains(&refd), "`refd` is defined");
	assert!(!state.versions.iter().any(|(tb, _)| *tb == refd), "`refd` has no proven version");
	reader.cancel().await.expect("cancelled");
}

/// A table with no proven catalog version reads the same in the states before and after a change
/// to its fields, so two equal states do not say its `REFERENCE` fields are the same: they are
/// read again, whether the earlier answer comes from the last epoch or from the caller, and a
/// delete follows the field that was added.
#[tokio::test]
async fn reference_fields_of_an_unproven_table_are_read_again() {
	const REFERS: &str =
		"DEFINE FIELD other ON refd TYPE option<record<person>> REFERENCE ON DELETE CASCADE";
	for seeded in [true, false] {
		let db = TestDb::quiescent(WALKED_TABLES, false).await;
		let (ds, owner) = (db.datastore(), TestDb::owner());
		change_unproven(ds, &owner, "DEFINE FIELD plain ON refd TYPE option<int>", "one").await;
		let first = ds.transaction(TransactionType::Read).await.expect("a transaction");
		let (ns, db_id) = ids(&first).await;
		let before = first.reference_fields(ns, db_id, None).await.expect("read");
		first.cancel().await.expect("cancelled");

		change_unproven(ds, &owner, REFERS, "two").await;
		let second = ds.transaction(TransactionType::Read).await.expect("a transaction");
		let previous = (!seeded).then_some(&before);
		let after = second.reference_fields(ns, db_id, previous).await.expect("read");
		second.cancel().await.expect("cancelled");
		assert_eq!(*before.state, *after.state, "the two states read the same");
		let (_, fields) =
			after.tables.iter().find(|(tb, _)| tb.as_str() == "refd").expect("`refd` refers");
		let names: Vec<_> = fields.iter().map(|field| field.name.to_raw_string()).collect();
		assert_eq!(names, ["other", "target"], "seeded: {seeded}");
	}

	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	change_unproven(ds, &owner, "DEFINE FIELD plain ON refd TYPE option<int>", "one").await;
	// Warm enough that the delete is compiled and kept with what it read of the catalog.
	for _ in 0..3 {
		run(ds, &owner, "CREATE person:1 SET name = 'ann'; DELETE person:1").await;
	}
	change_unproven(ds, &owner, REFERS, "two").await;
	run(ds, &owner, "CREATE person:1 SET name = 'ann'").await;
	run(ds, &owner, "CREATE person:2 SET name = 'bob'").await;
	run(ds, &owner, "CREATE refd:1 SET target = person:2, other = person:1").await;
	run(ds, &owner, "DELETE person:1").await;
	let left =
		ds.execute("SELECT VALUE id FROM refd", &owner, None).await.expect("the request runs");
	let left = left.into_iter().next().expect("one answer").result.expect("selected");
	assert_eq!(
		left,
		surrealdb_types::Value::Array(Default::default()),
		"the delete cascades to `refd:1`"
	);
}

/// `all_tb_fields_unkept_matching` compiles only fields matching its predicate when uncached,
/// and `ContextDeps::resolve` tracks field `$` parameters across catalog changes without
/// keeping compiled field lists.
#[tokio::test]
async fn unkept_field_filter_and_context_deps_track_params_without_keeping_fields() {
	let db = TestDb::quiescent(WALKED_TABLES, false).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let plain = TableName::from("plain");

	let mut ctx_a = ds.setup_ctx().expect("ctx");
	ctx_a.add_value("tag", Arc::new(crate::val::Value::from("alpha")));
	let ctx_a = ctx_a.freeze();
	let mut ctx_b = ds.setup_ctx().expect("ctx");
	ctx_b.add_value("tag", Arc::new(crate::val::Value::from("beta")));
	let ctx_b = ctx_b.freeze();

	let reader = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let (ns, db_id) = ids(&reader).await;
	let mut reads = crate::kvs::catalog_reads::CatalogReads::default();
	reads.tables.insert((ns, db_id, plain.clone()));

	// When uncached, `all_tb_fields_unkept_matching` returns only fields matching the predicate
	// and keeps nothing in the epoch catalog.
	let none_matching = reader
		.all_tb_fields_unkept_matching(ns, db_id, &plain, |f| f.value.is_some())
		.await
		.expect("filtered read");
	assert!(none_matching.is_empty(), "`plain` has no VALUE fields yet");
	assert!(!reader.holds_fields_for_test(ns, db_id, &plain));

	// Before any field on `plain` mentions `$tag`, `ContextDeps` does not bind `$tag` and keeps
	// no compiled field list for `plain`.
	let before = super::units::ContextDeps::resolve(&reader, &reads, &ctx_a, Default::default())
		.await
		.expect("resolved before");
	assert!(before.hold(&ctx_b), "`plain` does not mention `$tag` yet");
	assert!(!reader.holds_fields_for_test(ns, db_id, &plain));
	reader.cancel().await.expect("cancelled");

	// Adding a field referencing `$tag` stamps a new table catalog version; both the filtered
	// read and `ContextDeps::resolve` (cold miss and warm CompiledUnits hit) pick up `$tag`
	// without keeping `plain`'s compiled fields.
	run(ds, &owner, "DEFINE FIELD tag ON plain TYPE option<string> VALUE $tag").await;
	let second = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let only_value = second
		.all_tb_fields_unkept_matching(ns, db_id, &plain, |f| f.value.is_some())
		.await
		.expect("filtered read after");
	assert_eq!(only_value.len(), 1, "only the VALUE field is compiled");
	assert_eq!(only_value[0].name.to_raw_string(), "tag");
	assert!(!second.holds_fields_for_test(ns, db_id, &plain));

	let after = super::units::ContextDeps::resolve(&second, &reads, &ctx_a, Default::default())
		.await
		.expect("resolved after");
	assert!(after.hold(&ctx_a), "matches the context it was resolved against");
	assert!(!after.hold(&ctx_b), "distinguishes a different `$tag` after catalog change");
	assert!(!second.holds_fields_for_test(ns, db_id, &plain));
	second.cancel().await.expect("cancelled");

	let third = ds.transaction(TransactionType::Read).await.expect("a transaction");
	let cached = super::units::ContextDeps::resolve(&third, &reads, &ctx_b, Default::default())
		.await
		.expect("resolved from cache");
	assert!(cached.hold(&ctx_b), "cached hit matches `$tag` = beta");
	assert!(!cached.hold(&ctx_a), "cached hit still distinguishes `$tag` = alpha");
	assert!(!third.holds_fields_for_test(ns, db_id, &plain));
	third.cancel().await.expect("cancelled");
}
