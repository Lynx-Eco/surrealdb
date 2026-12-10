//! What a warm write reads of the catalog. A write to an indexed table, once
//! the catalog epoch holds its definitions, its index shapes and what a delete
//! checks of the database's references, reads none of them from the store; a
//! delete reads the record's doc-ID mapping once.

#![cfg(feature = "kv-mem")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use super::latency::{Class, LatencyComposer, LatencyStats};
use crate::dbs::Session;
use crate::kvs::Datastore;

const SETUP: &str = "
	DEFINE TABLE person SCHEMALESS;
	DEFINE INDEX age_idx ON person FIELDS age;
	DEFINE INDEX email_uniq ON person FIELDS email UNIQUE;
	DEFINE TABLE refd SCHEMALESS;
	DEFINE FIELD target ON refd TYPE record<person> REFERENCE;
	FOR $i IN 0..20 {
		CREATE type::record('person', $i) SET age = $i, email = string::concat('p', $i, '@x.io');
	};
";

async fn run(ds: &Datastore, ses: &Session, sql: &str) {
	for r in ds.execute(sql, ses, None).await.unwrap() {
		r.result.unwrap();
	}
}

/// The traced keys of `sql` run once warm, as `(class, key)`; `setup` runs before each
/// run, outside the window.
async fn trace_of(
	ds: &Datastore,
	ses: &Session,
	stats: &Arc<LatencyStats>,
	setup: &str,
	sql: &str,
) -> Vec<(Class, String)> {
	// Run twice with the window closed to warm the catalog and statement caches: a statement
	// is compiled on its second run and served the kept compilation from its third.
	for _ in 0..2 {
		run(ds, ses, setup).await;
		run(ds, ses, sql).await;
	}
	run(ds, ses, setup).await;
	stats.reset();
	stats.set_enabled(true);
	stats.set_tracing(true);
	run(ds, ses, sql).await;
	stats.set_enabled(false);
	stats.take_trace().into_iter().map(|e| (e.class, e.key)).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warm_write_reads_no_catalog_range_and_no_index_shape() {
	let stats = LatencyStats::new();
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.build_with_factory_path("memory", LatencyComposer(Arc::clone(&stats)))
		.await
		.unwrap();
	let ses = Session::owner().with_ns("t").with_db("t");
	ds.execute("DEFINE NAMESPACE t; DEFINE DATABASE t;", &ses, None).await.unwrap();
	run(&ds, &ses, SETUP).await;

	let statements = [
		("create", "DELETE person:100", "CREATE person:100 SET age = 1, email = 'n@x.io'"),
		("update", "", "UPDATE person:5 SET age += 1"),
		("delete", "CREATE person:200 SET age = 1, email = 'd@x.io'", "DELETE person:200"),
	];
	for (name, setup, sql) in statements {
		let trace = trace_of(&ds, &ses, &stats, setup, sql).await;
		for (class, key) in &trace {
			for catalog in ["!tb", "!cv", "!fd", "!it", "!ia", "!ir"] {
				assert!(
					!key.contains(catalog) || matches!(class, Class::BlindWrite),
					"{name}: a warm write reads `{catalog}`: {class:?} {key}"
				);
			}
		}
	}

	let create = "CREATE person:300 SET age = 1, email = 'm@x.io'";
	let trace = trace_of(&ds, &ses, &stats, create, "DELETE person:300").await;
	let mappings = trace.iter().filter(|(c, k)| *c == Class::Get && k.contains("!dj")).count();
	assert!(mappings <= 1, "a delete reads the record's doc-ID mapping at most once: {trace:?}");
}

/// A unit compiled under a context depends on the values of the names the clauses of every
/// table its compilation read take from the frame around them, and a write whose target it
/// cannot name reads every table. The row names a clause's region binds, as `$value` and
/// `$before` in a field's `VALUE`, are not among them. The names are collected from a table's
/// fields once for each catalog version of the table, not read from the store again for each
/// resolution, and a definition that changes the fields restamps the version, so the next
/// resolution collects them again.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_s_context_names_are_read_once_per_catalog_version() {
	use std::collections::BTreeSet;

	use crate::exec::vm::units::ContextDeps;
	use crate::kvs::TransactionType;
	use crate::kvs::catalog_reads::CatalogReads;

	let stats = LatencyStats::new();
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.build_with_factory_path("memory", LatencyComposer(Arc::clone(&stats)))
		.await
		.unwrap();
	let ses = Session::owner().with_ns("t").with_db("t");
	ds.execute("DEFINE NAMESPACE t; DEFINE DATABASE t;", &ses, None).await.unwrap();
	run(&ds, &ses, "DEFINE TABLE other SCHEMAFULL; DEFINE FIELD f ON other VALUE $value + $floor;")
		.await;
	let reads = CatalogReads {
		named_tables: BTreeSet::from([("t".to_owned(), "t".to_owned(), "other".into())]),
		..CatalogReads::default()
	};
	let ctx = ds.setup_ctx().unwrap().freeze();
	// Resolves the names twice in one write transaction, and the field reads it made.
	let resolve = || async {
		let txn = ds.transaction(TransactionType::Write).await.unwrap();
		stats.reset();
		stats.set_enabled(true);
		stats.set_tracing(true);
		let first = ContextDeps::resolve(&txn, &reads, &ctx, BTreeSet::new()).await;
		let second = ContextDeps::resolve(&txn, &reads, &ctx, BTreeSet::new()).await;
		stats.set_enabled(false);
		txn.cancel().await.unwrap();
		let fields = stats
			.take_trace()
			.into_iter()
			.filter(|e| e.key.contains("!fd") && !matches!(e.class, Class::BlindWrite))
			.count();
		assert_eq!(first, second, "one transaction resolves the same names twice");
		(format!("{:?}", first.expect("the names resolve")), fields)
	};
	let (names, fields) = resolve().await;
	assert!(names.contains("\"floor\"") && !names.contains("\"value\""), "{names}");
	assert!(fields <= 1, "the field list is read once, not once per resolution: {fields}");
	let (_, fields) = resolve().await;
	assert_eq!(fields, 0, "an unchanged table's names are not read again");
	run(&ds, &ses, "DEFINE FIELD g ON other VALUE $before ?? $ceiling;").await;
	let (names, _) = resolve().await;
	assert!(names.contains("\"floor\"") && names.contains("\"ceiling\""), "{names}");
	assert!(!names.contains("\"value\"") && !names.contains("\"before\""), "{names}");
}

/// The catalog units a serializable `DELETE person` of `rows` new records compiled, once warm.
/// Each record's event writes `$before.shadow`, a target the write cannot name, so the stages
/// it applies to `shadow` are a bundle served for each record. `check` is what every `shadow`
/// record must hold after the delete, `true` when the event deletes them all.
async fn units_compiled(
	ds: &Datastore,
	ses: &Session,
	from: usize,
	rows: usize,
	check: &str,
) -> usize {
	let setup = format!(
		"DELETE shadow; FOR $i IN {from}..{} {{
			CREATE type::record('person', $i) SET shadow = type::record('shadow', $i);
			CREATE type::record('shadow', $i) SET n = $i;
		}}",
		from + rows
	);
	run(ds, ses, &setup).await;
	crate::exec::vm::units::CATALOG_UNITS.with(|units| units.set((0, 0)));
	run(ds, ses, "BEGIN ISOLATION LEVEL SERIALIZABLE; DELETE person; COMMIT;").await;
	let (compiled, _) = crate::exec::vm::units::CATALOG_UNITS.with(|units| units.get());
	let expected = if check == "true" {
		0
	} else {
		rows
	};
	let left = format!(
		"LET $left = count(SELECT id FROM shadow WHERE {check});
		IF $left != {expected} {{ THROW string::concat('{check} holds for ', $left, ' records') }};"
	);
	run(ds, ses, &left).await;
	compiled
}

/// The units compiled for a delete of 4 new records and for one of 16, after a warm run.
async fn compiled_for_4_and_16(schema: &str, check: &str) -> (usize, usize) {
	let ds =
		Datastore::builder().without_maintenance_tasks().build_with_path("memory").await.unwrap();
	let ses = Session::owner().with_ns("t").with_db("t");
	ds.execute("DEFINE NAMESPACE t; DEFINE DATABASE t;", &ses, None).await.unwrap();
	run(&ds, &ses, schema).await;
	units_compiled(&ds, &ses, 1000, 2, check).await;
	let four = units_compiled(&ds, &ses, 0, 4, check).await;
	let sixteen = units_compiled(&ds, &ses, 100, 16, check).await;
	(four, sixteen)
}

/// Inside an event, `$before`, `$value` and `$this` take a new value for each record it fires
/// on. The clauses of the fields of the table the event writes bind those names themselves, so
/// the bundle of its stages is compiled once, not once per record, and each record's clauses
/// still read their own record.
#[tokio::test]
async fn an_event_s_writes_to_a_table_compile_its_stages_once_not_per_record() {
	let (four, sixteen) = compiled_for_4_and_16(
		"
		DEFINE TABLE person SCHEMALESS;
		DEFINE TABLE shadow SCHEMAFULL;
		DEFINE FIELD n ON shadow TYPE int ASSERT $before = NONE OR $value > $before;
		DEFINE FIELD m ON shadow TYPE option<int> VALUE $this.n * 2;
		DEFINE EVENT gone ON person WHEN $event = 'DELETE' THEN {
			UPDATE $before.shadow SET n += 100 RETURN NONE;
		};
		",
		"n >= 100 AND m = n * 2",
	)
	.await;
	assert_eq!(
		four, sixteen,
		"a delete of 4 records compiles {four} units and one of 16 {sixteen}"
	);
}

/// A write whose target is a value it reads, from a table a `REFERENCE` field with a cascading
/// delete points at, reads every table of the database. What it compiles depends on the
/// listing of the tables and on each of them, and is kept while none of them changes, so it is
/// not compiled again for each record.
#[tokio::test]
async fn an_event_s_cascading_deletes_compile_their_stages_once_not_per_record() {
	let (four, sixteen) = compiled_for_4_and_16(
		"
		DEFINE TABLE person SCHEMALESS;
		DEFINE TABLE shadow SCHEMAFULL;
		DEFINE FIELD n ON shadow TYPE int ASSERT $before = NONE OR $value >= 0;
		DEFINE EVENT gone ON person WHEN $event = 'DELETE' THEN {
			DELETE $before.shadow RETURN NONE;
		};
		DEFINE TABLE other SCHEMAFULL;
		DEFINE FIELD of ON other TYPE option<record<shadow>> REFERENCE ON DELETE CASCADE;
		DEFINE EVENT kept ON other THEN { DELETE $before.of RETURN NONE; };
		DEFINE TABLE third SCHEMAFULL;
		DEFINE FIELD g ON third TYPE option<int> VALUE $value;
		",
		"true",
	)
	.await;
	assert_eq!(
		four, sixteen,
		"a delete of 4 records compiles {four} units and one of 16 {sixteen}"
	);
}
