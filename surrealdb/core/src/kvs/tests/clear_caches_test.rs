//! The caches an embedding application drops while the datastore is open
//! ([`Datastore::clear_caches`]): each holds only what the store holds, so
//! dropping it frees its memory and changes no answer.

use crate::dbs::{Capabilities, Session};
use crate::idx::trees::store::IndexCacheBytes;
use crate::kvs::Datastore;

async fn select(ds: &Datastore, sql: &str) -> Vec<surrealdb_types::Value> {
	let ses = Session::owner().with_ns("test").with_db("test");
	ds.execute(sql, &ses, None)
		.await
		.expect("the request runs")
		.into_iter()
		.map(|res| res.result.expect("the statement succeeds"))
		.collect()
}

#[tokio::test]
async fn clearing_the_caches_drops_the_catalog_kept_and_changes_no_answer() {
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.without_maintenance_tasks()
		.build_with_path("memory")
		.await
		.expect("the datastore opens");
	ds.execute("DEFINE NAMESPACE test;", &Session::owner(), None).await.expect("defined");
	select(
		&ds,
		"DEFINE DATABASE test;
		DEFINE TABLE person SCHEMAFULL;
		DEFINE FIELD name ON person TYPE string;
		CREATE person:1 SET name = 'ann';",
	)
	.await;
	let before = select(&ds, "SELECT name FROM person; SELECT * FROM person:1;").await;
	assert!(
		ds.cache().len() + ds.commit_triggers().epoch_catalog_len() > 0,
		"the reads kept catalog definitions"
	);
	assert_ne!(ds.compiled_units_len(), 0, "the reads kept compiled units");

	ds.clear_caches().await;
	assert!(ds.cache().is_empty(), "the shared catalog snapshots are dropped");
	assert_eq!(ds.commit_triggers().epoch_catalog_len(), 0, "the epoch's definitions are dropped");
	assert_eq!(ds.compiled_units_len(), 0, "the compiled units are dropped");
	assert_eq!(ds.index_store().cache_bytes(), IndexCacheBytes::default());

	let after = select(&ds, "SELECT name FROM person; SELECT * FROM person:1;").await;
	assert_eq!(before, after, "the same answers, read from the store");
	assert!(
		ds.cache().len() + ds.commit_triggers().epoch_catalog_len() > 0,
		"the reads keep catalog definitions again"
	);

	ds.resize_index_caches(1024, 1024, 1024);
	assert_eq!(select(&ds, "SELECT name FROM person;").await, before[..1]);
}

/// With `catalog_cache_bytes` set, the catalog definitions kept per epoch are weighed in bytes,
/// held under the bound, and the bound moves while the datastore is open; without it they are
/// bounded by count, as a datastore always was, and no bound in bytes is taken.
#[tokio::test]
async fn the_catalog_cache_is_bounded_in_bytes_where_the_setting_asks() {
	let open = |config: surrealdb_cnf::ConfigMap| async move {
		let ds = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.with_config(config)
			.without_maintenance_tasks()
			.build_with_path("memory")
			.await
			.expect("the datastore opens");
		ds.execute("DEFINE NAMESPACE test;", &Session::owner(), None).await.expect("defined");
		select(
			&ds,
			"DEFINE DATABASE test;
			DEFINE TABLE person SCHEMAFULL;
			DEFINE FIELD name ON person TYPE string;
			DEFINE TABLE pet SCHEMAFULL;
			DEFINE FIELD name ON pet TYPE string;
			CREATE person:1 SET name = 'ann';
			CREATE pet:1 SET name = 'rex';",
		)
		.await;
		select(&ds, "SELECT name FROM person; SELECT name FROM pet;").await;
		ds
	};

	let ds = open(surrealdb_cnf::ConfigMap::empty()).await;
	assert_eq!(ds.catalog_cache_bytes(), None, "bounded by count");
	assert!(!ds.resize_catalog_cache(1024), "no bound in bytes is taken");

	let bound = 4 * 1024 * 1024;
	let ds = open(
		surrealdb_cnf::ConfigMap::empty().with_key_value("catalog_cache_bytes", bound.to_string()),
	)
	.await;
	let held = ds.catalog_cache_bytes().expect("bounded in bytes");
	assert_ne!(held, 0, "the reads kept catalog definitions");
	assert!(held <= bound, "held {held} under {bound}");
	assert!(ds.resize_catalog_cache(0));
	assert_eq!(ds.catalog_cache_bytes(), Some(0), "a bound of 0 keeps nothing");
	let answers = select(&ds, "SELECT name FROM person; SELECT name FROM pet;").await;
	assert_eq!(answers.len(), 2, "the reads answer from the store");
	assert_eq!(ds.catalog_cache_bytes(), Some(0), "and keep nothing");
}
