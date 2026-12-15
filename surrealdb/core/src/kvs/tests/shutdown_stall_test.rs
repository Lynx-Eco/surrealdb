//! What a store that stops answering commits does to the steps of a datastore that bound theirs:
//! each answers soon after its bound, and a clean shutdown ends. The clock is paused, so a step
//! that waits for ever fails at the outer bound at once.

#![cfg(feature = "kv-mem")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use common::EngineError;
use tokio_util::sync::CancellationToken;

use super::latency::{LatencyComposer, LatencyStats};
use crate::catalog::providers::CatalogProvider;
use crate::dbs::Session;
use crate::key::schema::NodeEventQueuePrefix;
use crate::kvs::tasklease::TaskLeaseType;
use crate::kvs::{Datastore, TransactionType};

/// A bound every step tested here ends well within, unless it waits for ever.
const EVER: Duration = Duration::from_secs(3600);

/// A datastore with its node registered, and the store whose commits it can stall.
async fn serving() -> (Arc<Datastore>, Arc<LatencyStats>) {
	let stats = LatencyStats::new();
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.build_with_factory_path("memory", LatencyComposer(Arc::clone(&stats)))
		.await
		.unwrap();
	ds.insert_node().await.unwrap();
	(ds, stats)
}

/// A datastore with a task lease held, whose store then stops answering commits.
async fn stalled() -> Arc<Datastore> {
	let (ds, stats) = serving().await;
	let lease =
		ds.lease_handler(TaskLeaseType::IndexCompaction, Duration::from_secs(7200), None).unwrap();
	assert!(lease.has_lease().await.unwrap());
	stats.stall_commits();
	ds
}

/// Runs `sql` in the `test` database, which it defines first.
async fn run(ds: &Datastore, sql: &str) {
	let txn = ds.transaction(TransactionType::Write).await.unwrap();
	txn.ensure_ns_db(None, "test", "test").await.unwrap();
	txn.commit().await.unwrap();
	let session = Session::owner().with_ns("test").with_db("test");
	for response in ds.execute(sql, &session, None).await.unwrap() {
		response.result.unwrap();
	}
}

async fn assert_shuts_down(ds: &Datastore) {
	tokio::time::timeout(EVER, ds.shutdown())
		.await
		.expect("the shutdown waits for ever for a commit")
		.unwrap();
}

fn assert_timed_out(step: anyhow::Result<()>) {
	let err = step.expect_err("the commit never answered");
	assert!(
		matches!(crate::err::engine_error(&err), Some(EngineError::QueryTimedout(_))),
		"{err:#}"
	);
}

/// The archive of the node and the release of its task leases each commit after the datastore has
/// finished its kept closes, when no task is left to run a commit whose caller stopped waiting.
#[tokio::test(start_paused = true)]
async fn a_shutdown_ends_when_the_store_stops_answering_commits() {
	let ds = stalled().await;
	assert_shuts_down(&ds).await;
}

#[tokio::test(start_paused = true)]
async fn archiving_a_node_ends_when_its_commit_stalls_after_the_finishing() {
	let ds = stalled().await;
	ds.transaction_factory().finish_parked_closes().await;
	let archived = tokio::time::timeout(EVER, ds.delete_node_with_timeout(Duration::from_secs(5)))
		.await
		.expect("the archive waits for ever for the commit it stopped waiting for");
	assert_timed_out(archived);
}

/// A heartbeat's commit is run by a task of its own once its bound runs out, and the heartbeat
/// does not wait for that task to end.
#[tokio::test(start_paused = true)]
async fn a_heartbeat_ends_when_its_commit_stalls() {
	let ds = stalled().await;
	let canceller = CancellationToken::new();
	let beat = ds.update_node_with_timeout(Duration::from_secs(5), &canceller);
	let beat = tokio::time::timeout(EVER, beat)
		.await
		.expect("the heartbeat waits for ever for the commit it stopped waiting for");
	assert_timed_out(beat);
}

/// Events left in the node's own queue are handed back at shutdown, each batch in a commit.
#[tokio::test(start_paused = true)]
async fn a_shutdown_ends_when_the_hand_back_of_its_events_stalls() {
	let (ds, stats) = serving().await;
	run(
		&ds,
		"DEFINE TABLE person SCHEMALESS;
		 DEFINE EVENT log ON person ASYNC THEN (CREATE logged SET who = $after.id);
		 CREATE person:1;",
	)
	.await;
	let queue = NodeEventQueuePrefix {
		nd: ds.id(),
	}
	.range()
	.unwrap();
	let txn = ds.transaction(TransactionType::Read).await.unwrap();
	assert_eq!(txn.keys_raw(queue, 2, 0, None).await.unwrap().len(), 1, "the event is queued");
	txn.cancel().await.unwrap();
	stats.stall_commits();
	assert_shuts_down(&ds).await;
}

/// The lease of an index build under way is lapsed at shutdown, before its kept closes are
/// finished.
#[tokio::test(start_paused = true)]
async fn a_shutdown_ends_when_the_lapse_of_a_build_lease_stalls() {
	let (ds, stats) = serving().await;
	run(&ds, "DEFINE TABLE t SCHEMALESS; CREATE |t:100| SET v = 1 RETURN NONE;").await;
	run(&ds, "DEFINE INDEX ix ON t FIELDS v CONCURRENTLY;").await;
	stats.stall_commits();
	assert!(ds.index_builder().has_unfinished_build().await, "the build is under way");
	assert_shuts_down(&ds).await;
}

/// On a store other nodes write too, a shutdown answers every write barrier.
#[tokio::test(start_paused = true)]
async fn retiring_the_write_barrier_answer_ends_when_its_commit_stalls() {
	let ds = stalled().await;
	ds.transaction_factory().finish_parked_closes().await;
	let retired = tokio::time::timeout(EVER, ds.retire_write_barrier_answer())
		.await
		.expect("the answer waits for ever for its commit");
	assert_timed_out(retired);
}
