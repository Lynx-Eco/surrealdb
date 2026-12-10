//! The count of commits that wrote the change feed
//! ([`Datastore::changefeed_commits`]), which a reader of the feed waits on
//! to read after each local commit instead of on a timer alone. It moves once a
//! commit to a change-feed table has returned, and when a change-feed
//! reservation that a read of the in-flight floor saw leaves the set without
//! such a commit, as an entry it held back below the floor may have become
//! readable.

use std::sync::Arc;
use std::time::Duration;

use surrealdb_datastore::changefeed_inflight::changefeed_inflight_floor;
use surrealdb_datastore::triggers::ABANDONED_COMMIT_SETTLE;
use tokio::sync::Notify;

use crate::dbs::{Capabilities, Session};
use crate::kvs::Datastore;

fn session() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

async fn run(ds: &Datastore, sql: &str) {
	for res in ds.execute(sql, &session(), None).await.expect("the request runs") {
		res.result.expect("the statement succeeds");
	}
}

async fn open() -> Arc<Datastore> {
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.without_maintenance_tasks()
		.build_with_path("memory")
		.await
		.expect("the datastore opens");
	ds.execute("DEFINE NAMESPACE test;", &Session::owner(), None).await.expect("defined");
	run(&ds, "DEFINE DATABASE test; DEFINE TABLE fed CHANGEFEED 1h; DEFINE TABLE plain;").await;
	ds
}

/// A waiter wakes on a commit to a change-feed table, with the count that
/// commit moved it to; a commit to a table without a feed moves nothing.
#[tokio::test]
async fn a_commit_to_the_feed_moves_the_count_and_wakes_the_waiter() {
	let ds = open().await;
	let start = ds.changefeed_commits();
	let waiter = {
		let ds = Arc::clone(&ds);
		tokio::spawn(async move { ds.changefeed_committed_after(start).await })
	};

	run(&ds, "CREATE plain:1;").await;
	assert_eq!(ds.changefeed_commits(), start, "a table without a feed moves nothing");
	assert!(
		tokio::time::timeout(Duration::from_millis(50), ds.changefeed_committed_after(start))
			.await
			.is_err(),
		"nothing to wake for yet"
	);

	run(&ds, "CREATE fed:1;").await;
	assert_eq!(ds.changefeed_commits(), start + 1);
	assert_eq!(waiter.await.expect("the waiter ends"), start + 1);
	assert_eq!(
		ds.changefeed_committed_after(start).await,
		start + 1,
		"a count already past the one seen returns at once"
	);

	run(&ds, "UPDATE fed:1 SET n = 1;").await;
	run(&ds, "CREATE fed:2;").await;
	assert_eq!(ds.changefeed_commits(), start + 3, "one count a commit");
}

/// A transaction that wrote the feed and was cancelled, and a commit whose
/// caller stopped waiting before the storage commit, move nothing.
#[tokio::test]
async fn a_cancelled_or_abandoned_commit_moves_nothing() {
	let ds = open().await;
	let start = ds.changefeed_commits();

	// The cancelled statements answer with errors, which are not asserted.
	ds.execute("BEGIN; CREATE fed:1; CANCEL;", &session(), None).await.expect("the request runs");
	assert_eq!(ds.changefeed_commits(), start, "a cancelled transaction");

	// The next commit stops before its storage commit, until its caller stops
	// waiting.
	let entered = Arc::new(Notify::new());
	let hook_entered = Arc::clone(&entered);
	ds.commit_triggers().set_before_commit_hook(Box::new(move || {
		Box::pin(async move {
			hook_entered.notify_one();
			std::future::pending::<()>().await;
		})
	}));
	let writer = {
		let ds = Arc::clone(&ds);
		tokio::spawn(async move { run(&ds, "CREATE fed:2;").await })
	};
	entered.notified().await;
	writer.abort();
	assert!(writer.await.expect_err("aborted").is_cancelled());
	assert_eq!(ds.changefeed_commits(), start, "an abandoned commit");

	run(&ds, "CREATE fed:3;").await;
	assert_eq!(ds.changefeed_commits(), start + 1, "the next commit counts");
}

/// An entry visible above the reservation of a commit still under way is held
/// back from a reader by the in-flight floor, after the count that woke it for
/// that entry. When the reservation leaves without its commit being counted
/// (here an abandoned commit, at the end of its settle), the waiter is woken
/// again to read the entry, instead of on its timer.
#[tokio::test]
async fn a_reservation_leaving_uncounted_wakes_the_waiter() {
	let ds = open().await;

	// The first commit stops before its storage commit, until its caller stops
	// waiting; its reservation stays in flight for the settle.
	let entered = Arc::new(Notify::new());
	let hook_entered = Arc::clone(&entered);
	ds.commit_triggers().set_before_commit_hook(Box::new(move || {
		Box::pin(async move {
			hook_entered.notify_one();
			std::future::pending::<()>().await;
		})
	}));
	let writer = {
		let ds = Arc::clone(&ds);
		tokio::spawn(async move { run(&ds, "CREATE fed:1;").await })
	};
	entered.notified().await;
	writer.abort();
	assert!(writer.await.expect_err("aborted").is_cancelled());
	let held = changefeed_inflight_floor();
	assert!(held.is_some(), "the abandoned commit keeps its reservation");

	// The next commit is counted, and its entry, above that reservation, stays
	// below the floor a reader reads.
	let start = ds.changefeed_commits();
	run(&ds, "CREATE fed:2;").await;
	let seen = ds.changefeed_commits();
	assert_eq!(seen, start + 1);
	assert_eq!(changefeed_inflight_floor(), held, "its entry is held back");

	let waiter = {
		let ds = Arc::clone(&ds);
		tokio::spawn(async move { ds.changefeed_committed_after(seen).await })
	};
	tokio::time::pause();
	tokio::time::sleep(ABANDONED_COMMIT_SETTLE + Duration::from_secs(1)).await;
	let woken = tokio::time::timeout(Duration::from_secs(1), waiter)
		.await
		.expect("the reservation leaving wakes the waiter")
		.expect("the waiter ends");
	assert_eq!(woken, seen + 1);
	assert_eq!(changefeed_inflight_floor(), None, "the settle ended the reservation");
}
