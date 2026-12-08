//! The count of commits that wrote the change feed
//! ([`Datastore::changefeed_commits`]), which a reader of the feed waits on
//! to read after each local commit instead of on a timer alone. It moves once a
//! commit to a change-feed table has returned, and for nothing else.

use std::sync::Arc;
use std::time::Duration;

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

/// A cancelled transaction moves nothing. A commit whose caller stopped
/// waiting moves the count only when its close finishes.
#[tokio::test]
async fn a_cancel_moves_nothing_and_a_handed_on_commit_counts_once() {
	let ds = open().await;
	let start = ds.changefeed_commits();

	// The cancelled statements answer with errors, which are not asserted.
	ds.execute("BEGIN; CREATE fed:1; CANCEL;", &session(), None).await.expect("the request runs");
	assert_eq!(ds.changefeed_commits(), start, "a cancelled transaction");

	// CloseRun hands on the close after the caller stops waiting.
	let release = Arc::new(Notify::new());
	let hook_release = Arc::clone(&release);
	let entered = Arc::new(Notify::new());
	let hook_entered = Arc::clone(&entered);
	ds.commit_triggers().set_before_commit_hook(Box::new(move || {
		Box::pin(async move {
			hook_entered.notify_one();
			hook_release.notified().await;
		})
	}));
	let writer = {
		let ds = Arc::clone(&ds);
		tokio::spawn(async move { run(&ds, "CREATE fed:2;").await })
	};
	entered.notified().await;
	writer.abort();
	assert!(writer.await.expect_err("aborted").is_cancelled());
	assert_eq!(ds.changefeed_commits(), start, "the commit is still pending");
	release.notify_one();
	let seen = tokio::time::timeout(Duration::from_secs(5), ds.changefeed_committed_after(start))
		.await
		.expect("the handed-on commit finishes");
	assert_eq!(seen, start + 1);
	run(&ds, "CREATE fed:3;").await;
	assert_eq!(ds.changefeed_commits(), start + 2, "the next commit counts");
}
