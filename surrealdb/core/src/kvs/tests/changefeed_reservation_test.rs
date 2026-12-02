//! LYNX PATCH (sync-plan D3, t_566b82d4ce74): the change-feed reservation of a
//! commit whose caller stopped waiting.
//!
//! A reader of the feed bounds what it consumes below every reservation in
//! flight (`surrealdb_datastore::changefeed_inflight`). A commit future dropped
//! while its storage commit is under way (a timeout, a lost `select!`, an
//! aborted request task) can leave a commit the storage accepted and still makes
//! visible, so its reservation stays for the settle instead of leaving the set
//! with the transaction. Otherwise a reader could move its cursor past the
//! entry before it becomes visible, and never read it.

use std::sync::Arc;
use std::time::Duration;

use surrealdb_datastore::changefeed_inflight::changefeed_inflight_floor;
use surrealdb_datastore::triggers::ABANDONED_COMMIT_SETTLE;
use tokio::sync::Notify;

use crate::dbs::{Capabilities, Session};
use crate::kvs::Datastore;

async fn run(ds: &Datastore, sql: &str) {
	let ses = Session::owner().with_ns("test").with_db("test");
	for res in ds.execute(sql, &ses, None).await.unwrap() {
		res.result.unwrap();
	}
}

#[tokio::test]
async fn an_abandoned_change_feed_commit_keeps_its_reservation_for_the_settle() {
	let ds = Arc::new(
		Datastore::builder()
			.with_capabilities(Capabilities::all())
			.without_maintenance_tasks()
			.build_with_path("memory")
			.await
			.unwrap(),
	);
	ds.execute("DEFINE NAMESPACE test;", &Session::owner(), None).await.unwrap();
	run(&ds, "DEFINE DATABASE test; DEFINE TABLE t CHANGEFEED 1h;").await;
	run(&ds, "CREATE t:0;").await;
	assert_eq!(changefeed_inflight_floor(), None, "a commit that returned holds nothing");

	// The next commit stops before its storage commit until the test lets it go,
	// which it never does: its caller stops waiting first.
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
		tokio::spawn(async move { run(&ds, "CREATE t:1;").await })
	};
	entered.notified().await;
	let held = changefeed_inflight_floor();
	assert!(held.is_some(), "the commit under way holds a reservation");

	writer.abort();
	assert!(writer.await.unwrap_err().is_cancelled());
	assert_eq!(
		changefeed_inflight_floor(),
		held,
		"the abandoned commit keeps its reservation while its storage commit may still land"
	);

	tokio::time::pause();
	tokio::time::sleep(ABANDONED_COMMIT_SETTLE + Duration::from_secs(1)).await;
	for _ in 0..100 {
		if changefeed_inflight_floor().is_none() {
			break;
		}
		tokio::task::yield_now().await;
	}
	assert_eq!(changefeed_inflight_floor(), None, "the settle ends the reservation");
}
