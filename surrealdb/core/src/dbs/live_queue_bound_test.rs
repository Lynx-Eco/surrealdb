//! The byte bound on the live-query delivery queues
//! ([`Builder::with_live_query_queue_bytes`](crate::kvs::ds::Builder::with_live_query_queue_bytes)),
//! observed through the datastore: a commit that publishes notifications past
//! the bound waits, after it has applied, until the subscriber drains them, and
//! no notification is dropped.

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::channel::Receiver;
use crate::dbs::{Capabilities, Session};
use crate::kvs::Datastore;
use crate::types::{PublicNotification, PublicRecordId, PublicRecordIdKey, PublicValue};

/// A datastore whose notification channel has one slot, with its live-query
/// queues bounded at `bytes`, and a live query on `person`.
async fn open(
	bytes: u64,
	slots: usize,
	shutdown: CancellationToken,
) -> (Receiver<PublicNotification>, Arc<Datastore>) {
	let (send, recv) = crate::channel::bounded(slots);
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.with_notify(send)
		.with_live_query_queue_bytes(bytes)
		.with_shutdown_cancel(shutdown)
		.build_with_path("memory")
		.await
		.expect("the datastore opens");
	ds.execute("DEFINE NAMESPACE test;", &Session::owner(), None).await.expect("defined");
	let session = Session::owner().with_ns("test").with_db("test");
	for res in ds
		.execute("DEFINE DATABASE test; DEFINE TABLE person;", &session, None)
		.await
		.expect("the request runs")
	{
		res.result.expect("defined");
	}
	ds.execute("LIVE SELECT * FROM person", &session.with_rt(true), None)
		.await
		.expect("the request runs")
		.remove(0)
		.result
		.expect("the live query starts");
	(recv, ds)
}

/// Run `sql` on its own task, as a client's request.
fn spawn_write(ds: &Arc<Datastore>, sql: &'static str) -> tokio::task::JoinHandle<()> {
	let ds = Arc::clone(ds);
	tokio::spawn(async move {
		let session = Session::owner().with_ns("test").with_db("test");
		for res in ds.execute(sql, &session, None).await.expect("the request runs") {
			res.result.expect("the write succeeds");
		}
	})
}

fn person(key: i64) -> PublicValue {
	PublicValue::RecordId(PublicRecordId {
		table: "person".to_string().into(),
		key: PublicRecordIdKey::Number(key),
	})
}

async fn next(recv: &Receiver<PublicNotification>) -> PublicNotification {
	tokio::time::timeout(Duration::from_secs(5), recv.recv())
		.await
		.expect("a notification arrives")
		.expect("the channel is open")
}

/// With the subscriber's channel full, the next commit's notification waits in
/// the queue past the bound, and that commit waits for it; once the subscriber
/// reads, the commit answers, and every notification arrives in order.
#[tokio::test]
async fn a_commit_past_the_bound_waits_until_the_subscriber_drains() {
	let (recv, ds) = open(1, 1, CancellationToken::new()).await;

	// The first notification goes into the channel's one slot.
	tokio::time::timeout(Duration::from_secs(5), spawn_write(&ds, "CREATE person:1"))
		.await
		.expect("a commit whose notification reaches the channel answers")
		.expect("the write ends");

	// The second waits in the queue, over the bound: its commit waits.
	let mut waiting = spawn_write(&ds, "CREATE person:2");
	assert!(
		tokio::time::timeout(Duration::from_millis(200), &mut waiting).await.is_err(),
		"the commit waits while its notification is queued past the bound"
	);

	// The subscriber reads: the queued notification moves into the channel and
	// the commit answers.
	assert_eq!(next(&recv).await.record, person(1));
	tokio::time::timeout(Duration::from_secs(5), waiting)
		.await
		.expect("the drain lets the commit answer")
		.expect("the write ends");
	assert_eq!(next(&recv).await.record, person(2), "nothing was dropped");
}

/// A notification larger than the whole bound is delivered, and the commit
/// that published it answers once it has reached the channel.
#[tokio::test]
async fn a_notification_larger_than_the_bound_passes_alone() {
	let (recv, ds) = open(1_024, 4, CancellationToken::new()).await;
	tokio::time::timeout(
		Duration::from_secs(5),
		spawn_write(&ds, "CREATE person:1 SET text = string::repeat('x', 100000)"),
	)
	.await
	.expect("the commit answers")
	.expect("the write ends");
	let notification = recv.try_recv().expect("delivered before the commit answered");
	assert_eq!(notification.record, person(1));
}

/// A commit waiting for room stops waiting when the datastore shuts down, and
/// what it published is still delivered.
#[tokio::test]
async fn a_commit_waiting_for_room_ends_at_shutdown() {
	let shutdown = CancellationToken::new();
	let (recv, ds) = open(1, 1, shutdown.clone()).await;
	tokio::time::timeout(Duration::from_secs(5), spawn_write(&ds, "CREATE person:1"))
		.await
		.expect("the commit answers")
		.expect("the write ends");
	let mut waiting = spawn_write(&ds, "CREATE person:2");
	assert!(
		tokio::time::timeout(Duration::from_millis(200), &mut waiting).await.is_err(),
		"the commit waits"
	);

	// The token `Datastore::shutdown` cancels first.
	shutdown.cancel();
	tokio::time::timeout(Duration::from_secs(5), waiting)
		.await
		.expect("shutdown ends the wait")
		.expect("the write ends");
	assert_eq!(next(&recv).await.record, person(1));
	assert_eq!(next(&recv).await.record, person(2), "nothing was dropped");
}
