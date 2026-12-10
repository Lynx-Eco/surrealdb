use std::collections::HashMap;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use async_channel::Sender;
use parking_lot::{Mutex, RwLock};
use surrealdb_datastore::close::{ActionScope, CommitAction, SavePointBuffer};
use surrealdb_types::Notification;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// A live-query notification paired with the datastore node that owns the subscription.
///
/// Writers create these items while evaluating committed changes. The executor buffers them
/// until the surrounding transaction commits, then hands them to the configured
/// [`MessageBroker`]. A rolled-back or failed transaction drops the buffered items without
/// delivery.
#[derive(Clone, Debug)]
pub struct RoutedNotification {
	target_node: uuid::Uuid,
	notification: Notification,
}

impl RoutedNotification {
	/// Creates a notification addressed to the datastore node that owns the subscription.
	pub(crate) fn new(target_node: uuid::Uuid, notification: Notification) -> Self {
		Self {
			target_node,
			notification,
		}
	}

	/// Returns the target datastore node identifier as raw bytes.
	///
	/// This is the stable interop surface for external brokers that map SurrealDB core node ids
	/// onto their own cluster node-id type. Consumers who want a `Uuid` for display can use
	/// `Uuid::from_bytes(item.target_node_bytes())`.
	pub fn target_node_bytes(&self) -> [u8; 16] {
		*self.target_node.as_bytes()
	}

	/// Consumes the routed item and returns the notification payload.
	pub fn into_notification(self) -> Notification {
		self.notification
	}
}

/// Looks up the public HTTP endpoint registered on each node's catalog row.
///
/// Constructed by the [`Datastore`](crate::kvs::Datastore) once the catalog is available, then
/// handed to a [`MessageBroker`] via [`MessageBroker::attach_routing_context`]. Clustered
/// brokers use the resolver to find a peer's address at delivery time instead of consulting
/// any in-memory cluster topology table.
///
/// Cross-node delivery is a server-side concern; WASM datastores never attach a resolver and
/// the trait is intentionally `Send + Sync`-bound to match the broker, which always is.
pub trait NodeEndpointResolver: Send + Sync + Debug {
	/// Returns `Some(endpoint)` when the `target_node` row exists and carries an
	/// `http_endpoint`, `None` otherwise (including on transient read errors —
	/// the relay drops and logs).
	fn resolve(
		&self,
		target_node: [u8; 16],
	) -> Pin<Box<dyn Future<Output = Option<String>> + Send + '_>>;
}

/// Routing-time context handed to a broker once after the [`Datastore`] is built.
///
/// Brokers are constructed *before* the [`Datastore`] (because the [`Datastore`] stores them),
/// so anything that needs the catalog has to arrive via this post-construction hook.
#[derive(Clone, Debug)]
pub struct BrokerRoutingContext {
	/// This datastore's own identity, raw bytes of its [`Datastore::id`](crate::kvs::Datastore).
	/// Brokers use it to short-circuit delivery to themselves without an external roundtrip.
	pub local_node_id: [u8; 16],
	/// Catalog-backed lookup for peer endpoints.
	pub endpoint_resolver: Arc<dyn NodeEndpointResolver>,
}

/// Pluggable broker for forwarding live-query events to the node that owns each subscription.
///
/// Implementations are best-effort. Delivery failures must not change the result of the write
/// transaction that produced the notification.
pub trait MessageBroker: Send + Sync + Debug {
	/// Fast-path filter: should the document layer bother emitting a notification for a
	/// subscription owned by `target_node` from a node identified by `node_id`?
	///
	/// The local broker returns `true` only when `node_id == target_node` so single-node and
	/// shared-backend community deployments skip work for non-local subscriptions. Clustered
	/// brokers return `true` for any owner they can route to.
	fn should_emit(&self, node_id: [u8; 16], target_node: [u8; 16]) -> Result<bool>;

	/// Deliver a live query event for the given subscription to its owning node.
	fn send(&self, item: RoutedNotification) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;

	/// Optional one-time post-construction hook. The Datastore builder calls this after the
	/// catalog is available so cross-node brokers can stash a resolver. Default no-op —
	/// in-process brokers don't need it.
	fn attach_routing_context(&self, _ctx: BrokerRoutingContext) {}
}

/// Local-only live-query broker used by the community server.
///
/// It preserves the historical single-node behaviour: subscriptions owned by other datastore
/// nodes are ignored because there is no relay path in community mode.
#[derive(Clone, Debug)]
pub struct LocalMessageBroker(Sender<Notification>);

impl LocalMessageBroker {
	/// Creates a broker that forwards accepted notifications to the local RPC notification loop.
	pub fn new(channel: Sender<Notification>) -> Arc<Self> {
		Arc::new(Self(channel))
	}
}

impl MessageBroker for LocalMessageBroker {
	fn should_emit(&self, node_id: [u8; 16], target_node: [u8; 16]) -> Result<bool> {
		Ok(node_id == target_node)
	}

	fn send(&self, item: RoutedNotification) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
		Box::pin(async move {
			let _ = self.0.send(item.into_notification()).await;
		})
	}
}

/// The datastore's live-query broker, fed through a queue per node it delivers
/// to, each drained in order.
///
/// A commit queues its notifications here once it has applied and before its
/// statement answers, so the notifications of one client's commits are queued
/// in the order of those commits. A subscription is owned by one node, so its
/// notifications all take that node's queue, and one task per queue hands them
/// to the broker one at a time, awaiting each delivery before starting the
/// next: a delivery the broker holds up holds up the ones queued for that node
/// after it, instead of being overtaken by them, and holds up nothing queued
/// for any other node. A queue's task is started by the first notification
/// queued for its node, and ends once this handle is dropped and everything
/// queued before then is delivered.
///
/// With a byte bound ([`OrderedBroker::bounded`]) the queues count what they
/// hold, each notification weighed by its values ([`notification_bytes`]) from
/// when it is queued until the broker has taken it. Queueing still never waits
/// and never drops, so a commit's notifications keep the order of the calls;
/// a commit that queued notifications itself then waits in
/// [`OrderedBroker::wait_for_room`] until the queues hold no more than the bound
/// before its statement answers. The bound is soft: what is queued without a
/// wait also counts against it (a notification a context sends after its
/// commit, a live re-check's, a `KILL`'s), commits go on past it while the
/// queues are stalled ([`LIVE_QUERY_QUEUE_STALL`]), and the queues hold the
/// notifications of the commits waiting on top of it. A single notification
/// larger than the bound passes alone once it is delivered.
#[derive(Debug)]
pub(crate) struct OrderedBroker {
	broker: Arc<dyn MessageBroker>,
	/// Each node's queue, once a notification for that node has started it. A
	/// task dropped with the runtime it ran on leaves its queue closed, and the
	/// next notification for that node starts another on the runtime queueing
	/// it.
	queues: RwLock<HashMap<[u8; 16], Sender<Queued>>>,
	/// The byte bound a publishing commit waits under, or `None` where commits
	/// never wait.
	bound: Option<Arc<QueueBound>>,
}

/// A queued notification with the bytes it holds against the bound.
type Queued = (RoutedNotification, QueueCharge);

/// How long the queues may go without a delivery before a commit waiting for
/// room stops waiting.
///
/// The queues drain only as fast as the broker's channel is read. A reader that
/// commits, and holds up its own reading until that commit answers, would wait
/// on itself; so would a reader whose reading waits on such a writer. A delivery
/// within this time shows the reader is reading, and the commit keeps waiting.
/// With none, the waiting commits go on and the queues hold what they hold, as
/// with no bound, until the next delivery, after which commits wait again.
pub(crate) const LIVE_QUERY_QUEUE_STALL: Duration = Duration::from_secs(1);

/// The bytes the live-query queues hold against their bound, and the waiters
/// for room under it.
#[derive(Debug)]
struct QueueBound {
	/// The bytes above which a publishing commit waits.
	limit: u64,
	/// The bytes the queues hold: notifications queued and not yet taken by the
	/// broker.
	held: AtomicU64,
	/// How many queued notifications have left the queues, delivered or
	/// dropped with a queue: the progress a waiting commit watches.
	released: AtomicU64,
	/// Set when no delivery came within [`LIVE_QUERY_QUEUE_STALL`] for a waiting
	/// commit; cleared by the next one. While set, commits do not wait.
	stalled: AtomicBool,
	/// Woken each time a notification leaves the queues.
	room: Notify,
	/// The datastore's shutdown: a commit waiting for room stops waiting once
	/// it is cancelled.
	shutdown: CancellationToken,
}

impl QueueBound {
	/// Whether a publishing commit may answer now.
	fn has_room(&self) -> bool {
		self.held.load(Ordering::Acquire) <= self.limit
			|| self.stalled.load(Ordering::Acquire)
			|| self.shutdown.is_cancelled()
	}

	/// Wait until the queues hold no more than the bound, the queues have gone
	/// [`LIVE_QUERY_QUEUE_STALL`] without a delivery, or the datastore shuts
	/// down. Cancel-safe: dropping the wait leaves everything queued as it was.
	async fn wait_for_room(&self) {
		loop {
			let mut room = std::pin::pin!(self.room.notified());
			// Registered before the count is read, so a notification leaving
			// after the read wakes this wait.
			room.as_mut().enable();
			if self.has_room() {
				return;
			}
			let progress = self.released.load(Ordering::Acquire);
			tokio::select! {
				() = room.as_mut() => {}
				() = self.shutdown.cancelled() => return,
				() = common::time::sleep(LIVE_QUERY_QUEUE_STALL) => {
					if self.released.load(Ordering::Acquire) == progress {
						self.stall(progress);
						return;
					}
				}
			}
		}
	}

	/// No delivery came for a waiting commit within the stall time, which last
	/// saw `progress` notifications leave. A delivery between that look and the
	/// flag being set clears it again here, as it would had it come after.
	fn stall(&self, progress: u64) {
		if self.stalled.swap(true, Ordering::AcqRel) {
			return;
		}
		if self.released.load(Ordering::Acquire) != progress {
			self.stalled.store(false, Ordering::Release);
			return;
		}
		static WARNED: AtomicBool = AtomicBool::new(false);
		let held = self.held.load(Ordering::Acquire);
		if WARNED.swap(true, Ordering::Relaxed) {
			tracing::debug!(
				target: "surrealdb::core::dbs::broker",
				held,
				limit = self.limit,
				"live-query notifications were not read within the stall time; commits go on past the queue bound until the next delivery"
			);
		} else {
			tracing::warn!(
				target: "surrealdb::core::dbs::broker",
				held,
				limit = self.limit,
				"live-query notifications were not read within the stall time; commits go on past the queue bound until the next delivery (later occurrences log at debug)"
			);
		}
	}
}

/// The bytes one queued notification holds against the bound, given back when
/// it leaves the queues: once the broker has taken it, or with its queue.
#[derive(Debug)]
struct QueueCharge {
	bound: Option<Arc<QueueBound>>,
	bytes: u64,
}

impl QueueCharge {
	fn take(bound: Option<&Arc<QueueBound>>, item: &RoutedNotification) -> Self {
		let Some(bound) = bound else {
			return Self {
				bound: None,
				bytes: 0,
			};
		};
		let bytes = notification_bytes(item);
		bound.held.fetch_add(bytes, Ordering::AcqRel);
		Self {
			bound: Some(Arc::clone(bound)),
			bytes,
		}
	}
}

impl Drop for QueueCharge {
	fn drop(&mut self) {
		let Some(bound) = self.bound.take() else {
			return;
		};
		bound.held.fetch_sub(self.bytes, Ordering::AcqRel);
		bound.released.fetch_add(1, Ordering::AcqRel);
		bound.stalled.store(false, Ordering::Release);
		bound.room.notify_waiters();
	}
}

/// An estimate of the memory a queued notification holds: the routed item
/// itself and what its record and result values hold. A measure for the queue
/// bound, not an allocator's account.
pub(crate) fn notification_bytes(item: &RoutedNotification) -> u64 {
	let bytes = std::mem::size_of::<RoutedNotification>()
		+ value_heap_bytes(&item.notification.record)
		+ value_heap_bytes(&item.notification.result);
	u64::try_from(bytes).unwrap_or(u64::MAX)
}

/// What `value` holds outside its own inline size: the inline size of every
/// nested value plus the strings, byte buffers, names and coordinates each
/// holds. Iterative, so a deeply nested value cannot overflow the stack.
fn value_heap_bytes(value: &surrealdb_types::Value) -> usize {
	use surrealdb_types::{RecordIdKey, Value};

	fn key_values<'a>(key: &'a RecordIdKey, stack: &mut Vec<&'a Value>, total: &mut usize) {
		match key {
			RecordIdKey::String(s) => *total += s.len(),
			RecordIdKey::Array(a) => stack.extend(a.iter()),
			RecordIdKey::Object(o) => {
				for (key, value) in o.iter() {
					*total += key.len();
					stack.push(value);
				}
			}
			RecordIdKey::Range(range) => {
				*total += std::mem::size_of::<surrealdb_types::RecordIdKeyRange>();
				for bound in [&range.start, &range.end] {
					if let std::ops::Bound::Included(key) | std::ops::Bound::Excluded(key) = bound {
						*total += std::mem::size_of::<RecordIdKey>();
						key_values(key, stack, total);
					}
				}
			}
			RecordIdKey::Number(_) | RecordIdKey::Uuid(_) => {}
		}
	}

	let node = std::mem::size_of::<Value>();
	let mut total = 0;
	let mut stack = vec![value];
	let mut root = true;
	while let Some(value) = stack.pop() {
		// The root is inline in the notification, counted with it.
		if !std::mem::take(&mut root) {
			total += node;
		}
		match value {
			Value::String(s) => total += s.len(),
			Value::Bytes(b) => total += b.len(),
			Value::Array(a) => stack.extend(a.iter()),
			Value::Set(s) => stack.extend(s.iter()),
			Value::Object(o) => {
				for (key, value) in o.iter() {
					total += key.len();
					stack.push(value);
				}
			}
			Value::RecordId(id) => {
				total += id.table.as_str().len();
				key_values(&id.key, &mut stack, &mut total);
			}
			Value::Range(r) => {
				total += std::mem::size_of::<surrealdb_types::Range>();
				for bound in [&r.start, &r.end] {
					if let std::ops::Bound::Included(v) | std::ops::Bound::Excluded(v) = bound {
						stack.push(v);
					}
				}
			}
			Value::Geometry(geometry) => total += geometry.heap_bytes(),
			Value::Table(table) => total += table.as_str().len(),
			Value::File(file) => total += file.bucket.len() + file.key.len(),
			Value::Regex(regex) => total += regex.regex().as_str().len(),
			Value::Number(surrealdb_types::Number::BigDecimal(_)) => {
				total += std::mem::size_of::<surrealdb_types::BigDecimal>();
			}
			Value::None
			| Value::Null
			| Value::Bool(_)
			| Value::Number(_)
			| Value::Duration(_)
			| Value::Datetime(_)
			| Value::Uuid(_)
			| Value::Date(_)
			| Value::Time(_)
			| Value::Timestamp(_)
			| Value::Interval(_) => {}
		}
	}
	total
}

impl OrderedBroker {
	/// A broker whose commits never wait on its queues.
	#[cfg(test)]
	pub(crate) fn new(broker: Arc<dyn MessageBroker>) -> Arc<Self> {
		Self::bounded(broker, None, CancellationToken::new())
	}

	/// A broker whose publishing commits wait, once its queues hold more than
	/// `limit` bytes, until they hold no more ([`Self::wait_for_room`]), or
	/// until `shutdown` is cancelled. `None` sets no bound: commits never wait.
	pub(crate) fn bounded(
		broker: Arc<dyn MessageBroker>,
		limit: Option<u64>,
		shutdown: CancellationToken,
	) -> Arc<Self> {
		Arc::new(Self {
			broker,
			queues: RwLock::new(HashMap::new()),
			bound: limit.map(|limit| {
				Arc::new(QueueBound {
					limit,
					held: AtomicU64::new(0),
					released: AtomicU64::new(0),
					stalled: AtomicBool::new(false),
					room: Notify::new(),
					shutdown,
				})
			}),
		})
	}

	/// The bytes the queues hold against the bound: 0 with no bound.
	#[cfg(test)]
	pub(crate) fn queued_bytes(&self) -> u64 {
		self.bound.as_ref().map_or(0, |bound| bound.held.load(Ordering::Acquire))
	}

	/// Wait until the queues hold no more than the byte bound. Called by a
	/// commit once it has queued its notifications, before its statement
	/// answers; returns at once with no bound.
	///
	/// Ends as well when the datastore shuts down, and when the queues go
	/// [`LIVE_QUERY_QUEUE_STALL`] without a delivery (a reader waiting on the
	/// writer that waits here). Cancel-safe: what was queued stays queued, in
	/// order, and is delivered.
	pub(crate) async fn wait_for_room(&self) {
		// Boxed, and only for a commit that waits: the commit paths that await
		// this keep their own futures small.
		if let Some(bound) = &self.bound
			&& !bound.has_room()
		{
			Box::pin(bound.wait_for_room()).await;
		}
	}

	/// Queue `item` behind everything queued before it for the same node. Never
	/// waits and never drops: the queues hold what the broker has yet to take,
	/// and a bound on them is kept by the commits waiting afterwards
	/// ([`Self::wait_for_room`]).
	pub(crate) fn enqueue(&self, item: RoutedNotification) {
		let node = item.target_node_bytes();
		let charge = QueueCharge::take(self.bound.as_ref(), &item);
		let Some(queued) = Self::try_enqueue(&self.queues.read(), node, (item, charge)) else {
			return;
		};
		let mut queues = self.queues.write();
		// Another caller may have started the queue since the read.
		let Some(queued) = Self::try_enqueue(&queues, node, queued) else {
			return;
		};
		let (sender, receiver) = async_channel::unbounded::<Queued>();
		let broker = Arc::clone(&self.broker);
		common::rt::spawn_detached(async move {
			while let Ok((item, charge)) = receiver.recv().await {
				broker.send(item).await;
				// Given back once the broker has taken it.
				drop(charge);
			}
		});
		// The receiver is held by the task just started, so the queue is open.
		let _ = sender.try_send(queued);
		queues.insert(node, sender);
	}

	/// Queue `queued` on `node`'s open queue, or hand it back when there is none.
	fn try_enqueue(
		queues: &HashMap<[u8; 16], Sender<Queued>>,
		node: [u8; 16],
		queued: Queued,
	) -> Option<Queued> {
		match queues.get(&node) {
			Some(queue) => queue.try_send(queued).err().map(|closed| closed.into_inner()),
			None => Some(queued),
		}
	}
}

impl MessageBroker for OrderedBroker {
	fn should_emit(&self, node_id: [u8; 16], target_node: [u8; 16]) -> Result<bool> {
		self.broker.should_emit(node_id, target_node)
	}

	/// Queues `item` when called, so it is ordered by the call rather than by
	/// when the returned future is first polled. Never waits on the bound: the
	/// commit that published the notifications waits for room.
	fn send(&self, item: RoutedNotification) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
		self.enqueue(item);
		Box::pin(std::future::ready(()))
	}

	fn attach_routing_context(&self, ctx: BrokerRoutingContext) {
		self.broker.attach_routing_context(ctx);
	}
}

/// Tell a live subscriber its subscription is gone, once the removal has
/// committed.
///
/// Sending before the commit would tear a client's subscription down for a
/// removal that a rollback then undoes, leaving its rows in storage with nothing
/// listening. Queued on the transaction so the notification and the deletion
/// succeed or fail together.
pub(crate) struct SendKill {
	pub(crate) broker: Arc<dyn MessageBroker>,
	pub(crate) notification: RoutedNotification,
}

impl SendKill {
	pub(crate) fn boxed(
		broker: Arc<dyn MessageBroker>,
		notification: RoutedNotification,
	) -> Box<dyn CommitAction> {
		Box::new(Self {
			broker,
			notification,
		})
	}
}

impl CommitAction for SendKill {
	fn run(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
		Box::pin(async move {
			self.broker.send(self.notification).await;
		})
	}

	/// Announces the removal that queued it, so it goes with that removal.
	fn scope(&self) -> ActionScope {
		ActionScope::SavePoint
	}
}

#[derive(Debug)]
enum BrokerState {
	/// Collecting notifications while the transaction is open.
	Buffering {
		items: Vec<RoutedNotification>,
		marks: Vec<usize>,
	},
	/// The transaction committed and flushed its buffered notifications;
	/// anything sent afterwards (such as a [`SendKill`] queued behind
	/// `FlushOnCommit` on a caller-owned transaction) goes straight to
	/// `delivery` behind what was flushed.
	Flushed,
	/// The transaction ended without flushing; anything sent afterwards is
	/// dropped.
	Closed,
}

/// The broker an executor installs on its context: it buffers notifications in
/// save-point-marked order while the transaction is open, flushes them to
/// `delivery` once the transaction commits, and drops rolled-back or cancelled
/// frames undelivered.
#[derive(Debug)]
pub(crate) struct DefaultBroker {
	state: Mutex<BrokerState>,
	delivery: Arc<OrderedBroker>,
}

impl DefaultBroker {
	pub(crate) fn new(delivery: Arc<OrderedBroker>) -> Arc<Self> {
		Arc::new(Self {
			state: Mutex::new(BrokerState::Buffering {
				items: Vec::new(),
				marks: Vec::new(),
			}),
			delivery,
		})
	}

	/// Hand every notification buffered so far to `delivery` in the order it
	/// was queued, and switch to forwarding any close-time notifications sent
	/// afterwards directly behind them.
	/// Returns whether this flush queued a notification for this commit.
	pub(crate) fn flush(&self) -> bool {
		let items = match std::mem::replace(&mut *self.state.lock(), BrokerState::Flushed) {
			BrokerState::Buffering {
				items,
				..
			} => items,
			BrokerState::Flushed | BrokerState::Closed => Vec::new(),
		};
		let published = !items.is_empty();
		for item in items {
			self.delivery.enqueue(item);
		}
		published
	}

	/// Discard any buffered notifications that were never flushed, and refuse
	/// further buffering.
	pub(crate) fn close(&self) {
		let dropped = {
			let mut state = self.state.lock();
			match &*state {
				BrokerState::Buffering {
					..
				} => Some(std::mem::replace(&mut *state, BrokerState::Closed)),
				BrokerState::Flushed | BrokerState::Closed => None,
			}
		};
		drop(dropped);
	}
}

impl MessageBroker for DefaultBroker {
	fn should_emit(&self, node_id: [u8; 16], target_node: [u8; 16]) -> Result<bool> {
		self.delivery.should_emit(node_id, target_node)
	}

	fn send(&self, item: RoutedNotification) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
		let forward = {
			let mut state = self.state.lock();
			match &mut *state {
				BrokerState::Buffering {
					items,
					..
				} => {
					items.push(item);
					None
				}
				BrokerState::Flushed => Some(item),
				BrokerState::Closed => None,
			}
		};
		if let Some(item) = forward {
			self.delivery.enqueue(item);
		}
		Box::pin(std::future::ready(()))
	}
}

impl SavePointBuffer for DefaultBroker {
	fn push_save_point(&self) {
		let mut state = self.state.lock();
		match &mut *state {
			BrokerState::Buffering {
				items,
				marks,
			} => marks.push(items.len()),
			BrokerState::Flushed | BrokerState::Closed => {}
		}
	}

	fn release_save_point(&self) {
		let mut state = self.state.lock();
		match &mut *state {
			BrokerState::Buffering {
				marks,
				..
			} => {
				marks.pop();
			}
			BrokerState::Flushed | BrokerState::Closed => {}
		}
	}

	fn rollback_save_point(&self) {
		let dropped = {
			let mut state = self.state.lock();
			match &mut *state {
				BrokerState::Buffering {
					items,
					marks,
				} => match marks.pop() {
					Some(mark) => items.split_off(mark.min(items.len())),
					None => Vec::new(),
				},
				BrokerState::Flushed | BrokerState::Closed => Vec::new(),
			}
		};
		drop(dropped);
	}

	fn clear(&self) {
		self.close();
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use surrealdb_types::{Action, Value};

	use super::*;

	/// Holds every delivery to `held` until its gate opens, and records each
	/// delivery as it completes.
	#[derive(Debug)]
	struct HoldingBroker {
		held: [u8; 16],
		gate: tokio::sync::Semaphore,
		delivered: Sender<Notification>,
	}

	impl MessageBroker for HoldingBroker {
		fn should_emit(&self, _: [u8; 16], _: [u8; 16]) -> Result<bool> {
			Ok(true)
		}

		fn send(&self, item: RoutedNotification) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
			Box::pin(async move {
				if item.target_node_bytes() == self.held {
					let _ = self.gate.acquire().await.map(|permit| permit.forget());
				}
				let _ = self.delivered.send(item.into_notification()).await;
			})
		}
	}

	fn routed(node: [u8; 16], n: i64) -> RoutedNotification {
		let id = uuid::Uuid::from_bytes(node);
		RoutedNotification::new(
			id,
			Notification::new(id.into(), None, Action::Update, Value::None, Value::from_t(n)),
		)
	}

	/// A node's notifications are delivered in the order they were queued, and
	/// a delivery held up for one node holds up nothing queued for another.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_held_node_holds_up_only_its_own_queue() {
		let (a, b) = ([1; 16], [2; 16]);
		let (delivered, received) = async_channel::unbounded();
		let inner = Arc::new(HoldingBroker {
			held: a,
			gate: tokio::sync::Semaphore::new(0),
			delivered,
		});
		let ordered = OrderedBroker::new(Arc::clone(&inner) as Arc<dyn MessageBroker>);
		ordered.enqueue(routed(a, 1));
		ordered.enqueue(routed(b, 2));
		ordered.enqueue(routed(a, 3));
		let next = || async {
			tokio::time::timeout(Duration::from_secs(5), received.recv()).await.unwrap().unwrap()
		};
		assert_eq!(next().await.result, Value::from_t(2i64), "the other node is not held up");
		inner.gate.add_permits(2);
		assert_eq!(next().await.result, Value::from_t(1i64));
		assert_eq!(next().await.result, Value::from_t(3i64));
	}

	/// `DefaultBroker` drops notifications sent inside rolled-back save points,
	/// retains notifications from released inner save points within surviving
	/// outer scopes, preserves post-flush sends (such as `SendKill`) in order
	/// after flushed items, and never delivers anything once closed.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn default_broker_truncates_rolled_back_save_points_and_orders_post_flush_sends() {
		let node = [7; 16];
		let (delivered, received) = async_channel::unbounded();
		let ordered = OrderedBroker::new(LocalMessageBroker::new(delivered));
		let broker = DefaultBroker::new(Arc::clone(&ordered));

		// Before any save point: kept (1).
		broker.send(routed(node, 1)).await;

		// Save point rolled back directly: (2) is dropped.
		broker.push_save_point();
		broker.send(routed(node, 2)).await;
		broker.rollback_save_point();

		// Outer save point kept, with one inner save point rolled back (4) and
		// another released (5), plus outer item (3).
		broker.push_save_point();
		broker.send(routed(node, 3)).await;
		broker.push_save_point();
		broker.send(routed(node, 4)).await;
		broker.rollback_save_point();
		broker.push_save_point();
		broker.send(routed(node, 5)).await;
		broker.release_save_point();
		broker.release_save_point();

		// Outer save point that absorbs a released inner save point and then
		// rolls back: both (6) and (7) are dropped.
		broker.push_save_point();
		broker.send(routed(node, 6)).await;
		broker.push_save_point();
		broker.send(routed(node, 7)).await;
		broker.release_save_point();
		broker.rollback_save_point();

		broker.flush();
		// Close after flush (as `PreparedBroker::drop` does) must leave
		// post-flush sends working for close-time commit actions.
		broker.close();
		broker.send(routed(node, 8)).await;

		let next = || async {
			tokio::time::timeout(Duration::from_secs(5), received.recv()).await.unwrap().unwrap()
		};
		assert_eq!(next().await.result, Value::from_t(1i64));
		assert_eq!(next().await.result, Value::from_t(3i64));
		assert_eq!(next().await.result, Value::from_t(5i64));
		assert_eq!(next().await.result, Value::from_t(8i64));
		assert!(received.try_recv().is_err());

		// An un-flushed broker drops everything when closed/cleared.
		let aborted = DefaultBroker::new(ordered);
		aborted.send(routed(node, 99)).await;
		aborted.clear();
		aborted.send(routed(node, 100)).await;
		assert!(received.try_recv().is_err());
	}

	fn holding(held: [u8; 16]) -> (Arc<HoldingBroker>, async_channel::Receiver<Notification>) {
		let (delivered, received) = async_channel::unbounded();
		let inner = Arc::new(HoldingBroker {
			held,
			gate: tokio::sync::Semaphore::new(0),
			delivered,
		});
		(inner, received)
	}

	fn sized(node: [u8; 16], text_bytes: usize) -> RoutedNotification {
		let id = uuid::Uuid::from_bytes(node);
		RoutedNotification::new(
			id,
			Notification::new(
				id.into(),
				None,
				Action::Create,
				Value::None,
				Value::String("x".repeat(text_bytes)),
			),
		)
	}

	/// A notification weighs what its values hold, not a fixed slot: a large
	/// result weighs at least its bytes, and little more.
	#[test]
	fn a_notification_is_weighed_by_its_values() {
		let small = notification_bytes(&routed([1; 16], 1));
		let large = notification_bytes(&sized([1; 16], 100_000));
		assert!(small < 1_024, "a number weighs about the item itself: {small}");
		assert!((100_000..101_024).contains(&large), "a 100,000-byte string: {large}");
	}

	/// Past the bound a publishing commit waits until the queues drain to it,
	/// and nothing queued is dropped meanwhile.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_commit_waits_for_room_once_the_queues_pass_the_bound() {
		let a = [1; 16];
		let (inner, received) = holding(a);
		let one = notification_bytes(&routed(a, 0));
		let ordered = OrderedBroker::bounded(
			Arc::clone(&inner) as Arc<dyn MessageBroker>,
			Some(2 * one),
			CancellationToken::new(),
		);
		// Two notifications fill the queues to the bound: a commit still answers.
		ordered.enqueue(routed(a, 1));
		ordered.enqueue(routed(a, 2));
		assert_eq!(ordered.queued_bytes(), 2 * one);
		tokio::time::timeout(Duration::from_secs(5), ordered.wait_for_room())
			.await
			.expect("at the bound a commit does not wait");

		// A third passes it: the commit that queued it waits.
		ordered.enqueue(routed(a, 3));
		let waiting = {
			let ordered = Arc::clone(&ordered);
			tokio::spawn(async move { ordered.wait_for_room().await })
		};
		tokio::time::sleep(Duration::from_millis(100)).await;
		assert!(!waiting.is_finished(), "over the bound the commit waits");

		// One delivery brings the queues back to the bound, and the commit answers.
		inner.gate.add_permits(1);
		tokio::time::timeout(Duration::from_secs(5), waiting)
			.await
			.expect("the drain lets the commit answer")
			.expect("the wait ends");
		inner.gate.add_permits(2);
		for n in 1..=3i64 {
			let notification = tokio::time::timeout(Duration::from_secs(5), received.recv())
				.await
				.expect("delivered")
				.expect("the channel is open");
			assert_eq!(notification.result, Value::from_t(n), "in order, none dropped");
		}
		tokio::time::timeout(Duration::from_secs(5), async {
			while ordered.queued_bytes() != 0 {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("every delivery gives its bytes back");
	}

	/// A notification larger than the whole bound is queued all the same, and
	/// the commit that published it answers once it alone has been delivered.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_notification_larger_than_the_bound_passes_alone() {
		let (a, b) = ([1; 16], [2; 16]);
		let (inner, received) = holding(a);
		let ordered = OrderedBroker::bounded(
			Arc::clone(&inner) as Arc<dyn MessageBroker>,
			Some(1_024),
			CancellationToken::new(),
		);
		ordered.enqueue(sized(b, 100_000));
		tokio::time::timeout(Duration::from_secs(5), ordered.wait_for_room())
			.await
			.expect("the commit answers once its notification is delivered");
		let notification = received.try_recv().expect("delivered before the commit answered");
		assert_eq!(notification.result, Value::String("x".repeat(100_000)));
		assert_eq!(ordered.queued_bytes(), 0);
	}

	/// A commit waiting for room stops waiting when the datastore shuts down,
	/// and what it queued stays queued and is delivered.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_waiting_commit_ends_at_shutdown() {
		let a = [1; 16];
		let (inner, received) = holding(a);
		let shutdown = CancellationToken::new();
		let ordered = OrderedBroker::bounded(
			Arc::clone(&inner) as Arc<dyn MessageBroker>,
			Some(0),
			shutdown.clone(),
		);
		ordered.enqueue(routed(a, 1));
		let waiting = {
			let ordered = Arc::clone(&ordered);
			tokio::spawn(async move { ordered.wait_for_room().await })
		};
		tokio::time::sleep(Duration::from_millis(100)).await;
		assert!(!waiting.is_finished(), "over the bound the commit waits");
		shutdown.cancel();
		tokio::time::timeout(Duration::from_secs(5), waiting)
			.await
			.expect("shutdown ends the wait")
			.expect("the wait ends");
		inner.gate.add_permits(1);
		let notification = tokio::time::timeout(Duration::from_secs(5), received.recv())
			.await
			.expect("still delivered")
			.expect("the channel is open");
		assert_eq!(notification.result, Value::from_t(1i64));
	}

	/// A reader that does not read for the stall time (here, never) cannot hold
	/// a commit for ever: the commit goes on, the commits after it do not wait
	/// until the next delivery, and after it they wait again.
	#[tokio::test(start_paused = true)]
	async fn a_reader_that_stops_reading_holds_no_commit_past_the_stall() {
		let a = [1; 16];
		let (inner, _received) = holding(a);
		let ordered = OrderedBroker::bounded(
			Arc::clone(&inner) as Arc<dyn MessageBroker>,
			Some(0),
			CancellationToken::new(),
		);
		ordered.enqueue(routed(a, 1));
		ordered.enqueue(routed(a, 2));
		tokio::time::timeout(LIVE_QUERY_QUEUE_STALL * 3, ordered.wait_for_room())
			.await
			.expect("the stall ends the wait");
		tokio::time::timeout(Duration::from_millis(1), ordered.wait_for_room())
			.await
			.expect("while stalled a commit does not wait");

		// A delivery shows the reader reads again: commits over the bound wait.
		inner.gate.add_permits(1);
		tokio::time::timeout(LIVE_QUERY_QUEUE_STALL, async {
			while ordered.queued_bytes() == 2 * notification_bytes(&routed(a, 0)) {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("one delivered");
		let waiting = {
			let ordered = Arc::clone(&ordered);
			tokio::spawn(async move { ordered.wait_for_room().await })
		};
		tokio::time::sleep(LIVE_QUERY_QUEUE_STALL / 2).await;
		assert!(!waiting.is_finished(), "a delivery ends the stall");
		inner.gate.add_permits(1);
		tokio::time::timeout(LIVE_QUERY_QUEUE_STALL / 4, waiting)
			.await
			.expect("the drain lets the commit answer")
			.expect("the wait ends");
	}
}
