//! LYNX PATCH (t_4d87d8136c6f): every request runs on the datastore's Tokio
//! runtime.
//!
//! Published 4.0.1 runs a request inline in the future the caller awaits
//! (`engine.rs`, `InlineEngine`, which is upstream's `LocalEngine` renamed).
//! The core's executor creates Tokio timers and tasks while it runs (its commit
//! path spawns `flush_live_query_notifications`), so a caller polling that
//! future on an executor with no Tokio reactor (a UniFFI host polling on
//! Swift's executor, `futures::executor::block_on`) panics with "there is no
//! reactor running". 3.2.4 ran every request on a task its router spawned on
//! the runtime the datastore was opened on, so it never did.
//!
//! [`LocalEngine`] restores that placement. It captures the runtime current
//! when the engine is built (`serve`, which already spawns the session task
//! there) and runs each request as a task on it; the caller only awaits the
//! task's result, which needs no reactor. Dropping the caller's future aborts
//! the task, so a request is cancelled exactly as the inline engine cancels it
//! (at its next await point, a transaction it ran in abandoned by
//! `AbandonOnCancel`), only on the runtime rather than in the caller.
//! `shutdown` stays inline: it only waits on a channel, needs no reactor, and
//! must still answer while the runtime winds down.

use std::borrow::Cow;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use async_channel::Sender;
use surrealdb_engine_api::{
	DbExportConfig, EngineContext, EngineFuture, IsolationLevel, OpenedTransaction, ReadOnlyBegin,
	SurrealEngine,
};
use surrealdb_rpc::{QueryResult, QueryStreamItem, Token};
use surrealdb_types::{Array, Error, Notification, Object, Value, Variables};
use uuid::Uuid;

use crate::engine::InlineEngine;

/// A datastore this process owns, served through the SDK's engine interface,
/// with every request run on the runtime the engine was built on.
pub struct LocalEngine {
	inner: Arc<InlineEngine>,
	#[cfg(not(target_family = "wasm"))]
	runtime: tokio::runtime::Handle,
}

impl std::fmt::Debug for LocalEngine {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("LocalEngine").finish_non_exhaustive()
	}
}

/// Aborts the request's task when the caller stops waiting for it.
#[cfg(not(target_family = "wasm"))]
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

#[cfg(not(target_family = "wasm"))]
impl<T> Drop for AbortOnDrop<T> {
	fn drop(&mut self) {
		self.0.abort();
	}
}

impl LocalEngine {
	#[cfg(all(test, feature = "kv-mem"))]
	pub(crate) fn inline(&self) -> &InlineEngine {
		&self.inner
	}

	/// Wraps `inner`, binding it to the runtime current at this call.
	///
	/// # Panics
	///
	/// Outside a Tokio runtime, as `serve`'s own `tokio::spawn` does.
	pub(crate) fn new(inner: InlineEngine) -> Self {
		Self {
			inner: Arc::new(inner),
			#[cfg(not(target_family = "wasm"))]
			runtime: tokio::runtime::Handle::current(),
		}
	}

	/// Runs `request` against the inline engine as a task on the engine's
	/// runtime and waits for its result.
	#[cfg(not(target_family = "wasm"))]
	fn dispatch<T, F, Fut>(&self, request: F) -> EngineFuture<'_, T>
	where
		T: Send + 'static,
		F: FnOnce(Arc<InlineEngine>) -> Fut + Send + 'static,
		Fut: Future<Output = Result<T, Error>> + Send + 'static,
	{
		// Spawned on first poll, not here: like the inline engine, a request
		// future that is never awaited never runs.
		Box::pin(async move {
			let mut task = AbortOnDrop(self.runtime.spawn(request(Arc::clone(&self.inner))));
			match (&mut task.0).await {
				Ok(result) => result,
				// The inline engine would have panicked in the caller: keep that.
				Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
				Err(_) => Err(Error::internal(
					"the database runtime shut down before the request finished".to_string(),
				)),
			}
		})
	}

	/// Wasm has one executor and no reactor to miss: run inline.
	#[cfg(target_family = "wasm")]
	fn dispatch<T, F, Fut>(&self, request: F) -> EngineFuture<'_, T>
	where
		T: Send + 'static,
		F: FnOnce(Arc<InlineEngine>) -> Fut + Send + 'static,
		Fut: Future<Output = Result<T, Error>> + Send + 'static,
	{
		Box::pin(async move { request(Arc::clone(&self.inner)).await })
	}
}

impl SurrealEngine for LocalEngine {
	fn query(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> EngineFuture<'_, Vec<QueryResult>> {
		self.dispatch(move |e| async move { e.query(ctx, query, variables).await })
	}

	fn query_stream(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
		items: Sender<QueryStreamItem>,
	) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.query_stream(ctx, query, variables, items).await })
	}

	fn run(
		&self,
		ctx: EngineContext,
		name: String,
		version: Option<String>,
		args: Array,
	) -> EngineFuture<'_, Value> {
		self.dispatch(move |e| async move { e.run(ctx, name, version, args).await })
	}

	fn use_ns_db(
		&self,
		ctx: EngineContext,
		namespace: Option<String>,
		database: Option<String>,
	) -> EngineFuture<'_, (Option<String>, Option<String>)> {
		self.dispatch(move |e| async move { e.use_ns_db(ctx, namespace, database).await })
	}

	fn set(&self, ctx: EngineContext, key: String, value: Value) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.set(ctx, key, value).await })
	}

	fn unset(&self, ctx: EngineContext, key: String) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.unset(ctx, key).await })
	}

	fn signup(&self, ctx: EngineContext, credentials: Object) -> EngineFuture<'_, Token> {
		self.dispatch(move |e| async move { e.signup(ctx, credentials).await })
	}

	fn signin(&self, ctx: EngineContext, credentials: Object) -> EngineFuture<'_, Token> {
		self.dispatch(move |e| async move { e.signin(ctx, credentials).await })
	}

	fn authenticate(&self, ctx: EngineContext, token: Token) -> EngineFuture<'_, Token> {
		self.dispatch(move |e| async move { e.authenticate(ctx, token).await })
	}

	fn refresh(&self, ctx: EngineContext, token: Token) -> EngineFuture<'_, Token> {
		self.dispatch(move |e| async move { e.refresh(ctx, token).await })
	}

	fn revoke(&self, ctx: EngineContext, token: Token) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.revoke(ctx, token).await })
	}

	fn invalidate(&self, ctx: EngineContext) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.invalidate(ctx).await })
	}

	fn begin(
		&self,
		ctx: EngineContext,
		read_only: Option<ReadOnlyBegin>,
		isolation: Option<IsolationLevel>,
	) -> EngineFuture<'_, OpenedTransaction> {
		self.dispatch(move |e| async move { e.begin(ctx, read_only, isolation).await })
	}

	fn commit(&self, ctx: EngineContext, txn: Uuid) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.commit(ctx, txn).await })
	}

	fn rollback(&self, ctx: EngineContext, txn: Uuid) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.rollback(ctx, txn).await })
	}

	fn health(&self, ctx: EngineContext) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.health(ctx).await })
	}

	fn version(&self, ctx: EngineContext) -> EngineFuture<'_, String> {
		self.dispatch(move |e| async move { e.version(ctx).await })
	}

	fn shutdown(&self) -> EngineFuture<'_, ()> {
		self.inner.shutdown()
	}

	fn subscribe_live(
		&self,
		ctx: EngineContext,
		uuid: Uuid,
		notifications: Sender<Result<Notification, Error>>,
	) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.subscribe_live(ctx, uuid, notifications).await })
	}

	fn kill(&self, ctx: EngineContext, uuid: Uuid) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.kill(ctx, uuid).await })
	}

	fn export_file(
		&self,
		ctx: EngineContext,
		path: PathBuf,
		config: Option<DbExportConfig>,
	) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.export_file(ctx, path, config).await })
	}

	fn export_bytes(
		&self,
		ctx: EngineContext,
		bytes: Sender<Result<Vec<u8>, Error>>,
		config: Option<DbExportConfig>,
	) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.export_bytes(ctx, bytes, config).await })
	}

	fn import_file(&self, ctx: EngineContext, path: PathBuf) -> EngineFuture<'_, ()> {
		self.dispatch(move |e| async move { e.import_file(ctx, path).await })
	}
}
