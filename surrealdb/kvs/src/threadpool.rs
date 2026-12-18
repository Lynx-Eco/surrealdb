//! The shared KVS blocking threadpool used by embedded storage backends to
//! run synchronous storage work off the async runtime.
//!
//! The pool is process-global and built once, by the first call to
//! [`initialise`] or [`initialise_with`]; every later call, from any datastore
//! opened in the process, uses that pool as it is.

/// The fewest worker threads an embedding application may ask for through
/// [`initialise_with`] (the `kvs_threadpool_size` setting of a SurrealKV
/// datastore).
///
/// No task on the pool waits for another task on the pool, so no size
/// deadlocks. Every task on it holds its worker until it returns, though: a
/// `compact`, a sharded read-only `count`, a batched `get_many`, and the
/// storage engine's own writes and syncs of its commit log. With one worker, a
/// compaction would hold every commit behind it for as long as it runs. Two
/// leave a commit a worker beside one long task.
pub const MINIMUM_CONFIGURED: usize = 2;

/// The fewest worker threads `SURREAL_KVS_THREADPOOL_SIZE` may set.
#[cfg(not(target_family = "wasm"))]
const MINIMUM_OVERRIDE: usize = 4;

/// The environment variable an operator sets the pool's size with.
#[cfg(not(target_family = "wasm"))]
const SIZE_VARIABLE: &str = "SURREAL_KVS_THREADPOOL_SIZE";

/// Number of worker threads in the shared KVS blocking threadpool
/// (`surrealdb-threadpool`) used by the `kv-mem` and `kv-surrealkv`
/// storage backends to run synchronous storage work off the
/// tokio runtime, when the embedding application asks for no size.
///
/// Default: `num_cpus::get()` on hosts with at least 16 logical cores (one
/// worker per core), `16` on smaller hosts. Override with
/// `SURREAL_KVS_THREADPOOL_SIZE=<N>` (minimum `4`) to oversubscribe (more
/// concurrent blocking-IO slots, useful when many workers stall on disk
/// reads or fsyncs) or undersubscribe (cap blocking concurrency below
/// core count).
///
/// Workers are never pinned to cores; placement is left to the OS
/// scheduler.
///
/// **Minimum: 4.** Some kvs operations always run on this pool — read-only
/// `count` with sharded fan-out, `compact`, writable scans — and below ~4
/// workers their throughput collapses (sharded `COUNT(*)` becomes serial,
/// `compact` blocks all other always-pool work). Values below 4, non-numeric
/// values, and an empty string are reported via `tracing::warn!` and the
/// computed default is used instead.
#[cfg(not(target_family = "wasm"))]
pub static KVS_THREADPOOL_SIZE: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
	resolve_size(std::env::var(SIZE_VARIABLE).ok().as_deref(), None, num_cpus::get())
});

/// The worker count of the pool this module installed, or `None` when other
/// code had installed the global pool before the first call to
/// [`initialise_with`]. Set once, by that first call.
#[cfg(not(target_family = "wasm"))]
static BUILT: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();

/// The worker count for `env`, the text of `SURREAL_KVS_THREADPOOL_SIZE`
/// (`None` when it is not set), `requested`, the size the embedding
/// application asked for, on a host with `cores` logical cores.
///
/// A non-empty `env` decides alone: a number of at least 4 is the size, and
/// anything else is reported and the default used, whatever `requested` is.
/// Otherwise `requested` is the size, raised to [`MINIMUM_CONFIGURED`] with a
/// warning when it is below it. With neither, the size is the default: `cores`
/// with a floor of 16.
#[cfg(not(target_family = "wasm"))]
fn resolve_size(env: Option<&str>, requested: Option<usize>, cores: usize) -> usize {
	let default = cores.max(16);
	if let Some(s) = env.filter(|s| !s.is_empty()) {
		return match s.parse::<usize>() {
			Ok(n) if n >= MINIMUM_OVERRIDE => n,
			Ok(n) => {
				tracing::warn!(
					target: "surrealdb::kvs::threadpool",
					"{SIZE_VARIABLE}={n} is below the minimum of {MINIMUM_OVERRIDE}; using default",
				);
				default
			}
			Err(_) => {
				tracing::warn!(
					target: "surrealdb::kvs::threadpool",
					"{SIZE_VARIABLE}={s:?} is not a valid integer; using default",
				);
				default
			}
		};
	}
	match requested {
		Some(n) if n >= MINIMUM_CONFIGURED => n,
		Some(n) => {
			tracing::warn!(
				target: "surrealdb::kvs::threadpool",
				"A threadpool size of {n} is below the minimum of {MINIMUM_CONFIGURED}; using {MINIMUM_CONFIGURED}",
			);
			MINIMUM_CONFIGURED
		}
		None => default,
	}
}

/// Create the shared KVS blocking threadpool, at the size
/// [`KVS_THREADPOOL_SIZE`] gives, unless it exists.
///
/// The worker count is [`KVS_THREADPOOL_SIZE`]: one worker per logical core
/// on ≥16-core hosts, a floor of 16 unpinned workers on smaller ones (enough
/// slack to absorb short bursts of blocking I/O without occupying every
/// core), or the exact `SURREAL_KVS_THREADPOOL_SIZE` value when set. Worker
/// placement is left to the OS scheduler in every case.
pub fn initialise() {
	initialise_with(None);
}

/// Create the shared KVS blocking threadpool unless it exists, with
/// `requested` workers when the embedding application asks for a size, and
/// return the worker count of the pool in use.
///
/// The size is, in this order: `SURREAL_KVS_THREADPOOL_SIZE` when it is set
/// (an operator's setting wins over the application's); `requested`, raised
/// to [`MINIMUM_CONFIGURED`]; the default of [`KVS_THREADPOOL_SIZE`].
///
/// The pool is built by the first call in the process and kept for its life.
/// A later call builds nothing and returns the first call's answer, whatever
/// it requests: a second datastore opened with another size shares the pool
/// as it is, which is logged. `None` when other code had installed the global
/// pool before the first call; its size is then not known here. Always `None`
/// in the browser, where there is no pool.
pub fn initialise_with(requested: Option<usize>) -> Option<usize> {
	#[cfg(not(target_family = "wasm"))]
	{
		let mut built_here = false;
		let built = *BUILT.get_or_init(|| {
			built_here = true;
			let threads = match requested {
				None => *KVS_THREADPOOL_SIZE,
				Some(_) => resolve_size(
					std::env::var(SIZE_VARIABLE).ok().as_deref(),
					requested,
					num_cpus::get(),
				),
			};
			// Another component may have installed the global pool already, in
			// which case it is the one in use.
			affinitypool::Builder::new()
				.thread_name("surrealdb-threadpool")
				.worker_threads(threads)
				.build()
				.build_global()
				.ok()
				.map(|()| threads)
		});
		if !built_here
			&& let Some(n) = requested
			&& built != Some(n)
		{
			tracing::info!(
				target: "surrealdb::kvs::threadpool",
				"The shared threadpool is already built ({built:?} workers); the size of {n} asked for is not applied",
			);
		}
		built
	}
	#[cfg(target_family = "wasm")]
	{
		let _ = requested;
		None
	}
}

#[cfg(all(test, not(target_family = "wasm")))]
mod tests {
	use super::{MINIMUM_CONFIGURED, SIZE_VARIABLE, initialise_with, resolve_size};

	/// An embedding application's size applies when no operator set one, and
	/// is raised to the minimum; nothing set keeps the default of 16 or a
	/// worker a core.
	#[test]
	fn a_requested_size_applies_without_the_variable() {
		assert_eq!(resolve_size(None, None, 8), 16);
		assert_eq!(resolve_size(None, None, 32), 32);
		assert_eq!(resolve_size(Some(""), None, 8), 16);
		assert_eq!(resolve_size(None, Some(3), 8), 3);
		assert_eq!(resolve_size(Some(""), Some(64), 8), 64);
		assert_eq!(resolve_size(None, Some(1), 8), MINIMUM_CONFIGURED);
		assert_eq!(resolve_size(None, Some(0), 8), MINIMUM_CONFIGURED);
	}

	/// An operator's variable wins over the application's size, and a value
	/// the variable may not hold falls back to the default, as without a
	/// request.
	#[test]
	fn the_variable_wins_over_a_requested_size() {
		assert_eq!(resolve_size(Some("6"), Some(2), 8), 6);
		assert_eq!(resolve_size(Some("2"), Some(3), 8), 16);
		assert_eq!(resolve_size(Some("many"), Some(3), 8), 16);
		assert_eq!(resolve_size(Some("2"), None, 32), 32);
	}

	/// The pool is built once: the first call's size is the one in use, and a
	/// later call with another size changes nothing.
	#[test]
	fn the_pool_keeps_the_size_it_was_built_with() {
		let variable = std::env::var(SIZE_VARIABLE).ok();
		let expected = resolve_size(variable.as_deref(), Some(3), num_cpus::get());
		assert_eq!(initialise_with(Some(3)), Some(expected));
		assert_eq!(initialise_with(Some(7)), Some(expected));
		assert_eq!(initialise_with(None), Some(expected));
	}
}
