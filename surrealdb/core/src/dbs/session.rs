use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use surrealdb_datastore::values::session::NewPlannerStrategy;
use surrealdb_types::ToSql;
use uuid::Uuid;

use crate::dbs::DurableSession;
use crate::iam::{Auth, Level, Role};
use crate::types::{PublicValue, PublicVariables};
use crate::val::Value;

/// The whole result of an access method's `CONTEXT` clause.
///
/// Carries both representations of the same payload: the public form, which is
/// what the public `Session` API hands out and what serialises, and the
/// internal form, which is what a query context binds. Both are behind an
/// `Arc` and are converted once, at authentication time.
///
/// Storing the internal form is what makes cloning a `Session` a pointer copy
/// and removes the *conversion* from the query path: holding only the public
/// form would make [`Session::attached`] re-run `convert_public_value_to_internal`
/// over the whole payload — a deep traversal allocating a fresh map per object
/// and a fresh vector per array — on every query.
///
/// PERFORMANCE: the `Arc` removes the conversion and nothing else. Assembling
/// the `$session` object deep-clones the payload into it, and
/// [`Session::attached`] does so for every query of a session without an id,
/// whether or not the query mentions `$session.data`. A session with an id has
/// the assembled values kept while the session is unchanged, so a connection
/// pays it again only when its session changes. `Value::Object`/`Value::Array`
/// are inline (`VecMap`/`Vec`), so a large `CONTEXT` payload costs O(nodes)
/// allocations each time it is assembled.
///
/// Serialisation is defined on the public form, and equality on a digest of it
/// (see the [`PartialEq`] impl); the internal form and the digest are both
/// derived from the public form and are never independently set.
#[derive(Clone, Debug)]
pub struct SessionData {
	public: Arc<PublicValue>,
	internal: Arc<Value>,
	digest: PayloadDigest,
}

/// A collision-resistant summary of a `CONTEXT` payload, computed once when the
/// payload is built and compared in place of the payload itself.
type PayloadDigest = [u8; 32];

/// Digest `value` so that two payloads carrying the same content compare equal
/// regardless of the order a scan happened to return array elements in.
///
/// Array and set elements are digested individually and their digests sorted
/// before being folded in, so `['acme','globex']` and `['globex','acme']`
/// produce the same digest. Object keys are already canonically ordered by the
/// `BTreeMap` behind [`surrealdb_types::Object`]. Everything else is folded in
/// as its SQL rendering, which distinguishes types (`'1'` from `1`) and keeps
/// order where order is semantic — inside a record id key, say.
///
/// Sorting per-element digests rather than combining them commutatively is
/// deliberate: a commutative combiner (xor, wrapping add) has trivial
/// collisions, and this digest decides whether a LIVE subscription survives.
///
/// Two payloads that are `==` but rendered differently — `1` against `1.0`,
/// which [`surrealdb_types::Number`] compares equal across representations —
/// digest differently and so count as a change. That errs towards tearing a
/// subscription down, which is the safe direction.
fn payload_digest(value: &PublicValue) -> PayloadDigest {
	use sha2::{Digest, Sha256};

	fn fold_unordered<'a>(
		hasher: &mut sha2::Sha256,
		tag: u8,
		items: impl ExactSizeIterator<Item = &'a PublicValue>,
	) {
		hasher.update([tag]);
		hasher.update((items.len() as u64).to_be_bytes());
		let mut digests: Vec<PayloadDigest> = items.map(payload_digest).collect();
		digests.sort_unstable();
		for digest in digests {
			hasher.update(digest);
		}
	}

	let mut hasher = Sha256::new();
	match value {
		PublicValue::Array(items) => fold_unordered(&mut hasher, b'A', items.iter()),
		PublicValue::Set(items) => fold_unordered(&mut hasher, b'S', items.iter()),
		PublicValue::Object(fields) => {
			hasher.update([b'O']);
			hasher.update((fields.len() as u64).to_be_bytes());
			for (key, field) in fields.iter() {
				hasher.update((key.len() as u64).to_be_bytes());
				hasher.update(key.as_bytes());
				hasher.update(payload_digest(field));
			}
		}
		scalar @ (PublicValue::None
		| PublicValue::Null
		| PublicValue::Bool(_)
		| PublicValue::Number(_)
		| PublicValue::String(_)
		| PublicValue::Bytes(_)
		| PublicValue::Duration(_)
		| PublicValue::Datetime(_)
		| PublicValue::Date(_)
		| PublicValue::Time(_)
		| PublicValue::Timestamp(_)
		| PublicValue::Interval(_)
		| PublicValue::Uuid(_)
		| PublicValue::Geometry(_)
		| PublicValue::Table(_)
		| PublicValue::RecordId(_)
		| PublicValue::File(_)
		| PublicValue::Range(_)
		| PublicValue::Regex(_)) => {
			hasher.update([b'V']);
			let rendered = scalar.to_sql();
			hasher.update((rendered.len() as u64).to_be_bytes());
			hasher.update(rendered.as_bytes());
		}
	}
	hasher.finalize().into()
}

impl SessionData {
	/// Build the session data from the value a `CONTEXT` clause returned.
	pub fn new(value: PublicValue) -> Self {
		use crate::val::convert_public::convert_public_value_to_internal;
		let internal = Arc::new(convert_public_value_to_internal(value.clone()));
		let digest = payload_digest(&value);
		Self {
			public: Arc::new(value),
			internal,
			digest,
		}
	}

	/// The payload in its public form.
	pub fn public(&self) -> &PublicValue {
		&self.public
	}

	/// The payload in the internal form a query context binds.
	pub(crate) fn internal(&self) -> &Value {
		&self.internal
	}
}

/// Equality is "the same payload", not "the same `Value`".
///
/// The canonical `CONTEXT` clause is a scan — `SELECT VALUE org FROM grant
/// WHERE owner = $auth` — whose element order is not stable across index
/// selection, compaction or split ranges. A structural compare would therefore
/// report an *unchanged* grant set as changed whenever a rescan reordered it,
/// and the callers of this comparison treat a changed payload as a changed
/// principal: `AuthPrincipalSnapshot::differs_from` tears LIVE subscriptions
/// down, and the MCP handshake fingerprint rejects the request. An ordinary
/// refresh-token rotation would silently drop a subscriber's LIVE queries.
///
/// So equality is defined on `payload_digest`, which is order-insensitive for
/// arrays and sets — the shapes a grant list actually takes — and O(1) rather
/// than O(payload) per signin/signup/authenticate.
///
/// The cost of that choice, stated so it is not discovered later: a permission
/// that reads the payload *positionally* (`$session.data[0]`) cannot see a pure
/// reorder as a principal change. Payloads used as sets — every `IN`/`CONTAINS`
/// shape this feature is built for — are unaffected.
impl PartialEq for SessionData {
	fn eq(&self, other: &Self) -> bool {
		self.digest == other.digest
	}
}

impl Eq for SessionData {}

impl Serialize for SessionData {
	fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		self.public.serialize(serializer)
	}
}

impl<'de> Deserialize<'de> for SessionData {
	fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		Ok(Self::new(PublicValue::deserialize(deserializer)?))
	}
}

/// Per-session sequence state backing SQL `currval()` and `lastval()`.
///
/// Shared across clones of a connection's [`Session`] via `Arc` so values drawn
/// by `sequence::nextval` or set by `sequence::setval` in one statement are
/// visible to later statements on the same connection. Excluded from
/// serialisation and session equality.
///
/// `lastval` is the `currval` of the sequence `nextval` was last called on, as
/// in PostgreSQL: a `setval` of that sequence changes the value it answers, and
/// a `setval` alone never names the sequence it reads.
#[derive(Clone, Debug, Default)]
pub struct SequenceSession(Arc<parking_lot::Mutex<SequenceSessionInner>>);

#[derive(Debug, Default)]
struct SequenceSessionInner {
	by_sequence: HashMap<String, i64>,
	last_sequence: Option<String>,
}

impl SequenceSession {
	/// Record a value drawn by `sequence::nextval(seq)` in this session, making
	/// `seq` the sequence `lastval` reads.
	pub fn record_draw(&self, seq: &str, value: i64) {
		let mut inner = self.0.lock();
		inner.by_sequence.insert(seq.to_owned(), value);
		if inner.last_sequence.as_deref() != Some(seq) {
			inner.last_sequence = Some(seq.to_owned());
		}
	}

	/// Record a value set by `sequence::setval(seq, value, is_called)` in this
	/// session. It is `seq`'s `currval`, and `lastval` only while `seq` is the
	/// sequence `nextval` was last called on.
	pub fn record_setval(&self, seq: &str, value: i64) {
		self.0.lock().by_sequence.insert(seq.to_owned(), value);
	}

	/// Last value drawn or set for `seq` in this session.
	pub fn currval(&self, seq: &str) -> Option<i64> {
		self.0.lock().by_sequence.get(seq).copied()
	}

	/// The sequence `nextval` was last called on in this session.
	pub fn last_sequence(&self) -> Option<String> {
		self.0.lock().last_sequence.clone()
	}

	/// The `currval` of the sequence `nextval` was last called on in this
	/// session.
	pub fn lastval(&self) -> Option<i64> {
		let inner = self.0.lock();
		inner.last_sequence.as_ref().and_then(|seq| inner.by_sequence.get(seq)).copied()
	}

	/// Clear all per-session sequence state (used by `DISCARD ALL` / connection reset).
	pub fn reset(&self) {
		let mut inner = self.0.lock();
		inner.by_sequence.clear();
		inner.last_sequence = None;
	}
}

impl PartialEq for SequenceSession {
	fn eq(&self, _other: &Self) -> bool {
		true
	}
}

impl Eq for SequenceSession {}

/// `ON COMMIT` action for a session-scoped SQL temporary table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TempOnCommit {
	/// Preserve rows across transaction commits (default in PostgreSQL and MySQL).
	#[default]
	PreserveRows,
	/// Delete all rows of the temporary table at transaction commit.
	DeleteRows,
	/// Drop the temporary table at transaction commit.
	Drop,
}

/// One session-scoped temporary table owned by a connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TempTableEntry {
	/// Internal SurrealDB backing table name (`__sql_tmp_<session_hex>_<logical>`).
	pub physical_name: String,
	/// PostgreSQL `ON COMMIT` behaviour for this temporary table.
	pub on_commit: TempOnCommit,
}

#[derive(Debug, Default)]
struct TempTableState {
	prefix: Option<String>,
	tables: HashMap<String, TempTableEntry>,
}

/// Connection-scoped SQL temporary table registry.
///
/// SECURITY: Each connection lazily receives a unique random prefix (`__sql_tmp_<uuid>_`).
/// Backing tables carry the reserved `__sql_tmp_` prefix so no other session can directly read,
/// modify, or list them via `information_schema`, `pg_class`, or `SHOW TABLES`.
#[derive(Clone, Debug, Default)]
pub struct TempTableSession {
	inner: Arc<parking_lot::RwLock<TempTableState>>,
}

impl TempTableSession {
	/// Return this session's unique physical backing table prefix, creating one on first use.
	pub fn ensure_prefix(&self) -> String {
		{
			let guard = self.inner.read();
			if let Some(prefix) = &guard.prefix {
				return prefix.clone();
			}
		}
		let mut guard = self.inner.write();
		guard
			.prefix
			.get_or_insert_with(|| format!("__sql_tmp_{}_", Uuid::now_v7().simple()))
			.clone()
	}

	/// Return this session's unique physical backing table prefix if any temporary table has been
	/// created on this session.
	pub fn prefix_if_initialized(&self) -> Option<String> {
		self.inner.read().prefix.clone()
	}

	/// Whether this session currently owns no temporary tables.
	pub fn is_empty(&self) -> bool {
		self.inner.read().tables.is_empty()
	}

	/// Look up a temporary table by its logical name.
	pub fn get(&self, logical: &str) -> Option<TempTableEntry> {
		self.inner.read().tables.get(logical).cloned()
	}

	/// Register or replace a temporary table owned by this session.
	pub fn register(&self, logical: String, physical_name: String, on_commit: TempOnCommit) {
		self.inner.write().tables.insert(
			logical,
			TempTableEntry {
				physical_name,
				on_commit,
			},
		);
	}

	/// Remove a temporary table by its logical name.
	pub fn unregister(&self, logical: &str) -> Option<TempTableEntry> {
		self.inner.write().tables.remove(logical)
	}

	/// Rename a logical temporary table while preserving its physical backing table.
	pub fn rename(&self, old_logical: &str, new_logical: String) {
		let mut guard = self.inner.write();
		if let Some(entry) = guard.tables.remove(old_logical) {
			guard.tables.insert(new_logical, entry);
		}
	}

	/// Snapshot all currently registered temporary tables (for transactional rollback/savepoints).
	pub fn snapshot(&self) -> HashMap<String, TempTableEntry> {
		self.inner.read().tables.clone()
	}

	/// Restore the registered temporary tables from a prior [`Self::snapshot`].
	pub fn restore(&self, snap: HashMap<String, TempTableEntry>) {
		self.inner.write().tables = snap;
	}

	/// Return all `(logical_name, entry)` pairs currently owned by this session.
	pub fn all_entries(&self) -> Vec<(String, TempTableEntry)> {
		self.inner.read().tables.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
	}

	/// Remove and return all `(logical_name, entry)` pairs owned by this session.
	pub fn take_all(&self) -> Vec<(String, TempTableEntry)> {
		self.inner.write().tables.drain().collect()
	}
}

impl PartialEq for TempTableSession {
	fn eq(&self, _other: &Self) -> bool {
		true
	}
}

impl Eq for TempTableSession {}

/// Caller-supplied session input for one WebSocket connection or one HTTP/RPC request.
///
/// **Lifetime:** shared by many queries on that connection or request.
/// **Source of truth:** JWT/basic auth, RPC headers, `USE` namespace/database, variables.
///
/// At the start of work, [`crate::kvs::Datastore::setup_options`] derives the stack-local
/// [`crate::dbs::Options`] frame; [`crate::ctx::Context::attach_session`] copies tenant identity
/// and realtime capability into ambient [`crate::ctx::Context`].
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Session {
	/// The current session [`Auth`] information
	pub au: Arc<Auth>,
	/// Whether realtime queries are supported
	pub rt: bool,
	/// The current connection IP address
	pub ip: Option<String>,
	/// The current connection origin
	pub or: Option<String>,
	/// The current session ID
	pub id: Option<Uuid>,
	/// The currently selected namespace
	pub ns: Option<String>,
	/// The currently selected database
	pub db: Option<String>,
	/// The current access method
	pub ac: Option<String>,
	/// The current authentication token
	pub tk: Option<PublicValue>,
	/// The current record authentication data
	pub rd: Option<PublicValue>,
	/// The whole result of the access method's `CONTEXT` clause, computed
	/// once at authentication time and read back as `$session.data`.
	///
	/// Server-computed: nothing a client sends populates it. `session` is in
	/// [`surrealdb_cnf::PROTECTED_PARAM_NAMES`], so `LET`, `UNSET`, `db.set`,
	/// the RPC `set`/`unset` methods and a request's own parameters all refuse
	/// to bind the name.
	///
	/// SECURITY: every route that binds a user-chosen parameter name refuses a
	/// protected one as well: a `FOR` variable, a closure parameter and a
	/// user-defined function argument all reject `$session`, `$auth`, `$access`
	/// and `$token`, the way `LET` does (GHSA-ffvm-mqh3-7986). No query can
	/// therefore shadow `$session` for a body it controls, so a permission
	/// predicate that reads `$session.data` reads the authenticated value, as
	/// one reading `$auth` does.
	pub data: Option<SessionData>,
	/// The current expiration time of the session
	pub exp: Option<i64>,
	/// The variables set
	pub variables: PublicVariables,
	/// When true, EXPLAIN ANALYZE output omits elapsed durations, making
	/// output deterministic for testing.
	pub redact_volatile_explain_attrs: bool,
	/// Connection-scoped sequence state (`currval` / `lastval`).
	#[serde(skip)]
	pub sequences: SequenceSession,
	/// Connection-scoped SQL temporary tables (PostgreSQL `TEMP` / MySQL `TEMPORARY`).
	#[serde(skip)]
	pub temp_tables: TempTableSession,
}

/// Completes one level of signin or signup credentials, which name it under
/// `upper` or `lower`, with `value`: a missing level is set to `value`, and a
/// level that names something else under either alias is refused with
/// `Err(level)`. Both aliases are checked, because an access method's
/// `SIGNIN` and `SIGNUP` clauses can read either one. `None` leaves the
/// credentials as they are.
pub fn complete_credential(
	vars: &mut PublicVariables,
	upper: &str,
	lower: &str,
	value: Option<&str>,
	level: &'static str,
) -> std::result::Result<(), &'static str> {
	let Some(value) = value else {
		return Ok(());
	};
	let given = [vars.get(upper), vars.get(lower)];
	if given.iter().all(Option::is_none) {
		vars.insert(upper, value.to_owned());
		return Ok(());
	}
	let matches = |given: &Option<&PublicValue>| match given {
		None => true,
		Some(PublicValue::String(given)) => given.as_str() == value,
		Some(_) => false,
	};
	if given.iter().all(matches) {
		Ok(())
	} else {
		Err(level)
	}
}

/// How many sessions' assembled values [`SESSION_VALUES`] holds.
const SESSION_VALUE_SLOTS: usize = 4096;

/// The values assembled for recently seen sessions, one slot per session id
/// modulo the slot count: a session whose slot another has taken is assembled
/// again. A slot is valid for a session only while [`ValuesKey::matches`], so
/// a change to any field the values derive from is never answered stale.
static SESSION_VALUES: std::sync::LazyLock<SessionValues> = std::sync::LazyLock::new(|| {
	SessionValues(
		(0..SESSION_VALUE_SLOTS)
			.map(|_| parking_lot::Mutex::new(None))
			.collect::<Vec<_>>()
			.into_boxed_slice(),
	)
});

struct SessionValues(Box<[parking_lot::Mutex<Option<Arc<CachedValues>>>]>);

struct CachedValues {
	key: ValuesKey,
	attached: Attached,
}

/// What a session contributes to a query's context: its values
/// ([`Session::attached`]) and the session information read from its `$session`
/// value, which is the last of them.
#[derive(Clone)]
pub(crate) struct Attached {
	pub(crate) values: Arc<[(&'static str, Arc<Value>)]>,
	pub(crate) info: Arc<crate::exec::context::SessionInfo>,
}

impl Attached {
	fn of(values: Arc<[(&'static str, Arc<Value>)]>) -> Self {
		let session = values
			.iter()
			.find(|(name, _)| *name == "session")
			.map(|(_, value)| value)
			.expect("a session's values hold its `$session` value");
		let info = crate::dbs::executor::session_info_of(session);
		Self {
			values,
			info,
		}
	}

	/// The `$session` value the information was read from.
	pub(crate) fn session_value(&self) -> &Arc<Value> {
		&self.values.iter().find(|(name, _)| *name == "session").expect("held").1
	}
}

/// How many nodes a token or record-auth value may hold for the session's
/// values to be kept in [`SESSION_VALUES`].
const SMALL_VALUE_NODES: usize = 256;

/// Whether `value` holds at most [`SMALL_VALUE_NODES`] nodes.
fn is_small(value: &PublicValue) -> bool {
	fn walk(value: &PublicValue, budget: &mut usize) -> bool {
		if *budget == 0 {
			return false;
		}
		*budget -= 1;
		match value {
			PublicValue::Array(items) => items.iter().all(|item| walk(item, budget)),
			PublicValue::Set(items) => items.iter().all(|item| walk(item, budget)),
			PublicValue::Object(fields) => fields.iter().all(|(_, field)| walk(field, budget)),
			PublicValue::None
			| PublicValue::Null
			| PublicValue::Bool(_)
			| PublicValue::Number(_)
			| PublicValue::String(_)
			| PublicValue::Bytes(_)
			| PublicValue::Duration(_)
			| PublicValue::Datetime(_)
			| PublicValue::Uuid(_)
			| PublicValue::Geometry(_)
			| PublicValue::Table(_)
			| PublicValue::RecordId(_)
			| PublicValue::File(_)
			| PublicValue::Range(_)
			| PublicValue::Regex(_)
			| PublicValue::Date(_)
			| PublicValue::Time(_)
			| PublicValue::Timestamp(_)
			| PublicValue::Interval(_) => true,
		}
	}
	let mut budget = SMALL_VALUE_NODES;
	walk(value, &mut budget)
}

/// The fields of a [`Session`] that [`Session::attached`] derives its answer from.
struct ValuesKey {
	ac: Option<String>,
	exp: Option<i64>,
	db: Option<String>,
	id: Option<Uuid>,
	ip: Option<String>,
	ns: Option<String>,
	or: Option<String>,
	rd: Option<PublicValue>,
	tk: Option<PublicValue>,
}

impl ValuesKey {
	fn of(session: &Session) -> Self {
		Self {
			ac: session.ac.clone(),
			exp: session.exp,
			db: session.db.clone(),
			id: session.id,
			ip: session.ip.clone(),
			ns: session.ns.clone(),
			or: session.or.clone(),
			rd: session.rd.clone(),
			tk: session.tk.clone(),
		}
	}

	fn matches(&self, session: &Session) -> bool {
		self.id == session.id
			&& self.exp == session.exp
			&& self.ns == session.ns
			&& self.db == session.db
			&& self.ac == session.ac
			&& self.ip == session.ip
			&& self.or == session.or
			&& self.rd == session.rd
			&& self.tk == session.tk
	}
}

impl Session {
	/// Set the selected namespace for the session
	pub fn with_ns(mut self, ns: &str) -> Session {
		self.ns = Some(ns.to_owned());
		self
	}

	/// Set the selected database for the session
	pub fn with_db(mut self, db: &str) -> Session {
		self.db = Some(db.to_owned());
		self
	}

	/// Set the selected access method for the session
	pub fn with_ac(mut self, ac: &str) -> Session {
		self.ac = Some(ac.to_owned());
		self
	}

	// Set the realtime functionality of the session
	pub fn with_rt(mut self, rt: bool) -> Session {
		self.rt = rt;
		self
	}

	/// Retrieves the selected namespace
	pub(crate) fn ns(&self) -> Option<Arc<str>> {
		self.ns.as_deref().map(Into::into)
	}

	/// Retrieves the selected database
	pub(crate) fn db(&self) -> Option<Arc<str>> {
		self.db.as_deref().map(Into::into)
	}

	/// Checks if live queries are allowed
	pub(crate) fn live(&self) -> bool {
		self.rt
	}

	/// Checks if the session has expired
	///
	/// Public because the expiry rule has to be applied identically wherever a
	/// session is accepted, including the embedded engine outside this crate.
	/// Reimplementing it against the public `exp` field is what lets the two
	/// drift.
	///
	/// Only `exp` decides. A session established with a token already has its
	/// `exp` bound by the token's own (see [`crate::iam::verify::token`]); the
	/// token claims in `tk` are not consulted here, because a session signed
	/// in with credentials outlives the token issued alongside it.
	pub fn expired(&self) -> bool {
		match self.exp {
			Some(exp) => Utc::now().timestamp() > exp,
			// It is currently possible to have sessions without expiration.
			None => false,
		}
	}

	/// The ambient parameters this session contributes to a query's context.
	#[cfg(test)]
	pub(crate) fn values(&self) -> Arc<[(&'static str, Arc<Value>)]> {
		self.attached().values
	}

	/// The ambient parameters this session contributes to a query's context, with the session
	/// information read from its `$session` value.
	///
	/// The values are `Arc<Value>` rather than `Value` because
	/// [`crate::ctx::Context::add_values`] stores `Arc<Value>`: handing it one
	/// already built saves re-wrapping every entry on every query.
	///
	/// A session with an id and no `CONTEXT` payload ([`Self::values_are_cacheable`])
	/// is answered from [`SESSION_VALUES`] while none of the fields the values
	/// derive from has changed, so a connection's requests share one assembled
	/// set and its information rather than each building and dropping them. Any
	/// other session is assembled and read on every call.
	pub(crate) fn attached(&self) -> Attached {
		let Some(id) = self.id.filter(|_| self.values_are_cacheable()) else {
			return Attached::of(self.assemble_values());
		};
		let slot = &SESSION_VALUES.0[(id.as_u128() as usize) % SESSION_VALUE_SLOTS];
		if let Some(cached) = slot.lock().as_ref()
			&& cached.key.matches(self)
		{
			return cached.attached.clone();
		}
		let attached = Attached::of(self.assemble_values());
		let cached = Arc::new(CachedValues {
			key: ValuesKey::of(self),
			attached: attached.clone(),
		});
		*slot.lock() = Some(cached);
		attached
	}

	/// Whether the values of this session may be kept in [`SESSION_VALUES`]: it
	/// carries no `CONTEXT` payload, whose size is not bounded and whose
	/// equality ignores the order of an array's elements, and its token and
	/// record-auth data are small. A slot then holds a bounded amount.
	fn values_are_cacheable(&self) -> bool {
		self.data.is_none()
			&& self.rd.as_ref().is_none_or(is_small)
			&& self.tk.as_ref().is_none_or(is_small)
	}

	/// Assemble the values [`Self::values`] answers.
	///
	/// The `Arc` wraps the *assembled* object, which is rebuilt here, so a
	/// `CONTEXT` payload is deep-cloned into it each time this runs. See the
	/// PERFORMANCE note on [`SessionData`].
	fn assemble_values(&self) -> Arc<[(&'static str, Arc<Value>)]> {
		use crate::val::convert_public::convert_public_value_to_internal;

		let access = self.ac.as_deref().map(Value::from).unwrap_or(Value::None);
		let auth = self.rd.clone().map(convert_public_value_to_internal).unwrap_or(Value::None);
		let token = self.tk.clone().map(convert_public_value_to_internal).unwrap_or(Value::None);
		let session = Value::from(map! {
			"ac" => access.clone(),
			"exp" => self.exp.map(Value::from).unwrap_or(Value::None),
			"db" => self.db.as_deref().map(Value::from).unwrap_or(Value::None),
			"id" => self.id.map(Value::from).unwrap_or(Value::None),
			"ip" => self.ip.as_deref().map(Value::from).unwrap_or(Value::None),
			"ns" => self.ns.as_deref().map(Value::from).unwrap_or(Value::None),
			"or" => self.or.as_deref().map(Value::from).unwrap_or(Value::None),
			"rd" => auth.clone(),
			"tk" => token.clone(),
			// Present only when the access method defined a `CONTEXT` clause,
			// so the `$session` object a session without one sees is exactly
			// what it saw before the clause existed.
			"data", if let Some(v) = self.data.as_ref() => v.internal().clone(),
		});

		Arc::new([
			("access", Arc::new(access)),
			("auth", Arc::new(auth)),
			("token", Arc::new(token)),
			("session", Arc::new(session)),
		])
	}

	/// Create a system session for a given level and role
	pub fn for_level(level: Level, role: Role) -> Session {
		// Create a new session
		let mut sess = Session::default();
		// Set the session details
		match level {
			Level::Root => {
				sess.au = Arc::new(Auth::for_root(role));
			}
			Level::Namespace(ns) => {
				sess.au = Arc::new(Auth::for_ns(role, &ns));
				sess.ns = Some(ns);
			}
			Level::Database(ns, db) => {
				sess.au = Arc::new(Auth::for_db(role, &ns, &db));
				sess.ns = Some(ns);
				sess.db = Some(db);
			}
			Level::No | Level::Record(..) => {}
		}
		sess
	}

	/// Create a record user session for a given NS and DB
	pub fn for_record(ns: &str, db: &str, ac: &str, rid: PublicValue) -> Session {
		Session {
			ac: Some(ac.to_owned()),
			au: Arc::new(Auth::for_record(rid.to_sql(), ns, db, ac)),
			rt: false,
			ip: None,
			or: None,
			id: None,
			ns: Some(ns.to_owned()),
			db: Some(db.to_owned()),
			tk: None,
			rd: Some(rid),
			data: None,
			exp: None,
			variables: Default::default(),
			redact_volatile_explain_attrs: false,
			sequences: SequenceSession::default(),
			temp_tables: TempTableSession::default(),
		}
	}

	/// Create a system session for the root level with Owner role
	pub fn owner() -> Session {
		Session::for_level(Level::Root, Role::Owner)
	}

	/// Create a system session for the root level with Editor role
	pub fn editor() -> Session {
		Session::for_level(Level::Root, Role::Editor)
	}

	/// Create a system session for the root level with Viewer role
	pub fn viewer() -> Session {
		Session::for_level(Level::Root, Role::Viewer)
	}
}

/// The identity a session is acting as, captured so a change can be detected.
///
/// SECURITY: LIVE queries capture the session's auth principal at registration
/// time. When an auth-lifecycle operation changes the principal on the same
/// connection, those captured snapshots would continue to dispatch
/// notifications under the prior context, bypassing the access controls that
/// should now apply (GHSA-2xrp-m9c6-75rj). Callers snapshot the principal
/// before the operation and tear LIVE subscriptions down when it changes.
/// Token refresh against the same identity leaves the principal unchanged and
/// preserves the subscriptions.
///
/// Lives here rather than beside any one caller because every transport that
/// accepts an auth-lifecycle operation has to apply the same rule; a second
/// copy of "what counts as a change" is what lets two transports drift apart.
#[derive(Clone, Debug)]
pub struct AuthPrincipalSnapshot {
	id: String,
	level: Level,
	data: Option<SessionData>,
}

impl AuthPrincipalSnapshot {
	/// Capture the principal `session` is currently acting as.
	pub fn capture(session: &Session) -> Self {
		Self {
			id: session.au.id().to_string(),
			level: session.au.level().clone(),
			data: session.data.clone(),
		}
	}

	/// Whether `session` is now acting as a different principal.
	///
	/// The `CONTEXT` payload counts as part of the principal. Permissions read
	/// it as `$session.data`, and a LIVE subscription evaluates them against
	/// the session snapshot frozen at registration — so if a re-authentication
	/// recomputes a *different* payload (a grant revoked in the table, seen on
	/// the next refresh-token rotation), subscriptions registered under the old
	/// one would keep dispatching under it indefinitely, since refresh tokens
	/// rotate without bound. Treating a changed payload as a changed principal
	/// tears those down, which is the same rule GHSA-2xrp-m9c6-75rj applied to
	/// the auth principal itself. An unchanged payload compares equal and
	/// preserves the subscriptions, so an ordinary refresh is unaffected.
	///
	/// "Unchanged" here means [`SessionData`]'s own equality, which is
	/// order-insensitive for arrays and sets: a rescan that returns the same
	/// grants in a different order is not a change, and must not cost the
	/// subscriber their LIVE queries. See the note on [`SessionData`]'s
	/// [`PartialEq`] impl for what that trades away.
	pub fn differs_from(&self, session: &Session) -> bool {
		session.au.id() != self.id || session.au.level() != &self.level || session.data != self.data
	}
}

/// Capture the durable form of `session`, expiring at `expires_at`
/// (milliseconds since the UNIX epoch).
///
/// A free function rather than a constructor on [`DurableSession`]: the stored
/// shape belongs to the keyspace, one layer down, and knows nothing about the
/// public value types a live session carries.
pub(crate) fn durable_session(session: &Session, expires_at: u64) -> DurableSession {
	use crate::val::convert_public::convert_public_value_to_internal;
	DurableSession {
		expires_at,
		au: (*session.au).clone(),
		rt: session.rt,
		ip: session.ip.clone(),
		or: session.or.clone(),
		id: session.id,
		ns: session.ns.clone(),
		db: session.db.clone(),
		ac: session.ac.clone(),
		tk: session.tk.clone().map(convert_public_value_to_internal),
		rd: session.rd.clone().map(convert_public_value_to_internal),
		data: session.data.as_ref().map(|d| d.internal().clone()),
		exp: session.exp,
		variables: session
			.variables
			.clone()
			.into_iter()
			.map(|(k, v)| (k, convert_public_value_to_internal(v)))
			.collect(),
		// The stored layout keeps a planner-strategy slot for nodes on earlier
		// releases; nothing selects a planner, so it is always the default.
		new_planner_strategy: NewPlannerStrategy::default(),
		redact_volatile_explain_attrs: session.redact_volatile_explain_attrs,
	}
}

/// A durable RPC session exactly as storage holds it.
///
/// It is the guard every conditional write on a stored session names:
/// [`Datastore::replace_rpc_session`](crate::kvs::Datastore::replace_rpc_session)
/// and [`Datastore::refresh_rpc_session`](crate::kvs::Datastore::refresh_rpc_session)
/// write only while the stored copy is still this value, so a change another
/// node committed since it was read is never overwritten unseen.
#[derive(Clone, Debug)]
pub struct StoredRpcSession(DurableSession);

impl StoredRpcSession {
	pub(crate) fn new(durable: DurableSession) -> Self {
		Self(durable)
	}

	pub(crate) fn durable(&self) -> &DurableSession {
		&self.0
	}

	/// When the stored copy expires, in milliseconds since the UNIX epoch.
	pub fn expires_at(&self) -> u64 {
		self.0.expires_at
	}
}

/// Restore the in-memory session `durable` was captured from.
///
/// See [`durable_session`] for why this is not a method.
pub(crate) fn restore_session(durable: DurableSession) -> Result<Session> {
	use crate::val::convert_value_to_public_value;
	Ok(Session {
		au: Arc::new(durable.au),
		rt: durable.rt,
		ip: durable.ip,
		or: durable.or,
		id: durable.id,
		ns: durable.ns,
		db: durable.db,
		ac: durable.ac,
		tk: durable.tk.map(convert_value_to_public_value).transpose()?,
		rd: durable.rd.map(convert_value_to_public_value).transpose()?,
		data: durable.data.map(convert_value_to_public_value).transpose()?.map(SessionData::new),
		exp: durable.exp,
		variables: durable
			.variables
			.into_iter()
			.map(|(k, v)| Ok((k.into_string(), convert_value_to_public_value(v)?)))
			.collect::<Result<PublicVariables>>()?,
		redact_volatile_explain_attrs: durable.redact_volatile_explain_attrs,
		sequences: SequenceSession::default(),
		temp_tables: TempTableSession::default(),
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn json_round_trip_preserves_auth_and_context() {
		// A root-Owner session with selected ns/db and an expiry — the shape
		// a persisting `RpcProtocol` writes to durable storage and restores.
		let original = Session {
			id: Some(Uuid::from_u128(1)),
			exp: Some(1_700_000_000),
			..Session::owner().with_ns("app").with_db("app")
		};

		let json = serde_json::to_string(&original).expect("serialize");
		let restored: Session = serde_json::from_str(&json).expect("deserialize");

		// The whole struct round-trips, including the `Arc<Auth>` that the
		// `arc_auth` helper serializes as its inner `Auth`.
		assert_eq!(original, restored);
		assert!(restored.au.is_root());
		assert_eq!(restored.ns.as_deref(), Some("app"));
		assert_eq!(restored.db.as_deref(), Some("app"));
	}

	/// A record-access session carrying every convertible field — auth
	/// principal, token and record-auth values, and session variables with
	/// non-JSON types (record ids, datetimes, decimals, nested objects) —
	/// survives the Session -> DurableSession -> revision bytes -> Session
	/// journey unchanged.
	#[test]
	fn durable_session_round_trip_preserves_all_fields() {
		use std::collections::BTreeMap;

		use surrealdb_types::{Number, Value as PV};

		let mut variables = PublicVariables::default();
		variables.insert("str", PV::String("hello".to_owned()));
		variables.insert("dec", PV::Number(Number::Decimal("1.5".parse().unwrap())));
		variables.insert("rid", PV::RecordId(surrealdb_types::RecordId::new("person", "tobie")));
		variables.insert("dt", PV::Datetime(surrealdb_types::Datetime::now()));
		variables.insert(
			"obj",
			PV::Object(surrealdb_types::Object::from(BTreeMap::from([("nested", PV::Bool(true))]))),
		);

		let original = Session {
			rt: true,
			ip: Some("10.0.0.1".to_owned()),
			or: Some("example.com".to_owned()),
			id: Some(Uuid::from_u128(7)),
			exp: Some(1_700_000_000),
			tk: Some(PV::Object(surrealdb_types::Object::from(BTreeMap::from([(
				"iss",
				PV::String("surrealdb".to_owned()),
			)])))),
			rd: Some(PV::RecordId(surrealdb_types::RecordId::new("person", "tobie"))),
			data: Some(SessionData::new(PV::Object(surrealdb_types::Object::from(
				BTreeMap::from([(
					"orgs",
					PV::Array(surrealdb_types::Array::from(vec![
						PV::String("acme".to_owned()),
						PV::String("globex".to_owned()),
					])),
				)]),
			)))),
			variables,
			redact_volatile_explain_attrs: true,
			..Session::for_record(
				"app",
				"app",
				"account",
				PublicValue::RecordId(surrealdb_types::RecordId::new("person", "tobie")),
			)
		};

		let durable = durable_session(&original, 123_456_789);
		assert_eq!(durable.expires_at, 123_456_789);

		// The stored form must survive the actual KV encoding.
		let bytes = revision::to_vec(&durable).expect("revision encode");
		let decoded: DurableSession = revision::from_slice(&bytes).expect("revision decode");
		assert_eq!(durable, decoded);

		let restored = restore_session(decoded).expect("convert back");
		assert_eq!(original, restored);
	}

	/// A session's information is read from its `$session` value once, kept
	/// with its values, and answered for every request of the session while
	/// the values stand; a change to the session answers fresh information.
	#[test]
	fn a_sessions_information_is_read_once_with_its_values() {
		let mut session = Session::owner().with_ns("ns").with_db("db");
		session.id = Some(Uuid::from_u128(0x5e55));
		let first = session.attached();
		let again = session.attached();
		assert!(Arc::ptr_eq(&first.info, &again.info), "the information is kept");
		assert!(Arc::ptr_eq(first.session_value(), again.session_value()));
		let read = crate::dbs::executor::session_info_of(first.session_value());
		assert_eq!(format!("{:?}", first.info), format!("{read:?}"));
		assert!(format!("{:?}", first.info.db).contains("\"db\""), "{:?}", first.info.db);

		let moved = session.with_db("other");
		let changed = moved.attached();
		assert!(!Arc::ptr_eq(&first.info, &changed.info));
		assert!(format!("{:?}", changed.info.db).contains("other"), "{:?}", changed.info.db);
	}

	/// The `$session` object a session without a `CONTEXT` clause sees is
	/// exactly what it saw before the clause existed — the `data` key appears
	/// only once one is populated. That is what makes the feature free for
	/// every deployment that does not use it.
	#[test]
	fn session_values_only_carry_data_when_a_context_clause_populated_it() {
		use surrealdb_types::Value as PV;

		fn session_keys(session: &Session) -> Vec<String> {
			let values = session.values();
			let (_, session_value) =
				values.iter().find(|(k, _)| *k == "session").expect("a `session` entry");
			let Value::Object(obj) = session_value.as_ref() else {
				panic!("expected an object, got {session_value:?}");
			};
			let mut keys: Vec<String> = obj.keys().map(|k| k.as_str().to_owned()).collect();
			keys.sort();
			keys
		}

		let mut session = Session::for_record(
			"app",
			"app",
			"account",
			PublicValue::RecordId(surrealdb_types::RecordId::new("person", "tobie")),
		);
		assert_eq!(
			session_keys(&session),
			vec!["ac", "db", "exp", "id", "ip", "ns", "or", "rd", "tk"]
		);

		session.data = Some(SessionData::new(PV::String("payload".to_owned())));
		assert_eq!(
			session_keys(&session),
			vec!["ac", "data", "db", "exp", "id", "ip", "ns", "or", "rd", "tk"]
		);

		let values = session.values();
		let (_, session_value) = values.iter().find(|(k, _)| *k == "session").unwrap();
		let Value::Object(obj) = session_value.as_ref() else {
			panic!("expected an object")
		};
		assert_eq!(obj.get("data"), Some(&Value::from("payload")));
	}

	/// A rescan that returns the same grants in a different order is not a
	/// change of principal. `SELECT VALUE org FROM grant WHERE owner = $auth`
	/// has no guaranteed element order, so a structural compare would tear
	/// down a subscriber's LIVE queries on an ordinary refresh-token rotation.
	#[test]
	fn a_reordered_payload_is_the_same_payload() {
		use surrealdb_types::{Array, Object, Value as PV};

		fn array(items: &[&str]) -> PV {
			PV::Array(Array::from(
				items.iter().map(|s| PV::String((*s).to_owned())).collect::<Vec<_>>(),
			))
		}

		// Top level.
		assert_eq!(
			SessionData::new(array(&["acme", "globex"])),
			SessionData::new(array(&["globex", "acme"]))
		);

		// Nested under an object key, which is where a `CONTEXT` clause
		// returning several lists puts them.
		let nested = |orgs: PV| {
			let mut obj = Object::default();
			obj.insert("orgs", orgs);
			SessionData::new(PV::Object(obj))
		};
		assert_eq!(nested(array(&["acme", "globex"])), nested(array(&["globex", "acme"])));

		// Content changes are still changes.
		assert_ne!(
			SessionData::new(array(&["acme", "globex"])),
			SessionData::new(array(&["acme", "initech"]))
		);
		assert_ne!(SessionData::new(array(&["acme"])), SessionData::new(array(&["acme", "acme"])));
		assert_ne!(
			SessionData::new(array(&["acme"])),
			SessionData::new(PV::String("acme".to_owned()))
		);

		// A string is not the array containing it, and types are not conflated.
		assert_ne!(
			SessionData::new(PV::String("1".to_owned())),
			SessionData::new(PV::Number(surrealdb_types::Number::Int(1)))
		);
	}

	/// A changed `CONTEXT` payload counts as a changed principal, so LIVE
	/// subscriptions registered under a revoked grant are torn down rather than
	/// left dispatching under it. An unchanged payload preserves them.
	#[test]
	fn auth_principal_snapshot_tracks_the_context_payload() {
		use surrealdb_types::Value as PV;

		let mut session = Session::for_record(
			"app",
			"app",
			"account",
			PublicValue::RecordId(surrealdb_types::RecordId::new("person", "tobie")),
		);
		session.data = Some(SessionData::new(PV::String("acme".to_owned())));
		let snapshot = AuthPrincipalSnapshot::capture(&session);
		assert!(!snapshot.differs_from(&session));

		// Re-authenticating to the same identity with the same payload keeps
		// the subscriptions.
		session.data = Some(SessionData::new(PV::String("acme".to_owned())));
		assert!(!snapshot.differs_from(&session));

		// A revoked grant does not.
		session.data = Some(SessionData::new(PV::String("globex".to_owned())));
		assert!(snapshot.differs_from(&session));

		session.data = None;
		assert!(snapshot.differs_from(&session));
	}

	/// What `$session`, `$auth`, `$access` and `$token` read as for `session`.
	fn read(session: &Session) -> Vec<(&'static str, Value)> {
		session.values().iter().map(|(name, value)| (*name, (**value).clone())).collect()
	}

	#[test]
	fn cached_values_equal_assembled_values() {
		let session = Session {
			id: Some(Uuid::from_u128(0xC0FFEE)),
			..Session::owner().with_ns("app").with_db("app")
		};
		let first = read(&session);
		assert_eq!(first, read(&session), "a repeat is answered the same");
		let assembled: Vec<_> =
			session.assemble_values().iter().map(|(n, v)| (*n, (**v).clone())).collect();
		assert_eq!(first, assembled);
	}

	#[test]
	fn cached_values_follow_every_field_of_the_session() {
		let id = Uuid::from_u128(0xBEEF);
		let mut session = Session {
			id: Some(id),
			..Session::owner().with_ns("a").with_db("b")
		};
		let mut seen = vec![read(&session)];
		let step = |session: &Session, seen: &mut Vec<Vec<(&'static str, Value)>>| {
			let now = read(session);
			let fresh: Vec<_> =
				session.assemble_values().iter().map(|(n, v)| (*n, (**v).clone())).collect();
			assert_eq!(now, fresh, "a change to the session is never answered stale");
			assert!(!seen.contains(&now), "the change is visible");
			seen.push(now);
		};
		// USE
		session.ns = Some("other".to_owned());
		step(&session, &mut seen);
		session.db = Some("other".to_owned());
		step(&session, &mut seen);
		// signin / authenticate
		session.ac = Some("account".to_owned());
		step(&session, &mut seen);
		session.rd = Some(PublicValue::from_t("user:1".to_owned()));
		step(&session, &mut seen);
		session.tk = Some(PublicValue::from_t("token".to_owned()));
		step(&session, &mut seen);
		session.exp = Some(1_700_000_000);
		step(&session, &mut seen);
		session.ip = Some("127.0.0.1".to_owned());
		step(&session, &mut seen);
		session.or = Some("origin".to_owned());
		step(&session, &mut seen);
		// invalidate
		session.rd = None;
		session.tk = None;
		session.ac = None;
		step(&session, &mut seen);
	}

	#[test]
	fn a_session_that_takes_another_ones_slot_is_not_answered_its_values() {
		let one = Session {
			id: Some(Uuid::from_u128(7)),
			..Session::owner().with_ns("one").with_db("one")
		};
		// The same slot, a different session.
		let two = Session {
			id: Some(Uuid::from_u128(7 + SESSION_VALUE_SLOTS as u128)),
			..Session::owner().with_ns("two").with_db("two")
		};
		let (a, b) = (read(&one), read(&two));
		assert_ne!(a, b);
		assert_eq!(a, read(&one));
		assert_eq!(b, read(&two));
	}

	#[test]
	fn a_session_with_a_context_payload_is_assembled_every_time() {
		let payload = |items: &[&str]| {
			SessionData::new(PublicValue::Array(
				items.iter().map(|item| PublicValue::from_t((*item).to_owned())).collect(),
			))
		};
		let mut session = Session {
			id: Some(Uuid::from_u128(0xDA7A)),
			data: Some(payload(&["acme", "globex"])),
			..Session::owner()
		};
		assert!(!session.values_are_cacheable());
		let data = |session: &Session| match read(session)
			.into_iter()
			.find(|(name, _)| *name == "session")
		{
			Some((_, Value::Object(object))) => object.get("data").cloned(),
			other => panic!("`$session` is an object, not {other:?}"),
		};
		let first = data(&session);
		// The same elements in another order are one payload to `SessionData`, but
		// a positional read of `$session.data` sees the new order.
		session.data = Some(payload(&["globex", "acme"]));
		assert_ne!(first, data(&session));
	}

	#[test]
	fn a_large_token_is_not_kept() {
		let mut session = Session {
			id: Some(Uuid::from_u128(0xB16)),
			..Session::owner()
		};
		assert!(session.values_are_cacheable());
		session.tk = Some(PublicValue::Array(
			(0..SMALL_VALUE_NODES).map(|n| PublicValue::from_t(n as i64)).collect(),
		));
		assert!(!session.values_are_cacheable());
	}
}
