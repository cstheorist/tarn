# Tarn: a distributed MySQL on Tarantool

Tarn is a MySQL-protocol SQL server whose storage is a set of Tarantool
shards. Every SQL table is an ordinary Tarantool space, so the same rows that
SQL clients read and write can be read directly as Key/Value by any Tarantool
client (`box.space['db.t'].index.primary:get{...}`). SQL transactions are
**strictly serializable** across shards by default; the commit protocol is specified in
TLA+ and model-checked with TLC, and the routing, coordinator-decision,
MySQL wire-codec and MessagePack code is verified in Verus.

This document describes the architecture, the protocol and its verification,
the test suites, the benchmarks on this machine and the known limitations.
The [README](../README.md) and [getting started](getting-started.md) cover building and running.

An explicit `COMMENT 'tarn:lazy'` on a non-unique index opts eligible
nonlocking autocommit lookups into eventual index propagation. They fetch
and recheck current base rows, but may miss recent matches. Explicit
transactions keep the strong path. `SET SESSION tarn_lazy_consistency='strong'`
also selects ordinary SQL execution without rebuilding an annotated index;
the default `eventual` policy preserves the explicit schema opt-in.
[Lazy secondary indexes](lazy-indexes.md)
specifies capture, delivery, session catch-up, bootstrap and topology rules.

Gateway resource lifetimes and scaling bounds are documented in
[Gateway resource limits](gateway-resources.md).

## 1. Architecture

```
 MySQL clients (mysql CLI, sysbench, JDBC, PyMySQL, ...)       Tarantool / KV clients
        │  MySQL protocol                                        │ IPROTO (get/select)
 ┌──────▼─────────────────────────────┐                          │
 │ tarn-server (any number, stateless)│                          │
 │  tarn-mysql   wire protocol        │                          │
 │  tarn-sql     parse/plan/execute,  │                          │
 │               transactions, 2PC    │                          │
 │  tarn-iproto  pipelined IPROTO     │                          │
 └──────┬──────────────┬──────────────┘                          │
        │ IPROTO (TCP or Unix socket), streams                   │
 ┌──────▼──────┐ ┌─────▼───────┐                                 │
 │ shard 1     │ │ shard 2     │  ...   ◄────────────────────────┘
 │ leader +    │ │ leader +    │   each shard: 1 or more Tarantool 3.9 instances,
 │ replicas    │ │ replicas    │   synchronous replication + Raft leader election,
 │ (lua/tarn)  │ │ (lua/tarn)  │   memtx (RAM) or vinyl (disk) tables, MVCC
 └─────────────┘ └─────────────┘
```

| Component | What it does |
|---|---|
| `crates/tarn-server` | The binary: cluster config, tokio runtime, accept loop, glues the MySQL protocol to SQL sessions. |
| `crates/tarn-mysql` | Server side of the MySQL protocol: HandshakeV10, `mysql_native_password` (auth switch from `caching_sha2_password`), text and binary result sets, prepared statements (`COM_STMT_*`, long data), `CLIENT_DEPRECATE_EOF`. All length-encoded integers/strings and packet framing go through the Verus-verified codec. |
| `crates/tarn-sql` | Parsing (sqlparser, MySQL dialect), literal normalization and a shared plan cache, planning (access-path selection, joins, aggregation), execution, sessions, the transaction coordinator, DDL, catalog cache, AUTO_INCREMENT. |
| `crates/tarn-iproto` | Async pipelined Tarantool client: many requests in flight per connection (matched by sync id), coalesced writes, zero-copy decoding, streams (interactive transactions), MP_DECIMAL. |
| `crates/tarn-verified` | Verus-verified code: shard routing, coordinator decision/recovery logic, global index maintenance, MySQL wire codec, the MessagePack codec and the lock checks of the native procedures. Compiled into the server and the native module (proof code is erased). |
| `lua/tarn.lua` | Storage-node module: system spaces, lock table, the participant side of the commit protocol, lock-aware reads, recovery fiber, DDL, counters. |
| `crates/tarn-storage` | Native procedures: a Tarantool C module the storage nodes load, which serves the most frequent reads, writes and commits without running Lua (§1.5). Their MessagePack goes through the Verus-verified codec, their lock checks through the Verus-verified counts of a copy of the lock index. |
| `tla/` | TLA+ specification `TarnCommit.tla`, model configurations, TLC results. |

Optional [cardinality hints](operations.md#optional-cardinality-statistics)
can reorder eligible two-table integer-equality inner joins. A bounded,
explicit ANALYZE samples index prefixes; schema/expiry generations invalidate
plans. Estimates affect physical order only: predicates, read sets, OCC and
buffered-write overlays retain their existing contracts. SQL column layout
and metadata are preserved through the physical permutation.

### 1.1 Data layout and routing

* Table `db.t` is the Tarantool space `"db.t"` with one field per column (same
  order and names) followed by a `bucket_id` field. Index 0 (`primary`) is the
  primary key, secondary indexes follow, and a non-unique `bucket_id` index is
  last: the layout vshard and crud expect. `ALTER TABLE` keeps every stored
  row as it is, so columns it adds get fields after `bucket_id` and the
  fields of dropped columns stay, renamed `_dropped_<n>` (§2.10); readers
  should go by field names.
* Rows are placed by a shard key (default: the primary key; `PARTITION BY
  KEY(cols)` chooses others). `bucket_id = crc32c(key) % count + 1` using
  vshard's `mpcrc32` definition (Tarantool's `digest.crc32`, strings hashed as
  raw bytes, other values as their msgpack encoding). A case-insensitive
  text column is hashed by its weight string (§1.3), so `'a'` and `'A'` land
  on the same shard.
* A row's bucket never changes; which shard owns a bucket does. The shards
  keep the map (`_tarn_buckets`: the buckets each one owns or is moving).
  The first SQL server on a new cluster makes it, with `count` buckets
  (`bucket_count`, 30,000 by default; a cluster made by a version from
  before the map keeps the count its rows were stored with, 3,000), and
  gives each shard an equal contiguous range; buckets then move between
  shards online (§2.12). SQL servers route by a copy of the map, and every
  request names the buckets it was routed by, so a shard refuses one that
  has moved and the server reads the map again.
* A case-insensitive text column that is part of an index has a second
  field after `bucket_id`, `_weight_<n>` (varbinary), holding its weight
  string; its indexes are built on that field (§1.3).
* A unique key that contains the shard key is enforced by its index on one
  shard. One that does not has a *global index* as well (§1.4).
* The table definitions live in `_tarn_catalog` on every shard; SQL servers
  cache them and reload on a catalog version bump.

Direct reads: a Tarantool client computes the bucket from the key (or simply
asks each shard) and does `space.index.primary:get{key}`. The `kvbench`
example does exactly that with the same Verus-verified routing code (and
the layout of a new cluster: after a move, a client finds the bucket's
shard in `tarn_buckets()`). A
case-insensitive key is looked up (and hashed) by its weight string, which
`SELECT WEIGHT_STRING(...)` returns (without trailing spaces).

### 1.2 Request paths

**Autocommit point read** (e.g. `SELECT c FROM t WHERE id = ?`): one IPROTO
call to the owning shard's leader, `tarn_select` with a lock check. The scan
and the check run without yielding, so they observe one state; if a prepared
cross-shard transaction holds a W lock on the row, the read waits until it is
applied (this is what makes autocommit reads strictly serializable, see §2.3).
On a memtx table the SQL server calls the shard's native procedure
`tarn_storage.ts_select` instead, which serves the read itself when there is
nothing to wait for and hands it back to `tarn_select` otherwise (§1.5).

**Counts** (`SELECT COUNT(*) FROM t WHERE <index range> [AND <simple
conditions>]`): each shard the range touches counts it with `tarn_count`,
which takes the same scan as `tarn_select` (and the same lock check or
stream) but evaluates the remaining conditions on the stored tuples and
returns one number; the SQL server sums them. An equality prefix without
further conditions is counted by the index (`index:count`, which MVCC
tracks as a read of the range). Inside a transaction the shards leave out
the stored versions of the rows it has written, and the SQL server adds
those of its buffered rows that match; the counted ranges are recorded for
validation exactly as reading the rows would record them.

**Typed scans and partial aggregates** (#135). An ungrouped range scan can
compute integer-column `SUM`, `MIN` and `MAX`, mixed with independent
`COUNT(*)`/`COUNT(column)`, in `tarn_reduce`. It reuses the count path's
snapshot, full-range lock/DDL checks and routing guards. NULLs are ignored;
empty/all-NULL inputs return NULL for SUM/MIN/MAX. Signed and unsigned
64-bit sums use exact integer arithmetic, then guarded decimal arithmetic
at storage and an integer string partial merged into Rust's i128 sum.
The guard refuses a fold before decimal precision can be lost. No partial
from any shard is usable when one fold is incomplete. Stored versions of
buffered writes are excluded before aggregation; Rust adds qualifying own
rows. Every scanned range remains recorded for validation.
Multi-shard READ COMMITTED statements first retain ordinary paging. Small
scans acquire no new validation or conflicts; when paging needs the existing
validated statement snapshot, that snapshot's transaction may reduce.
Partials do not introduce independently captured views that fracture an
aggregate which ordinary paging would have validated.

Plain column projections over a range scan, without aggregation, ordering,
DISTINCT or LIMIT, use `tarn_select_projected` when they omit at least one
column and retain at most 256 columns. A reduction has at most 256 aggregate
slots. The ordinary checked SELECT captures one bounded page first;
storage then filters its immutable tuples and returns only needed columns
(including predicate, primary and index key columns). Page positions and
read coverage describe the original page even when no row qualifies. The
boundary tuple contains only key columns. ALTER defaults and physical field
positions are carried in descriptors, as in COUNT. The existing scan's
page/heap bounds still apply; this is not a whole-query memory bound.

Both paths require every WHERE conjunct to be an exact supported COUNT
predicate: integer comparisons/IN, byte string comparisons/IN, and NULL
tests, with index-covered conditions omitted where exact. Joins,
DISTINCT aggregates, GROUP BY, aggregate expressions, DECIMAL/float sums
and extrema, boolean sums/extrema, and collation-sensitive comparisons or
extrema keep the ordinary executor. An absent optional procedure permits
complete read-only fallback; malformed or other errored responses fail.
The existing COUNT and ordered-page algorithms remain in use. Numeric
predicates ignore the connection's fallback text collation; text predicates
still require byte comparison. These extensions are opt in with
`query_pushdown: true`; the default `false` keeps ordinary execution.
The [matched RF3 study](../bench/PUSHDOWN.md#expanded-release-results)
finds wide-row gains and narrow-row regressions, so measure the actual
workload before enabling them.

Result metadata is derived from the SQL expression in both paths. Extrema
can return NULL even when the source column cannot; an exact SUM widens
the argument's decimal precision by 22 digits, up to 65, and returns a
signed decimal. COUNT returns a nonnullable integer. The qualified grouped
shapes distinguish aggregate-item descriptors at preparation from temporary
field descriptors at execution, including empty results. The wire contract
suite retains typed values, descriptor fields, errors and diagnostics;
ordinary SQL uses MariaDB 10.11 as its reference, while the explicit MYSQL
key profile uses its pinned MySQL reference.

**Autocommit single-shard DML** (`UPDATE ... WHERE pk = ?`, single-shard
`INSERT`, `DELETE ... WHERE pk = ?`): one call to `tarn_autocommit`, which runs
one local Tarantool transaction (lock check + apply + commit). On a memtx
table the SQL server calls the shard's native procedure
`tarn_storage.ts_autocommit` first, which does the writes itself when there
is nothing to wait for or refuse, and otherwise hands them, unwritten, to
`tarn_autocommit` (§1.5).

**Transactions** (`BEGIN ... COMMIT`, or statements that touch several shards):

* *Execution.* Reads go to each shard inside an IPROTO stream; the first read
  on a shard starts the stream's transaction inside the same call (no separate
  BEGIN round trip), and memtx MVCC tracks every read (points and gaps).
  Writes are buffered in the SQL server; a statement's writes are visible to
  the transaction's own later reads (read-your-writes overlay). Nothing
  reaches the shards before COMMIT.
* *Commit, single shard:* `tarn_commit_local` in the stream validates the
  read set against W locks of prepared cross-shard transactions, applies the
  buffered writes (with lock checks) and commits; MVCC aborts the transaction
  if anything it read was overwritten. When it wrote only memtx tables
  without lazy capture, the
  SQL server calls the shard's native procedure
  `tarn_storage.ts_commit_local` first, in the stream, which commits it
  itself when there is nothing to wait for or refuse, and otherwise hands
  it back to `tarn_commit_local`, its stream's transaction as it was
  (§1.5). Existing replicated streams hand back before effects for Lua's
  final quorum prefix and validation of the original read set.
* *Commit, read-only (one or several shards):* each participant validates in
  its stream that no read was overwritten and nothing read is W-locked
  (`tarn_validate`; see §2.4 for how "not overwritten" is enforced). The SQL
  server calls the shard's native procedure `tarn_storage.ts_validate`
  first, which validates when nothing would make `tarn_validate` refuse or
  do more on RF1. Existing replicated streams hand back unchanged for Lua's
  separate final quorum prefix, followed by original read-set validation
  (§1.5).
* *Commit, read-write across shards:* a "parallel commit" two-phase commit.
  PREPARE runs on every participant in parallel and, in one local
  transaction, validates the reads, takes durable R/W locks (W locks carry the
  new tuple as an intent), and on the decision shard writes a STAGING record.
  The SQL server selects that shard once, by CRC-32C of the transaction ID
  modulo the number of active writing participants, ordered by durable
  shard ID. This spreads records for a common writer set independently of
  gateway configuration order. If none is active, it retains a writing
  candidate and the existing leaving-shard check refuses its PREPARE.
  Participants persist the selected ID; recovery never recomputes it after
  a membership change. The membership and table/bucket fences still apply.
  The transaction is committed exactly when the record is STAGING and every
  participant is prepared, so the decision needs no extra round trip. APPLY
  then moves the intents into the plain spaces and releases the locks; the
  decision shard's APPLY also records COMMITTED in the same local
  transaction. The client is acknowledged after every APPLY succeeded (or,
  with `--ack-on-prepare`, right after the PREPAREs; see §2.7). An APPLY that
  keeps failing (shard down) is retried a few times and then left to
  recovery: the commit is acknowledged anyway, as with ack-on-prepare.
* *Recovery:* any storage node's recovery fiber (and any SQL server) can
  resolve a transaction whose coordinator vanished: fence the record (no
  record yet → ABORTED, refusing a late PREPARE), fence participants that
  never prepared with tombstones, then decide from the durable state and
  apply or abort everywhere. Recovery may race a slow-but-alive coordinator.
  Transactions it cannot resolve while a shard is down do not hold up the
  others: each pass continues where the previous one stopped, and a
  transaction or shard that failed waits before it is tried again (§2.6).
* *Record lifecycle:* PREPAREs of transactions older than `max_txn_age`
  (120 s) are refused, and protocol records are garbage-collected only after
  that horizon, under the rules of §2.6 that keep "no record" meaningful for
  recovery.

**Pages.** A storage read returns at most 4096 rows, or rows of 4 MiB,
per call (`scan_page_rows`, `scan_page_bytes` of `lua/tarn.lua`) with the
position of its last row, and the SQL server continues after it, applying
a single-table WHERE to each page as it arrives (issue #77). Every row of
a reply is held in the storage node's Lua heap until the reply is sent:
without pages, a scan of millions of rows took that heap to Tarantool's
Lua memory limit, where an allocation that failed outside a protected call
killed the node. A read that finds less than a reserve of that heap free
(1/16 of the limit, at least 16 MiB) fails with 1041 instead; counts
(`tarn_count`) return no rows. A fiber checks the heap every 100 ms and
runs a full collection when less than that reserve is free (at most once a
second): LuaJIT starts a cycle only when the heap reaches twice what the
last one left, so a heap of garbage near the limit otherwise stays there,
and every call fails with "not enough memory" until something collects it
(issue #73). Inside a transaction the pages are reads of
its stream (one MVCC view), and the whole range is recorded once for
validation. An autocommit read that needs more than one page runs as an
implicit read-only transaction, as one that needs several shards does. A
READ COMMITTED SELECT that needs more than one page reads in a read-only
serializable transaction overlaid with its transaction's writes (§2.9).

**Ordered pages or a longer prefix.** When a single-table `SELECT ...
ORDER BY ... LIMIT n` could read either a range with a longer equality
prefix (read whole, then sorted) or a range of an index that follows
`ORDER BY` (paged until `n` + `OFFSET` rows qualify), the SQL server asks
the shard both prefixes route to for their row counts first
(`tarn_estimate`, issue #81) and pages when `want * n_ordered / n_prefix <
n_prefix`. Memtx counts both in its indexes. Vinyl, whose counts scan,
measures what paging would read instead (issue #93): it reads the ordered
range's first page (`4 * want` rows, in the page's direction): with
`want` rows of the prefix in it, paging reads that page; else it
extrapolates from
their share of the page, then counts the prefix only up to that cost. When
the page holds no row of the prefix it takes the index size for the
ordered range and counts the prefix only up to where the answer is
certain. No scan goes past one page. Both ways assume that the rows of the
prefix are what the paged read filters on: a selective condition outside
the prefix's index makes paging read more than estimated. The counts
are no reads of the transaction: WHERE filters either path, so they change
how many rows are read, never which rows qualify.

**Merged ordered pages.** An ordered `LIMIT` over an index whose equality
prefix does not fix the shard key (`WHERE state = ? ORDER BY created_at
LIMIT n` on a table sharded by `tenant_id`) pages the range on every shard
at once (issue #86): each shard's first page is `n` + `OFFSET` rows in
index order, and the SQL server merges the pages by index key, then
primary key (the order of ties within each shard's index). It takes the
next row only while every shard either has rows left in its page, has no
more, or has already read past that row (WHERE rejected the rest of its
page); otherwise it asks just those shards for their next page,
concurrently. Each shard's pages are what a single-shard page is: in a
serializable transaction, reads of its stream recorded up to the last row
that shard returned (rows returned but not used stay recorded, which only
widens a conflict); under READ COMMITTED, a shard whose page ran out reads
its range again from the start with a larger limit, so every shard's rows
are one committed state of its range. The planner prefers such an index
only when no equality in `WHERE` fixes the shard key, so it never displaces
a range on one shard; locking reads (`FOR UPDATE`) still read and sort.
The pager retains the same bucket map and shard set across rounds: refills
use the original bucket ownership, and reads outside transaction streams
keep that map's epoch and membership checks. A move or join therefore
refuses an outdated read instead of mixing pages from different maps.

**Co-located join reads.** A join whose tables have identical native shard
key types and collations, primary keys beginning with those shard keys, and
ordinary join equalities proving the same bound root key can use one
`tarn_select_join` request. Each descriptor reads a constant primary prefix
or derives primary prefixes from the native key fields of one earlier alias.
The shard returns complete per-alias candidate rowsets and the prefixes it
actually probed, including misses. Rust applies the original access keys,
INNER/LEFT padding, residual predicates and final SQL processing. Native CI
weight fields are copied directly; DECIMAL/float probes and representation
coercions retain the existing executor.

Autocommit and READ COMMITTED reads share one read-confirmed native
transaction and one `checked_read` lock-history interval across all aliases.
The final check covers the union of all probed table prefixes and DDL
claims; a conflict or incomplete history restarts the whole group. A DDL
generation check also discards scans that overlap a hold transition or
fence-cache rebuild, even after the hold was released. Stale caches are
refreshed before retrying within the same lock-wait deadline. Serializable
streams retain their existing MVCC transaction and record each returned
point/range with its root bucket for commit validation. The bucket is checked before and after the RPC. This refines
`SnapshotRead` over the union of its abstract keys; the grouped-table and
shared-snapshot witnesses are described in [verification](verification.md).

The optimization requires at most 16 aliases, one earlier PK parent per
prefix, and no buffered writes to the participating tables. Locking reads
and unsupported paths use the ordinary executor. All slots share
`scan_page_rows` and `scan_page_bytes` limits (4096 rows and 4 MiB by
default), with at most 4096 generated prefixes and key metadata charged to
the byte budget. An exhausted budget discards the entire grouped result
and falls back; it never produces a truncated join. A small eligible
autocommit read therefore needs one lock-checked RPC and no coordinator
validation call. Transactional writes keep the established overlay path.

Conflicts surface as MySQL error 1213 (`ER_LOCK_DEADLOCK`, SQLSTATE 40001),
which clients already treat as "retry the transaction". Autocommit statements
are retried transparently (up to 20 times with backoff). A shard leader
change (the request reached a demoted node, which answers ER_READONLY) and a
connection lost during a read are reported the same way: nothing was
written. A connection lost while a commit or an autocommit write was in
flight is different: the write may or may not have happened, so Tarn reports
error 1180 with SQLSTATE 40003 ("statement completion unknown") and never
re-sends the request.

### 1.3 Collations

The [bounded MYSQL key profile](key-semantics.md) explicitly admits
`utf8mb4_0900_bin` with NO PAD and stored UTF-8 byte keys. It refuses
the legacy families and aliases below before effects; selecting it never
reinterprets stored keys. LEGACY remains the named default. Exact decimal
comparison and scale-normalized index probes do not use binary floats;
the routing core, stored scale and protocol actions are unchanged.

Text compares under its column's collation (issue #13): `utf8mb4_bin`, or
MariaDB's `utf8mb4_general_ci` and `utf8mb4_unicode_ci` and their NO PAD
variants, reproduced from MariaDB 10.11's own weight tables
(`crates/tarn-sql/src/collation_data.rs`, generated from `WEIGHT_STRING()`
by `scripts/gen_collations.py`: 1,108 general_ci code points whose weight is
not the code point itself, 12,060 unicode_ci code points with listed
weights, the rest computed). Other collation names map to the closest of
these ([SQL compatibility](sql-compatibility.md#collations)). Under a
`_ci` collation a string's *key* is its weight string, big-endian, without
trailing space weights under PAD SPACE: two strings are equal exactly when
their keys are, and order as their keys do.

**Where the storage needs the collation.** Equality decides three things
below the SQL layer: which values a unique index refuses, which keys a lock
names (the lock index, row locks and read sets compare msgpack-encoded index
keys), and which shard a shard-key value routes to. So a case-insensitive
column that is part of an index gets a *weight field*, `_weight_<n>`: a
varbinary field after `bucket_id` that holds the column's key, written with
every row (`TableDef::encode_tuple`, and the update operations of the
autocommit fast path). The column's indexes are built on that field, the
shard key hashes it, and every index key the SQL servers send -- lookups,
ranges, read sets, row locks, the identities of rows in the write buffer --
holds it (`TableDef::index_key`). Byte order on keys is the collation's
order, so `'a'` and `'A'` are one key in every index, lock and route by
construction, and the commit protocol, the lock index and the storage module
needed no change. `tests/sql/txntest.py` races two cross-shard transactions
that insert case variants of one key, at both isolation levels: one commits,
the other fails with 1062 or 1213.

**Why not Tarantool's ICU collations.** An index part can carry an ICU
collation (`unicode_ci`), which would keep the stored layout and let direct
readers find `'ALICE'` by `'alice'`. Routing is what rules it out: equal
strings must hash alike, so the bucket would have to be computed from a
canonical form of everything ICU considers equal. ICU's primary sort keys
change between ICU versions, so bucket ids (stored in every tuple) and the
values a unique index refuses would depend on the ICU library of whichever
machine computed them, and no fixed normalization captures ICU's equality
exactly (expansions, ignorable characters, Hiragana equal to Katakana, ...).
The SQL servers would also need ICU to sort, group and deduplicate in the
indexes' order, and the lock index a canonical form of its keys. A
collation defined by a fixed table, as MySQL's are (a collation's weights
never change; new behaviour gets a new collation name), keeps placement and
uniqueness stable, and matches MariaDB exactly instead of approximately.

**The cost.** A weight field roughly doubles the stored size of an indexed
case-insensitive column, and a direct reader looks such a key up by its
weight string. Adding an index on an existing case-insensitive column that
has no weight field yet would mean rewriting every row, which `ALTER TABLE`
does not do (§2.10), so it is refused (1235), and so is changing the
collation of an indexed column (its index order would change). A column
that the same statement adds gets its weight field at once: older rows end
before both fields.

**In the SQL layer.** The binder derives every text expression's collation
with MySQL's coercibility rules (an explicit `COLLATE` wins over a column,
a column over a literal; between two columns a `_bin` collation wins and
two other different ones are error 1267; a binary string wins over a text
one of the same coercibility only: `X'61' = 'A'` compares bytes, but a
case-insensitive column compared with `X'41'` converts it to text) and
stores it in each comparison
(`=`, `IN`, `BETWEEN`, `LIKE`, `CASE`, `NULLIF`, `GREATEST`, `LEAST`,
`LOCATE`). `ORDER BY` items become collation keys (`Expr::Key`); `GROUP BY`
items, `DISTINCT` columns and aggregates record their collation, and `UNION`
takes it from the branches' result metadata. The planner uses an index for
a predicate only if the index orders by the predicate's collation -- or, for
an equality, if the index is case-insensitive and the comparison binary:
the index then finds a superset, which the statement's filter narrows.
Literals take `collation_connection` (from the client's handshake or `SET
NAMES`). A text query's literals are its plan's parameters
(`normalize.rs`): a hexadecimal literal (`X'4142'`, as PyMySQL sends bytes)
or a string with the `_binary` introducer is a binary one, typed and
compared as a binary string, and `N'ab'` or a UTF-8 introducer a text one.
Plans are cached per connection collation and per kind of each parameter,
which types the expressions it appears in: `SELECT 1` and `SELECT 'abc'`
share a template but not a plan.

### 1.4 Global unique indexes

A unique key that does not contain the shard key (issue #14), such as
`UNIQUE (tenant_id, handle)` next to `PRIMARY KEY (id)`, cannot be enforced
by one shard: two rows with one value may live on different shards. Such a
key gets a global index, a hidden space `_tarn_uix_<table space id>_<index
id>` on every shard, created, truncated and dropped with the table. It holds
one entry per row whose key has no NULL part: the key's columns (as the
table's indexes hold them, so a case-insensitive column by its weight
string), then the row's primary key. The entry's primary key is the unique
key, and entries are sharded by it.

The SQL servers write the entries as ordinary buffered writes in the same
transaction as the rows (`Session::stage`): an insert adds the row's entry,
a delete removes it, an update that changes the key does both, and an update
that leaves it alone touches nothing (`tarn_verified::uix::index_delta`,
§3). The commit protocol then does the rest. An insert of an entry whose key
is held fails like any duplicate primary key (1062, under the unique key's
name), in a local commit or by a NO vote in PREPARE. Two transactions that
insert one value from rows on different shards write the same key on one
shard, where W locks and MVCC let only one of them commit. The entry and its
row are committed atomically, and recovery, fences and garbage collection
treat entries like any row.

Entry writes are fenced with their table's definition version (§2.10), so a
`TRUNCATE`, `DROP TABLE` or `ALTER TABLE` of the table refuses them as it
refuses the rows. A transaction may move a value from one row to another, or
swap two rows' values: the commit steps write a row that a unique index
refuses again after the others, and take rows that swap values out before
writing them.

Finding the row that holds a value (`INSERT IGNORE`, `ON DUPLICATE KEY
UPDATE`, `REPLACE`, an `UPDATE` to a new value) takes two reads: the entry
on its shard, then the row by primary key. So does a lookup by the full key
(`WHERE tenant_id = ? AND handle = ?`, also with `IN`): one call per shard
the entries live on, then per shard their rows live on, instead of one per
shard (issue #88). A READ COMMITTED SELECT that finds a row no longer
holding its entry's key (the value moved between the two reads) reads again
in a snapshot; READ COMMITTED UPDATE and DELETE candidates, read outside any
snapshot, still ask every shard. Serializable transactions read both through
their streams, so both are validated at commit. READ COMMITTED transactions
lock the entry's key (X) and the row and read both under the locks, so
concurrent writers of one value queue on the entry's shard as they queue on
a local unique key (§2.9); deleting an entry also locks its key.

What it costs: an insert, a delete, or an update of a key column of such a
table writes up to one more shard per global index, so it becomes a
cross-shard commit unless the entry happens to live on the row's shard, and
it leaves the single-call autocommit path. Reads and updates of other
columns cost nothing more. The table also keeps its own index of the key,
unique within each shard. Writes made directly through Tarantool bypass the
global index.

`ALTER TABLE ... ADD UNIQUE` (and `CREATE UNIQUE INDEX`) of such a key on a
table with rows builds its global index while writes go on (issue #292),
when the change only adds such keys, and perhaps other indexes that are
neither global nor lazy, `global_index_build` in `cluster.json` is
`online` (the default), and every replica answers
`tarn_uix_building_capabilities`. `tla/GlobalUniqueBuild.tla` and
`tla/GlobalUniqueWrites.tla` model the build (§3). It is one job
(`cluster/uix_build.rs`) of three schema-change steps, each with BUILD,
PREPARE and APPLY as in §2.10, and a backfill:

1. **Building.** The first step publishes the key as building: a
   definition that lists the index with its entries' space and a
   *conflicts* space, `_tarn_uix_<table space id>_<index id>c`, keyed by
   the entries' columns and sharded by the key, and that has no index of
   the key on the table's own space yet. From then on every write to the
   table maintains the entries in its transaction (`session/building.rs`).
   A row that joins a free key takes its entry. A row that joins a key
   another row's entry holds is recorded as a conflict there instead of
   failing, as MariaDB's online `ADD UNIQUE` refuses no concurrent write. A
   row that leaves a key it holds hands the entry to the key's first
   conflict, or deletes it, and a conflict that leaves is dropped
   (`uix::leave_key` and `uix::join_key`, §3). A write that changes a key's
   conflicts also writes the key's entry, with the same holder if it stays,
   so that two transactions that change one key's rows conflict there. A
   serializable transaction reads the entry and the key's conflicts through
   its streams, its own writes applied, and its commit validates them; a
   READ COMMITTED one locks the entries' keys (X), in key order, and reads
   them under the locks.
   A leave reads only what it decides by: whether its own row is recorded
   there (a point read), or, for a holder, the first conflict it has not
   written itself. So a value many rows share costs each of their writes
   no more than another.
2. **Backfill.** The rows written before the first step get their
   entries, or are recorded as conflicts, a page of up to 64 rows at a
   time by default (fewer when they pass 1 MiB: a SQL server takes
   storage replies of up to 8 MiB), each shard's in primary-key order
   (`tarn_uix_backfill_page`), up to the last key the shard had when its
   backfill began: a row after it was written since, and has its entry or
   conflict already. Each page goes through a serializable transaction
   that reads the page's rows again as one range of the shard's primary
   key, from its first row to its last, and whose commit validates that
   range, the entries and the conflicts it read; a row whose entry or
   conflict is there already is passed (a row written into the range
   since was written with the building version, and is). Its PREPARE
   holds one range lock on the shard rather than a lock per row
   (issue #310). A page that fails for a transient reason goes on in
   parts of 16 rows, read by key, and a part that fails again a row at a
   time, in READ COMMITTED transactions that lock the row, then its key's
   entry, and read them under the locks, so that a row its writers keep
   busy is waited for rather than starved. The pages of a shard may be in
   flight together and the shards backfilled at once
   (`global_index_backfill`, issue #303). A shard's cursor passes a page
   once that page and those before it have committed, and the job stores
   the cursors at most every second: a server that takes the job over
   passes again the rows since, which have their entries, and those of the
   pages that were in flight.
3. **Enforcing.** The second step builds the key's index on the table's
   own space, with the statement's other new indexes, which the first
   step's definition does not have yet, and its PREPARE checks, behind the
   table's fence, that the shard holds no conflict. APPLY publishes the key
   as an ordinary global
   unique index and drops the conflicts space. A conflict left, or two rows
   of one shard that share the key, fail the step with 1062 ("Duplicate
   entry '<key>' for key '<name>'"): the third step then publishes the
   table as it was and drops the index's spaces, and the statement fails
   with that error. A PREPARE refused for a transient reason (its drain
   past the statement's lock wait timeout, a shard between leaders or
   down) is sent again, without an ABORT, for up to a minute: a shard that
   refused it undid it, and one that prepared takes it again. The third
   step only goes forward the same way: an ABORT leaves a tombstone that
   refuses the version's PREPARE for good, so it is never aborted, and its
   PREPARE is sent again until every shard has prepared, by the statement's
   server for up to a minute, then (the statement having failed) by
   whichever server finds the job abandoned.

   On a cluster that copies its index builds (`index_build`, §2.11: on
   replicated shards), the second step copies the table instead of
   building the key's local index in place, where the followers' builds
   would hold the shard's other writes (#267): into a new space whose
   indexes, that one among them, exist before its rows
   (`lua/tarn_engine.lua`), while the writes go on through the old space
   and maintain the building index. Its BUILD and PREPARE go in slices,
   with a catch-up round, as an ALTER's copy does. PREPARE checks the
   conflicts behind its fence, after the copy's final pass; APPLY
   publishes the copy, keeps the index's entries, renamed after the new
   space, and drops its conflicts. Two rows of one shard that share the
   key fail the copy with 1062, naming the key, as a conflict left does:
   also two that share it only while the copy reads them, one moving on
   before the fence, as MariaDB's online `ADD UNIQUE` fails on a
   duplicate its log of concurrent writes meets even when a later write
   undoes it. (Built in place, only a conflict left behind the fence fails
   the change.) The job's phase is then the copy's decision, which each
   shard confirms on the first shard before it publishes or aborts its
   copy (`tarn_engine_decision`): `enforcing:apply`, or `enforcing:abort`
   and the phases after it. Once made, the decision does not change. A
   shard that refused the copy's PREPARE after it fenced keeps its fence
   until the PREPARE, sent again, resumes the copy from its durable
   capture, or the step is aborted; the job sends it again for up to a
   minute from the first refusal, however long the copy before it took.
   The second step builds the local index in place when `index_build` is
   `in_place`, when a lazy index of the table is not ready, and when a
   replica does not answer `tarn_uix_building_copy_capabilities` or one of
   the copy's own (`tarn_engine_rebuild_capabilities`,
   `tarn_engine_rebuild_aux_capabilities`,
   `tarn_engine_rebuild_drops_capabilities`, and
   `tarn_engine_rebuild_lazy_capabilities` for a table with lazy indexes).
   On a cluster with replicated shards, when `index_build` is not
   `in_place`, the first step is then refused (1846) above
   `alter_check_rows` rows per shard, as a fill behind the fence was
   refused before. Built in place on
   an unreplicated shard's vinyl table, the key's local index is built
   before the second step fences the table, as every vinyl build is
   (§2.11): from then on, a write that gives a row a key another row of the
   same shard holds fails with 1062, as in TiDB, rather than being
   recorded.

Each step stores the table's fence on every shard, and drains it before
any shard publishes. While the index builds, from the first step's PREPARE
(stored with its fence) to the second's APPLY, the shards also refuse
(1412) a write to the table that does not carry the fence pair
`(0, 2^64 - 1)` (`txn::BUILDING_FENCE`), by which a SQL server says that it
maintains building indexes: a server from before would write the entries
as if it enforced the key, and may read the building definition from a
shard that applied it while another has only prepared it. Strong KV reads
of the table go on. The job's phase names its stage and the step's phase in
it (`building:apply`, `backfill`, `enforcing:prepare`, `dropping:abort`),
and its arguments hold the steps', the backfill's cursors and the error to
report, so a server that takes the job over (§2.10) goes on from there. The
job holds the table, and bucket moves wait for it throughout, so that no row
escapes the cursors. Neither the backfill nor the check of the conflicts
counts against `tarn.cfg.alter_check_rows`. Each of the backfill's
transactions has a query memory budget of its own (`query_bytes`,
[resources](resources.md)), which it releases as it ends: the ALTER
statement's would keep what every page read charged to it until the
statement returned, and refuse the backfill (1041) after some tens of
megabytes of rows.

**Measured.** `bench/online_lazy_build.py --index unique` loads two shards
above `alter_check_rows` (1,237,327 and 1,162,673 rows; the limit is
1,000,000), checkpoints every storage node and waits until vinyl dumps and
compacts nothing (`--settle`). It then adds a unique key on a column
without the shard key (`ALTER TABLE t ADD UNIQUE KEY un (n)`) while one
session updates random rows at up to 200 a second, each update moving the
row's value, and another inserts 100 rows a second into another table.
Every write's latency is recorded, and the job's phase and each shard's
copy record are polled every 0.1 s. Afterwards the index's entries are
compared with the table's rows on every shard (a count and two
order-independent digests), 300 rows are looked up by their values, and a
duplicate must be refused. Setup: one 2-CPU host for every storage node,
the SQL server and the client; Tarantool 3.9.0.

On 2 shards × 3 replicas with `wal_mode = 'fsync'`, where the second step
copies the table (results in `bench/results_unique_build_rf3_*_1200000.json`):

| Engine | ALTER | Backfill | Second step (the copy) | Writes to the table during it | p50 / p99 | Longest write to the table | Longest write to the other table | Index = table |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| memtx | 927 s | 842 s, 2,851 rows/s | 85 s | 45,858, none refused | 19.3 / 55.6 ms | 0.29 s | 0.17 s | 2,400,000 entries, exact |
| vinyl | 1,126 s | 953 s, 2,519 rows/s | 173 s | 49,972, none refused | 21.6 / 58.0 ms | 0.47 s | 0.11 s | 2,400,000 entries, exact |

On 2 shards × 1 replica with `wal_mode = 'write'`, where the second step
builds the key's local index in place (`bench/results_unique_build_*_1200000.json`):

| Engine | ALTER | Backfill | Second step (in place) | Writes to the table during it | p50 / p99 | Longest write to the table | Longest write to the other table | Index = table |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| memtx | 288 s | 286 s, 8,392 rows/s | 2.3 s | 42,422, none refused | 5.7 / 14.5 ms | 2.33 s | 0.39 s | 2,400,000 entries, exact |
| vinyl | 394 s | 387 s, 6,202 rows/s | 6.5 s | 51,279, none refused | 6.7 / 17.3 ms | 0.16 s | 0.22 s | 2,400,000 entries, exact |

The fences are short where the table is copied. The first step's two
fences took less than the poll's 0.1 s, and no write waited over 0.2 s
then. The longest write to the table, 0.29 s on memtx and 0.47 s on
vinyl, began as the copy's final fence came up: it holds the table only
while it rereads the keys written since its last pass and publishes the
copy. In place, memtx builds the key's local index behind the
second step's fence: writes to the table waited up to 2.3 s for
1.2 million rows, as any in-place memtx index build makes them wait
(`index_build = copy` copies instead). Vinyl builds it before that fence.
In a first run on vinyl, its dump of the new index filled vinyl's memory
quota for about a second: a write to the table waited 0.96 s, and three
inserts into the other table were refused
(`bench/results_unique_build_vinyl_1200000_run1.json`).

The writes' p99 went from 4.5 ms before the ALTER to 56-58 ms during it on
replicated shards, and to 36-70 ms after it. After the build, an update
that changes the key also writes its entries on the entries' shards, a
distributed commit (p50 from 1.9-2.0 ms to 6.9-7.7 ms). During it, the
backfill shares the shards' WAL and the host's two CPUs (p50 about 20 ms).
Writes to the other table went from a p99 of 5.4-5.8 ms to 22-24 ms.

The backfill is 85-91% of the ALTER on replicated shards, at a tenth
(memtx) to a fifth (vinyl) of the copy's rate, which took 85 s and 173 s
for the 2.4 million rows.
At its default pace it goes a page of up to 64 rows at a time, shard
after shard, and each page is a distributed transaction. Each shard's WAL
grew by 150-160 MB, and the leaders' RSS from 176-214 MB to 394-427 MB.

An earlier vinyl run without `--settle` started the build while vinyl
dumped the loaded rows on all six storage nodes, which share one disk
here. WAL writes took up to 0.9 s for two minutes, and 126 s into the
build both shards' leaders resigned, their quorum unheard for a second
(`election_fencing_mode = 'strict'`). New leaders took over within 1.1 s,
and the build went on through the change, its pages sent again. It
finished in 1,247 s with the index exact, and no write was refused; the
longest waited 7.1 s, across the election
(`bench/results_unique_build_rf3_vinyl_1200000_unsettled.json`).

**The backfill's pace** (`global_index_backfill`, issue #303). A shard's
backfill can keep several pages in flight, reading the next while those
before it commit, and several shards can backfill at once. A shard's
stored cursor passes a page once that page and every page before it have
committed (`tla/GlobalUniqueWrites.tla` keeps two in flight, and its
control `BugCursorOutOfOrder` passes the second first). A server that
lost the job to another learns so only when it next stores the cursors,
so its pages may go on meanwhile beside the new owner's; their writes are
checked as any page's (the model's `OrphanWrite`). Once a shard's
backfill fails, no shard starts another page, and the pages in flight
finish: a page is a distributed transaction, which a dropped commit would
leave to recovery. A server keeps at most as many pages of backfills in
flight as half its memory budget holds statements' budgets
(`server_bytes / 2 / query_bytes`, 4 by default), whatever their pace, so
that its statements are not refused meanwhile, and stores the cursors
while its pages go on. The memtx build above, at other paces
(`bench/results_unique_build_rf3_memtx_1200000_pace_R_F_S.json`, for R
rows per page, F pages in flight and S shards at once):

| Rows per page | Pages in flight | Shards at once | ALTER | Backfill | Writes to the table during it | p50 / p99 | Writes to the other table, p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 64 | 1 | 1 (the default) | 1,148 s | 1,054 s, 2,277 rows/s | 46,261 | 23.3 / 64.9 ms | 27.6 ms |
| 64 | 2 | 2 (all) | 696 s | 591 s, 4,060 rows/s | 13,207 | 53.2 / 101.4 ms | 45.5 ms |
| 256 | 1 | 2 (all) | 546 s | 446 s, 5,384 rows/s | 8,089 | 65.7 / 140.8 ms | 64.9 ms |
| 1,024 | 1 | 1 | 457 s | 360 s, 6,672 rows/s | 6,265 | 57.9 / 176.5 ms | 112.8 ms |
| 256 | 1 | 0 (all) | 522 s | 424 s, 5,656 rows/s | 8,429 | 59.7 / 134.7 ms | 60.9 ms |
Every index was exact, and no write was refused. The last run is this
code, its pace read from `cluster.json`. The others ran a build that read
it from environment variables, as their files note. That run's longest
write, 1.33 s, waited out WAL writes of up to 1.09 s on three storage nodes
at once, which share the host's one disk. Each faster pace slowed the
writes about as much as it sped up the fill. From the default to the
fastest, the fill went 2.9 times as fast and the writes' p99 2.7 times as
long, and the session updating the table, which waits for each write,
made a third as many writes a second. On this host the six storage nodes,
the SQL server and the client share two CPUs, so what shards at once and
pages in flight add to the backfill they take from the writes. The default
stays the pace from before. On shards with hosts of their own, more of the
work would run side by side, but each shard still writes entries for every
shard's pages, and one SQL server coordinates them all. That isn't measured
here (issue #211). A backfill that does less work per row, as the copy
does in storage at about ten times the default's rate, is issue #310.
(The run at the default pace had a slower host: its writes' p99 before
the ALTER was 10.7 ms, against 4.2-5.9 ms in the other runs, and its fill
went at 2,277 rows/s where #304's run, of the code from before at the
same pace, filled 2,851.)

Otherwise (`global_index_build` is `fenced`, the change does more, or a
replica cannot) the change fills the global index from the rows behind the
table's fence (issue #88). PREPARE
raises the table's fence on every shard (§2.10) and creates the empty space,
and stores the fence (`fence:<space id>` in `_tarn_meta`) so that it
outlives a restart or a leader change: only the new definition writes the
index's entries. Once every shard has prepared, the SQL server reads the
rows a page at a time and writes their entries in batches to the entries'
shards, where a value held by two rows fails the change with 1062 (and ABORT
drops the space). The shards accept those writes only while the change is
prepared and not applied, and only from the run of the job whose PREPARE
stored the fence: each takeover of the job counts a generation
(`tarn_job_touch`), which its steps carry, and a shard refuses the PREPARE
and the fill of an earlier generation than the one it holds, and any PREPARE
of a change it has aborted (ABORT leaves a tombstone). Until the first shard
applies, the rows cannot change, so every fill of the generation writes the
same entries, and an entry written again (a call sent again) counts once.
After that, rows written with the new definition change again, but by then
no earlier run of the job can fill: the later one prepared on every shard
before it filled. APPLY then installs the definition that maintains the
index and removes the stored fence. Like a row check, the fill is refused
(1846) when a shard holds more than `tarn.cfg.alter_check_rows` rows of the
table. Writes to the table wait meanwhile, as they do while a memtx index is
built. Dropping the key drops the space in APPLY. Renaming one, or changing its
columns or their types, is refused (1846).

### 1.5 Native procedures

A shard runs its procedures in one thread, Tarantool's transaction thread,
so the CPU a request takes there bounds what the shard serves. When
`tarn_select` serves an autocommit point select, half of that thread's time
goes to Lua code and its garbage collector, and each statement leaves about
2.5 KB of Lua heap to collect (issue #28, measured with `bench/profile.sh`).
Most of that is the cost of calling Lua at all, not of `tarn_select`'s
checks: Tarantool gives every call its own Lua thread, decodes the arguments
into Lua values and encodes the reply from them. Under load, a Lua procedure
that only looks the row up cost the thread about 6 µs per call, a C
function that does the same about 1 µs.

`crates/tarn-storage` builds a Tarantool C module, `libtarn_storage.so`,
whose procedures run without Lua. A storage node loads it when
`TARN_NATIVE` names it, or else when the checkout it runs from has a release
build of it (`cargo build --release`); `TARN_NATIVE=0` runs without it. Its
first procedure, `tarn_storage.ts_select`, takes `tarn_select`'s arguments
and serves the reads that SQL statements make most:

* reads of memtx tables, autocommit or inside a stream's transaction (whose
  MVCC tracks them as it tracks `tarn_select`'s: they read through the same
  calls of Tarantool's API);
* a point read by the whole key of a unique index, the rows equal to a key
  of any index, or the rows from a key on, in either direction (`EQ`,
  `REQ`, `GE`, `GT`, `LE`, `LT`, `ALL`), to an end key or not, with or
  without a limit, but without an offset or a position to continue after;
* with or without the lock check, routed by one bucket, by several, by
  none, or to every shard;
* whose rows fit one page.

It compares rows with an end key as `tarn_select` does, with a key
definition of the index's parts (built from `_index`, and `_collation` for
their collations). It ends a page where `tarn_select`'s scan would: a read
that may be long (an end key; no limit, or one above 1,000 rows, inside a
transaction) is a scan that ends its page once its rows reach the page's
rows or bytes, the last row's included; any other is a select of its rows,
whose page ends early only at a row before its last.

It hands every other read back to the Lua procedure: its reply `["lua"]`
makes the SQL server call `tarn_select`, one round trip more; so it does a
read whose end key the index cannot take (`tarn_select` fails), and a read
to an end key of an index whose parts it does not build (a JSON path, a
descending or null-excluding part, a functional index). It hands a read
back too whenever `tarn_select` would do more than read and return its rows,
or might: when the bucket map, the lock index or the definition fences are to
be read again first; when a bucket of the read is not served here, or a read
of every shard comes with an old epoch or membership (`tarn_select` refuses
it, `moved`); with the lock check, when the node is read-only, a prepared
transaction holds a W lock on what the read covers (see *Locks, key by key*
below), or a `TRUNCATE` or `DROP TABLE` holds a table; when the page ends
before the read does (`tarn_select` then says where to continue); and when
the window of the buckets' load counts that the read would count in has
ended (§2.13: the Lua procedure starts the next one).

The module knows the shard's state from a struct that `lua/tarn.lua` keeps
current through LuaJIT's FFI (its section "Native procedures"; `State` in
`crates/tarn-storage/src/state.rs`): which buckets the shard serves, the
epoch and the membership version, whether the bucket map, the lock index
and the fences are stale, how many tables are held, the page limits, how
many locks prepared transactions hold on each table, and a copy of the lock
index (below). The Lua code updates it where it changes that state, in the
same step. A native procedure runs in the same thread as the Lua code,
between two of its steps. Freshness admission may yield before any data,
schema-cache pointer or native State borrow is retained; the subsequent
memtx get/check interval does not yield, so it sees one state. Native CALL
arguments are copied into Rust-owned memory before that wait. A read it serves is the one
`tarn_select` would make in that state, with the same rows: in the model it
is `SnapshotRead` with nothing to wait for (§2.2), so the model does not
change. Its reads count for their bucket's load (§2.13) as the Lua
procedure's do. One difference is deliberate: a read that `tarn_select`
would refuse for lack of Lua memory (1041, see "Pages" in §1.2) the native
procedure serves, as it takes none.

The SQL server calls `ts_select` for the reads it serves, and `tarn_select`
for the others and after a `["lua"]`: those of vinyl tables, and the pages
after a page. The first read of a stream begins its transaction, as
`tarn_select`'s does (a fresh empty-transaction barrier, then read-confirmed,
with a 60 s transaction timeout). Its exact native transaction ID is marked
before the first data read. A read handed back rolls back only a newly
owned transaction; an existing stream and its prior reads remain intact.
The gateway can use IPROTO SELECT for later suitable reads of that stream;
its eventual commit still validates the stream. Such a select cuts its page
by count alone, so it asks for no more rows than the table's widest rows
(from its column types) fit in 4 MiB, and a read of more than one row that
nothing bounds (TEXT, BLOB, JSON, a dropped column's field) goes to
`ts_select` or `tarn_select` (issue #259). An arbitrary unmarked
ambient transaction is refused, never refreshed after it already read.
[Native storage](native-storage.md#freshness-and-transaction-ownership)
describes the ABI and input-lifetime boundary. A shard without the module (an older
version, or `TARN_NATIVE=0`) answers that the procedure does not exist, one
whose module did not load or is of another build than its `lua/tarn.lua`
(the layout of the state differs) that it failed to load, and the SQL
server stops calling it on that connection. The two procedures'
replies are the same values, read the same way: the SQL server announces no
tuple extension, so Tarantool sends the rows of a Lua reply as their stored
MessagePack arrays, which is what the native procedure copies. `lua/test/native_test.lua` makes each kind of read
through both procedures and compares their replies, and checks that the
native one hands back each kind of read it must.

**Autocommit writes.** The module's second procedure,
`tarn_storage.ts_autocommit`, takes `tarn_autocommit`'s arguments and makes
its writes -- inserts, replaces, deletes, and updates that assign values or
add to integer columns -- in one local transaction, with the same reads of
the rows they replace, the same affected rows, MySQL's checks of the
arithmetic, and the same reply. It stores the values as the Lua procedure
does, which decodes them and has Tarantool encode them again: a double that
holds an integer (the SQL server sends every `DOUBLE` and `FLOAT` value as
a double) is stored as that integer. The rows must be the same bytes
whichever procedure wrote them, since the affected rows of a later write
compare them. The module writes integers, and the headers of arrays,
strings and binaries, with the Verus-verified codec (§3), which proves them
Tarantool's encodings: the shortest. It hands the writes to
`tarn_autocommit`, having written nothing (it rolls its transaction back),
when anything could make the Lua procedure wait, refuse or do more:

* a table that is vinyl; a write that meets a lock of a prepared
  transaction or a row lock (READ COMMITTED: `tarn_autocommit` waits for
  one on what it writes; below);
* a definition fence above the one the writes were made with
  (`tarn_autocommit` refuses them with 1412), a bucket of the writes, or of
  the rows they write, that does not take writes here (being sent, moved
  away), or a window of the load counts that ended;
* a write that fails (a duplicate key: `tarn_autocommit` retries writes
  that move a unique value, then refuses), an update of a row written
  before an `ALTER TABLE` added fields (`tarn_autocommit` fills them in),
  arithmetic that leaves its column's range or the integers (1264, 1690),
  or a value that is not a number;
* stale state of the shard, a read-only node, or a test hook held.

Its checks and writes are the model's CommitLocal step for a transaction
that read nothing: nothing else runs between them, as the procedure does
not yield until it commits. For the checks, the state also mirrors the
definition fences (the highest of each slot of space ids), which buckets
take writes, and the test hooks held; the locks are the copy's (below).
While its commit waits for the WAL, it is a commit in flight, and what waits for the
commits in flight (`wait_commits`: a row lock's grant, a schema change, a
bucket move) waits for it too; on a replicated shard, whose tables are
synchronous, the commit waits for its quorum too, as `tarn_autocommit`'s
does. The commits are numbered as they start and the state holds the
oldest one still in flight, so a wait ends once the commits that began
before it have ended, however many begin after it. A commit that fails
replies as `tarn_autocommit`'s would: 1213 for a conflict, also when the
leader changed while the commit waited for its quorum and the new leader
rolled it back, and a read-only node's error as the call's error. Once its
commit began, the procedure never hands the writes back: should it fail
there, it replies 1180 (outcome unknown). `tla/NativeHandback.tla` checks
that contract, with the SQL server's part of it: the Lua procedure called
after a hand-back, in the same stream, and no call sent again whose
outcome is unknown
([verification](verification.md#the-hand-back-contract-of-the-native-procedures)).

An autocommit handback, including cached native unavailability, keeps the
selected physical connection for its Lua call. Selecting again would stride
through only half an even-sized connection pool. An explicit `ER_READONLY`
refusal invalidates the selection and discovers a leader; transport loss
never authorizes fallback or replay. This does not change stream commits,
whose native and Lua steps retain the same stream.

**One-shard commits.** The third procedure, `tarn_storage.ts_commit_local`,
takes `tarn_commit_local`'s arguments and commits a transaction that wrote
on this shard only: its writes are rows (inserts, replaces and deletes; the
SQL server buffered them), made as `ts_autocommit` makes them, in the
transaction of the stream when the transaction read on this shard -- the
commit then commits those reads too, and MVCC validates them, as for
`tarn_commit_local` -- or in a transaction of its own when it read nothing
here. In a stream it writes under a savepoint, so that it hands a commit
back with the stream's transaction open: its reads, and none of the
writes. Its attempt reads the rows its writes replace, in that transaction,
as the Lua procedure's writes do; a commit handed back has read them a
round trip earlier. This stream kernel remains native on RF1; an existing
replicated stream hands back before effects for Lua's final-prefix fence.
Savepoint rollback may run `on_rollback` triggers while the transaction
remains open; freshness cleanup preserves that exact live transaction's
certificate and original read set. The Lua module also records when a
stream began as transaction numbers (`TERM_TXN`, `DDL_TXN`, below).
It hands back what `ts_autocommit` hands
back, and also:

* a transaction with row locks on this shard (`FOR UPDATE`, `FOR SHARE`):
  `tarn_commit_local` checks that they survived, and releases them;
* reads that a prepared transaction holds a W lock on (below), or routed
  by a bucket not served here (`moved`); reads of every shard with an older
  membership (`moved`); and any commit while a bucket is held here
  (`tarn_commit_local` checks the reads of every shard against its rows,
  §2.12);
* while a `TRUNCATE` or `DROP TABLE` holds a table, or when one was applied
  since its stream began (its validation fails if it read that table,
  §2.10);
* when the node's election term changed since its stream began (§2.6:
  `tarn_commit_local` refuses it);
* reads without a stream transaction to commit them in (which
  `tarn_commit_local` refuses: nothing could validate them).

The SQL server does not call it for a transaction that wrote a vinyl
table or a lazy-indexed table, which it would hand back, nor for one that sent row lock requests
to the shard: those may leave row-lock state of the transaction there even
when they granted nothing, which the Lua procedure's commit releases. (The
SQL server releases it on the other shards its lock requests went to, and
on all of them when the transaction rolls back.) The native procedures
also check every actual write space against the local capture registry
before schema reads or a transaction/savepoint, so a stale gateway cannot
bypass the outbox. Unknown capture state fails closed for writes.

Its checks are those of the model's CommitLocal step, made on the state of
one moment, from its writes to the start of its commit, each of them as
strict as the Lua procedure's or stricter (below), so the model does not
change. Its commit is a commit in flight as `ts_autocommit`'s is, and fails as
`tarn_commit_local`'s does: 1213 when MVCC finds a read overwritten or the
new leader of a replicated shard rolled the commit back, a read-only
node's error as the call's error, 1180 should it fail once its commit
began. `lua/test/native_test.lua` commits twin transactions through both
procedures, in streams and without, and compares the replies and the
tables; among them a commit handed back after its first write, which the
Lua procedure then commits in the same stream.

**Read-only transactions.** The fourth procedure, `tarn_storage.ts_validate`,
takes `tarn_validate`'s arguments and validates a stream's transaction that
read on this shard and wrote nothing (TarnCommit!ValidateRO, or the commit
of a read-only transaction of one shard). On RF1 it makes the same probe write
(§2.4), which a transaction whose reads were overwritten refuses (it
replies 1213, as `tarn_validate` does, having rolled the transaction
back), and commits the transaction; the probe's space is data-temporary,
so nothing yields from its checks to its commit. It hands the stream back,
unchanged, when the transaction holds row locks here, when a prepared
transaction holds a W lock on what it read, when a bucket it read is not
served here or one is held here, when it read every shard with an older
membership, when a `TRUNCATE` or `DROP TABLE` holds a table, and when the
node is read-only or its state stale. `lua/test/native_test.lua` validates
twin streams through both procedures: those it serves get the Lua
procedure's reply, among them one whose read was overwritten (1213), and
the Lua procedure validates or refuses those it hands back, in the same
stream, as it does their twins.

Existing replicated streams conservatively hand back before probe or
commit. Lua obtains the final quorum prefix in a separate owned child
transaction, then validates the original caller transaction and read set.
This adds no yielding native-to-Lua call. Current Lua and native code use
ABI 14/392. Nonyielding guard helpers enter through a protected public Lua
C API shim before State borrowing; the State's four uint64 words at offset
360 are reserved and contain no LuaJIT callback addresses. Exact transaction
certificates and their scopes are unchanged. The version rejects ABI 13,
experimental ABI 12 and older ABI 11 modules. The C API entry and stack/error
boundary remain runtime premises, not properties proved by Verus.
Historical benchmark builds retain their recorded ABI and execution paths;
the ABI 13 checkpoint does not measure ABI 14. A later CI storage SIGSEGV's
cause remains unproven, so the API correction is not a demonstrated causal
fix. See the [native boundary](native-storage.md#freshness-and-transaction-ownership).

Two checks of `tarn_validate` concern when the stream began: the node must
have been the leader since then (TarnCommit: `lost`), and a `TRUNCATE` or
`DROP TABLE` applied since must fail it if it read that table (§2.10).
Tarantool numbers transactions as they begin, so the Lua module records
the number of a transaction begun once the node saw its election term
(`TERM_TXN`), and of one begun once each `TRUNCATE` or `DROP TABLE` was
applied (`DDL_TXN`): a stream transaction below such a number began
before. The state mirrors the first, and the last of the second; the
native procedure hands back the streams below either, which the Lua
procedure refuses (below the first) or checks against the tables they
read (below the second).

The native procedure does not read the election term. On a replicated
shard (election mode `candidate`), a change of the term makes the node
read-only at once, and Tarantool runs the election triggers before the node
is writable in the new term. The Lua module's trigger notes the term's
number and marks the lock index stale, so a native procedure, which needs
a writable node and a fresh lock index, sees that number. (The Lua
procedure, which may run before that trigger, compares the term itself.)
This relies on that trigger running, as it does on a storage node, which
runs no other code. A single instance (election mode `off`) changes its
term only when an operator promotes it, and there no other node can have
written anything its streams' MVCC tracking missed.

**Locks, key by key.** The native procedures check the keys they read and
write against the locks on them, as the Lua procedures do. The Lua module
owns the lock index (§2.5: the point and range locks of prepared
transactions, `LK` and `RL`; the row locks of READ COMMITTED transactions,
`PL`, §2.9). The native module keeps a copy of it
(`crates/tarn-storage/src/locks.rs`), which the Lua module changes in the
same step as the index, through functions the module puts in the state:
when a transaction's point lock on a key goes from one mode to another
(taken, raised from R to W, released), when range locks are taken or
released, when a row lock is taken or released, and when the index is made
again. The copy counts, for each key, the transactions that hold a lock on
it in each mode and those with a row lock on it; for each index, the W
locks on its keys and the keys they are on, and its range locks by their
bounds. It does not record which transactions: the native procedures
serve only transactions that hold no lock on the shard (a one-shard
transaction never prepared there, and one with row locks goes to Lua), so
every lock they meet is another transaction's. They hand back:

* a read with the lock check, when a W lock is on its key (a point read by
  the whole key of a unique index), or on a key of its index in the range
  it covers (any other read): from its key to its end key, or to its last
  row when its limit ended it sooner;
* a commit or a validation, when a W lock is on a key of its read set, or
  on a key of its index in a range it read;
* a write, when there is a lock of any mode on the primary key of its row,
  an R lock on a key the row had or takes in another index, a lock of any
  mode on a key the new row takes in a unique index (one without a NULL
  part: a NULL takes no key), a range lock whose range holds the primary
  key or one of those keys, or a row lock on its primary key or on a key
  the new row takes in a unique index.

These are the checks of `select_locked`, `reads_w_locked`,
`write_conflict` and `write_plocked`, on the same keys, so the model does
not change; where they are coarser they hand back more: they take every
bound of a range as included, and a key they cannot compare with a range
(a key or a bound that is not one of the index, or the start of one) as in
it. A key is looked up by the bytes the Lua module gives it, the
MessagePack of `msgpack.encode`: the native module encodes the keys it
reads, and those of the rows it writes, as the Lua serializer would (a key
with a decimal goes to Lua). A key is compared with a bound as `in_range`
compares them (`key_def:compare_keys`, on the parts the bound has), by
Tarantool's comparator of the index's parts, collations included: the
module API compares tuples with keys, so the key becomes a tuple of its
parts, which a key definition of the index's parts at fields 1, 2 and so
on compares with the bound. The counts change, and the checks read them, through
`tarn_verified::locks`, which proves (§3) that the counts stay the census
of the locks through every change, that a key a check passes has no lock
that the Lua check would find, and that a key the comparisons put outside a
range is outside it for `in_range`, whichever bounds that includes. That
the Lua module copies every change is tested instead: with
`TARN_CHECK_LOCKS` it compares the copy with the index after each change
(the key's counts, the index's ranges) and after a transaction's locks are
released (all of it), and logs a difference; the storage tests and the SQL
suites in CI run with it, and fail on one. That changing the copy in the
steps that change the index is enough is modelled
(`tla/NativeLockCopy.tla`): no native step goes ahead past a lock the Lua
check would find, the locks of a PREPARE still waiting for its quorum and
an index made again after an election included; a copy changed a step
early or late, or not made again with the index, lets one through.

Each procedure counts why it hands requests back, by reason: a lock on
what it touches (and of which kind), state being read again, a held table,
a vinyl table, a read of more than a page, and so on
(`tarn_info().native.fallbacks`, [operations](operations.md)).

The profiling and throughput results below describe their recorded builds,
before the request-specific barriers and owned CALL-input copy of #130.
They do not measure the current freshness contract's cost.

On two shards under `oltp_write_only` (16 threads, three runs of each
build, `bench/sysbench.sh`), the native procedure handed 93% of the
one-shard commits to Lua (15,534 of 16,638), as cross-shard transactions
held locks on the same tables; with the checks by key, 0.14% (26 of
18,432), and the transactions per second rose from 1,109 to 1,221
(medians). The transactions of `oltp_read_write` span both shards: they
prepare in Lua whatever the native checks, and their throughput did not
change.

Ranges were compared with keys in a second step. Before, a one-shard write
went to Lua whenever a prepared transaction held a range lock on its
table, and a validation whenever one held a W lock on an index it read a
range of. On two shards, two sysbench workloads ran at once on the same 4
tables of 20,000 rows (8 threads each; three runs of each build, medians).
The first workload's transactions span both shards and hold those locks
while they prepare:

| Workloads at once | handed to Lua, before → after | transactions per second, before → after |
|---|---|---|
| `oltp_read_write` + `oltp_update_non_index` | autocommit writes: 36.9% → 0.4% | 195 → 194; 3,371 → 4,317 |
| `oltp_write_only` + `oltp_read_only` | validations: 80.9% → 1.7% | 672 → 671; 222 → 236 |
| `oltp_write_only` + `oltp_read_only --skip_trx` | validations: 53.2% → 0.4% | 733 → 693; 216 → 232 |

With `--skip_trx` each read of `oltp_read_only` is its own transaction,
and one that reads a range on both shards is validated on each. There the
writers lost what the readers gained: the queries per second of both
together did not change (7,425 and 7,429). [bench/RESULTS.md](../bench/RESULTS.md#next-to-locks)
compares the two builds with no locks, with locks on other rows and under
contention: throughput, latency percentiles, and the shards' CPU and Lua
heap per statement.

| One shard, 16 threads (`AB=3 bench/profile.sh`) | statements per second | shard CPU per statement | Lua heap per statement |
|---|---:|---:|---:|
| `oltp_point_select`, Lua → native | 26,796 → 36,943 | 16.4 → 4.7 µs | 2,756 → 0 bytes |
| `oltp_read_only` | 9,603 → 15,349 | 66.4 → 25.1 µs | 5,702 → 410 bytes |
| `oltp_read_write` | 9,773 → 15,063 | 64.7 → 27.4 µs | 3,925 → 562 bytes |
| `oltp_update_index` | 13,345 → 22,878 | 45.7 → 20.0 µs | 3,446 → 0 bytes |
| `oltp_update_non_index` | 13,760 → 24,210 | 42.6 → 17.1 µs | 3,459 → 1 byte |
| `oltp_insert` | 12,946 → 22,557 | 41.6 → 14.7 µs | 3,161 → 2 bytes |

On this 2-vCPU machine, where the SQL server and sysbench share the CPUs
with the shard, throughput rises less than the shard's CPU per statement
falls. In the transactions of `oltp_read_only` and `oltp_read_write` the
native procedure serves the four range reads, two thirds of their storage
calls; their point reads are IPROTO SELECTs, and their first read and
their commit stayed with the Lua procedures in this run. The native
procedure makes every autocommit write of the last three workloads, which
were measured in a later run; on a shard of three synchronous replicas, it
halves the leader's CPU per write of each, or more
([bench/RESULTS.md](../bench/RESULTS.md#where-a-shards-time-goes)).

With native one-shard commits (measured later still, Lua → native in the
same run), the shard's CPU per statement of `oltp_read_write` falls from
84.5 to 31.7 µs, 38% of the Lua procedures' (48% with native reads
alone), and that of `oltp_write_only`, whose transactions read the rows
they update and commit, from 30.6 to 15.7 µs, 51% (95% with native reads
alone). The first read of each transaction, which begins its stream,
still runs in Lua.

## 2. Isolation and the commit protocol

### 2.1 Guarantees

* SQL transactions (explicit or implicit, single- or cross-shard) are
  **strictly serializable** by default: there is a serial order consistent
  with real time.
* Sessions may choose **READ COMMITTED** instead, with InnoDB's semantics
  (§2.9): plain reads use a committed view per statement; writes and locking
  reads take pessimistic row locks; no update is
  lost. Commits stay atomic across shards, durable on a quorum and visible in
  real time, and the writes of READ COMMITTED transactions are ordered as
  under strict two-phase locking, also against serializable transactions.
* Strong SQL/storage read procedures establish a request-specific quorum
  barrier before their first snapshot. A writable-role flag alone is not
  evidence that a former leader is current. A failed freshness or clock
  admission returns an error rather than stale SQL results (§2.6).
* Raw native Key/Value reads use the configured Tarantool visibility
  (`read-confirmed` by default), but have no Tarn freshness barrier. A
  follower or former leader can return old confirmed tuples, including
  after an SQL COMMIT returned. Raw reads also do not wait for a pending
  cross-shard APPLY; the stronger SQL procedures check its write locks.
* Documented trade-offs (checked by TLC as *expected* violations): a direct
  reader that reads two rows of a cross-shard transaction on two different
  shards may see one applied and the other not yet (`Tradeoff_DirectReadAtomic`;
  SQL readers never can), and with `--ack-on-prepare` a direct read right
  after COMMIT may not see the commit yet (`Tradeoff_AckOnPrepare_DirectRYW`).

### 2.2 The TLA+ model (`tla/TarnCommit.tla`)

The model has shards, keys with owners (which a bucket move changes,
§2.12), three transactions with fixed read/write sets, direct (non-SQL)
readers, and the actions of the protocol:
reads, single-shard commit, snapshot reads, read-only validation, PREPARE
(with the decision record), coordinator decision/finish/abort, APPLY, ABORT
(with tombstones), timeout-triggered recovery (fence record, fence
participants, decide), re-delivered PREPAREs, and faults: coordinator crashes,
message loss, and **shard leader failover**, which keeps durable state
(quorum-replicated) but destroys the MVCC read tracking of streams still
executing. Local Tarantool transactions are atomic steps (with one
exception that matters to row locks, §2.9). Two options model
the record lifecycle of the implementation: `ApplyMarksCommitted` (the
decision shard's APPLY records COMMITTED) and `GC` (transactions expire,
after which their PREPAREs are refused, and records are garbage-collected
under the rules of §2.6).

Invariants checked in every configuration:

| Invariant | Meaning |
|---|---|
| `TypeOK` | well-formed state |
| `AppliedOnlyIfCommitted` | no participant applies a transaction that is not committed |
| `NoAbortAfterCommit` | a committed transaction is never aborted anywhere |
| `PlainOnlyCommitted` | the plain spaces only ever contain committed values |
| `DirectReadsClean` | direct readers never observe uncommitted data |
| `DirectReadYourWrites` | a direct read after an acknowledged commit sees it |
| `StrictSerializable` | the acknowledged transactions have a serial order, consistent with real time, that explains every value they read (READ COMMITTED transactions: every value they read under a lock; a scan of every shard: each row exactly once) |
| `NoLostUpdate` | every READ COMMITTED write lands on the value its transaction read under the lock |
| `RCReadsSeeAcked` | a READ COMMITTED read sees every transaction acknowledged before it started |
| `UniqueHolds` | no key is inserted by two committed transactions (unique keys, §1.4) |

`StrictSerializable` is checked constructively: the spec records the order in
which writes reached each key and the real-time predecessors of each
transaction, and the invariant searches for a witness order.

The core model's direct reader observes a current authoritative shard state
and leader replacement is atomic. `DirectReadYourWrites` therefore does
not establish freshness for a raw request sent to a partitioned former
leader. `StrongReadFreshness` checks the additional premise for strong
procedures; unbarriered raw native reads retain the weaker contract (§2.1).

Each workload (`MC.tla`) is three transactions over two shards: *Skew* (two
cross-shard read-modify-writes that read each other's write target, plus a
cross-shard reader), *Local* (single-shard blind write racing a cross-shard
transaction, observed by a cross-shard reader), *Frac* (cross-shard blind
writer, cross-shard reader, single-shard read-modify-write), *Recov* (cross-
shard read-modify-write under crashes and message loss, plus single-shard
writer and reader). Three more workloads exercise READ COMMITTED (§2.9).
*Uniq* models a unique key without the shard key (§1.4): an insert (`IKeys`,
refused when the key holds a value) of one global index entry by a
cross-shard transaction that also inserts its row, and by a local one on the
entry's shard, serializable or READ COMMITTED, observed by a cross-shard
reader of the entry and the row; `BugInsertNoExistCheck` drops the check and
TLC finds two committed holders. The model never deletes keys, so a transaction that
frees a value and takes another (REPLACE, an UPDATE of the key) is argued
rather than checked: its deletes and inserts on a shard are in one PREPARE
or local commit, which applies them together. *MoveScan* and *MoveRC* move a
row to the other shard while transactions run (§2.12): rows have a place
that the move changes, a request reaches the shard it was routed to, and
scans read every shard.

### 2.3 What TLC found

The first complete model found a **strict-serializability violation in the
design**: single-shard reads (autocommit SELECTs and single-shard read-only
transactions) did not look at the lock table. TLC's 10-step counterexample:
cross-shard T1 writes x (shard A) and y (shard B), is prepared everywhere
(hence committed) and applied on B only; single-shard T2 reads T1's y, writes
y and is acknowledged; T3 starts after that and reads x on A, still the old
value because T1's APPLY has not reached A. T2 follows T1 (it read T1's
write), T3 follows T2 in real time, yet T3 must precede T1: a cycle, even
though T1's own client had not been acknowledged yet. Fix: single-shard reads
and local commits check the W locks on what they read and wait for the APPLY
(the `NoWLocks` condition in `SnapshotRead`/`CommitLocal`, `lock_check` in
`tarn_select`). `Bug_LocalReadsIgnoreWLocks` keeps the old behaviour and TLC
still finds the counterexample.

Every protective mechanism has a "bug" switch, and TLC finds a violation for
each one (results in §5): no read locks in PREPARE, no W-lock check on reads
in PREPARE, recovery that aborts without tombstones (a late PREPARE then
resurrects an aborted transaction: `AppliedOnlyIfCommitted` fails), local
commits that ignore R locks, single-shard reads that ignore W locks,
read-only validation without the W-lock check or without the "reads
unchanged" check, garbage collection of applied records regardless of the
decision record, garbage collection without the expiry horizon, fencing
a missing decision record after expiry, and three for bucket moves (§2.12):
a move without the drain, a receiver that does not hold the bucket, and a
sender that serves requests for a bucket it has sent.

### 2.4 A model/implementation gap found by testing: memtx read views

`ValidateRO` (cross-shard read-only commit) requires that the transaction's
reads are unchanged. The first implementation relied on memtx MVCC for that,
as `tarn_commit_local` and `tarn_prepare` do. But memtx treats read-only
transactions differently: when a concurrent commit overwrites something a
read-only transaction read, the reader is not aborted; it is moved into a
*read view* where it keeps seeing the old data and **can still commit**
(`txn_send_to_read_view` in `src/box/txn.c`). Writes from a read view are
refused (`txn_begin_stmt` aborts the transaction with a conflict).

A targeted test (`tests/sql/txntest.py::test_realtime_order`) reproduced the
consequence deterministically: R reads y on shard B; U updates y (single
shard) and commits; V updates x on shard A and commits; R reads x and commits
having seen V but not U, although U finished before V started. That is
serializable but not *strictly* serializable. The fix makes the check
explicit: `tarn_validate` performs a probe write into a data-temporary space
(no WAL, not replicated) inside the stream, which fails exactly when the
stream is in a read view. The model got the corresponding switch
`BugROValidateNoReadCheck`, and TLC finds the violation in 5 seconds when the
check is removed. (Read-write paths were never affected: their writes, or
PREPARE's lock records, hit the same refusal.)

### 2.5 The lock index: correct but slow, found by benchmarking

Lock checks first read the `_tarn_locks`/`_tarn_rlocks` spaces from inside
the transaction doing the check. Under memtx MVCC every such read leaves a
read tracker, and a range check had to scan all lock records of a table, so
two concurrent PREPAREs on one shard that locked *different* rows of a table
conflicted with each other through the lock space itself. That is safe
(only extra aborts) but sysbench `oltp_read_write` collapsed under
concurrency: 63 transactions/s at 64 threads with 8,672 conflicts in 15 s.

Lock checks now consult an in-memory index of the lock records (`LK`/`RL` in
`tarn.lua`) that is never read through MVCC. It is updated in the same
non-yielding step as the checks (so check-and-lock stays atomic, as
TarnCommit's `Prepare` requires) and it shows the locks of PREPAREs still
waiting for their WAL write or quorum. A PREPARE whose local transaction
rolls back removes its entries (`box.on_rollback`); APPLY/ABORT remove them
when their transaction commits (`box.on_commit`). The durable records stay
in the spaces for recovery; the index is rebuilt from them at startup and
after any election or read-only state change, before the next check, and
only on a writable node (replicas do not maintain it). The rebuild reads the
lock spaces under two isolation levels and takes the union: the
read-committed view holds the locks of PREPAREs still waiting for WAL or a
quorum, the read-confirmed view holds locks that a pending APPLY/ABORT is
deleting; the undo/release hooks of those transactions correct the index
whichever way they end. (The first version rebuilt from the read-confirmed
view only and dropped the locks of PREPAREs waiting for a quorum; see §2.8.)
Because checks see current lock state rather than the reads' snapshot,
every read-only validation (single-shard too) does the probe write of §2.4,
so "reads unchanged" plus "no W lock now" together give the model's atomic
`SnapshotRead`/`ValidateRO`.

### 2.6 Record lifecycle and timing assumptions

Every protocol record carries an expiry time: `max_txn_age` (`A`, 120 s)
plus **two** `clock_skew` margins (`2*S`, 120 s by default) beyond its retained timestamp.
The immutable coordinator timestamp must have been issued before that
write. Two margins cover an issuer ahead of the record holder at the write
and a receiving participant behind the holder at GC, even as bounded
offsets change. Fresh PREPARE admission checks age again after yielding
planning, using `max(local_wall, persisted_high_water)`; its YES or fresh
NO/tombstone needs current clock coverage for the transaction's relevant
logical writer shards. Records are garbage-collected only after expiry, and

* a *prepared* participant record never (recovery resolves it first);
* an *applied* participant record only once the decision record is final
  (COMMITTED) or gone -- otherwise recovery could read the missing record as
  "never prepared", fence it and abort a transaction that is committed and
  already applied on that shard;
* a *tombstone* (aborted participant) any time after expiry;
* a *decision record* only once it is final and no participant is still
  prepared.

Recovery fences a missing decision record only while the transaction has
not expired or some participant is still prepared (either rules out "the
record was collected"); otherwise it reports the outcome as unknown. An
expired PREPARE is refused without writing anything and without a vote: a
NO could contradict a commit whose records are already gone (TLC found this,
§2.8). A current receipt is inspected in a separate fresh-barrier,
read-confirmed transaction, rather than through an older caller snapshot.
A confirmed existing promise can be reissued without creating a new
clock-dependent vote. Missing/expired/uncertain history is not a NO vote
and must not justify aborting a transaction that may already be committed.
The `*_GC` configurations and the focused
[expiry refinements](verification.md#record-expiry-clocks-and-persisted-admission-policy-issue-130)
check these separate lifecycle and timing premises.

**Recovery and garbage collection move on** (issue #129). While a shard is
down, recovery cannot resolve the transactions that need it, and garbage
collection cannot collect their records. Both used to start each pass from
the oldest record, with a fixed budget, so 200 such transactions, or a
scan window of such records, kept every newer one waiting. Now:

* a recovery pass continues after the last transaction the previous one
  looked at, through the prepared participants and the STAGING records,
  oldest first. It tries at most `recovery_batch` (200) of each, and looks
  at no more than five times as many. A pass that reaches the end, or
  transactions younger than `recovery_after`, ends a lap: the next one
  starts from the oldest again;
* `recovery_workers` (4) fibers resolve the transactions of a pass at once;
* a transaction whose resolution failed waits before it is tried again,
  and so does a shard a call failed on: `recovery_interval`, doubled with
  each failure in a row, up to `recovery_backoff_max` (5 s). Until then,
  recovery's and garbage collection's calls to the shard fail at once, and
  transactions that need it are not tried, nor made to wait themselves.
  Once its wait is over, one transaction of a pass tries it;
* garbage collection runs on its own fiber, with its own budget of records
  and of time, and continues through the expired records the same way.

Which transactions a pass tries, and when, changes nothing in what recovery
does with them: its steps are idempotent and may run concurrently with a
coordinator or another recovery agent. Nor does it change which records
garbage collection may delete, or when. `tla/RecoveryFairness.tla` models
the order of the passes: whichever records are stuck, every other one is
acted on within a bound of passes, and passes that start from the first
record again leave some never acted on. `lua/test/recovery_faults.sh`
stops one of three shards with more transactions that need it on each of
the other two than a pass tries, and newer ones that do not: the newer ones
are resolved and collected, the blocked ones keep their records and locks,
and once the shard is back they are resolved too. `tarn_info().recovery`
reports the backlog, the age of its oldest transaction, the shards in
backoff and garbage collection's laps (`docs/operations.md`).

Scheduling does not certify clock health or read freshness. Fresh votes
and deletions still obey their admission and retention guards; a record
without the required deletion evidence remains retained. Already-decided
finishing remains independent of new clock certification.

The timing policy (`A`, `S`, monitor gap and drift bounds) and GC high-water
mark live in `_tarn_meta['clock:policy:1']`. Each destructive GC chunk
advances that mark in the same transaction as its deletions; restart and
promotion cannot lower it. Old records also retain at least
`record.ts + A + 2*S`, even if their stored expiry used one margin. Policy
changes and clock discontinuities outside the observation allowance fail
closed.

The clock premise covers the entire relevant retention/admission history:
there are fixed common constants `L` and `U`, with `U - L = S`, such that
every relevant storage clock and timestamp issuer's raw wall at
nondecreasing reference time `r` lies in `[r + L, r + U]`. An absolute error
bound of `S/2` about the same reference is sufficient; an error of `±S` is
not that bound. Current pairwise agreement alone does not establish this
fixed historical band. These are trusted deployment facts, including
initial/common-mode bounds and issuer history; neither quorum replies nor
the peer sampler proves them.

An observation compares raw wall displacement from the **previous logical
wall** with monotonic elapsed time, using the unchanged drift allowance.
Lua checks exact uint64 nanosecond drift and gap budgets, each
`floor(configured_seconds * 1e9)`, with overflow-free subtractions; the old
seconds drift check remains an additional conservative rejection.
Monotonic time must not decrease. After the raw persisted-floor check,
accepted wall time becomes `max(previous_logical, raw_wall)`, including its
exact integer nanoseconds. A small raw backward correction may therefore
be accepted without decreasing the published wall; repeated corrections
remain measured against the logical maximum. The maximum stays in the
same fixed reference band: the raw sample supplies its lower bound, and
the previous logical wall's upper bound cannot increase relative to a
nondecreasing reference. Logical clocks thus retain pairwise skew at most
`S`, preserving the `A + 2*S` retention argument. `LogicalClockExpiry`
checks that refinement and controls for an ungrounded floor and a broken
raw-clock band. It does not establish the external clock premise.

Installing a policy does not reconstruct protocol history already lost by
an older deployment. [Operations](operations.md#clock-health-and-record-retention)
describes the failure states and rollout limits.

Decided finishing is allowed under unknown clock health, but must preserve
inherited receipt history. One sample supplies the local time floor from
the finite raw sample, last valid observation, policy creation and H. An
existing receipt's terminal timestamp is at least both that floor and its
old timestamp; its expiry is at least both the old expiry and the retained
timestamp plus `A + 2*S`. Local floors alone cannot bound a receipt from a
later good-clock leader. `CompletionRetention` catches terminal shortening
that would allow GC, reboot and a fresh abort over already-committed data.

Read freshness no longer relies on an old leader's election-timeout lease.
Before the first strong snapshot, a request obtains fresh quorum vclock
replies, waits for local WAL catch-up and settles its synchronous queue.
An isolated former leader cannot substitute its writable flag or an older
successful barrier. A barrier failure refuses the observation, including a
conditional DML result that writes no WAL. The native/Lua implementation
uses the pinned Tarantool 3.9 empty `LINEARIZABLE` → `READ_CONFIRMED`
composition before any data read; direct `LINEARIZABLE` Vinyl access remains
unsupported. The native replication/API mapping is a trust boundary,
separate from the bounded [quorum model](verification.md#strong-read-freshness-stream-provenance-and-locking-replies-issue-130).

That refinement requires membership, read/write quorum intersection and
WAL/synchronous durability guarantees to remain valid for every in-flight
commit. A privileged write-quorum reduction while `box.commit()` waits can
confirm work already submitted; a precommit configuration check cannot
reverse its acknowledgement or GC effects. Observed unsupported settings
are refused, but arbitrary administrative transitions are outside the
protocol. Drain outstanding work or preserve the guarantees throughout
reconfiguration; see [operations](operations.md#strong-reads-and-storage-rollout).

Reads and local DML require a ready local clock policy and a current local
observation, independently of their data-freshness quorum. They do not wait
for every physical replica's clock. Fresh protocol admission and GC need
additional expiring coverage of the relevant logical shard leaders,
whose clock replies themselves follow a fresh quorum proof. Already-decided
APPLY/ABORT and terminal recovery remain finishable without new clock
certification. No progress or latency bound follows when quorum, relevant
writers or clock health are unavailable.

A first-read certificate is not a final validation certificate: an old
leader may still have an unobserved replacement term and stale data when
another shard returns newer data. Replicated streams therefore obtain a
fresh final prefix in a separate owned child transaction before validating
or locally committing their original read set. Catch-up and settlement
make the replacement history visible to the existing MVCC probe/term
checks; the original caller's view is retained and may be rejected, never
replaced to forget its old reads. `StrongStreamCompletion` checks this
boundary and both omission/read-set-loss controls.

A known demotion produces ER_READONLY before the clock/freshness checks so
the gateway retires its old connection. A step that commits the reads of a stream (a
validation, a local commit, a PREPARE) is refused when the stream began
under an earlier election term (its transaction's number is below that of
one begun once the node saw the current term, §1.5), as when the node was
demoted and elected again while the stream stayed open: the stream may have
missed writes of the leader in between, which no check of its reads would
find. That is the model's `lost`; `BugValidateLostStream` ignores it for
validations, and TLC finds the violation in 15 seconds. (Local commits and
PREPAREs used to rely there on MVCC, and on Tarantool's elections, which
elect no node that misses a confirmed write.) Reads whose stream's
transaction no longer exists are refused too: nothing could validate them.
`tla/StreamMarks.tla` checks how the transaction numbers realize `lost`,
with the yields of the Lua procedures and the premises of the native ones
([verification](verification.md#stream-watermarks-and-the-native-steps-issue-28)).

### 2.7 Ack-on-prepare

With `--ack-on-prepare`, the client is acknowledged as soon as every PREPARE
succeeded (one round trip instead of two); APPLY happens in the background.
TLC shows SQL-level strict serializability is preserved
(`Skew_AckOnPrepare`, `Recov_AckOnPrepare`: SQL readers wait on the W locks),
while direct read-your-writes is lost (`Tradeoff_AckOnPrepare_DirectRYW`).
The same argument covers the default mode when an APPLY keeps failing and
the commit is acknowledged without it.

### 2.8 Findings of an independent review

After the first complete version, an independent code review (a separate
agent auditing the code against the spec, with its own experiments on real
Tarantool instances) found five real bugs, all reproduced and fixed:

1. **Committed writes lost after a long shard outage (critical).** The
   coordinator never recorded COMMITTED, and applied participant records were
   garbage-collected after 30 s without looking at the decision record. If a
   participant applied a transaction while another one was down for longer
   than that, recovery later read the collected record as "never prepared",
   fenced it and aborted the transaction on the other shard. Fixed by the
   record lifecycle of §2.6; the model now covers garbage collection, and
   TLC finds this bug again in `Bug_GCIgnoresDecision`.
2. **Read-only commits validated by a demoted leader.** `tarn_validate`'s
   probe write goes to a data-temporary space, which Tarantool accepts on
   read-only nodes, and SQL servers kept using a demoted leader whose
   connection survived. Fixed: validation, lock checks and commits refuse to
   run on a read-only node and validation checks the election term; an
   ER_READONLY reply marks the connection stale on every code path, so the
   next request finds the new leader.
3. **Autocommit DML applied twice.** A lost connection made the SQL server
   re-send any call once, including `UPDATE ... SET v = v + 1`. Fixed: only
   idempotent calls are re-sent; otherwise the outcome is reported as unknown
   (1180/40003). `tests/faults.sh` reproduces the scenario with a proxy that
   swallows the reply.
4. **Locks stuck in the lock index.** An error inside PREPARE after its
   locks entered the index but before the undo hook was registered left them
   there until a restart. Fixed by registering the undo first.
5. **Lock index rebuilt without pending PREPAREs.** See §2.5.

Extending the model for (1) also paid off directly: the first version of the
GC rules let an expired PREPARE vote NO. TLC found a 13-step trace in which
a re-delivered PREPARE meets a participant whose applied record was already
collected and votes NO, and a slow coordinator aborts the committed
transaction on that participant. Expired PREPAREs now get a third answer,
"expired", that the coordinator treats as unknown.

### 2.9 READ COMMITTED and row locks

Sessions pick their isolation level as in MySQL (`transaction_isolation`,
`SET [GLOBAL | SESSION] TRANSACTION ISOLATION LEVEL`, the next-transaction
forms; the server default is SERIALIZABLE). READ UNCOMMITTED and READ
COMMITTED run as READ COMMITTED; REPEATABLE READ and SERIALIZABLE run
strictly serializable. READ COMMITTED follows InnoDB:

* **Plain reads** are autocommit-style storage reads of the latest committed
  state, one per statement, overlaid with the transaction's own buffered
  writes (an ordered page with `LIMIT` reads its range again from the start
  with a larger limit when it needs more, so it sees one state of the
  range). They take no locks, record no read set and are never validated, so
  they never cause an abort. Like autocommit reads they wait while a
  prepared cross-shard transaction W-locks what they read, because that
  transaction may already be committed and acknowledged (`RCRead`). A
  `SELECT` whose reads need more than one storage page (§1.2) reads them
  in one state instead, as InnoDB's statement reads one view: in a
  read-only serializable transaction overlaid with the transaction's own
  writes, validated when the statement ends. Page by page from the latest
  state, a row moved within an index meanwhile could be missed or read
  twice. Such a statement may therefore fail with 1213 when writes keep
  changing what it reads (after 20 retries), like an autocommit read, and
  as with any 1213 the transaction is then rolled back; short ones never
  do. UPDATE and DELETE read their candidates page by
  page: each is read again under its lock.
* **Row locks** (`tarn_lock`) are taken by writes and locking reads and held
  until the transaction ends. A lock is named by (space, index, key): a row
  by its primary key, or a value of a unique key. Modes are S and X; a
  request that conflicts with a holder or an earlier waiter queues in FIFO
  order (an S→X upgrade goes first). It fails with 1205 after
  `innodb_lock_wait_timeout` (the statement is rolled back, the transaction
  kept, as with InnoDB's default `innodb_rollback_on_timeout=OFF`), at once
  with 3572 under NOWAIT, or is skipped under SKIP LOCKED. A granted request
  waits out prepared transactions' W locks on the key and then returns the
  latest committed row: the read under the lock (`RCLock`). A locking read
  with LIMIT over one index range, in index order, reads its candidates a
  page at a time and locks as it goes, like InnoDB, so `SKIP LOCKED` over a
  long queue stops at the first free rows (`bench/RESULTS.md` has the
  numbers). When that range is an equality prefix of the primary key that
  is all of the WHERE clause, the shard does the scan and the locking in
  one call (`tarn_lock_range`): each page is read as an RC read, each row
  locked as `tarn_lock` locks it and read again under the lock, so the
  statement makes one storage round trip instead of a read and a lock
  request per page (up to 256 rows; the call yields between pages). Under
  `SKIP LOCKED` the page is read without waiting for prepared transactions'
  W locks: a row one holds is skipped under its lock, as a row another
  transaction locks is. The parts of a `UNION ALL` of such reads in a READ
  COMMITTED transaction go out together, one call per shard and lock mode,
  each locking its parts in statement order; under `SKIP LOCKED` or
  `NOWAIT`, which never wait, the calls to different shards run in
  parallel (a request that may wait goes alone, so that the cross-shard
  deadlock detector sees it waiting on one shard).
* **Writes re-read under the lock.** UPDATE and DELETE take candidates from
  the latest committed state, lock each in order (in batches, as far as
  LIMIT needs) and re-check WHERE on the version read under the lock.
  Rows that no longer match are unlocked at once; the new values are
  computed from the locked version, so `SET n = n - 1` never loses a
  concurrent decrement. A row that starts to match after the candidate scan
  is not seen: like InnoDB at READ COMMITTED there are no gap locks. A
  statement that names its rows by full primary key (`WHERE id = ?`, `id IN
  (...)`, possibly with more conditions) needs no candidate scan: it locks
  the keys and reads the rows under the locks in one `tarn_lock` call per
  shard, then re-checks WHERE the same way. Like InnoDB, whose
  semi-consistent read does not apply to unique searches, it waits for a
  locked row even if that row's committed version does not match.
* **Unique keys are locked by value.** INSERT, REPLACE and upserts lock the
  primary key and every unique-key value of each new row, exclusively, and
  read the row holding that value under the lock. Concurrent inserts of one
  value queue; the loser sees the winner's row (1062, its ON DUPLICATE KEY
  UPDATE branch, or nothing with IGNORE), or goes ahead if the winner rolls
  back.
* **Deadlocks.** A shard fails a request with 1213 at once if waiting would
  close a cycle in its own wait-for graph. Cycles through several shards are
  found by the SQL servers, each starting from its own transactions' lock
  requests (issue #26). Every `deadlock_interval` (1 s), a server with
  requests that have waited for 50 ms or more follows the wait-for edges
  backwards from them: it asks the shards where they wait or hold row locks
  for their waits (`tarn_lock_waits`: waiter, wait id, the transactions it
  waits for, and the other shards where the waiter holds row locks, which
  its request named), then the shards where each transaction found waiting
  for one already reached holds row locks, until no new shard comes up. A
  transaction's waiters wait either where it holds the lock or behind it in
  the queue where it waits itself, so the walk finds every transaction that
  waits for the starting ones, directly or through others; and since a
  transaction makes one lock request at a time and takes no lock while it
  waits, the shards its request named are still exact. Every transaction
  of a cycle waits, and its server walks from it, so every cycle is found.
  Each shard is asked once per walk, so a server whose transactions do not
  wait makes no call, and with contention the calls grow with the number of
  waits, not with the number of shards (each server used to ask every
  shard every second). The server then asks the shards of each cycle's
  waits again, and keeps the cycle if each wait is still pending with the
  same wait id *and* still waits for the next transaction of the cycle.
  Each such edge was there at both observations and all the time between:
  a transaction that left a wait's waits-for set can only queue behind the
  waiter again. Every first observation came before every second one, so
  at some moment all the edges existed at once, and the cycle is a real
  deadlock, which lasts until it is broken. Comparing wait ids alone, as
  the first detector did, could keep a cycle through a holder that released
  the lock after its edge was seen and only then began to wait itself. The
  cycle's transaction with the largest id (the same choice on every SQL
  server) is failed with 1213 where it waits (`tarn_lock_victim`) and
  rolled back.
* **Commit.** An RC transaction that wrote on one shard commits with one
  local transaction (`tarn_commit_rc`, `CommitRC`); across shards it uses
  the same PREPARE/APPLY as serializable transactions. Either way the row
  locks are released only once the commit is confirmed (`box.on_commit`),
  and a read-only RC transaction just releases its locks. Its PREPAREs carry
  the time its commit started, so RC transactions have no `max_txn_age`
  limit (an RC transaction keeps no stream open).
* **Savepoints and statement rollback** (both levels): a savepoint is a
  copy of the transaction's write buffer, and so is the start of each
  statement; ROLLBACK TO restores the buffer and keeps the row locks taken
  since, as InnoDB does. 1205 and 3572 keep the transaction, 1213 ends it.
* **Serializable transactions** respect row locks: their commits refuse to
  write a row (or claim a unique value) that another transaction has locked
  (1213; `BugIgnorePLocks`), and autocommit writes wait for the lock. Their
  FOR UPDATE / FOR SHARE also take row locks, but read through the stream as
  before, so those reads stay validated at commit.

**The lock table is volatile.** It lives in the shard leader's memory: a
leader change empties it, and the connection between an SQL server and a
shard owns the locks taken over it, which are released when it closes. A
transaction's later lock requests and its commit on a shard go over the
connection its first lock request used there. Each commit carries the
*generation* of the locks it took on each shard (the lock table's id and
that connection's storage session), and the shard refuses the commit (1213)
if the table was reset or the session is gone; a lock request over a new
session returns a new generation, which the SQL server treats the same way.
A write is never applied after its lock was lost (`BugRCNoLockCheck`). A
request that fails (1205, 3572, 1213) after some of its keys were granted
keeps those locks until the transaction ends, as InnoDB does, and its reply
carries their generation, so that the transaction releases them with its
others even when it was its first request on that shard.

**A lock call's freshness barrier.** Before `tarn_lock` or `tarn_lock_range`
takes a lock, it makes sure this leader holds every write that a quorum
acknowledged before the call began, so that the row it reads under the lock
is the latest committed one. Tarantool's barrier, an empty `linearizable`
transaction, does three things: it collects fresh vclocks from a quorum,
waits until the local WAL has caught up to them, then waits until the last
transaction in the synchronous queue is settled. Lock calls leave out that
last wait (issue #314):
- a round of `tarn_peer_vclock` calls goes to as many of the shard's other
  replicas as a quorum needs, made after the round starts and shared by
  every call that began before it; the replicas that answered the last
  round go first, and the rest are asked if those haven't answered within
  a few round trips;
- the replies of `N - Q + 1` replicas, this one included, are joined;
- the local WAL catches up to them.

On a writable queue owner, the queue holds only the owner's own
transactions whose commits haven't returned. A new leader's PROMOTE settles
the queue before the leader can write, and a newer term's PROMOTE makes an
instance read-only before that term's rows reach its WAL. The call checks
that it is still writable after the barrier, and that its term is unchanged
at its end. `tla/StrongReadFreshness.tla` checks this under those two
premises (`StrongReadOwnerLockCall`). Without either premise, TLC finds a
lock call that misses an acknowledged write. A replica without
`tarn_peer_vclock` (during a rolling upgrade), or fewer replicas configured
than a quorum needs, sends the call to the full barrier. With unrelated keys
in flight, READ COMMITTED transactions committed 20–35% more often on hosted
runners, and about as often otherwise, for up to 10% more TX CPU per
transaction (`bench/LOCK_BARRIER.md`). `TARN_LOCK_BARRIER=queue` on the
storage nodes keeps the full barrier. `auto` runs the full barrier while the
queue is empty, which costs no calls, and the round otherwise.

**A gap between the model and the implementation, found by testing.**
TarnCommit takes a local commit as one atomic step. In Tarantool,
`box.commit()` yields until the WAL (and, with synchronous replication, the
quorum) has the transaction, and until then readers outside it still see the
previous versions of its rows. The first implementation of `tarn_lock`
granted a lock and read the row at once; when an autocommit `UPDATE ... SET
n = n - 1` had checked for row locks, applied its change in memory and was
waiting for the WAL at that moment, the lock read the old value, and the
READ COMMITTED transaction's write then erased the autocommit update. The
concurrent counter test (`tests/sql/rctest.py`) lost 3 to 17 of 3,200
decrements per run. Writers that hold no row lock check for row locks before
they write, so only commits already in flight when a lock is granted can
still change the row: `tarn_lock` now waits for the local commits in
flight at the grant that write the row (`wait_commits`) before it reads,
and the counter test loses nothing. A commit records its writes once it has
done them (`inflight_writes`); until then it may write anything, and every
grant waits for it; afterwards only a grant on its primary key, or on a
unique value its old or new row holds, does. The model splits the local
commit's confirmation off (`infl`, `ConfirmLocal`: other readers still see
the old value until then) and blocks `RCLock` while a commit to the key is in flight; with
`BugRCLockReadsInFlight` TLC finds the lost update in a 5-step trace.

The model's READ COMMITTED transactions (the set `RC`) have a set `LSet` of
keys they lock and read under the lock (their writes are among them); their
plain reads are `RCRead`. A serial order must explain only the values they
read under locks, which orders their writes as under strict two-phase
locking. `NoLostUpdate` checks that every RC write lands on the value read
under its lock, and `RCReadsSeeAcked` that a plain read sees every
transaction acknowledged before it started. Workloads: `Counter` (an RC
read-modify-write of x on one shard, another across both shards, and a
serializable cross-shard read-modify-write of x and y), `Mixed` (an RC
writer of x that reads y, a serializable cross-shard read-modify-write of y,
and an RC transaction that locks y FOR UPDATE), and `Local` (two RC
read-modify-writes of x, one of them across shards, racing a serializable
single-shard one whose local commit may be in flight). Every protection has a switch that TLC must catch:
`BugRCNoLockCheck` (commit without checking that the locks survived: a
failover empties the table and another transaction's write is overwritten),
`BugRCLockIgnoresWLocks` (lock granted while a prepared transaction W-locks
the key), `BugRCReadBeforeLock` (write computed from the plain read made
before locking), `BugIgnorePLocks` (serializable commits ignore row locks)
and `BugRCLockReadsInFlight`. The model gives serializable transactions no
row locks. Those their locking reads take in the implementation only make
other transactions wait, fail or abort (which removes behaviours rather than
adding any), and the reads themselves are validated at commit as before; a
serializable commit that finds such a lock lost aborts, which is always
allowed.

### 2.10 Schema changes

`ALTER TABLE` (issue #16) changes a table while transactions read and write
it, on every shard and with SQL servers whose catalogs lag behind. Ordinary
instant changes retain the stored layout; building an index over a missing
non-NULL fill materializes only the missing tuple suffix.
An engine-only change instead copies an owned replacement space and
rotates physical identities; its additional cutover is described in §2.11.

**Layout.** A column has a field number that never changes. Fields of
columns created with the table are their positions; `bucket_id` follows;
a column `ALTER TABLE` adds gets the next field after the last one, and a
dropped column keeps its field (renamed `_dropped_<n>`, typed `any`, written
as nil from then on). Rows written before a column existed end before its
field and hold its *fill*: the default when it was added (MySQL fills
existing rows the same way, with the type's zero value for `NOT NULL`
without a default). A type change must keep the field's Tarantool type
(integer and unsigned may change into each other), so the stored values
stay valid; the SQL types may differ in ranges and lengths. Changes that
would need every value converted (`INT` to `VARCHAR`, a different
`DECIMAL` scale) are refused. The SQL servers map rows to fields
(`TableDef::encode_tuple`, `Rd::row_of`), and update operations address
fields by number, padding rows older than an added field with the fills.
Direct KV clients use the committed definition's field mapping too: a
materializing PREPARE can append physical fields before catalog publication,
while preserving every value visible through the old layout.

**Fences.** Every table definition has a version (`ver`): the catalog
version of its last `ALTER TABLE`. Every commit request carries, for each
table it writes, the version of the definition its writes were encoded
with, and the shard refuses a request whose version is older than the
table's fence with 1412 (`ER_TABLE_DEF_CHANGED`) before it applies
anything. The check sits in every write path (CommitLocal, CommitRC,
autocommit, PREPARE) right before the writes, with no yield in between.
So a server that has not reloaded its catalog cannot write a row in an old
layout -- which matters: an old-layout full-row write would drop the value
of a newly added column. Its autocommit statements, and the first statement
of a transaction, are re-planned and run again with the new catalog. A
transaction that wrote a table cannot go on with a newer definition of it:
the rows in its write buffer are in the old column order, so its next
statement on that table fails with 1412 and the transaction rolls back (its
commit would meet the fence anyway). One that only read the table goes on
under READ COMMITTED, each statement decoding rows with its own definition;
under SERIALIZABLE the ALTER's DDL aborts the stream transactions that read
the table (memtx MVCC invalidates an altered space), which fail with 1213.
Each such 1412 is logged at info level with what was found: the storage
node names the table, its fence and the write's version (or the missing
index of a read), and the SQL server the transaction's write version
against its statement's, or the error a statement met while the catalog
changed. Outside schema changes these lines should not appear.

**Protocol.** One SQL server drives a change to version V through four
idempotent steps per shard (lua/tarn.lua "Schema changes"):

1. On a vinyl table of an unreplicated shard, BUILD builds the new indexes
   under temporary names (a unique one with a nullable column under its
   own, §2.11) while writes go on: vinyl keeps an index current
   while it builds it, so no write waits for the build, however long it
   takes (but for an index APPLY builds again, §2.11). A memtx table builds
   in PREPARE instead: with memtx MVCC, any
   write committed while an index build yields aborts the build. A
   replicated shard's vinyl table builds in PREPARE too (issue #263).
   Tarantool's vinyl build waits for the transactions already in the WAL,
   not for their quorum. A synchronous write that changed a row before the
   build began, and still waits for its quorum, is neither in the build's
   read view nor caught by its trigger, so the new index never gets the
   row's new key. A replica applying the build's DDL can miss, the same
   way, a write ahead of the DDL that still waits for its quorum. Behind
   PREPARE's fence the table's commits have drained, and writes wait for
   the build.
   A replica's vinyl build also ends with a dump that waits for every
   synchronous transaction the replica has prepared, of any table, and the
   replica holds one prepared until the CONFIRM that follows it in the WAL.
   A DDL row written ahead of such a CONFIRM stops the replica's applier for
   good: it waits for a row queued behind the one it applies (issue #254).
   So while a replicated shard builds a vinyl index, its leader submits one
   synchronous transaction at a time (`replication_synchro_queue_max_size`
   = 1). Each, the DDL included, reaches the WAL only once the ones before
   it are confirmed. Writes to the shard's other tables go on, one in
   flight at a time, until the build ends. Engine changes create their
   shadow's indexes the same way, while the shadow is still empty.
   A build that commits while a write waits for its quorum waits for room
   in the queue. The write's CONFIRM releases it, but its row keeps the
   flag to wait for the queue, so the leader's replay of its WAL holds the
   build until a later CONFIRM. A later DDL on the same table written
   before that CONFIRM would wait for the build for good (issue #331). So
   each build ends with a synchronous write, which returns once confirmed:
   its CONFIRM follows the build's row.
   On a cluster with replicated shards, a change that builds secondary
   indexes copies the table instead of building them in place (§2.11,
   issues #267 and #184): no replica then builds an index on a populated
   space, and the fence covers only the copy's last pass.
   An index on an instant-added column with a non-NULL fill is deferred to
   PREPARE instead: its stored field (or collation weight field) must be
   physically present in every existing tuple. Otherwise the native index
   would hold NULL where SQL reads the fill, missing rows and failing to
   enforce logical uniqueness. PREPARE materializes that suffix before the
   index is built. NULL fills already have the correct native key. A
   change that copies the table pads each row it copies with the same
   suffix instead, while writes go on.
   New lazy indexes are then built while writes go on, when the change
   leaves the columns they read as they are: their writes are captured
   from a short drain on, and their baseline is scanned before PREPARE
   (issue #184, [lazy indexes](lazy-indexes.md#bootstrap-ddl-and-native-writes)).
2. PREPARE raises the table's fence to V in memory, waits until no local
   commit that passed the check is still in flight (`wait_commits`) and no
   prepared cross-shard transaction holds locks on the table (their writes
   were encoded with the old definition and are applied by APPLY of the
   commit protocol), checks the existing rows against the new types --
   rows that end early by the column's fill -- then materializes missing
   indexed fills and builds the indexes BUILD has not (a unique one fails
   on duplicates, 1062). Materializing changes persist their fence and job
   generation before changing rows, so recovery retains it. Writes wait
   while it checks or materializes rows, so it refuses to scan more rows than
   `tarn.cfg.alter_check_rows` (one million by default) on a shard, with
   1846, before raising the fence. A lazy index whose scan ran in step 1
   does not count.
3. When every shard has prepared and any global unique-index fill succeeded,
   APPLY drops the indexes that go, changes the space format, renames
   indexes and the space, and stores the new
   definition, with `ver` = V, in `_tarn_catalog` (where the fence survives
   restarts and leader changes: `FENCE` is rebuilt from it). A materializing
   APPLY resumes its durable prepared/applying state; other APPLYs rerun
   PREPARE first when their in-memory fence was lost. The first shard,
   whose catalog the SQL servers read, applies last: a server that meets
   the fence reads the new definition there and writes with it at once,
   which no shard still applying it must take.
4. The catalog version is bumped; the other SQL servers reload within their
   0.3 s poll, or at once when a statement meets the fence.

During a materializing PREPARE, each bounded transaction saves the row's
first original tuple length in `_tarn_alter_undo` and appends its missing
suffix atomically. Existing fields
(including explicit NULLs) never change. Old physical slots use the committed
definition's frozen fills, even when this ALTER drops those columns; only
new slots use the proposed definition's fills. Old-catalog readers therefore
keep the same logical values throughout PREPARE.

If BUILD, PREPARE or a global unique-index fill fails (a row does not fit, a
duplicate, a timeout), every shard is ABORTed. Temporary indexes are dropped.
ABORT keeps the durable fence while it trims each row to its saved length
and deletes that undo entry in the same transaction. Only an empty journal
allows the aborted tombstone and fence release. A later ALTER can then
reuse the physical slot with a different default safely. APPLY publishes
only a prepared change; after publication, retries remove undo metadata
without changing rows, and late ABORT cannot trim committed data. Every
batch reads the durable version, generation and phase in its native write
transaction, so takeover or abort conflicts with a stale batch. A per-space
reentrant mutex serializes ALTER RPCs across native index builds and other
DDL that yield; cleanup cannot finish while an older build is still running.
The bounded row and DDL-quiescence models are described in
[verification](verification.md).

From BUILD on, a new unique index refuses rows that would break it, so an
undecided write that the finished change would make fail fails at once
(1062), as in TiDB's write-only index state. A decided one cannot fail: a
cross-shard transaction prepared before BUILD may write such a row, and its
APPLY must land. That APPLY drops the index under construction and runs
again; PREPARE then builds the index behind the fence, where the duplicate
fails the schema change instead.

**Jobs.** A schema change -- `ALTER TABLE`, and `CREATE TABLE`, `DROP
TABLE` and `TRUNCATE` (below) -- is first recorded as a job on the first
shard, with one record per table name it touches (an `ALTER TABLE ...
RENAME` touches two). Schema changes of the same table run one at a time;
those of other tables do not wait, which matters since an `ALTER TABLE` of a
large vinyl table may build an index for hours. The job records its phase:
`prepare` until every shard has prepared and any global index fill has
succeeded, then `apply`, or `abort` on failure, written before the first
APPLY or ABORT is sent. Its SQL server touches it every few seconds; every SQL server looks for jobs untouched for
`ddl_job_stale` (30 s, `cluster.json`) at startup and every 10 s, takes one
over, and resumes its recorded phase. A job without a decision reruns
preparation and any global index fill before deciding; `abort` runs ABORT
everywhere, and `apply` only goes forward. A shard that refuses BUILD,
PREPARE or APPLY for a transient reason gets it again, with a growing
pause, for up to a minute: a transaction conflict can roll back a DDL
statement of it, and a replicated shard can be left without a leader for a
while, as when its leader resigns while the followers apply an index build
(issue #267); the new leader may still be applying that build ("the space
is already being modified"), and goes on with the indexes left to build. A
shard none of whose replicas answers is down rather than between leaders,
and fails the step at once. The decision is recorded on the first shard the
same way. A statement whose job is still unfinished, or undecided, then
reports the outcome as unknown (1180).

Writes wait (in the SQL server: the statement is retried, up to the lock
wait timeout) from the moment PREPARE raises the fence until the servers
have reloaded the new definition; reads do not wait. Row checks, and index
builds on memtx tables, happen during that window. An `ADD INDEX` on a vinyl
table of 300,000 rows (`ddltest.py`, reading from disk) took 0.8 s, during
which another server's single-row updates went on (961 of them, none slower
than 39 ms); built behind the fence, the same index held them for the whole
build. The price of the short window is not keeping two layouts writable
at once (F1 and TiDB step through intermediate schema states with leases
instead).

**Why the commit protocol model is unchanged.** The fence only makes
participants refuse requests (a NO vote, a failed local commit) before
they write, which the model already allows at any time; the change itself
waits until no prepared transaction holds locks on the table, so no
prepared write is applied in an old layout after APPLY. An index under
construction likewise only refuses undecided writes; the APPLY it would
refuse runs again after dropping it, which the model sees as an APPLY
taken a little later. `tests/sql/
ddltest.py` alters a table about 300 times in 20 s while two SQL servers
write it (fast-path and read-modify-write autocommits, transfers,
READ COMMITTED transactions) and checks that no acknowledged increment is
lost or duplicated, and `lua/test/run.sh` checks the shard side (fences on
every write path, waiting for prepared transactions, checks with fill
values, temporary indexes, the job records).

**`CREATE TABLE`, `DROP TABLE` and `TRUNCATE`** (issue #30) run as jobs in
the same steps, so that each takes effect on every shard or on none:

* `CREATE TABLE`: PREPARE creates the space and its indexes, which no
  catalog names yet (the SQL servers read the first shard's), and APPLY
  names it in `_tarn_catalog`, on the first shard last. ABORT drops it.
* `DROP TABLE` and `TRUNCATE`: PREPARE raises the table's fence above every
  definition the SQL servers have, *holds* the table, and waits for the
  local commits in flight and the prepared transactions holding locks on it,
  as `ALTER TABLE`'s PREPARE does. The hold works like a W lock of a
  prepared transaction on every row: autocommit reads of the table, and
  READ COMMITTED row locks that read, wait for it; the validation of a
  transaction that read the table fails. APPLY drops or empties the space
  (`TRUNCATE` also stores the definition under a new version, so writes
  encoded before it stay refused) and releases the hold. The fence and the
  hold are stored (`hold:<space id>` in `_tarn_meta`), so they outlive a
  restart or a leader change between PREPARE and APPLY. ABORT releases the
  hold and lowers the fence.

A `TRUNCATE` or `DROP` thus behaves like a cross-shard transaction that
writes every row of the table: no transaction sees it applied on one shard
and not yet on another, a transaction prepared before it is applied before
it (its rows go with the `TRUNCATE`), and a transaction that read the
table before it cannot commit after it. memtx MVCC aborts the transactions
that read a space when DDL changes it; vinyl aborts only those that wrote
it, so APPLY also notes the number of a transaction begun right after it
(`DDL_TXN`; Tarantool numbers transactions as they begin): the stream
transactions below it began before, and their validation fails if their
reads include the table.

The commit protocol model is unchanged here too: a `TRUNCATE` is the
model's cross-shard transaction that deletes every row of the table, with
the hold as the W locks its PREPARE takes after the table's own drain, and
APPLY as its writes; the model's validation of reads (the probe write of
§2.4) is what that number restores for vinyl. A `DROP` is a
`TRUNCATE` after which the table is gone; a `CREATE` writes nothing a
transaction could have read.

`tests/ddlfaults.sh` checks the failures: with a shard down, each
statement fails and its job is rolled back once the shard is back (the
created table exists on no shard; the dropped or truncated one keeps its
rows); with a shard killed while it applies (a test hook holds its APPLY),
the statement reports an unknown outcome and the job is rolled forward on
every shard once the shard is back.

### 2.11 Tables on disk (vinyl)

A table is a memtx space (every row in RAM) or, with `ENGINE=vinyl`, a vinyl
space: an LSM tree on disk with a RAM cache, for data larger than RAM
(issue #23). `--default-engine` decides what `ENGINE=InnoDB` and tables
without the option get. The commit protocol's own spaces stay in memtx:
since Tarantool 3, one transaction may write memtx and vinyl spaces when
memtx MVCC is on, and checked on Tarn's build, a transaction that either
engine moves into a read view refuses writes in both, and its reads stay
consistent across them. So PREPARE, APPLY and the local commits write
their records and the rows in one local transaction whatever the engine,
and `tarn_validate`'s probe write detects overwritten vinyl reads as it
does memtx ones (§2.4).

**Yields.** What vinyl changes is that a read which misses the cache yields
while the page is read, and so may a write (an insert's duplicate check).
The model takes each commit step -- CommitLocal, CommitRC, autocommit
writes, Prepare -- as one atomic action, and on memtx the implementation
was atomic simply because nothing in it yielded before `box.commit()`. Each
step is now split (lua/tarn.lua "Yields"):

1. the storage reads and writes, inside the step's local transaction: they
   may yield, and MVCC aborts the commit if anything they read is changed
   by another commit before this one is prepared;
2. then, in one section that does not yield (`atomic`), the checks --
   definition fence, row locks, prepared transactions' locks, unique values
   -- the lock-index updates and the start of `box.commit()`, which
   prepares the transaction before it waits for the WAL.

The final planned-write guard obtains the current replication mode while
checking the control spaces, then checks every planned space with that mode.
This value belongs only to that nonyielding invocation: it is never retained
through a data access, quorum wait or later request. Independent space guards
still inspect the current mode themselves. Clock, writable and per-space
checks keep their order; this removes repeated metadata inspection, not a
freshness barrier or a commit round trip (#186).

The step's atomic action in the model is at the second part: the checks see
the state the commit is prepared in, and the reads are still current then
(else MVCC aborts it). Local commits also register as in flight before the
first part, so that a row-lock grant or a schema change that starts while
one runs waits for it. The storage tests run with `TARN_CHECK_YIELDS`, which
makes an atomic section that yields fail its step, and hold steps at their
yield points (`tarn_test_hook`) to run another step in between: two PREPAREs
of one row, a local commit and a PREPARE, an autocommit write and a row
lock, a local commit and a schema change.

**Autocommit reads.** A memtx scan and its W-lock check see one state
(SnapshotRead). A vinyl scan may yield, so it runs inside a read-only
transaction instead: MVCC gives it one snapshot, taken at some moment while
it ran. Its check then covers the W locks held now and every W lock taken or
released while it ran (a history the lock index keeps while such a read is
in progress). When none covered what the scan read, no prepared transaction
held a lock on those rows at any moment of the scan, so the snapshot is a
state in which SnapshotRead could have read the same rows; otherwise the
read waits for the lock and runs again. Checking the current locks only
would not do: a cross-shard transaction prepared and applied here during
the scan may have been read by another transaction that this read also
sees, while its write here is missing from the snapshot.

**Schema changes.** On an unreplicated shard, `ALTER TABLE` builds a vinyl
table's new indexes before it fences the table's writes (§2.10), so an
`ADD INDEX` on a large table does not hold its writes for hours (but see
the unique indexes APPLY builds again, below). On a
replicated shard an index built in place costs twice. The leader builds it
behind the fence, because Tarantool's vinyl build can miss a write still
waiting for its quorum, and a replica applying the build can stop behind
one for good (issues #263 and #254). And each follower builds the index
again in its applier, which acknowledges nothing until it finishes: the
shard's synchronous writes wait for the first follower to finish, and a
build that takes the followers more than twice `replication_timeout`
makes the leader resign under strict fencing (issue #267).

So on a cluster with replicated shards, a change that builds secondary
indexes copies the table instead, through the engine change's copy below,
in the table's own engine. That takes new indexes with drops and renames of
others, global and lazy ones among them, columns the same statement adds,
renames or drops, and checks of existing rows against a narrower type or
`NOT NULL`, which the copy applies to each row it writes (issue #184), and
a rename of the table, which it publishes the copy under (issue #292); but
no change of the primary key, nor one that makes a global index. It takes
new lazy indexes on columns the statement neither adds nor retypes, unless
it also materializes fields or renames the table (below). The
new space gets every
index, and the new format, while it is empty, and the rows reach it in
ordinary batches, which followers apply and acknowledge at once. When an
index needs a field that older rows lack (an instant-added column's
non-NULL fill), the copy pads each row it writes, from a page or the final
pass, with the fills a materializing PREPARE would write (`pad`, issue
#184), so such a change needs neither that fence nor
`tarn.cfg.alter_check_rows`. The final fence rereads only the keys written
during the copy. The copy needs room for a second copy of the table until
the change is published, and writes every row once more through the WAL
and replication. `index_build` in `cluster.json` decides: `auto` (the
default) copies on a cluster with replicated shards, `copy` always does,
and `in_place` never does. A replica that does not answer
`tarn_engine_rebuild_capabilities`, for a change of the stored layout
`tarn_engine_rebuild_format_capabilities`, for a table with global indexes
`tarn_engine_rebuild_aux_capabilities`, for a table with lazy indexes
`tarn_engine_rebuild_lazy_capabilities`, for a change that makes them
`tarn_engine_rebuild_lazy_made_capabilities`, for one that checks rows
`tarn_engine_rebuild_checks_capabilities`, or for one that drops global or
lazy indexes `tarn_engine_rebuild_drops_capabilities`, makes the change
build in place.

Built in place on a replicated shard, writes to the table wait for the
build however long it takes (it is not bounded by
`tarn.cfg.alter_check_rows`), the shard's other synchronous writes go one
at a time, and the followers' builds hold them longer, as above. A
build the leader had started would still commit on it after it resigned, since
Tarantool checks that a node is writable only as a statement starts: an
asynchronous DDL row the replica set never gets, which splits the old
leader from it (issue #271). So before each further build the leader
waits until a quorum of the replica set has applied what it wrote, and
each build runs in a transaction that commits only if the node is still
writable once it has built, with no yield in between. A leader that
resigns while it waits or builds refuses the build (ER_READONLY) and
writes nothing, and the next leader goes on with the indexes left
(`tla/ReplicatedBuildFence.tla`). A follower that does not get the DDL row
before the shard's next election still refuses it if the new leader lacks
it, because the row is asynchronous. That is Tarantool's default for DDL,
and Tarn keeps it: a synchronous build would have to reach a quorum within
`replication_synchro_timeout`, and followers acknowledge it only once they
have built it. Issue #267 makes this likelier, since a node elected while
it applies a build writes the row after its PROMOTE. A change that checks
existing rows (a narrower type, `NOT NULL`) and builds no index still
checks them behind the fence, and is refused above
`tarn.cfg.alter_check_rows` rows per shard.

**Unique indexes with a nullable column (issue #305).** Tarantool's vinyl
loses entries from such an index once it alters the index in place, which
it does for a rename, and for every index of the space when a new format
lowers the field count every row must have (`min_field_count`).
`vinyl_index_update_def()` copies the index definition's `cmp_def` over
the LSM tree's. That undoes the `unique_part_count` that `vy_lsm_new()`
resets, so that two statements compare equal only if their primary keys
are equal too. From then on, a transaction that deletes a row and inserts
another with the row's key (an `UPDATE` of the primary key, say) leaves the
index without the new row: one statement overwrites the other in the
transaction's write set. The index then neither finds the row nor refuses
a duplicate of its key. So in place (lua/tarn.lua `M.alter_unsafe`):

- BUILD and PREPARE build such an index under its own name when no index
  of the table has that name, and APPLY has nothing to rename. Until APPLY
  the catalog lists no index of that name, which tells the shard that the
  index is still building, for ABORT and for a decided transaction's row
  it refuses (§2.10).
- When an index the change drops still holds the name (a change that makes
  a column of a unique key nullable rebuilds the key under the same name,
  for one), BUILD and PREPARE build it under a temporary name. Once the
  old index is gone, APPLY drops it and builds it again under its own
  name, behind the fence. APPLY does the same for every new such index
  when the change's format lowers the `min_field_count`, after the format.
  Each was built from the same rows, so it builds again. Before it drops
  one, APPLY stores the table's fence, so that a restart or a new leader
  still refuses writes made with the old definition while the key has no
  index. Writes made with the new one wait too, since the first shard,
  whose catalog the SQL servers read, applies last (§2.10). So writes to
  the table wait for that build, as for a build in PREPARE, with no
  `tarn.cfg.alter_check_rows` limit. One longer than the RPC timeout
  reports an unknown outcome (1180), and the job finishes in the
  background. A change that copies the table builds nothing at APPLY.
- BUILD and PREPARE refuse (1846), before anything changes, a change that
  would alter such an index the table already has. That is `RENAME INDEX`
  of one, or a format that lowers the `min_field_count` while one stays.
  Only the collation weight field of a `NOT NULL` case-insensitive indexed
  column can lower it, by being dropped or made nullable: it is the last
  field after `bucket_id` that every row has. Dropping the key and adding
  it again in the same statement (under the new name, for a rename) builds
  it anew instead.

A copy (above) creates every index of the new space under its final name,
and renames spaces only, which alters no index. A key that an earlier
version built in place, renamed or altered by such a format loses entries
on every node until the node restarts from a checkpoint taken after that
change, and entries it lost stay lost: drop and add each such key again
([operations](operations.md#vinyl-unique-keys-altered-before-issue-305)).
A change prepared by an earlier version and applied by this one goes on
in place, with a warning in the log.

**Online engine changes.** A separate `ALTER TABLE ... ENGINE=memtx` or
`ENGINE=vinyl` creates an owned shadow with a fresh space ID. The source
remains authoritative while confirmed primary-index pages are copied;
source on-replace capture records conservative old/new primary keys before
a write can commit. Rollback may leave extra keys, but no unconfirmed
payload is replayed. Capture is installed before a prefix drain. A capture
lost before PREPARED, by a term change or a restart, is rebuilt from its
durable copy (below); one that can't be discards the incomplete baseline
and starts a new copy generation.

The shadow gets its secondary indexes, including their sparse native IDs,
while it is empty, before the first page (issue #267): no replica builds an
index on a populated space, and the final fence builds none. A unique
index on the shadow can meet a stale copy during the copy: a row whose key
a write has touched since it was copied may still hold, in the shadow, a
value another row has taken. When a page's row has a unique value that the
copy of such a row holds, that copy leaves the shadow and the page's row
goes in; the dirty row comes back in the final pass. When the holder is the
copy of an untouched row, the change fails with 1062, since both rows held
the value in the confirmed source the page came from (only a unique index
the change adds can meet that). So the copy adds no key to the final pass:
only writes do, within the capture's limits. A final persistent hold/fence
drains old work, including decided APPLY. Then every dirty key
leaves the shadow before the dirty keys' confirmed rows go back in, so a
conflict there is a duplicate in the fenced source (1062); putting the
dirty rows back one at a time would meet stale copies, as when two rows
swap values (`tla/ShadowUnique.tla`). Fresh global/lazy copies are filled
behind the fence. PREPARED certifies that complete image; APPLY and
restart retain it rather than recopying it.

Catch-up passes (issue #184) keep the capture, and so the final fence,
small. A pass takes the keys captured so far and leaves a fresh set to the
writes from then on. The writes noted in its set may still be in flight.
The pass waits for a caller still in its commit (the commits in flight, Lua
and native). A write whose caller left it detached is in the synchronous
queue: the pass then writes a marker, the count of its passes in the job's
record, which commits only once every entry ahead of it in the queue has,
so confirmed reads after it see those writes. A pass takes no transaction
cut: a cut waits for an empty queue, which a table under steady writes may
not have, and holds up the engine's other transactions meanwhile. Then, as
the final pass does, every key of its set leaves the shadow before their
confirmed rows go back in. A copy of a row that holds one of their unique
values leaves if a write to it began since the swap (its key is in the new
set), and is otherwise a duplicate in the source (1062). Writes go on
throughout. A pass that fails puts its keys back into the capture, within
the capture's limits; past them the capture is lost, and the copy starts
over.

Passes run during the copy whenever the capture holds `engine_catchup_keys`
keys (16,384, and at most half of `engine_dirty_keys`), so a busy table
outgrows its capture only by writing more than `engine_dirty_keys` keys
during one pass. After the copy they run until the capture holds at most
`engine_fence_keys` (1,024), which bounds what the final fence rereads;
PREPARE runs them too before it fences. Writes that outpace the passes fail
the change with 1205 rather than fence writes for longer: either
`engine_catchup_passes` (16) passes before the fence that don't get there,
or as many passes in a row during the copy after which the capture still
holds `engine_catchup_keys` keys. Once every shard's BUILD has returned,
and the online lazy build after it has ended, the SQL server sends BUILD to
every shard again before PREPARE (a catch-up round, issue #184). A shard's
copy whose BUILD returned first runs its passes there, over the writes
since, or copies its table again if its capture outgrew its limits
meanwhile, while no shard has fenced its writes. Before the round, PREPARE
did that work after the shards whose PREPARE was quick had fenced theirs,
which then waited for it. Writes during the round itself are left to
PREPARE's passes. `tla/EngineCopy.tla` models the passes
(`BugPassWithoutSettle`, `BugPassDropsKeys`, `BugAbandonLosesKeys`), and
`tla/ShadowUnique.tla` their unique conflicts (`BugPassHolderOldSet`,
`BugPassInPlace`).

A copy's BUILD and PREPARE run in slices (issue #184). The SQL server
passes a slice with each call (`ddl_step_slice`: a quarter of its storage
RPC deadline, at most 30 s). Once a call has run that long, from its
start, the wait for the table's serial lock included, it returns
`["ok", "more"]` at the next page or pass, and the SQL server sends it
again. What the call did is durable, the shadow's rows and the cursor, or
in the capture, which the next call goes on with. So the budgets go on
across calls: a step's passes before the fence count in the capture (BUILD
has its budget, and PREPARE one of its own once BUILD is done), and the
copy's restarts in the job's record, until the copy reaches the end of the
table. A pass at the fence covers up to `engine_dirty_keys` keys after the
slice, which the default slice leaves room for. Before slices, the SQL
server sent one call to copy the whole table. A call past
the RPC deadline (120 s) was sent again while the first still held the
table's serial lock, and the ALTER failed with 1205 when the first took
longer than that deadline and the lock wait together. Storage from before
ignores the slice, and an SQL server from before sends none.

The capture is durable too (issue #184), so that a capture lost before
PREPARED (a restart, a leader change, a status change) no longer starts
the copy over:
- **Keys.** Each write to the source notes its keys in a space of the
  source's engine named after the capture's token
  (`_tarn_engine_capture_<id>_<token>`), in the write's own transaction,
  with the generation of the passes it was written in. A write rolled back
  leaves no entry, and a replica's applier notes nothing: the leader's
  entry arrives with its write.
- **Generations.** A pass's swap starts the next generation. Once the pass
  has reread its keys, it records the generation it settled in the job's
  record. A node binds the durable capture before it admits a write to the
  table, while the copy takes writes and may resume, at the generation
  after the settled one: a new leader, or one restarted, too.
- **Holes.** When the holder rule takes a captured row's copy out of the
  shadow, the same transaction notes that key as a hole, in a space of the
  shadow's engine (`_tarn_engine_holes_<id>_<token>`).
- **What a pass clears.** The capture in memory also holds the keys of
  writes that rolled back. A pass, and the final pass, clear and reread
  only the keys the durable capture notes above the settled generation, as
  a key or a hole; the others' copies are the source's rows.
- **Resume.** A BUILD or PREPARE that finds the capture lost rebuilds it
  from the keys and holes above the settled generation. It installs a new
  capture in memory, which notes the writes from then on. Then, as a pass
  does, it waits for the commits in flight and writes a marker (the count
  of its resumes in the job's record). Then it reads the durable capture a
  page at a time, and the copy goes on from its cursor; a PREPARE behind
  its fence goes on with its final pass. Until the durable keys are in the
  new capture, it is not the copy's: a resume that fails part way (a
  deadline, another job's cut) leaves it lost, and so does one whose
  capture is lost meanwhile, to a status change for one (1213). The step
  sent again resumes again.
- **Pruning.** A resume and a pass skip the entries and holes up to the
  settled generation. Once the durable capture has noted more than twice
  `engine_dirty_keys` keys since it was bound or last pruned, a pass that
  settled deletes them. It then holds about the keys written since the
  passes before, which a resume reads. A page's deletes go in one
  transaction, and each delete reads its entry first, in that transaction.
  A write that notes the key again either commits before it, and the
  delete sees the newer entry, or after it, and puts its entry back;
  otherwise the transaction fails with a conflict (memtx MVCC and vinyl
  alike). The pruning is best effort: an entry left over is one that a
  resume skips.
- **Starting over.** Past the capture's limits, or with no durable capture
  (one an older node began), the copy starts over, as before. Its record
  says so first (no step resumes it then). Then the writes stop noting
  their keys in the durable capture, and the copy's cut waits for those
  that did, before it drops the spaces: dropping a space aborts an open
  transaction that wrote to it. ABORT stops them before its cut too.
- **Every replica.** A leader that does not note its writes would leave a
  later resume short of them. So the SQL server marks a copy durable
  (`engine_change.durable`) only when every replica answers
  `tarn_engine_durable_capabilities`; otherwise the copy keeps its capture
  in memory only, as before, and the SQL server logs the replica that does
  not answer. The production profile grants the procedure.

Both spaces take ids below the SQL server's (from 10001 up), are
synchronous like every `_tarn_` space of a replicated shard, and are
dropped with the copy: at cleanup, ABORT, or a new capture. A write to a
table under copy writes one row more, its key's entry.
`tla/EngineCopy.tla` models the durable capture, with the resume in two
steps, the binding again at a restart, the pruning, and a reset in two
steps. Each of the following loses or keeps stale a row of the copy:
- `BugCaptureNotDurable`;
- `BugResumeBeforeSettle`;
- `BugSettleBeforeReread`;
- `BugNoGenerationBump`;
- `BugClearUnnoted`: a pass clears a key whose write rolled back;
- `BugHolderNoHole`;
- `BugResumeFailKeeps`: a resume that fails goes on with its new capture;
- `BugRebindAtSettled`: a binding again at the settled generation;
- `BugPruneUnsettled`: pruning the generation after the settled one;
- `BugUnbindEarly`: a reset that stops the writes from noting their keys
  before its record says that the copy starts over.

A rebuild for an ALTER that also changes columns (issue #184) creates the
shadow with the ALTER's format, and passes every row it writes, from a page
or the final pass, through one function: the row itself, or the row padded
to the fills its indexes need (`pad`, kept in the job's record so that a
new copy after a capture loss pads alike). Rows reach the shadow only that
way, so the models' rows can be read as the padded ones, and what they
show for the copy holds for it: PREPARED certifies the padded image of the
fenced source, and a unique index the change adds fails it with 1062 only
for a padded value two rows held at once (a fill that rows share, for
one). The descriptor of such a rebuild says so (`rebuild = 'layout'`
rather than `true`): storage from before layouts refuses it at every step
(1210) rather than copy the old layout under the new definition, and the
job stays until a node that knows layouts ends it. An engine change keeps
the stored layout and the table's name: a descriptor that asks for another
layout or a rename is refused before any copy begins. ABORT checks none of
that, so a refused job still ends: it leaves a tombstone, which a late
BUILD of the job meets. (A definition named after neither the table nor a
rebuild's new name is malformed, and refused at every step.)

A rebuild may rename the table (issue #292), as `ALTER TABLE ... RENAME
TO ..., ADD INDEX ...` asks: its descriptor's `rename` is the new name,
which its definition has too, and no table may have it yet (else 1050).
APPLY gives the new space the new name, and the catalog's transaction moves
the table's entry from the old name to the new one; until then the table
is the old space's, under the old name, and ABORT leaves it so. The SQL
servers find it under the new name once they read the new catalog, as
after a rename in place, and a statement on the old name then fails with
1146. Storage from before such rebuilds takes the descriptor for a
malformed one, its definition named otherwise than the table, and refuses
it at every step (1210), ABORT too, as it does a layout it does not know:
so the SQL server copies only when every replica answers
`tarn_engine_rebuild_rename_capabilities`. A rename along with a
new lazy index builds in place: the lazy index's online build binds the
old space by the table's name.

A rebuild may check rows against a narrower type or NOT NULL (issue #184),
as the in-place change checks them behind its fence: a narrower integer
range, fewer characters or decimal digits, no NULL, with the column's fill
for a row that ends before its field. The copy checks every row it writes
to the shadow, from a page, a pass or the final pass. A row written during
the copy is written to the shadow again by a pass or the final pass, so
every row of a prepared copy was checked after its last write. A row that
fails fails the change with the error the in-place change gives (1265 or
1264), naming the row by its position in the shard's primary-key order,
and ABORT leaves the table as it was. There is no row limit: the checks run
while writes go on. A row made invalid and valid again before a pass or
the final pass reads it fails nothing. Storage from before such rebuilds
refuses the descriptor before its copy begins (1210), so the SQL server
copies only when every replica answers
`tarn_engine_rebuild_checks_capabilities`. `tla/EngineCopy.tla` models the
checks: a page, a pass or the final pass that writes a row without checking
it (`BugPageUnchecked`, `BugPassUnchecked`, `BugTailUnchecked`) leaves a
prepared copy with a row the checks refuse (`CheckedImage`). A change that
checks rows and builds no index still checks in place.

A rebuild keeps the table's global unique indexes (issue #184), where an
engine change makes new ones and fills them behind its fence. Their
entries hold the key and the row's primary key, which the copy keeps, so
both definitions write the same spaces, each fenced with the table's
definition: the old one's writes are refused from PREPARE on, and readers
of these spaces need no dooming at publication. A global index space is
named after the space of its table (`_tarn_uix_<space id>_<index id>`),
by which the storage finds it for DROP, TRUNCATE, drains and bucket moves
(`UIX.spaces`), so APPLY renames the kept ones after the new space once
the old one has given the table's name up, repeatably by ID, before the
catalog names the new one; until then, `UIX.spaces` finds them through the
catalog entry of the table whose name the space has (`EngineCutover`:
`KeptFound`). A rebuild that renames the table renames them before the new
space takes the new name, under which no catalog entry is until the
catalog's transaction: a lookup through the new space finds them by their
own names then (`BugRenameBeforeKept`). Such a rebuild
says so (`rebuild = 'aux'`): storage from before it refuses the job at
every step, rather than leave the spaces under names nothing finds them by.
It must keep every global index of the table but those the change drops
(below), each under the name the new definition gives it after the new
space, which no other space has (the index id in a name may change: an
index on a column made nullable gets a new id), and make none. A
descriptor that asks otherwise, and a rebuild of a table with global
indexes that does not say so, are refused before the copy begins.

A rebuild keeps the table's lazy indexes too, where an engine change makes
new generations and bootstraps them behind its fence. A lazy index's
target, its entries, the outbox and delivery name its generation, never
the table's space. Of what names the space, a ready generation's
descriptor (`_tarn_lazy_defs`, its base and its spec's `base_space_id`)
and the table's capture (`_tarn_lazy_capture`) stay; PREPARE's drain ends
the reservations of transactions prepared on the old space, the rebuild
refuses a generation still built online, and cleanup clears the old
space's entries in the legacy version ledger. So writes to the old space
before the fence and to the new one after publication go to the same
generation, and nothing is copied into its target. APPLY's catalog
transaction moves the capture to the new space and binds the kept
descriptors to it, so that the new space's writes are captured from
publication on and a later change of the table finds them bound to it
(`EngineCutover`: `KeptLazyBound`). The registry of captured spaces, each
shard's cache of them, follows the space each catalog entry names, not
the one that has the table's name, which the renames change before the
catalog commit. A registry read while that transaction waits for its
quorum sees the state before it and may still be in use once it is
confirmed, so until then it takes the new space as pending, which refuses
its writes, as it does an engine change's through its new generations'
descriptors (`KeptLazyCaptured`); APPLY reads it again once the
transaction returns. ABORT retires none of the kept generations
(`KeptLazyAlive`). Such a rebuild says so (`rebuild = 'lazy'`, which keeps
any global indexes too): it must keep every generation bound to the table
but those the change drops (below), each ready, built and published, with
no build of it in progress, as the new definition names it but for the
space, and change none. A rebuild of a table with lazy indexes that does
not say so is refused before the copy begins.

Such a rebuild also makes the lazy indexes the change adds, as an ALTER in
place makes them. Before the copy begins, the SQL server builds each new
generation online against the old space (`tarn_lazy_start`, then the
baseline scan while the old space's writes are captured for it): its
descriptor and online capture name the old space (`L.made_def`). The copy
then keeps those generations as it keeps the others; its descriptor names
them (`lazy_made`), its record lists them (`made_lazy`), and the registry
takes the new space as pending for them too (`KeptLazyCaptured`). PREPARE
takes them for the job's current worker. A scan that has not ended, on a
shard where the online start was refused or where a replica does not
capture building generations, goes on behind the copy's fence in the
coordinator's batches, as in place, within `tarn.cfg.alter_check_rows`,
which the copy checks as it begins and again in PREPARE. READY follows
their deliveries, and APPLY's catalog transaction binds them with the kept
ones (`MadeBound`). A coordinator from before such copies sends neither
those batches nor READY, so APPLY does both for generations no READY made
ready: it ends the scan, waits for the deliveries and marks them ready
before it publishes, and otherwise refuses for now (1213), going on from
the scan's durable cursor when it is sent again (`MadePublished`). ABORT
retires them, and writes a retired descriptor for one never started, so
that a late start of the job's build finds it retired
(`AbortedMadeRetired`); it retires none of the kept ones. The build
reads the old space's rows as they are stored, so a new lazy index may
read no column whose stored field, weight, type or collation the change
alters, and the change may materialize no field: a descriptor that names
generations it makes and materializes is refused at every step. Storage
from before refuses a copy that makes generations before it begins, and
the SQL server sends one only when every replica answers
`tarn_engine_rebuild_lazy_made_capabilities`.

A rebuild drops the global and lazy indexes the change drops (issue #184)
as an engine change retires all of its table's. Its descriptor names them
(`uix_drop`, `lazy_drop`), and its record puts their spaces in the
source's group. Until PREPARE they take the table's writes as before.
PREPARE holds their spaces with the table's and fences them, so that the
old definition's writes no longer reach them. Publication dooms their
readers with the table's, APPLY's catalog transaction retires the dropped
generations, and cleanup drops the dropped global index spaces before the
original space; a write that still names one is told to retry (1412), as
for the original. ABORT leaves them as they were (`EngineCutover`:
`RetiredOnlyUnnamed`, which an ABORT that retires them and a retirement
before the catalog commit each break). The copy refuses, before it begins, a descriptor
that would drop a space that is not one of the table's global indexes, or
a generation that is not live and bound to the table or that it keeps or
makes, and one that drops either kind without saying that the table has
it (`rebuild = 'aux'` or `'lazy'`). Every step, ABORT included, refuses one
whose lists are not lists of IDs, which its record would take. A lazy
index on a column made nullable gets a new index id, and so a new
generation: the copy drops the old one and makes the new one. Storage from
before refuses a copy that drops indexes before it begins, and the SQL
server sends one only when every replica answers
`tarn_engine_rebuild_drops_capabilities`.

The global job's confirmed APPLY decision precedes native renames and
catalog publication. Recovery uses the explicit old/new IDs even if a
rename committed before its catalog update. Catalog observations bind SID,
definition JSON and bucket-index ID from the same committed definition,
rather than resolving a public name that native DDL is changing. Holds and
stream watermarks cover the old/new strong object groups, including old
global-index-only misses. Publication retires obsolete auxiliary
generations, then repeatable cleanup drops the original spaces and
releases holds. A published-but-not-cleaned receipt must finish that work.

AUTO_INCREMENT and hidden-row-ID counters retain a stable logical ID;
central storage aliases protect old gateway calls after the physical SID
changes, including later catalog JSON roundtrips. Lazy bucket counters and
outstanding obligations retain their own history. Shadow/cursor writes use
zero-delta instances of the existing terminal-ticket helper: an RPC ending
does not erase a detached native transaction. Reset, cleanup and
certification wait for actual terminal effects and the native queue cut.
`EngineCopy` and `EngineCutover` check bounded refinements, composed with
the existing commit, DDL and bootstrap premises; native MVCC, callbacks and
replication still require runtime evidence ([verification](verification.md#online-engine-copying-and-publication-issue-57)).
See [operations](operations.md#online-engine-changes) for capacity, pause
and raw native-read limits.

**Performance.** Cached, vinyl tables served 73–89% of memtx's throughput
in sysbench. With data ten times the cache, point selects ran at 72% of the
cached rate and single-row writes kept theirs, at 2.9× and 4.4–6.2× TiDB's
with the same data ten times its block cache
([bench/RESULTS.md](../bench/RESULTS.md); data on tmpfs, so these leave out
disk latency). [Sizing](operations.md#sizing) gives the memory and disk a
vinyl shard needs.

**Limits.** Replica bootstrap and backups copy a shard's whole data set
(issue #56). Engine changes copy whole tables, without hot/cold range
partitioning. Shared storage-side [vinyl write admission](operations.md#vinyl-write-admission)
uses estimated credit during pressure; it is not a native-memory or
disk-bandwidth reservation.

### 2.12 Bucket moves

A bucket is the unit that moves between shards (issue #24): to add a
shard, to remove one, or to take load off one. Every protocol above assumes
that a row never changes shards, so a move has to keep three things true. A
request routed with an old map must not be served by a shard the bucket has
left. A serializable transaction whose reads covered the bucket must not
commit across the move: a scan of every shard that read the old shard
before the move and the new one after would see the bucket's rows twice,
and in the other order not at all. And the locks on the bucket's rows --
prepared transactions' locks and READ COMMITTED row locks -- must not be
left behind on the old shard, where nothing would check them any more.

**The protocol.** One SQL server drives a move of bucket *b* from shard S
to shard R in steps:

1. *Copy*: the rows of *b* are copied to R while S keeps serving them; R
   keeps the copy aside, where nothing reads it.
2. *Fence*: from now on S refuses writes to rows of *b*, row locks on them,
   and PREPAREs that read or write them (read locks taken now would hold
   the move up); it breaks the row locks held on them, so that their
   transactions can no longer commit. R *holds* *b*: the validation of a
   read that could cover a row of *b* there fails. Then S waits until no
   prepared transaction holds a point lock on a row of *b* and no local
   commit that writes one is in flight, and the changes made since the
   copy are copied.
3. *Send*: S deletes the rows of *b*, and from then on refuses requests for
   it; their servers load the new map and route them again.
4. *Receive*: R inserts the copy, owns *b* and releases the hold.

Between the send and the receive the rows are on no shard: requests for
them are refused everywhere and retried until R has them. A move that
cannot drain in time is given up before the send, which releases the
fence and the hold.

**Why each step is needed.** Apart from where rows are, a move changes
nothing a transaction can see: it is a cross-shard transaction that
deletes the bucket's rows on S and inserts them on R. MVCC treats it as
one. A stream that read a row of *b* on S, or scanned a range of an index
there that held one, fails its validation once S deletes them, and one
that scanned a range of R that they fall in fails once R inserts them. The
hold covers the time in between: a transaction that scanned R before the
rows arrived and S after they left saw them nowhere, and its validation
on R comes after its scan of S, so after the send -- while R holds the
bucket, or after the insert. The fence and the drain keep the copy
current: a local commit in flight when the last copy is taken, or the
APPLY of a prepared transaction, would write a row on S after it was
copied, and the write would be lost. Point read locks are drained too: a
prepared transaction may already be committed, and its read locks protect
what it read until then, which after the move a writer on R would not
see. A scan's read locks (a range on every shard) are not waited for: the
scan read R as well, so it holds them there too, and both its PREPAREs
come before the send.

**The model.** TarnCommit.tla gives every row a place (`place`). A request
reaches the shard it was routed to, which refuses rows it does not own; a
read of a row where it no longer is finds nothing there (`Gone`), which
the read's validation catches as a changed read. Scans (`SSet`: a range
read on every shard, as a lookup by a non-unique secondary index or a full
scan) record what they saw on each shard, and `StrictSerializable`
requires a scan to have seen each row exactly once, with the value the
serial order gives it. The move's steps are `MoveFence` (the fence, the
broken row locks, the hold), `MoveDrained` (the drain and the last copy),
`MoveSendFlip`, `MoveRecvFlip` and `MoveAbort`; the copy before the fence
changes nothing a transaction can see. Two workloads move row x from shard
A to shard B: *MoveScan* (a scan of both shards; a blind write of x, a
local commit wherever x is, like an autocommit `UPDATE`; and a
read-modify-write of x and y, through PREPARE/APPLY before the move and a
local commit after it) and *MoveRC* (READ COMMITTED read-modify-writes of
x, one of them across shards, and a serializable one whose local commit may
be in flight when the move fences x). TLC finds a 9-step counterexample for
each switch:

| Switch | Counterexample |
|---|---|
| `BugMoveNoDrain` | a local commit that writes x is still in flight when the move takes its last copy: B gets the value before it, and a transaction that starts after the commit was acknowledged reads x without it |
| `BugMoveNoHold` | a scan reads B before x arrives and A after x left, validates both, and commits without x |
| `BugMoveServeStale` | a write of x routed with the old map reaches A after A sent the bucket; A applies it where no row lives any more and acknowledges it, and the write is lost |

Not in the model: READ COMMITTED reads of every shard, which are not
validated (they check instead that no shard has sent or received a bucket
since their server loaded its map), and direct key/value readers, who must
look a row up again where it went.

**The implementation** (`lua/tarn.lua` "Buckets" and "Bucket moves",
`crates/tarn-sql/src/buckets.rs`). A shard keeps each bucket it owns or is
moving in `_tarn_buckets`, in a state: *active*; *sending* (the copy runs
and the writes to its rows are noted); *fenced*; *sent*; *receiving* (the
copy goes to `_tarn_recv`, which nothing reads); *held*. An *epoch* in
`_tarn_meta` changes with every send and receive. A SQL server reads every
shard's part of the map (`tarn_buckets`: the state in memory that the
shard's checks go by, built once per change), checks with the verified
`build_owner` (§3) that no two shards claim a bucket, and routes by it.

Every request names what it was routed by: a write the bucket of each row
it writes (`wb`), a row lock the bucket of its row, a point or range read
the bucket its key fixes -- also in the read sets that the commit steps
check, since reads inside a stream are plain `SELECT`s -- and a read of
every shard outside a transaction (READ COMMITTED) the shard's epoch in
the server's map. A shard refuses (`moved`, 1213) a bucket it does not own,
writes and row locks of a fenced one, and a read of every shard whose epoch
is not its own; it also checks the `bucket_id` of every row it writes,
which refuses the writes of servers that name no buckets. The server reads
the map again, and a statement that can start over -- autocommit, or the
first statement of a transaction -- runs again with it (`StaleRetry`, as
for a stale table definition); a later statement fails with 1213 and the
transaction is rolled back. The checks run where the model puts them: in
each commit step's atomic section (§2.11), and for reads both before and
after the read, with no yield after it, since a read that waited -- for a
prepared transaction's lock, or for vinyl -- may have read after a move
went by. A send or a receive changes the state (and the epoch) in memory
inside its transaction, before box.commit() lets the deleted or inserted
rows be seen, and back if it rolls back; a receive owns the bucket only
once its rows are seen. The epochs of one scan of every shard come from one
copy of the map: each read passes only if its shard's buckets have not
changed since that copy was read, so together they read each bucket on the
one shard that owned it then (epochs from two copies could read a bucket
on the shard it left and, later, on the one it went to). While a bucket is
between its send and its receive, such scans are refused.

One SQL server drives a move (`TARN MOVE BUCKET`, operations guide) as a
job (§2.10), which schema changes and other moves of the bucket wait for:
`tarn_bucket_recv_begin` on R, `tarn_bucket_send_begin` on S (which waits
for the local commits in flight, whose writes the notes may have missed),
the copy a page at a time, `tarn_bucket_hold`, `tarn_bucket_fence` (which
breaks the row locks on the bucket's rows and waits for the drain), the
last copy (`tarn_bucket_delta`; after a leader change of S the notes are
gone, and the bucket is copied again), the job's phase `flip`, then
`tarn_bucket_send` and `tarn_bucket_recv`. Every step can be repeated, and
the steps that change a bucket's state run one at a time on a shard. A
server that finds the job abandoned finishes it (`ddl_job_stale`): forward
from `flip`; back from `abort`; else forward from the copy's durable
cursor, and back if a step fails (a replica of either shard down, the
receiving shard short of disk), as a driver gives a move up whose step
failed. Back is S first, which refuses to give the bucket back once it has
sent it (then R takes it over); only then R. A driver gives a
move up only when it knows the job is not at `flip`: when the reply to its
write of the phase is lost it reads the job again, and leaves it to a
takeover if it cannot. The job is kept alive through whichever node leads
the first shard.

A leader change (or a node that turns read-only and back) makes a shard
read its map again from `_tarn_buckets`. A step whose commit is still
waiting for the WAL or the quorum then has a stored state that the
confirmed one does not show yet, and that it applies in memory only once
the commit is done: a send's 'reclaiming' or 'sent' serves less than the
state before it, a last copy has added its rows to those the hold checks,
and a receive's 'active' must not serve before its rows are seen. So the
shard reads both the confirmed state and the one with the commits in
progress, and takes for each bucket the state that serves less, the newer
epoch, and the rows kept aside in either; steps also apply their state
again after their commit.

Testing found what the model could not. The recheck after a read compared
the reply's status with a name defined further down the module (a global,
nil), so it never refused, and READ COMMITTED scans that waited for a lock
while a bucket moved returned one of its rows twice, or none
(`movetest.py`, §4); the storage tests now hold such a scan through a move.
A review found two more: a shard that read its map again while a send or a
last copy waited for its quorum lost that step in memory (a read routed by
an old map then found the bucket's rows gone, and a scan of R missed a row
of the last copy), and a driver that gave a move up when the reply to its
write of `flip` was lost left a job that no takeover could finish. The
storage tests hold each step's commit at a quorum through a map read, and
`movefaults.sh` has a takeover find the move given up on S after `flip`.
Since takeovers resume the copy (bounded movement), one whose step failed
before the send left the move half done, and took it over again every
`ddl_job_stale` until the step could succeed: a move of the failover test
that met a killed replica stayed so for good (#221). Such a takeover now
gives the move up; `movefaults.sh` has the receiving shard refuse every
step after the driver died.

### 2.13 Adding and removing shards

With buckets that move (§2.12), the size of a cluster is a matter of
membership: a shard that joins starts with no buckets and receives some by
moves; a shard that leaves first sends all of its buckets away. One more
thing has to hold (issue #25). A scan reads every shard its SQL server
knows, and §2.12 relies on that being every shard a bucket can be on: a
scan that reads the sender after a bucket left and never reads the
receiver misses the bucket's rows, and nothing it read changed. A
transaction routed before a shard joined does not know that shard.

**The protocol.** Every shard keeps a membership version, and adding a
shard raises it on every shard before any bucket may move to the new one.
A transaction that scanned names the version its server routed it with in
its commit requests -- a validation, a PREPARE, a local commit -- and in
its read when it reads a single shard in one call; a shard that has a newer
version refuses it ('moved', 1213), and its server loads the membership and
runs the statement again, or rolls the transaction back. A transaction
routed with the old membership that scanned the sender before the bucket
left fails its validation there (MVCC, §2.12); one that scanned it after
can commit only once every shard has the new version, which then refuses
it. An empty departing shard contributes no rows to a scan. Before its
storage stops, withdrawal also fences new promises that name it and drains
every in-flight, PREPARED and STAGING dependency across the remaining
shards. Recovery can still need a participant that has released its own
bucket locks. `DepartureDependencies` checks this protocol reachability
obligation separately from JoinScan's row coverage.

**The model.** With `MJoin`, B joins the cluster -- `MemberJoin` raises
`mver` on each shard, in any order -- and x moves from A to B once every
shard has the new version. `OldTxns` are transactions routed before B
joined; their scans read every shard but B (`KnownShards`), and
`MemberOK` is the check above. *JoinScan* is MoveScan's workload with its
scan routed before B joined, on two shards (every row starts on A, so the
scan is one read of A: `Join_Scan`, `Join_ScanFailover`) and on three (y
starts on C, so the scan reads A and C in streams and validates or prepares
there: `Join3_Scan`, `Join3_ScanPrepare`). Without the check
(`BugJoinNoCheck`) TLC finds a scan that commits without x: in 7 steps on
two shards (B joins, x moves, the scan reads A after x left), in 13 on
three (the scan reads C, B joins, x moves, the scan reads A and validates
on both, or prepares on both: `Bug_JoinNoCheck3`,
`Bug_JoinNoCheck3Prepare`).

**In Tarn.** Every shard keeps the membership in `_tarn_meta` ('members':
a version and the shards with their replicas; without the record, version 0
and the shards of the SQL servers' configuration). `TARN ADD SHARD` is a
job of kind `members`, which waits for every other job, as they wait for it
(`tarn_job_begin`). It checks the new node -- its shard id, no buckets, no
tables but the cluster's and no rows in them, so that a run that stopped
can run again -- copies every table from the first shard as it is there
(`tarn_schema_export`, `tarn_schema_import`: space ids, formats, indexes,
global index spaces, and the catalog entries the definition fences come
from), gives it a bucket map with no buckets, records phase `apply` (from
there a server that finds the job abandoned finishes it forward), and
writes the new membership on every shard (`tarn_members_set` only raises
the version) before the job ends; a move to the new shard is a job too, so
it begins once every shard has the new version, as the model's moves do.
Installing a new version invalidates the local clock policy/evidence.
After the confirmed membership commit and outside the bucket-state latch,
`tarn_members_set` reloads confirmed policy/H and checks current local read
health before acknowledging. The existing-version branch does the same,
so readiness recovery does not depend on the background clock worker.
This does not certify remote writers or replace subsequent read barriers.
A failed post-commit readiness step reports `1180` with the recorded
version, rather than implying no effect; the existing job must be inspected
and resumed. An ambient transaction is refused before membership effects.
A transaction takes its server's version when it begins (`Txn::mver`): a
server adds a joining shard to its list before it takes the shard's
version, and a scan reads every shard on the list, so the transaction's
scans read at least that membership's shards. Its commit requests name the
version when it read every shard (a read routed by no bucket), and a read
of every shard outside a transaction names its map's version next to the
epoch (`{e, m}`, §2.12); `BK.member_refused` refuses an older one. A
server learns a newer membership from the version in each shard's part of
the bucket map, which it reads again after a refusal, from the first shard
when it begins a job (a job acts on every shard), and when it starts; the
shards find the replicas of a shard that joined in the membership too
(recovery). A shard's list position never changes while a server runs
(`ShardList`), so the positions in transactions, maps and lock requests
stay valid as shards join.

**Removing a shard.** The scans need no check (above), but a shard that
leaves must not be needed to finish a transaction: a participant prepared
with it as its decision shard asks it for the outcome when the coordinator
stops, and would wait forever for a shard that is gone. So `TARN REMOVE
SHARD` first marks the shard *draining* (a `members` job, as above), and
from then on a participant refuses a PREPARE whose decision shard is not
active (in the PREPARE's atomic section, with the 'moved' status that makes
its server read the membership again; a coordinator selects among active
writing participants using its stable transaction identity). Its buckets then
move to the active shards (a move to a shard that is not active is refused
under the move's job), and it waits until no shard counts a PREPARE in
progress or a prepared participant naming the shard as its decision shard,
nor the shard a decision record in progress (`tarn_shard_records`;
`BK.prep` counts a PREPARE from before its check until its records are
written, so that none slips past the count). Then a `members` job marks it
*removed*. SQL servers leave removed shards out of reads of every shard,
schema changes and map reads; one that cannot reach a shard reads the
membership, and runs the statement again if it changed; the shards'
garbage collection takes a removed shard's records as gone.

**Rebalancing.** `TARN REBALANCE` makes moves of §2.12, so it needs no new
protocol: what it adds is the choice of moves and their pacing. One runs at
a time: its record on the first shard (`tarn_rebalance_get`/`_put`) holds
its status, its limits and the moves of its current round, and is written
back only at the version it was read at -- by the server running it, by
`PAUSE`, `RESUME` and `CANCEL`, and by a server taking it over once it was
not written for `ddl_job_stale` -- so that none of them undoes another's
change. A move starts once the record says so, and a move that a server
taken over from had started is made again (a no-op once the bucket is
there, and one that waits for the old move's job to be finished first).
Rounds of up to 64 moves are planned from each bucket's bytes (the shards
scan their tables' `bucket_id` indexes: `tarn_bucket_sizes`) or its
requests (reads routed by the bucket and rows written to it, counted in
memory over the last one to two windows: `tarn_bucket_stats`). The server
running the rebalance reads every shard's numbers together and keeps them,
a bucket's numbers moving with it, until it reads them all again: numbers
of different times would make the shards that received buckets look
heavier (the rows written since counted) or, by requests, lighter (a
shard counts a bucket's requests from when it arrived). Each bucket also
weighs the mean of all of them, and each move
takes, from the heaviest active shard to the lightest, the bucket closest
to that mean weight, or to half their difference once that is less: moving
the heaviest buckets first would leave the shards they go to with fewer of
them, and the rows written later -- spread over the buckets by their hash
-- would drift away from the balance. A schema change or a change of the
shards that waits for moves holds new moves back (`BK.want`); without that,
a stream of moves would keep it waiting.

## 3. Verus

`crates/tarn-verified` is checked with Verus (`verus --crate-type=lib
src/lib.rs`: **144 verified, 0 errors**) and compiled into the server and the
native module as plain Rust. What is proven:

* **Native clock arithmetic** (`clock.rs`). The shared executable
  `observation_ok` body checks nondecreasing monotonic input, the observation
  gap and raw-wall displacement from the previous logical wall against the
  drift allowance, including bounded negative displacement. `logical_wall`
  returns the exact maximum; a lemma preserves an absolute reference band
  under a nondecreasing reference. Integer arithmetic cannot overflow or
  underflow. These proofs do not establish a common band across clocks,
  Lua's FFI integer/seconds checks and publication, clock sources, remote offsets,
  persisted policy, quorum availability or record-GC safety.
* **Routing** (`route.rs`). `crc32c_update` equals a bitwise CRC-32C
  specification (`crc_bytes`) for any input; `bucket_from_crc` returns a
  bucket in `1..=bucket_count`; `shard_of_bucket` returns a shard in
  `0..nshards`, is monotone in the bucket, and every shard owns at least one
  bucket (the map is a total, onto partition): the layout of a new
  cluster. `build_owner` turns the bucket ranges the shards report owning
  into the owner of each bucket: it is proven to give every bucket a range
  holds that range's shard, and every other bucket `NO_SHARD`, or to refuse
  the reports when two ranges share a bucket or one is out of range. The
  SQL layer, the KV benchmark and the bucket ids stored in tuples all use
  these functions.
* **Coordinator logic** (`coord.rs`). `decide(votes)` returns COMMIT iff
  every vote is YES and ABORT iff some vote is NO (the TLA+ `CoordDecide`).
  `resolve_step(record, participant states, expired)` is one step of
  recovery (`RecoverFenceRecord`, `RecoverFenceParticipant`,
  `RecoverDecide`): it is proven to decide COMMIT only when the states it is
  given satisfy `CommittedNow`, to decide ABORT only when some participant is
  tombstoned, to fence only participants without a record while the record
  is STAGING, and to fence a missing record only before expiry or while some
  participant is prepared (otherwise it returns `Gone`). This is a case
  analysis of one snapshot of states. That "no participant record" means
  "never prepared" and "no record" means "never created" are properties of
  the whole protocol (the garbage-collection rules of §2.6), which TLC checks
  in the `*_GC` configurations, not Verus. The coordinator in `txn.rs` calls
  both functions; the storage-side recovery fiber in Lua implements the same
  TLA+ actions and is covered by tests, not by proof.
* **MySQL wire codec** (`wire.rs`). Length-encoded integers and strings:
  encoding matches a byte-level spec, decoding inverts it and never reads out
  of bounds; packet framing: `frame_packets` produces exactly the MySQL
  multi-packet format (payloads ≥ 16 MiB split, empty terminator packet when
  the length is a multiple of 0xFFFFFF, sequence ids wrapping), and
  `deframe` is proven to return precisely the payload that `frames_spec`
  framed, or `None` while incomplete. No overflow or panic on any input.
  `tarn-mysql::codec` delegates to these functions.
* **MessagePack of the native procedures** (`mp.rs`, §1.5). The native
  procedures read their arguments and write their replies and the tuples
  they store with these functions (`tarn-storage`'s `Rd` and `Wr`). Each
  writer emits a byte-level specification: an integer unsigned when it is
  not negative, a negative one in two's complement, each in the fewest
  bytes, and the shortest header of an array, a map, a string or a binary. These
  are the encodings Tarantool writes: it is proven that no encoding of the
  same integer, and no header of the same length, is shorter. The readers
  decode per their specifications and read back what the writers emit,
  whatever follows. `skip` ends where a value ends, however nested -- the
  values an array or a map holds, the bytes a string, a binary, a number or
  an extension takes -- or returns None for a value cut short or a byte no
  value starts with; a value the writers emit ends where its encoding does.
  No function can panic, overflow or read past its buffer, whatever bytes
  it is given.
* **Lock checks of the native procedures** (`locks.rs`, §1.5). The holders
  of a key are modelled as a map from transactions to modes, the locks of
  an index as a map from (key, transaction) to mode, the holders of a row
  lock as a set; `census` counts those of a mode. `step`, `step_w` and
  `row_step`, through which the copy changes its counts, are proven to keep
  them the census of the locks through any change the Lua module tells it
  of (a lock taken, raised from R to W, released). With counts that are the
  census, a key that `read_free` passes has no W lock of any transaction, a
  primary key that `primary_free` passes no lock, the key of another index
  that `secondary_free` passes no R lock (nor any lock when the new row
  claims it), an index that `index_free` passes no W lock on any key, and a
  key that `row_free` passes no row lock: so none that the Lua module's
  checks find, whoever reads or writes. `within` decides from the
  comparisons of a key with the bounds of a range whether the key may lie
  in it, taking the bounds as included: it is proven to find the key there
  wherever the Lua module's `in_range` does, whichever bounds that includes.
  That the Lua module tells the copy of every change, that a key is looked
  up by the bytes its `kbin` gives, and that Tarantool's comparator gives
  the comparisons `compare_keys` gives, are tested, not proven.
* **Global index maintenance** (`uix.rs`, §1.4). `index_delta` decides
  which entry writes a row write makes. It is proven that applying them to
  an index that holds the row's old entry leaves the other rows' entries
  alone and holds its new entry instead (none when the row is deleted or its
  key has a NULL part), and that a write that keeps the key writes no entry.
  That the new entry's key is free is the commit protocol's job, which TLC
  checks (`Uniq*`, §2.2). For an index being built while writes go on
  (issue #292, §1.4, which `tla/GlobalUniqueBuild.tla` and
  `tla/GlobalUniqueWrites.tla` model), a key's rows are its entry's holder
  and the rows recorded as conflicts there. `leave_key` and `join_key` decide
  what a write does at the key its row leaves and at the one it joins. It
  is proven that a well-formed key stays well formed, and that its rows
  lose the leaving row, or gain the joining one, and no other row.

Not covered by the proofs: how SQL values are turned into the bytes that
are hashed for routing (`tarn-sql/src/route.rs`, tested against Tarantool's
own `digest.crc32` instead); packet sequence numbers, which `deframe` does
not check; and which values a native procedure reads and writes: the codec
is proven, and the storage tests compare each procedure with the Lua one.

## 4. Tests

Engine migration has separate protocol, native-terminal and replicated
failure gates; their results are functional/durability checks, not matched
throughput measurements:

| Suite | Engine-change boundary | Recorded result |
|---|---|---|
| `lua/test/engine_test.lua` | online acknowledged writes, unique-key handoff, delete/PK move, physical tuple/index preservation, capture loss/takeover, terminal decisions, native rename and post-publication cancellation, catalog ID/JSON binding, old-base/global-miss streams, counter aliases and owned-trigger cleanup; same-engine rebuilds (issue #267): indexes before the first row, stale copies evicted for a page's row, swapped unique values, shared values behind one stale copy, NULL in a unique key's last part, duplicates found by the copy and at the fence (1062), copies and final passes past their call's deadline, drops and renames; rebuilds that change columns (issue #184): the new format, padded rows from pages, the final pass and a recopy, old slots' fills and explicit NULLs, renamed and dropped columns, NULL fills left short, a shared fill under a new unique index (1062), refused descriptors that ABORT still ends, a rebuild that checks rows failing at the first row out of range, a COUNT and an aggregate across the cutover (1412); rebuilds that keep a global unique index (issue #184): writes and a duplicate through it during the copy, the old definition's writes refused behind the fence, an APPLY interrupted before and after the kept space's rename, its space, ID and entries kept and renamed after the copy, a second rebuild, an index whose ID changes, ABORT, refused descriptors | 224 checks with the native module; 222 with native disabled; both engine directions |
| `lua/test/engine_lazy_test.lua` | rebuilds that keep a lazy index (issue #184), on both engines: writes to the old space during the copy, PREPARED, the lazy registry rebuilt between the renames and the catalog commit, APPLY interrupted there and before the catalog commit, a registry read then, a write between publication and cleanup, publication, a schema export, later writes, a second rebuild, an ALTER in place after it, ABORT, refused descriptors that ABORT still ends | 42 checks with the native module and with native disabled; the generation, its target and entries kept, bound to the copy at publication and to nothing else; the new space's writes refused until a registry knows it is published; ABORT retires nothing |
| `lua/test/engine_lazy_made_test.lua` | rebuilds that make a lazy index (issue #184), on both engines: the online start before the copy, writes during a held scan batch and during the copy, the pending new space (also for a table's first lazy index), READY, APPLY interrupted before the catalog commit, publication, later writes, a schema export, ABORT before and after the copy, a late start, the scan behind the fence and its bound, APPLY without READY or the coordinator's batches, takeovers after the online scan and after the copy, refused descriptors | 74 checks with the native module and with native disabled; the generation built for the old space and bound with the kept ones at publication; ABORT retires it, and none of the kept ones |
| `lua/test/engine_catchup_test.lua` | a copy's catch-up passes (issue #184), on both engines: passes during a copy written to more keys than its capture holds, a threshold of 0, the final pass's bound, unique values that change hands across a pass, a row written since a pass's swap that held a reread row's value, a write in flight at a pass's swap and one left in the synchronous queue, a pass that fails after its swap, after its deletes and through another job's cut, with and without room for its keys, passes in PREPARE over more keys than a batch, a capture lost during and after a pass, writes that outpace the passes during the copy and before the fence (1205); BUILD and PREPARE in slices, the budget of passes across sliced calls, a takeover and an ABORT between slices, a call that waited for the serial lock longer than its slice; PREPARE's own budget of passes after BUILD's, and the copy's restarts counted until it reaches the end of the table | 54 checks with the native module and with native disabled; the copy never restarts for its capture's size, and is exact |
| `lua/test/engine_resume_test.lua` | a copy's durable capture (issue #184), on both engines: a capture lost during the copy, during a pass after its swap, and behind the fence resumes, with the rows written before and after the loss and after the resume; a pass's settled generation bounds the capture rebuilt; a pass and the final pass clear only the keys the durable capture notes, so a key whose write rolled back keeps its copy; a copy the holder rule takes out is a hole, which a resume puts back (and PREPARE meets the source's duplicate, 1062); a write rolled back leaves no entry; a resume waits for a write in flight and orders after one left in the synchronous queue; a copy not marked durable starts over; one past its limits starts over with a durable capture of its own; publication and ABORT drop the durable capture; a resume that fails part way (a deadline, another job's cut) leaves the capture lost, and one whose capture is lost meanwhile fails the step for now (1213), and the step sent again resumes; a durable capture bound again takes the generation after the settled one; a pass prunes the entries it settled once there are many; a write that began during ABORT's cut is not aborted by the drop of the durable capture; a reset after a resume has a deadline of its own, and one that fails leaves the copy to start over | 56 checks with the native module and with native disabled; every copy is exact |
| `lua/test/engine_drop_test.lua` | rebuilds that drop a global or a lazy index (issue #184), on both engines: writes and a duplicate through the dropped global index during the copy, PREPARE holding and fencing its space and not the kept one's, an APPLY interrupted before the catalog commit, publication keeping and renaming the other index, cleanup dropping the dropped one's space, a write naming it then (1412), the schema export, DROP TABLE; a dropped generation that takes the old space's writes until publication, which rebinds the kept one and retires it, and later writes; a lazy index renewed, dropped and made in one copy; ABORT; refused descriptors, malformed ones at every step | 74 checks with the native module and with native disabled; ABORT retires nothing |
| `lua/test/engine_rename_test.lua` | rebuilds that also rename their table (issue #292), on both engines: a copy of a table with two global unique indexes, written to during the copy, prepares under the old name; once the copy has the new name the kept spaces are named after it while the catalog still lists the table under the old name, and an APPLY interrupted there or before the catalog commit goes on when sent again; publication moves the catalog entry to the new name, keeps both indexes and drops the old space, the old definition's writes retry (1412), the new one's go through both indexes, and DROP TABLE under the new name drops the kept spaces; ABORT leaves the table under its old name; a rename to another table's name is refused (1050); a copy of a table with two lazy indexes rebinds both generations to the copy, which later writes reach; one that would also make a lazy index is refused | 22 checks with the native module and with native disabled |
| `lua/test/engine_uix_build_test.lua` | the step of an online build of a global unique index that makes it enforcing as a copy (issue #292), on both engines: the building index takes the table's writes during the copy, from SQL servers that maintain it; PREPARE fences the table, and APPLY waits for the job's decision; once decided, no phase changes it; APPLY publishes the local unique index on the copy, keeps the entries renamed after it and drops the conflicts, after which writes need no mark and a duplicate of the shard is refused; a conflict left fails PREPARE with 1062 and its key, ABORT leaves the table building and taking writes, and the decision holds through the step that drops the index; two rows of the shard that share the key fail the copy with 1062 and the key; a PREPARE whose drain times out on a prepared transaction keeps its fence, and sent again by the server that took the job over (its next generation) resumes and prepares, the run before refused; a copy that would check a space it keeps is refused | 28 checks with the native module and with native disabled |
| `lua/test/engine_checks_test.lua` | rebuilds that check rows against a narrower type or NOT NULL (issue #184), on both engines: a page's row that fails a range, NOT NULL, length or digits check, a pass's reread of a row made invalid during the copy, and the final pass's, each fail the change with the in-place error and the row's position; a row made invalid and valid again fails nothing; a check of an unknown kind is refused; ABORT leaves the table as it was | 32 checks with the native module and with native disabled |
| `lua/test/engine_terminal_test.lua` | a detached shadow commit remains tracked after its caller ends; cleanup waits for the terminal/native queue cut; capture allocation failure cannot certify a lost tail | focused native-terminal fault gate, separate from process loss |
| `lua/test/engine_replication.sh` | quorum-2/fsync replica sets: leader loss during copy resumes the copy from the durable capture, whose entry for a row written behind the cursor reached every replica with it (issue #184); a later leader loss preserves PREPARED and completes publication/cleanup | passes in both engine directions, with native enabled and disabled; eight owned leader terminations across four cohorts |

| Suite | Scope | Result |
|---|---|---|
| `lua/test/run.sh` | storage protocol on two real shards: commit paths, locks, PREPARE/APPLY/ABORT, tombstones, fencing, recovery, lock-aware reads; APPLY outcomes, expiry, garbage-collection rules, refusal on demoted nodes and after an election term change, undo of a failed PREPARE's locks, lock-index rebuild while a PREPARE waits for a quorum; multi-key reads, integer arithmetic limits; row locks (queues, upgrades, timeouts, NOWAIT, SKIP LOCKED, local deadlocks, the cross-shard detector's interface with the shards each waiter holds locks on, the generation a failed request reports for the locks it keeps, lost generations and connections, RC commits, unique-value locks, locking reads of a primary-key range in one call); schema changes (definition fences on every write path, waiting for prepared transactions, row checks with fill values, temporary indexes, the job records, two jobs beginning at once); APPLY after a table was dropped; vinyl tables: each commit step held at its yield points while another runs, autocommit reads that meet W locks taken while they scan; index builds ahead of the fence (refused writes, an APPLY that a new index refuses), the row-check limit; unique indexes with a nullable column (issue #305), each checked by a transaction that moves a row to a new primary key: built under their own names (a refused write, ABORT and a decided transaction's row finding them by the catalog), built again at APPLY when an index the change drops holds the name or the format lowers the field count every row must have (the fence stored first, refusing the old definition after a rebuild from storage; APPLY again after one that stopped between its drops), a published one left in place when it refuses a decided transaction's row as two rows swap values, and `RENAME INDEX` of one and such a format while one stays refused; online builds of global unique indexes, on both engines (each step's stored fence, writes without the building fence pair refused from the first step's PREPARE on, a conflict left failing the enforcing step with MySQL's 1062, a PREPARE whose drain times out undoing itself and holding when sent again, ABORT's tombstone, the index's spaces dropped, the row limit on replicated clusters, the backfill's bounded pages); jobs (per table name, phases, takeovers); `CREATE TABLE`, `DROP TABLE` and `TRUNCATE` in steps: a `TRUNCATE` that waits for a prepared transaction and then removes its rows, reads and row locks waiting on a held table, validation failing on it, holds that outlive a rebuild from storage, a vinyl reader whose validation fails after a `TRUNCATE`; bucket moves (`bucket_test.lua`): the map, requests refused for buckets the shard does not own on every read, write, lock and commit path (also writes that name no bucket, by their rows' `bucket_id`), a move step by step (copy in pages, writes during the copy in the last copy, the hold failing scans of the receiving shard, the fence refusing writes, row locks and PREPAREs but serving reads, send and receive, repeated steps), the fence breaking row locks and waiting for prepared transactions (also after a leader change, from the lock records) and for a local commit in flight, notes lost to a leader change and the copy made again, giving a move up, an APPLY during a move, a read of every shard that waits for a lock while a bucket is sent, moves and schema changes waiting for each other, the map read again while a send, a last copy or a receive waits for its quorum, two servers making a shard's map at once with different counts; recovery and garbage collection while one of three shards is stopped (`recovery_faults.sh`): newer transactions resolved and collected behind more blocked ones than a pass takes, the blocked ones' records and locks kept, then resolved once the shard is back | 480/480 and 138/138; 20/20 |
| `cargo test` (tarn-verified, tarn-mysql, tarn-sql) | codec boundaries (MySQL's and MessagePack's), values skipped however nested, framing at 16 MiB edges, packet size limits, CRC vs Tarantool, coordinator decisions, binary/text row encoding, parameter decoding (all types, truncated input), SQL normalization, expressions, collation weights against MariaDB's, weight fields and the `ALTER TABLE` rules for them, index use under a collation, the cross-shard deadlock search (walks over simulated shards, cycles, the second collection), the bucket map from the shards' reports (a bucket between send and receive, overlapping and inconsistent reports) and the bucket count of a new map; the rebalancer's plans (even weights, and even shares of buckets of uneven sizes) and its record | all pass |
| `crates/tarn-iproto/tests` | real Tarantool: auth, iterators, DML, call/eval, streams and conflicts, 20k pipelined requests, connection loss, stale-leader detection (ER_READONLY), MP_DECIMAL written by Tarantool | 30 tests pass |
| `tests/sql/difftest.py` | 465 SQL cases run on Tarn and MariaDB 10.11 and compared exactly: column names, rows (integers and DECIMALs by exact value, DOUBLEs within 1e-9), error codes, affected rows, final table contents and indexes; access paths, expressions, aggregates, joins, subqueries, UNION, DML, integer arithmetic, unique keys, isolation variables, locking reads, savepoints and statement rollback, ALTER TABLE (adds, drops, type changes and their checks, renames, defaults, indexes, foreign keys), RENAME TABLE, user and system variables, executable comments, errors; tables without a primary key, `information_schema.TABLES`, `SELECT ... INTO @var`, SQL-level `PREPARE` / `EXECUTE`, `CLIENT_FOUND_ROWS`, row-value comparisons, `DATETIME` spellings, hexadecimal literals and introducers (binary strings, their coercibility, plans cached per kind of literal); collations (98 cases): `=`, `IN`, `LIKE`, ranges and lookups through case-insensitive indexes, `ORDER BY`, `GROUP BY`, `DISTINCT`, `UNION`, joins, unique and primary keys that refuse case and accent variants, upserts, coercibility and 1267, `WEIGHT_STRING()` of every kind of character, case-insensitive keys in transactions and at READ COMMITTED, `ALTER TABLE` with collations, case-insensitive keys of tables without a primary key, keyset cursors over case-insensitive keys | 465/465 identical |
| `tests/sql/fuzzdiff.py` | randomly generated SELECTs (predicates with NULLs/IN/BETWEEN/LIKE, arithmetic, aggregates, GROUP BY/HAVING, ORDER BY+LIMIT, joins, subqueries) on Tarn and MariaDB, rows compared as above | 2,000 queries, 0 mismatches |
| `tests/sql/txntest.py` | rollback, visibility, write skew, lost update, phantom, fractured read, real-time order, FOR UPDATE, duplicate keys in transactions, cross-shard atomic DML, direct KV reads; concurrent cross-shard inserts of case variants of one case-insensitive key (serializable and READ COMMITTED: exactly one commits); concurrent bank transfers with serializable audits, a ledger written in the same transactions (lost or duplicated transfer writes, acknowledged commits missing, commits reported as 1213 but applied) and autocommit counters (increments applied twice) | 13/13 |
| `tests/sql/rctest.py` | READ COMMITTED against InnoDB's behaviour: isolation variables, lock waits and timeouts, local and cross-shard deadlocks (also between transactions on two SQL servers, and a cycle of three), no deadlock-detector calls without lock waits, locks of a failed lock request released with its transaction, 8 threads decrementing counters through autocommit, local and cross-shard transactions (no lost update), semi-consistent UPDATE/DELETE, SKIP LOCKED job queue (every job claimed once), a UNION ALL of SKIP LOCKED reservations (every unit free or held once while carts reserve and release), NOWAIT, FOR SHARE, duplicate inserts, concurrent upserts (also with MySQL 8's row alias) and unique-key updates, savepoints, statement rollback, locks released on disconnect, serializable transactions meeting row locks, primary-key point writes locked and read in one step, and 8 s of concurrent transfers checked against a ledger (also run during leader failovers by `tests/failover.sh`) | 28/28 |
| `tests/sql/ddltest.py` | a mysqldump file loaded with the `mysql` client; multi-statement batches and `COM_SET_OPTION`; refused alterations; 20 s of writes on two SQL servers (fast-path and read-modify-write autocommits, transfers, READ COMMITTED transactions, readers) while the first server alters the table about 300 times: no error reaches an autocommit statement, no acknowledged increment is lost or duplicated; schema changes from six connections at once; transactions that wrote a table before an ALTER, at both isolation levels (1412, rolled back); tables created through one server used at once through the other while schema changes reload the catalog; writes going on while `ADD INDEX` builds on a vinyl table of 300,000 rows | 8/8 |
| `tests/sql/movetest.py` | bucket moves under load: two SQL servers run serializable transfers with a ledger, READ COMMITTED read-modify-writes and autocommit increments of counters, serializable audits and READ COMMITTED reads of every shard, while one of them moves the buckets of those rows back and forth: no transfer lost or applied twice, no increment lost, audits exact, every READ COMMITTED scan sees each row once | about 190 moves in 30 s, every check holds; also on vinyl tables read from disk |
| `tests/movefaults.sh` | the SQL server driving a move killed while it copies, while its fence drains, after its flip before the send, and after the send before the receive, after its flip with the move given up on the sending shard, and while it copies with the receiving shard then refusing every step (test hooks hold the steps; the server is started again after each); another server finishes the job (`ddl_job_stale` = 2 s) | 49/49: resumed and finished in the first two cases, finished in the third and fourth, given up in the last two, each within 3 s; rows checked through SQL and on the shards |
| `tests/failover.sh` | 2 shards × 3 synchronous replicas under the bank workload, READ COMMITTED transfers and `movetest.py` (buckets moving through the leader changes): leadership of shard 1 moved with `box.ctl.promote()` (the old leader keeps its connections), then kill -9 of the leader of shard 1, then of shard 2; with memtx tables, and with vinyl tables (`ENGINE=vinyl`) | passes on both: new leaders in ≈2.5 s, all workload checks hold, final sums exact via SQL and via direct KV reads on the new leaders |
| `tests/election.sh` | one shard of 3 replicas with an election watchdog period of 1 s: a leader for 4 s, then both followers stopped and resumed | no replica stands while there is a leader; the leader resigns without its quorum and does not stand without it; a leader again within 10 s of the followers' return |
| `tests/vinylbuild.sh` | one shard of 3 replicas with fsync: ALTER TABLE adds three indexes to a vinyl table of 20,000 rows while 16 writers insert into another vinyl table | every replica applies the builds and the rows after them within 15 s; writes go on during the builds and after them; each index holds every row on every replica |
| `tests/indexcopy.sh` | 2 shards of 3 replicas with fsync, through SQL: ALTER TABLE adds an index and a unique index to a memtx and to a vinyl table of 30,000 rows, with small catch-up bounds so that every shard's copy runs catch-up passes, the SQL server sending BUILD and PREPARE in 0.05 s slices, so that each shard's copy takes several calls, and keeping each copy's capture durably, then two columns with fills and indexes on them, which it copies (§2.11), while sessions update the table, move unique values and rows, and insert into a second table; a duplicate, and a fill rows share under a new unique index, fail their changes; a column renamed, then dropped, with an index; on each engine, a table of 20,000 rows with a global unique index and one with a lazy index, each through two ALTERs that copy it while a session writes; on each engine, an ALTER that renames a table of 20,000 rows with a global unique index and adds an index, while a session moves values and rows and goes on under the new name once the old one is gone; on each engine, an ALTER that adds a unique key without the shard key and an index to a table of 20,000 rows with `alter_check_rows` at 1,000, building its global index online and copying the table for the step that makes it enforcing, while a session moves values between rows and rows to new primary keys, then the same change meeting a value two rows of different shards share; on each engine, an ALTER whose first shard's capture outgrows its limits while the other shard's BUILD is held (test hooks); an engine change follows | no election term changes; writes go on and none fails; every replica holds the same rows and indexes, each index every row; the new unique index refuses a duplicate; the failed changes leave their tables as they were and no copy behind; the global index's space and the lazy index's generation, target and entries are kept, bound to the copy, and find every row; the renamed table is a copy published under the new name, the old name gone (1146), its global index's entries kept on every replica, named after the copy; the online build replaces the table's space on every shard, its entries one per row on every replica in their space named after the copy, with no conflicts space, and every replica's copy has the other index with an entry per row, and the shared value fails it with 1062 naming the value, leaving the table as it was; the shard whose capture outgrew it copies its table again in the catch-up round, before any shard fences (the phases each leader's copy record takes, logged with the host's monotonic clock) |
| `tests/uniquebuild.sh` | 2 shards of one replica, two SQL servers, through SQL, on memtx and on vinyl, with `alter_check_rows` at 500: ALTER TABLE adds a unique key without the shard key to a table of 20,000 rows, and again along with an index and a unique key with the shard key, while a session hands values from row to row, perhaps on the other shard, sets them to NULL and back, inserts, deletes and moves rows to new primary keys, and another increments a column; a table where two rows share a value before the change, one where a session inserts a value a row holds during it, one where values rows share during the change no longer do when it checks (a conflict takes the entry over; under READ COMMITTED a conflict's row is deleted), and one whose primary key has a case-insensitive part; a table of 40,000 rows of about 1 KB, whose backfill reads more than one statement's memory budget holds, and one of 300 rows of 200 KB, whose backfill pages hold fewer rows than 64; the first case again with the change's SQL server killed during the backfill and the writes sent to the other; all of it again with `index_build` `copy`, whose step that makes the index enforcing copies the table; in CI, vinyl in place and memtx by copy at a `global_index_backfill` of 32 rows a page, three pages in flight and both shards at once (issue #303) | the changes succeed above `alter_check_rows`, writes go on and none fails (but for those that met a transaction the killed server left prepared: 1213, sent again); the rows match the sessions' models; the index holds one entry per row with a value, the row's, and no conflicts space is left; the other two indexes have an entry per row on each shard; every row is found by its value; on every shard the key's own index, and each unique index, holds an entry per row (issue #305); the key refuses a duplicate; the duplicates fail their changes with MariaDB's 1062 and leave the tables as they were; the other server takes the change over and finishes it; no shard refuses a write as from a server that does not maintain building indexes; with the copy, the changes that succeed replace the table's space on every shard, those that fail keep it, and no copy is left |
| `tests/uniquefaults.sh` | 2 shards of 3 replicas with fsync and test hooks, through SQL, on memtx and on vinyl (issue #292): ALTER TABLE adds a unique key without the shard key to a table of 6,000 rows while a session writes; the copy of the step that makes the key enforcing is held after its first page on the second shard's leader (`engine_copy`), which then ends itself, and is started again once the change is done; on another table, the first backfill transaction to PREPARE on a shard's leader votes yes there and loses its reply (a wrapper of `tarn_prepare`); on a third, once the job is in its backfill, a row of the second shard takes the value of a row of the first; on a fourth, once the job is in its backfill, the second shard's leader ends itself, and is started again once the change is done; in CI, all of it again at the faster `global_index_backfill` of `tests/uniquebuild.sh` (issue #303) | the first, second and fourth changes succeed: the shard's new leader resumes the copy from its durable capture, the backfill goes on past the transaction whose outcome the SQL server resolves, and on with the shard's new leader; the writes go on (those the crash refused or left unknown aside); the table's space is replaced by the copy on every shard, and no copy is left; the index holds one entry per row with a value, the row's, the same on every replica of a shard, with no conflicts space; the key finds rows and refuses a duplicate; the third fails with 1062 naming the value, and leaves the table as it was: its space on every shard, no index, conflicts or copy space, both rows with the value |
| `tests/bucketcount.sh` | the number of buckets a SQL server gives the map it makes: the configured `bucket_count`; 3,000 on shards that have tables but no map (a cluster made before bucket moves, simulated by removing the map and restarting the nodes); 30,000 on a new cluster; each time the shards' ranges and, with rows, their bucket ids, reads by key and writes | 20/20 |
| `tests/ddlfaults.sh` | `CREATE TABLE`, `DROP TABLE` and `TRUNCATE` with shard 2 down, and with shard 2 killed while a test hook holds its APPLY; the abandoned jobs are finished by the SQL server (`ddl_job_stale` = 2 s) | 6/6: rolled back with the shard down (the table on no shard, or unchanged), rolled forward when killed while applying; checked on each shard directly |
| `tests/faults.sh` | a proxy delivers an autocommit `UPDATE ... SET v = v + 1` to the shard, swallows the reply and closes the connection; on a memtx table through the native procedure and through `tarn_autocommit`, and on a vinyl table | the client gets 1180 (outcome unknown), the row is incremented exactly once |

## 5. Results

### 5.1 Model checking

Every configuration of `tla/MC.tla` and its result (`python3 tla/summarize.py`
regenerates this table from `tla/out`). Configurations named `*_ROValidate`
follow the implementation's commit paths (cross-shard read-only transactions
commit by validation without PREPARE; the decision shard's APPLY records
COMMITTED); `*_GC` configurations add expiry and garbage collection of
records; the others model the PREPARE-based variant with the coordinator
recording COMMITTED, and keep records forever. `Bug_*` configurations switch
off one protection each and must fail; `Tradeoff_*` check documented weaker
guarantees and must fail. Each workload has three transactions on two
shards (three for `Join3_*`) with one or two faults, so these are bounded
checks: small, but exhaustive within those bounds. Two caveats. `Skew_GC_ROValidate`, the
largest workload with garbage collection, a crash and a lost message, did
not finish in the time available: TLC explored 47.8 million distinct states,
breadth-first into depth 23, without finding a violation;
`SkewTimeout_GC_ROValidate` checks the same workload exhaustively with
recovery racing the coordinator but without crashes or message loss. And
`Skew`, `SkewFailover` and `Skew_AckOnPrepare` (up to an hour each) were
last checked before the GC, ApplyMarksCommitted and READ COMMITTED
extensions of the spec existed, and the other configurations that
`tla/check.sh` leaves out (`Frac`, `Local`, their `Failover` variants and
the other `Skew*`) before bucket moves and joining shards: with those
options off and no READ COMMITTED transactions, moves or joins, the new
actions are disabled and the new variables stay constant, so the behaviour
is unchanged, as re-running the
serializable configurations of `tla/check.sh` with the final spec confirms
(the same numbers of distinct states as before each extension).

<!-- TLC -->
| Configuration | Result | Distinct states | States generated | Depth | Time | Trace length |
|---|---|---:|---:|---:|---|---:|
| Backfill | no errors | 3757 | 7686 | 21 | 00s |  |
| BackfillDDL | no errors | 33 | 42 | 11 | 00s |  |
| BootstrapCount | no errors | 2160 | 2592 | 4 | 00s |  |
| BoundedMove | no errors | 6230 | 17145 | 28 | 00s |  |
| Bug_BackfillAbortAfterApply | violates PublishedIndexCorrect | 1249 | 2126 | 11 | 00s | 11 |
| Bug_BackfillDDLNoFinisherSerialization | violates PublishedIndexMatches | 65 | 90 | 9 | 00s | 9 |
| Bug_BackfillDDLNoQuiescence | violates NoLateAbortedIndex | 33 | 42 | 6 | 00s | 6 |
| Bug_BackfillDDLWrongSpace | violates ReplacementIndexUnchanged | 15 | 18 | 4 | 00s | 4 |
| Bug_BackfillLoseUndo | violates PublishedIndexCorrect | 2584 | 4161 | 12 | 00s | 12 |
| Bug_BackfillNoPersistentFence | violates OldProjectionPreserved | 1004 | 1605 | 10 | 00s | 10 |
| Bug_BackfillOverwriteUndo | violates PublishedIndexCorrect | 6251 | 11089 | 15 | 00s | 15 |
| Bug_BackfillPublishEarly | violates PublishedIndexCorrect | 22 | 22 | 4 | 00s | 4 |
| Bug_BackfillReleaseEarly | violates AbortedUndoClean | 80 | 101 | 6 | 00s | 6 |
| Bug_BackfillSkipDrain | violates OldProjectionPreserved | 631 | 1054 | 8 | 00s | 8 |
| Bug_BackfillStaleBatch | violates AbortedUndoClean | 86 | 105 | 6 | 00s | 6 |
| Bug_BackfillWrongOldPad | violates OldProjectionPreserved | 11 | 11 | 4 | 00s | 4 |
| Bug_BoundedMoveBatch | violates BoundedWork | 1867 | 4007 | 9 | 00s | 8 |
| Bug_BoundedMoveDelta | violates AcknowledgedEffects | 6893 | 17991 | 19 | 00s | 19 |
| Bug_BoundedMoveDrain | violates AcknowledgedEffects | 7914 | 21551 | 17 | 00s | 17 |
| Bug_BoundedMoveLatePage | violates CancelledResources | 89 | 129 | 4 | 00s | 4 |
| Bug_BoundedMovePublish | violates CompletePublication | 4748 | 12437 | 13 | 00s | 12 |
| Bug_BoundedMoveReclaim | violates NoPartialReads | 2396 | 5335 | 9 | 00s | 9 |
| Bug_BoundedMoveSnapshot | violates NoPartialReads | 5673 | 15579 | 18 | 00s | 17 |
| Bug_BoundedMoveVisibility | violates NoPartialReads | 4773 | 12545 | 13 | 00s | 13 |
| Bug_BuildFenceNoCommitCheck | violates NoSplit | 102 | 169 | 6 | 01s | 6 |
| Bug_BuildFenceNoQuorumWait | violates NoSplit | 2754 | 7059 | 11 | 02s | 11 |
| Bug_ClockBootstrapJoin | violates NoInitialCheckpointBlock | 5 | 5 | 3 | 00s | 3 |
| Bug_ClockBootstrapMarker | violates PolicyAfterMarker | 9 | 14 | 4 | 00s | 4 |
| Bug_ClusterBackupDrain | violates NoLostAcknowledgement | 40367 | 182089 | 12 | 00s | 12 |
| Bug_ClusterBackupEarlyCopy | violates CoherentData | 43988 | 157326 | 9 | 00s | 9 |
| Bug_ClusterBackupMetadata | violates MetadataRetained | 31165 | 142161 | 11 | 00s | 11 |
| Bug_ClusterBackupPartialRestore | violates NoPartialActivation | 42283 | 206696 | 13 | 00s | 13 |
| Bug_ClusterBackupReplica | violates CompleteSet | 15833 | 63832 | 9 | 00s | 9 |
| Bug_ClusterBackupRestart | violates FrozenCut | 10969 | 38737 | 8 | 00s | 8 |
| Bug_CompletionRetentionForgetReceipt | violates NoContradictoryReopen | 56 | 76 | 6 | 00s | 6 |
| Bug_CountsAuxMetadata | violates NewClusterDefault | 1741 | 2173 | 4 | 00s | 4 |
| Bug_DecisionIgnoreLeaving | violates ActivePreferred | 252 | 252 | 2 | 00s | 2 |
| Bug_DecisionReadOnly | violates WritingParticipant | 162 | 162 | 2 | 00s | 2 |
| Bug_DecisionReselect | violates RecordedRecovery | 1142 | 2570 | 4 | 00s | 4 |
| Bug_DepartureDecisionOnly | violates NoOrphanPrepared | 301 | 866 | 14 | 00s | 13 |
| Bug_DepartureIgnoreStaging | violates NoOrphanStaging | 301 | 895 | 14 | 00s | 13 |
| Bug_DepartureLateAdmission | violates NoOrphanPrepared | 490 | 1374 | 15 | 00s | 13 |
| Bug_DepartureNoCommitCheck | violates NoNewDependencyAfterDrainACK | 208 | 523 | 9 | 00s | 8 |
| Bug_DepartureUntrackedWal | violates NoOrphanPrepared | 341 | 1186 | 14 | 00s | 13 |
| Bug_EngineAliasNoMutex | violates BothCallersOK | 25 | 46 | 8 | 00s | 8 |
| Bug_EngineBuildCallerOnlyCut | violates PreparedImage | 2058 | 4782 | 13 | 00s | 13 |
| Bug_EngineBuildKeepPrefix | violates PreparedImage | 764 | 1673 | 9 | 00s | 9 |
| Bug_EngineBuildReusePage | violates PreparedImage | 747 | 1651 | 10 | 00s | 10 |
| Bug_EngineCopyAbandonLosesKeys | violates PreparedImage | 146732 | 464656 | 15 | 05s | 15 |
| Bug_EngineCopyBeforeCapture | violates PreparedImage | 76232 | 221497 | 12 | 03s | 12 |
| Bug_EngineCopyCaptureNotDurable | violates PreparedImage | 50683 | 165121 | 13 | 03s | 13 |
| Bug_EngineCopyCaptureOnlyNewKeys | violates PreparedImage | 76380 | 219747 | 13 | 03s | 13 |
| Bug_EngineCopyClearUnnoted | violates PreparedImage | 346375 | 1132968 | 17 | 09s | 17 |
| Bug_EngineCopyHolderNoHole | violates PreparedImage | 89833 | 278898 | 14 | 03s | 14 |
| Bug_EngineCopyLosePersistentFence | violates PreparedImage | 56695 | 158549 | 12 | 03s | 12 |
| Bug_EngineCopyLostCaptureContinues | violates PreparedImage | 282514 | 893089 | 16 | 09s | 16 |
| Bug_EngineCopyNoGenerationBump | violates PreparedImage | 145412 | 550990 | 18 | 05s | 18 |
| Bug_EngineCopyPageUnchecked | violates CheckedImage | 65975 | 192846 | 13 | 04s | 13 |
| Bug_EngineCopyPassDropsKeys | violates PreparedImage | 307412 | 1032624 | 17 | 10s | 17 |
| Bug_EngineCopyPassUnchecked | violates CheckedImage | 406406 | 1352797 | 17 | 11s | 17 |
| Bug_EngineCopyPassWithoutSettle | violates PreparedImage | 397278 | 1337837 | 16 | 11s | 16 |
| Bug_EngineCopyPrepareWithoutIndexes | violates PreparedImage | 17014 | 42065 | 10 | 02s | 10 |
| Bug_EngineCopyPruneUnsettled | violates PreparedImage | 210758 | 720989 | 14 | 07s | 14 |
| Bug_EngineCopyRebindAtSettled | violates PreparedImage | 801101 | 2924852 | 21 | 23s | 21 |
| Bug_EngineCopyRebuildPrepared | violates PreparedImage | 56695 | 158549 | 12 | 03s | 12 |
| Bug_EngineCopyResumeBeforeSettle | violates PreparedImage | 320547 | 1042806 | 16 | 09s | 16 |
| Bug_EngineCopyResumeFailKeeps | violates PreparedImage | 334050 | 1038776 | 16 | 09s | 16 |
| Bug_EngineCopySettleBeforeReread | violates PreparedImage | 530489 | 1800816 | 16 | 14s | 16 |
| Bug_EngineCopySkipFinalDrain | violates PreparedImage | 86982 | 253334 | 13 | 03s | 13 |
| Bug_EngineCopySkipPrefixDrain | violates PreparedImage | 71593 | 203275 | 13 | 03s | 13 |
| Bug_EngineCopyStaleBatch | violates PreparedImage | 655507 | 2255651 | 19 | 17s | 19 |
| Bug_EngineCopyTailIgnoresDeletes | violates PreparedImage | 134803 | 405221 | 14 | 04s | 14 |
| Bug_EngineCopyTailUnchecked | violates CheckedImage | 137124 | 413836 | 14 | 05s | 14 |
| Bug_EngineCopyUnbindEarly | violates PreparedImage | 459597 | 1564903 | 17 | 12s | 17 |
| Bug_EngineCopyUnconfirmedSource | violates ConfirmedCopies | 554 | 898 | 6 | 00s | 6 |
| Bug_EngineCutoverAbortAfterDecision | violates AbortedUnderOldName | 31500 | 139854 | 8 | 02s | 8 |
| Bug_EngineCutoverAbortKeepsMade | violates AbortedMadeRetired | 2364 | 6481 | 4 | 01s | 4 |
| Bug_EngineCutoverAbortRetiresDropped | violates RetiredOnlyUnnamed | 1960 | 4963 | 4 | 01s | 4 |
| Bug_EngineCutoverAbortRetiresKept | violates KeptLazyAlive | 552 | 876 | 3 | 00s | 3 |
| Bug_EngineCutoverAbortSkipsMissing | violates AbortedMadeRetired | 10712 | 39773 | 6 | 01s | 6 |
| Bug_EngineCutoverApplyAfterAbort | violates CatalogHasSpace | 100481 | 567008 | 13 | 06s | 13 |
| Bug_EngineCutoverAuxStreamOmitted | violates OldStreamsRejected | 83009 | 473821 | 12 | 05s | 12 |
| Bug_EngineCutoverCatalogByName | violates CatalogObservationBound | 31499 | 139822 | 8 | 02s | 8 |
| Bug_EngineCutoverDropBeforePublish | violates CatalogHasSpace | 74 | 74 | 2 | 00s | 2 |
| Bug_EngineCutoverForgetOldObligations | violates OldObligationsRetained | 75 | 75 | 2 | 00s | 2 |
| Bug_EngineCutoverKeptByNameOnly | violates KeptFound | 31496 | 139819 | 8 | 02s | 8 |
| Bug_EngineCutoverMadeUnbound | violates MadeBound | 73433 | 399523 | 11 | 04s | 11 |
| Bug_EngineCutoverNoPendingNew | violates KeptLazyCaptured | 36882 | 208138 | 13 | 03s | 13 |
| Bug_EngineCutoverOldStreamValidates | violates OldStreamsRejected | 83009 | 473821 | 12 | 05s | 12 |
| Bug_EngineCutoverPendingOnlyKept | violates KeptLazyCaptured | 63097 | 367638 | 13 | 04s | 13 |
| Bug_EngineCutoverPublishBeforeAuxReady | violates PublishedReady | 52804 | 246120 | 9 | 03s | 9 |
| Bug_EngineCutoverPublishBeforeDecision | violates AbortedUnderOldName | 19408 | 79129 | 7 | 01s | 7 |
| Bug_EngineCutoverPublishBeforeKeptRename | violates KeptNamedAfterCatalog | 60663 | 310806 | 10 | 04s | 10 |
| Bug_EngineCutoverPublishUnready | violates MadePublished | 73433 | 399523 | 11 | 04s | 11 |
| Bug_EngineCutoverReadyUnscanned | violates MadePublished | 84203 | 452929 | 11 | 05s | 11 |
| Bug_EngineCutoverRebindAfterPublish | violates KeptLazyBound | 73433 | 399523 | 11 | 04s | 11 |
| Bug_EngineCutoverRenameBeforeKept | violates KeptFound | 31864 | 141888 | 8 | 02s | 8 |
| Bug_EngineCutoverRenameLosesOriginalIdentity | violates CatalogHasSpace | 94752 | 567211 | 14 | 05s | 14 |
| Bug_EngineCutoverResetCounterIdentity | violates CounterNeverReuses | 83012 | 473828 | 12 | 05s | 12 |
| Bug_EngineCutoverRetireBeforePublish | violates RetiredOnlyUnnamed | 532 | 822 | 3 | 00s | 3 |
| Bug_EngineCutoverRetireKept | violates KeptAlive | 83006 | 473818 | 12 | 05s | 12 |
| Bug_EngineSourceDrainCallerOnly | violates PreparedImage | 22 | 29 | 9 | 00s | 9 |
| Bug_FairnessPrefix | violates BoundedWait | 1281 | 1281 | 6 | 00s | 6 |
| Bug_FenceAfterExpiry | violates NoAbortAfterCommit | 113180 | 569134 | 14 | 14s | 14 |
| Bug_FileBackupHash | violates RestoredChecked | 350 | 999 | 10 | 00s | 10 |
| Bug_FileBackupIdentity | violates SeedDistinct | 244 | 571 | 8 | 00s | 8 |
| Bug_FileBackupLease | violates PublicationLease | 111 | 227 | 6 | 00s | 6 |
| Bug_FileBackupPartial | violates PublishedComplete | 12 | 13 | 3 | 00s | 3 |
| Bug_GCIgnoresDecision | violates NoAbortAfterCommit | 24653 | 94588 | 12 | 05s | 11 |
| Bug_GCNoExpiry | violates NoAbortAfterCommit | 2594 | 7212 | 9 | 02s | 9 |
| Bug_GatewayEarlyRelease | violates SocketCharged | 8 | 11 | 3 | 00s | 3 |
| Bug_GatewayEvictPinned | violates EvictionSafe | 73 | 146 | 5 | 00s | 5 |
| Bug_GatewayReserve | violates CompletionReserve | 9 | 12 | 3 | 00s | 3 |
| Bug_GatewayResponseRelease | violates ResponseOwned | 69 | 132 | 4 | 00s | 4 |
| Bug_GlobalUniqueBuildBackfillUnvalidated | violates NoStale | 15884 | 75453 | 10 | 03s | 10 |
| Bug_GlobalUniqueBuildEarlyPublish | violates Enforced | 30170 | 135057 | 11 | 06s | 11 |
| Bug_GlobalUniqueBuildNoDrainToAbort | violates Dropped | 56090 | 283173 | 13 | 08s | 13 |
| Bug_GlobalUniqueBuildNoDrainToEnforcing | violates Enforced | 185730 | 1132977 | 19 | 15s | 19 |
| Bug_GlobalUniqueBuildPublishConflicts | violates Enforced | 163665 | 980467 | 17 | 14s | 17 |
| Bug_GlobalUniqueBuildStaleWrite | violates NoStale | 12962 | 92494 | 9 | 03s | 9 |
| Bug_GlobalUniqueBuildVolatileFence | violates NoStale | 40403 | 193114 | 10 | 06s | 10 |
| Bug_GlobalUniqueWritesBlindLeave | violates Passed | 15969 | 44957 | 5 | 02s | 5 |
| Bug_GlobalUniqueWritesCursorEarly | violates Passed | 514 | 753 | 3 | 00s | 3 |
| Bug_GlobalUniqueWritesCursorOutOfOrder | violates Passed | 39861 | 133575 | 6 | 04s | 6 |
| Bug_GlobalUniqueWritesJoinReplace | violates Passed | 9497 | 28240 | 5 | 01s | 5 |
| Bug_GlobalUniqueWritesKeyUnserialized | violates Serialized | 1261 | 2107 | 4 | 00s | 4 |
| Bug_GlobalUniqueWritesNoOverlay | violates Serialized | 1121 | 1824 | 4 | 00s | 4 |
| Bug_GlobalUniqueWritesNoPromote | violates WellFormed | 1217 | 2002 | 4 | 00s | 4 |
| Bug_GlobalUniqueWritesOrphanUnvalidated | violates NoStale | 10238 | 27646 | 5 | 01s | 5 |
| Bug_GlobalUniqueWritesSkipConflict | violates Passed | 8717 | 24278 | 5 | 01s | 5 |
| Bug_GroupedDDLIgnoreGeneration | violates NoHeldSnapshot | 36 | 46 | 5 | 00s | 5 |
| Bug_GroupedDDLIgnoreStale | violates NoHeldSnapshot | 37 | 47 | 5 | 00s | 5 |
| Bug_GroupedReadSeparateSnapshots | violates CoherentSnapshot | 18 | 18 | 6 | 00s | 6 |
| Bug_GroupedTablesNoWLockCheck | violates StrictSerializable | 1194 | 5093 | 13 | 00s | 13 |
| Bug_HandbackAfterCommitBegan | violates ReplyHolds | 57 | 107 | 8 | 00s | 8 |
| Bug_HandbackAfterCommitBegan_Autocommit | violates AtMostOnce | 34 | 69 | 7 | 00s | 7 |
| Bug_HandbackKeepsWrites | violates AtMostOnce | 51 | 85 | 7 | 00s | 7 |
| Bug_HandbackMalformedReply | violates ReplyHolds | 26 | 40 | 5 | 00s | 5 |
| Bug_HandbackMalformedReply_Autocommit | violates ReplyHolds | 21 | 36 | 5 | 00s | 5 |
| Bug_HandbackResendAfterLoss | violates ReplyHolds | 51 | 96 | 7 | 00s | 7 |
| Bug_HandbackResendAfterLoss_Autocommit | violates AtMostOnce | 38 | 79 | 7 | 00s | 7 |
| Bug_IgnorePLocks | violates StrictSerializable | 3213 | 10214 | 11 | 02s | 11 |
| Bug_InsertNoExistCheck | violates UniqueHolds | 119 | 196 | 6 | 01s | 6 |
| Bug_JoinNoCheck | violates StrictSerializable | 993 | 2673 | 8 | 01s | 8 |
| Bug_JoinNoCheck3 | violates StrictSerializable | 30142 | 129908 | 13 | 07s | 13 |
| Bug_JoinNoCheck3Prepare | violates StrictSerializable | 44422 | 199259 | 13 | 07s | 13 |
| Bug_KVClippedComplete | violates FullVector | 5 | 5 | 5 | 00s | 5 |
| Bug_KVFalseAtomic | violates AdvertisedSnapshot | 20 | 20 | 7 | 00s | 7 |
| Bug_KVIncarnation | violates FrozenObjectData | 20 | 21 | 7 | 00s | 7 |
| Bug_KVMissingClaim | violates PointMeaning | 33 | 43 | 9 | 00s | 8 |
| Bug_KVOwnerFence | violates PointMeaning | 17 | 19 | 7 | 00s | 7 |
| Bug_KVSchemaAsOwner | violates FrozenColumns | 12 | 12 | 9 | 00s | 9 |
| Bug_KeyBatchMissingClaim | violates NoMissingClaim | 101 | 110 | 7 | 00s | 7 |
| Bug_KeyBatchMixedSnapshots | violates OneSnapshot | 174 | 298 | 9 | 00s | 9 |
| Bug_KeyBatchTruncatedComplete | violates FullBatch | 46 | 53 | 4 | 00s | 4 |
| Bug_LazyBarrierForgetUnresolved | violates OwnWritesCovered | 126 | 274 | 8 | 00s | 8 |
| Bug_LazyBarrierLastOnly | violates OwnWritesCovered | 72 | 145 | 9 | 00s | 9 |
| Bug_LazyBarrierMaxAck | violates OwnWritesCovered | 81 | 171 | 12 | 00s | 12 |
| Bug_LazyBarrierSkipApplyWait | violates OwnWritesCovered | 57 | 97 | 7 | 00s | 7 |
| Bug_LazyBarrierSplitFrontierView | violates PrefixCovered | 197 | 400 | 13 | 00s | 13 |
| Bug_LazyBarrierTrackOnlyWhenEnabled | violates OwnWritesCovered | 57 | 96 | 7 | 00s | 7 |
| Bug_LazyBarrierWaitAfterSnapshot | violates OwnWritesCovered | 106 | 185 | 11 | 00s | 11 |
| Bug_LazyBaselineAboveCounter | violates DrainedConverges | 19142 | 62212 | 10 | 02s | 10 |
| Bug_LazyBaselineClearLiveFloors | violates DrainedConverges | 315095 | 1921774 | 16 | 14s | 16 |
| Bug_LazyBaselineNoPrepareDrain | violates DrainedConverges | 8243 | 15901 | 7 | 01s | 7 |
| Bug_LazyBaselineReadyBeforeScan | violates DrainedConverges | 37 | 66 | 3 | 00s | 3 |
| Bug_LazyBaselineScanBeforeCapture | violates DrainedConverges | 2011 | 4407 | 7 | 00s | 7 |
| Bug_LazyCapacityAbortLeaks | violates AbortedReleased | 8 | 9 | 3 | 00s | 3 |
| Bug_LazyCapacityNoByteReserve | violates BytePromisesFit | 7 | 7 | 3 | 00s | 3 |
| Bug_LazyCapacityNoEntryReserve | violates EntryPromisesFit | 6 | 6 | 3 | 00s | 3 |
| Bug_LazyCapacityNoSeqReserve | violates SequencePromisesFit | 6 | 6 | 3 | 00s | 3 |
| Bug_LazyHandoffDropFloors | violates DrainedProjection | 56 | 119 | 7 | 01s | 7 |
| Bug_LazyHandoffDropMarkers | violates DrainedProjection | 18 | 30 | 5 | 01s | 5 |
| Bug_LazyHandoffNoTargetDrain | violates DrainedProjection | 136 | 365 | 11 | 01s | 11 |
| Bug_LazyHandoffNoTargetFence | violates DrainedProjection | 136 | 339 | 11 | 01s | 11 |
| Bug_LazyHandoffNoTargetNote | violates DrainedProjection | 127 | 329 | 11 | 01s | 11 |
| Bug_LazyHandoffRemovePending | violates SourceObligationsSurvive | 4 | 4 | 2 | 01s | 2 |
| Bug_LazyHandoffResetCounter | violates CounterContinues | 10 | 13 | 4 | 01s | 4 |
| Bug_LazyHandoffSourceNoFlush | violates SourceObligationsSurvive | 8 | 10 | 3 | 01s | 3 |
| Bug_LazyIndexAckMissingTarget | violates DrainedConverges | 537216 | 5991884 | 21 | 09s | 21 |
| Bug_LazyIndexCaptureFailOpen | violates DrainedConverges | 171 | 540 | 10 | 00s | 10 |
| Bug_LazyIndexFloorFromMaxAck | violates DrainedConverges | 775423 | 7956003 | 22 | 12s | 22 |
| Bug_LazyIndexForgetBeforeAck | violates DrainedConverges | 58065 | 416748 | 17 | 01s | 17 |
| Bug_LazyIndexForwardBeforeCapture | violates DrainedConverges | 54 | 118 | 8 | 00s | 8 |
| Bug_LazyIndexGcBeforeFloor | violates DrainedConverges | 552060 | 6607034 | 24 | 10s | 24 |
| Bug_LazyIndexIgnoreGeneration | violates DrainedConverges | 473050 | 6488145 | 29 | 09s | 29 |
| Bug_LazyIndexNoBaseRecheck | violates BaseReadSafe | 50 | 130 | 9 | 00s | 9 |
| Bug_LazyIndexNoKeyRecheck | violates CandidateKeySafe | 31 | 69 | 8 | 00s | 8 |
| Bug_LazyIndexShipBeforeCommit | violates CommittedOnly | 560 | 2174 | 12 | 00s | 12 |
| Bug_LazyIndexSplitOutbox | violates DrainedConverges | 44 | 119 | 9 | 00s | 9 |
| Bug_LazyIndexStaleOverwrite | violates DrainedConverges | 249637 | 2464303 | 21 | 04s | 21 |
| Bug_LazyMeterApplyCap | violates NoCapacityRefusal | 90 | 127 | 7 | 00s | 7 |
| Bug_LazyMeterEarlyRelease | violates ReadyConservative | 91 | 144 | 7 | 00s | 7 |
| Bug_LazyMeterMutateUnknown | violates ReadyConservative | 559 | 1501 | 6 | 00s | 6 |
| Bug_LazyMeterNoDrain | violates ReadyConservative | 200 | 414 | 8 | 00s | 8 |
| Bug_LazyMeterNoPrecharge | violates ReadyConservative | 26 | 35 | 5 | 00s | 5 |
| Bug_LazyMeterNoQueueCut | violates ReadyConservative | 27 | 40 | 4 | 00s | 4 |
| Bug_LazyMeterRefundUncertain | violates ReadyConservative | 45 | 76 | 6 | 00s | 6 |
| Bug_LazyMeterStaleCallback | violates ReadyConservative | 1035 | 2281 | 10 | 00s | 10 |
| Bug_LazyMeterStaleInstall | violates ReadyEpochCurrent | 25 | 38 | 5 | 00s | 5 |
| Bug_LazyPolicyForgetHistory | violates PendingRetained | 17 | 17 | 2 | 00s | 2 |
| Bug_LazyPolicyIgnoreStrong | violates StrongReadIsStrong | 18 | 19 | 2 | 00s | 2 |
| Bug_LazyRoutingCapability | violates Capability | 2 | 2 | 2 | 00s | 2 |
| Bug_LazyRoutingEarlyLimit | violates CompleteOrderedLimit | 11 | 13 | 5 | 00s | 5 |
| Bug_LazyRoutingEpoch | violates StableMap | 16 | 20 | 7 | 00s | 7 |
| Bug_LazyRoutingLexical | violates CompleteOrderedLimit | 14 | 17 | 6 | 00s | 6 |
| Bug_LazyRoutingMissingOwner | violates CompleteOrderedLimit | 11 | 13 | 5 | 00s | 5 |
| Bug_LazyRoutingRewrite | violates ImmutableRouting | 2 | 2 | 2 | 00s | 2 |
| Bug_LocalIgnoresRLocks | violates StrictSerializable | 32672 | 133596 | 13 | 06s | 13 |
| Bug_LocalReadsIgnoreWLocks | violates StrictSerializable | 3653 | 10348 | 10 | 02s | 10 |
| Bug_LockCopyAfterYield | violates NativeFindsLocks | 16 | 20 | 3 | 00s | 3 |
| Bug_LockCopyOnQuorum | violates NativeFindsLocks | 17 | 21 | 3 | 00s | 3 |
| Bug_LockCopyReleaseFirst | violates NativeFindsLocks | 162 | 387 | 5 | 00s | 5 |
| Bug_LockReloadNoCopy | violates NativeFindsLocks | 166 | 395 | 5 | 00s | 5 |
| Bug_LockReplyIgnoreDisconnect | violates ReturnedRowsLocked | 184 | 438 | 12 | 00s | 10 |
| Bug_LockReplyRelabelGeneration | violates ReturnedRowsLocked | 187 | 436 | 12 | 00s | 11 |
| Bug_LogicalClockFloorAdvance | violates NoFalseNO | 134 | 194 | 4 | 00s | 4 |
| Bug_LogicalClockRawBound | violates NoFalseNO | 4028 | 12533 | 7 | 00s | 7 |
| Bug_MoveNoDrain | violates StrictSerializable | 16448 | 57619 | 12 | 01s | 11 |
| Bug_MoveNoHold | violates StrictSerializable | 4424 | 12727 | 10 | 00s | 10 |
| Bug_MoveServeStale | violates StrictSerializable | 15863 | 52067 | 13 | 01s | 11 |
| Bug_NoReadLocks | violates StrictSerializable | 1893 | 6394 | 9 | 02s | 9 |
| Bug_NoTombstone | violates AppliedOnlyIfCommitted | 6397 | 17927 | 9 | 03s | 9 |
| Bug_NoWLockCheckOnRead | violates StrictSerializable | 12006 | 44352 | 11 | 04s | 11 |
| Bug_PipelineBypassGlobal | violates ScopeBound | 69 | 157 | 4 | 00s | 4 |
| Bug_PipelineBypassShard | violates ScopeBound | 65 | 150 | 4 | 00s | 4 |
| Bug_PipelineEarlyRetireRelease | violates OutstandingCharged | 15 | 23 | 3 | 00s | 3 |
| Bug_PipelineForgetCancelledDeadline | violates ExpiryVisible | 272 | 593 | 5 | 00s | 5 |
| Bug_PipelineFreeOnCancel | violates OutstandingCharged | 10 | 17 | 3 | 00s | 3 |
| Bug_PipelineNormalUsesReserve | violates CompletionReserve | 11 | 58 | 3 | 00s | 3 |
| Bug_PipelineRefuseAfterEnqueue | violates NoEffectBeforeEnqueue | 9 | 16 | 3 | 00s | 3 |
| Bug_PlacementFenceAfterExpiry | violates NoAbortAfterCommit | 113729 | 570826 | 14 | 13s | 14 |
| Bug_PlacementNoTombstone | violates AppliedOnlyIfCommitted | 6621 | 18469 | 9 | 02s | 9 |
| Bug_PlainLazyCapture | violates NoMissingMembership | 10 | 13 | 7 | 00s | 7 |
| Bug_PlainLazyDeclared | violates NoMissingMembership | 10 | 13 | 7 | 00s | 7 |
| Bug_PlainLazyFirstWriteOnly | violates NoMissingMembership | 10 | 13 | 7 | 00s | 7 |
| Bug_PlainLazyGlobalStale | violates UnrelatedOneCommit | 15 | 22 | 7 | 00s | 7 |
| Bug_PlainLazyPending | violates NoMissingMembership | 10 | 13 | 7 | 00s | 7 |
| Bug_PlainLazyReplaceReadset | violates NoStaleReadCommit | 9 | 12 | 6 | 00s | 6 |
| Bug_QueryEarlyResultRelease | violates Ownership | 24 | 30 | 5 | 00s | 5 |
| Bug_QueryEarlyWireRelease | violates Ownership | 5 | 5 | 3 | 00s | 3 |
| Bug_QueryPostDecisionRefusal | violates NoPartialBudgetDML | 39 | 58 | 6 | 00s | 6 |
| Bug_RCLockIgnoresWLocks | violates StrictSerializable | 3223 | 10869 | 11 | 02s | 11 |
| Bug_RCLockReadsInFlight | violates StrictSerializable | 84 | 160 | 5 | 01s | 5 |
| Bug_RCNoLockCheck | violates StrictSerializable | 27837 | 84090 | 11 | 05s | 10 |
| Bug_RCReadBeforeLock | violates StrictSerializable | 2543 | 7817 | 11 | 02s | 11 |
| Bug_ROValidateNoReadCheck | violates StrictSerializable | 19011 | 70050 | 12 | 06s | 12 |
| Bug_ROValidateNoWLockCheck | violates StrictSerializable | 10550 | 37003 | 11 | 04s | 11 |
| Bug_RecordExpiryClockBackward | violates NoResurrectedPrepare | 741 | 9636 | 7 | 00s | 7 |
| Bug_RecordExpiryExcessSkew | violates NoResurrectedPrepare | 1275 | 39253 | 6 | 00s | 6 |
| Bug_RecordExpiryFutureTimestamp | violates NoResurrectedPrepare | 274 | 3615 | 6 | 00s | 6 |
| Bug_RecordExpiryMissingTimestamp | violates NoResurrectedPrepare | 534 | 6952 | 6 | 00s | 6 |
| Bug_RecordExpiryRaiseMaxAge | violates NoResurrectedPrepare | 689 | 9159 | 7 | 00s | 7 |
| Bug_RecordExpirySingleMargin | violates NoResurrectedPrepare | 472 | 5681 | 5 | 00s | 5 |
| Bug_RecordPolicyEntryOnly | violates NoUnsafeAdmission | 316 | 726 | 10 | 00s | 9 |
| Bug_RecordPolicyIgnoreHealth | violates NoUnsafeAdmission | 104 | 217 | 7 | 00s | 4 |
| Bug_RecordPolicyMutablePolicy | violates NoUnsafeAdmission | 407 | 997 | 11 | 00s | 10 |
| Bug_RecordPolicyNoWatermark | violates NoUnsafeAdmission | 393 | 977 | 12 | 00s | 10 |
| Bug_ShadowUniqueEvictClean | violates PreparedImage | 147806 | 393951 | 9 | 04s | 9 |
| Bug_ShadowUniqueFailOnDirtyHolder | violates NoFalseDuplicate | 119635 | 331610 | 9 | 04s | 9 |
| Bug_ShadowUniquePassHolderOldSet | violates NoFalseDuplicate | 568694 | 1956755 | 13 | 15s | 13 |
| Bug_ShadowUniquePassInPlace | violates NoFalseDuplicate | 234991 | 603837 | 10 | 06s | 10 |
| Bug_ShadowUniqueTailInPlace | violates NoFalseDuplicate | 569685 | 1963826 | 13 | 14s | 13 |
| Bug_StreamCompletionDropReadset | violates NoFracturedCommit | 2798 | 6345 | 14 | 00s | 14 |
| Bug_StreamCompletionSkipFinalPrefix | violates NoFracturedCommit | 196 | 372 | 8 | 00s | 8 |
| Bug_StreamMarksCommitInNewTxn | violates CommittedReadsCurrent | 11392 | 22752 | 8 | 01s | 8 |
| Bug_StreamMarksDoomAfterCommit | violates CommittedReadsCurrent | 20376 | 44345 | 9 | 01s | 8 |
| Bug_StreamMarksDoomBeforeClear | violates CommittedReadsCurrent | 68565 | 172713 | 10 | 02s | 10 |
| Bug_StreamMarksLuaNoTermCheck | violates CommittedReadsCurrent | 3558 | 6330 | 7 | 01s | 7 |
| Bug_StreamMarksLuaTermCheckEarly | violates CommittedReadsCurrent | 5027 | 9291 | 7 | 00s | 7 |
| Bug_StreamMarksNativeIgnoresLkStale | violates CommittedReadsCurrent | 6394 | 12338 | 7 | 01s | 7 |
| Bug_StreamMarksNativeNoTermCheck | violates CommittedReadsCurrent | 13429 | 28055 | 8 | 01s | 8 |
| Bug_StreamMarksRoAfterTermChange | violates CommittedReadsCurrent | 165 | 202 | 5 | 00s | 4 |
| Bug_StreamMarksValidateNoFenceFresh | violates CommittedReadsCurrent | 70994 | 178466 | 11 | 02s | 9 |
| Bug_StreamMarksWritableBeforeTrigger | violates CommittedReadsCurrent | 462 | 706 | 6 | 00s | 5 |
| Bug_StrongReadNoIntersection | violates StrongReadsSeePriorAcks | 11156 | 30943 | 8 | 01s | 8 |
| Bug_StrongReadOwnerNoRecheck | violates StrongReadsSeePriorAcks | 42078 | 152808 | 11 | 02s | 11 |
| Bug_StrongReadOwnerReuseBarrier | violates StrongReadsSeePriorAcks | 142201 | 615753 | 14 | 05s | 14 |
| Bug_StrongReadOwnerRoleOnly | violates StrongReadsSeePriorAcks | 310 | 624 | 5 | 00s | 5 |
| Bug_StrongReadOwnerRowsBeforeTerm | violates StrongReadsSeePriorAcks | 55772 | 197097 | 11 | 02s | 11 |
| Bug_StrongReadOwnerSkipCatchup | violates StrongReadsSeePriorAcks | 24166 | 81625 | 10 | 02s | 10 |
| Bug_StrongReadOwnerSnapshotBeforeBarrier | violates StrongReadsSeePriorAcks | 65610 | 252724 | 12 | 03s | 12 |
| Bug_StrongReadOwnerUnsettledPromote | violates StrongReadsSeePriorAcks | 38710 | 134860 | 11 | 02s | 11 |
| Bug_StrongReadReuseBarrier | violates StrongReadsSeePriorAcks | 316141 | 1411510 | 14 | 08s | 14 |
| Bug_StrongReadRoleOnly | violates StrongReadsSeePriorAcks | 332 | 650 | 5 | 00s | 5 |
| Bug_StrongReadSkipCatchup | violates StrongReadsSeePriorAcks | 38979 | 130398 | 10 | 01s | 10 |
| Bug_StrongReadSkipSettlement | violates StrongReadsSeePriorAcks | 49522 | 169305 | 11 | 02s | 11 |
| Bug_StrongReadSnapshotBeforeBarrier | violates StrongReadsSeePriorAcks | 99441 | 361354 | 12 | 03s | 12 |
| Bug_StrongStreamCertifyLateSnapshot | violates CertificateBeforeRead | 523 | 893 | 7 | 00s | 6 |
| Bug_StrongStreamIgnoreCap | violates RegistryBounded | 770 | 1431 | 7 | 00s | 7 |
| Bug_StrongStreamMarkBeforeBarrier | violates CertificateHasProvenance | 58 | 69 | 5 | 00s | 3 |
| Bug_StrongStreamNoCleanup | violates RegistryOnlyLive | 200 | 293 | 6 | 00s | 5 |
| Bug_StrongStreamWrongTxnID | violates ReadHasOwnCertificate | 373 | 614 | 6 | 00s | 6 |
| Bug_TypedReadCoverage | violates FullCoverage | 52255 | 315679 | 5 | 00s | 5 |
| Bug_TypedReadEmptyPage | violates ExactFold | 23455 | 55439 | 4 | 00s | 4 |
| Bug_TypedReadMixedSnapshots | violates ExactProjection | 115726 | 701474 | 6 | 00s | 6 |
| Bug_TypedReadOverlay | violates ExactFold | 56285 | 352989 | 5 | 00s | 5 |
| Bug_TypedReadPartial | violates CompleteOnly | 2065 | 2066 | 3 | 00s | 3 |
| Bug_UnconfirmedAck | violates DrainedObligationSafe | 17 | 20 | 5 | 00s | 5 |
| Bug_UnconfirmedApply | violates OwnReadSafe | 10 | 12 | 5 | 00s | 5 |
| Bug_UnconfirmedPrepare | violates CertifiedYesDurable | 6 | 6 | 4 | 00s | 4 |
| Bug_ValidateLostStream | violates StrictSerializable | 112326 | 442590 | 13 | 15s | 13 |
| Bug_VinylAdmissionGateAfterEffect | violates NoEffectRefusal | 4 | 4 | 2 | 00s | 2 |
| Bug_VinylAdmissionNegativeCredit | violates NonnegativeCredit | 4 | 4 | 2 | 00s | 2 |
| Bug_VinylAdmissionPerGatewayBudget | violates SharedBudget | 50 | 64 | 4 | 00s | 4 |
| Bug_VinylAdmissionReplayUnknown | violates NoBusinessReplay | 5536 | 12901 | 9 | 00s | 9 |
| Bug_VinylAdmissionResetFullBurst | violates SharedBudget | 15 | 15 | 3 | 00s | 3 |
| Bug_VinylAdmissionThrottleDecidedApply | violates DecidedApplyNotThrottled | 593 | 1078 | 6 | 00s | 6 |
| Bug_VinylAdmissionThrottleExistingYes | violates ExistingYesStable | 54 | 70 | 4 | 00s | 4 |
| Bug_VinylBuildBesidePending | violates IndexComplete | 677 | 932 | 7 | 00s | 7 |
| Bug_VinylBuildDDLAheadOfConfirm | violates ReplicaApplies | 147 | 184 | 5 | 01s | 5 |
| Bug_VinylBuildNoBarrier | violates LeaderReplays | 1024 | 1486 | 8 | 00s | 8 |
| ClockBootstrap | no errors | 23 | 65 | 9 | 00s |  |
| ClusterBackup | no errors | 52164 | 255561 | 30 | 00s |  |
| CompletionRetention | no errors | 672 | 720 | 25 | 00s |  |
| DecisionPlacement | no errors | 1970 | 3722 | 5 | 00s |  |
| DepartureDependencies | no errors | 564 | 1626 | 17 | 00s |  |
| EngineAlias | no errors | 12 | 13 | 7 | 00s |  |
| EngineAlias_Existing | no errors | 8 | 9 | 5 | 00s |  |
| EngineBuildReentry | no errors | 1500 | 2946 | 14 | 00s |  |
| EngineCopy | no errors | 1215733 | 4821937 | 35 | 33s |  |
| EngineCutover | no errors | 147394 | 993540 | 26 | 08s |  |
| EngineSourceDrain | no errors | 18 | 21 | 8 | 00s |  |
| ExternalStrongKV | no errors | 103 | 115 | 11 | 00s |  |
| Fairness | no errors | 2048 | 2048 | 8 | 00s |  |
| FileBackup | no errors | 356 | 983 | 15 | 00s |  |
| Frac | no errors | 1182650 | 9429589 | 23 | 02min 33s |  |
| FracFailover | no errors | 2715768 | 21085027 | 25 | 10min 51s |  |
| FracFailover_ROValidate | no errors | 518625 | 2830211 | 21 | 01min 12s |  |
| Frac_GC_ROValidate | no errors | 1846859 | 13211705 | 25 | 04min 10s |  |
| Frac_ROValidate | no errors | 95786 | 555473 | 19 | 17s |  |
| GatewayResources | no errors | 24388 | 130038 | 24 | 00s |  |
| GlobalUniqueBuild | no errors | 196180 | 1204021 | 25 | 15s |  |
| GlobalUniqueWrites | no errors | 16243730 | 175348948 | 20 | 13min 25s |  |
| GroupedDDL | no errors | 77 | 107 | 7 | 00s |  |
| GroupedRead | no errors | 15 | 17 | 6 | 00s |  |
| GroupedTables | no errors | 1909 | 10272 | 17 | 00s |  |
| Handback | no errors | 46 | 96 | 7 | 00s |  |
| Handback_Autocommit | no errors | 33 | 78 | 7 | 00s |  |
| Join3_Scan | no errors | 3881646 | 27339272 | 32 | 07min 19s |  |
| Join3_ScanPrepare | no errors | 2150603 | 17707410 | 35 | 02min 24s |  |
| Join_Scan | no errors | 83949 | 431879 | 26 | 05s |  |
| Join_ScanFailover | no errors | 58935 | 241904 | 26 | 03s |  |
| LazyApplyConfirm | no errors | 14 | 20 | 7 | 00s |  |
| LazyBarrier | no errors | 80 | 171 | 13 | 00s |  |
| LazyBaseline | no errors | 2774949 | 28445716 | 35 | 02min 54s |  |
| LazyCapacity | no errors | 71 | 147 | 9 | 00s |  |
| LazyHandoff | no errors | 156 | 432 | 13 | 01s |  |
| LazyHandoffLive | no errors | 76 | 196 | 12 | 01s |  |
| LazyIndex | no errors | 475615 | 6599566 | 38 | 09s |  |
| LazyMeter | no errors | 1918745 | 7064587 | 30 | 20s |  |
| LazyReadPolicy | no errors | 76 | 160 | 4 | 00s |  |
| LazyRouting | no errors | 16 | 19 | 7 | 00s |  |
| LazyTargetConfirm | no errors | 19 | 24 | 5 | 00s |  |
| Local | no errors | 710975 | 5545010 | 23 | 01min 30s |  |
| LocalFailover | no errors | 1881011 | 14437776 | 25 | 04min 26s |  |
| LocalFailover_ROValidate | no errors | 397911 | 2148183 | 21 | 52s |  |
| Local_GC_ROValidate | no errors | 1207771 | 8610883 | 25 | 02min 47s |  |
| Local_ROValidate | no errors | 66348 | 377760 | 19 | 13s |  |
| LockCopy | no errors | 290 | 1127 | 6 | 00s |  |
| LockReplyOwnership | no errors | 184 | 437 | 12 | 00s |  |
| LogicalClockExpiry | no errors | 85476 | 387918 | 19 | 01s |  |
| Move_RC | no errors | 1531251 | 11100418 | 31 | 01min 41s |  |
| Move_Scan | no errors | 1746444 | 10990896 | 27 | 01min 36s |  |
| Move_ScanFailover | no errors | 1012888 | 5683034 | 27 | 58s |  |
| Move_ScanPrepare | no errors | 20568816 | 174490000 | 29 | 48min 06s |  |
| NativeKeyBatch | no errors | 105 | 117 | 9 | 00s |  |
| PipelineAdmission | no errors | 730752 | 2650849 | 26 | 21s |  |
| Placement_Failover | no errors | 516733 | 2823296 | 21 | 01min 37s |  |
| Placement_RC | no errors | 1153174 | 8224685 | 26 | 03min 23s |  |
| Placement_Recov | no errors | 352013 | 2355575 | 22 | 01min 08s |  |
| PlainLazyBinding | no errors | 115 | 137 | 7 | 00s |  |
| PrepareConfirm | no errors | 9 | 14 | 5 | 00s |  |
| QueryBudget | no errors | 142 | 249 | 13 | 00s |  |
| RC_Counter | no errors | 2164653 | 17141464 | 26 | 05min 07s |  |
| RC_CounterFailover | no errors | 1153174 | 8224685 | 26 | 03min 15s |  |
| RC_Counter_AckOnPrepare | no errors | 1180127 | 8944009 | 26 | 04min 27s |  |
| RC_Local | no errors | 50606 | 277842 | 19 | 09s |  |
| RC_Mixed | no errors | 171352 | 1029336 | 20 | 27s |  |
| RC_MixedFailover | no errors | 1219288 | 6901169 | 22 | 03min 56s |  |
| RecordExpiryClock | no errors | 1092 | 17022 | 9 | 00s |  |
| RecordExpiryPolicy | no errors | 1368 | 3658 | 23 | 00s |  |
| Recov | no errors | 71927 | 412881 | 18 | 11s |  |
| RecovReaders | no errors | 28258 | 135451 | 17 | 06s |  |
| Recov_AckOnPrepare | no errors | 83195 | 475418 | 18 | 14s |  |
| Recov_GC | no errors | 1136892 | 8123071 | 23 | 02min 26s |  |
| ReplicatedBuildFence | no errors | 135018 | 406180 | 29 | 26s |  |
| ReplicatedVinylBuild | no errors | 521929 | 799861 | 27 | 12s |  |
| ShadowUnique | no errors | 877430 | 3339531 | 23 | 25s |  |
| Skew | no errors | 12526098 | 130350710 | 30 | 25min 47s |  |
| SkewFailover | no errors | 15518506 | 158998997 | 32 | 30min 08s |  |
| SkewFailover_ROValidate | no errors | 4325065 | 34755383 | 28 | 11min 32s |  |
| SkewTimeout_GC_ROValidate | no errors | 4509135 | 40415963 | 34 | 14min 39s |  |
| Skew_AckOnPrepare | no errors | 26198655 | 277233192 | 30 | 01h 03min |  |
| Skew_GC_ROValidate | stopped at the time limit, no violation so far | 47804036 | 411580777 | ≥23 | - |  |
| Skew_ROValidate | no errors | 1944298 | 16444418 | 26 | 04min 27s |  |
| StreamMarks | no errors | 2134412 | 8112746 | 21 | 24s |  |
| StreamMarks_TwoTables | no errors | 27772812 | 122862175 | 23 | 06min 23s |  |
| StrongReadFreshness | no errors | 2443260 | 13421587 | 31 | 01min 19s |  |
| StrongReadLockCall | no errors | 2580420 | 14113724 | 31 | 01min 22s |  |
| StrongReadOwnerBarrier | no errors | 803160 | 4192013 | 29 | 28s |  |
| StrongReadOwnerLockCall | no errors | 876360 | 4539960 | 29 | 29s |  |
| StrongStreamCertificate | no errors | 24180 | 76876 | 19 | 00s |  |
| StrongStreamCompletion | no errors | 3369 | 7585 | 19 | 00s |  |
| Tradeoff_AckOnPrepare_DirectRYW | violates DirectReadYourWrites | 598 | 1108 | 7 | 01s | 7 |
| Tradeoff_BuildFenceRowCutOff | violates NoSplit | 83 | 208 | 6 | 01s | 6 |
| Tradeoff_DirectReadAtomic | violates DirectReadAtomic | 3110 | 9575 | 9 | 02s | 9 |
| TypedRead | no errors | 99328 | 870400 | 6 | 00s |  |
| Uniq | no errors | 657499 | 5210697 | 22 | 01min 29s |  |
| UniqFailover | no errors | 1444398 | 11344964 | 24 | 03min 55s |  |
| Uniq_RC | no errors | 966902 | 7892907 | 23 | 02min 16s |  |
| VinylAdmission | no errors | 67072 | 224657 | 20 | 01s |  |

### 5.2 Benchmarks

See [bench/RESULTS.md](../bench/RESULTS.md) for the full tables, setup and
discussion. In short, on this 2-vCPU machine (load generator included):

<!-- BENCH -->
| Best throughput over 1/16/64 threads | MariaDB 10.11 | MySQL 9.7 | Tarn 2 shards | Tarn 1×3 sync replicas |
|---|---:|---:|---:|---:|
| oltp_point_select (QPS) | 46,391 | 26,442 | 29,711 | 32,389 |
| oltp_read_only (TPS) | 1,981 | 1,000 | 619 | – |
| oltp_read_write (TPS) | 1,389 | 726 | 356 | 495 |
| oltp_write_only (TPS) | 6,557 | 3,459 | 1,507 | – |
| oltp_update_index (TPS) | 28,197 | 13,237 | 17,617 | 10,231 |
| oltp_insert (TPS) | 30,020 | 17,493 | 16,646 | 11,566 |
| direct KV point reads (ops/s) | – | – | 259,797 | – |

## 6. Limitations

* SQL coverage is "sysbench-level plus": uncorrelated subqueries (`IN`,
  `EXISTS`, scalar) and `UNION [ALL]` work (the inner SELECTs run first,
  inside the statement's transaction); not supported are correlated
  subqueries, derived tables, views, stored procedures, triggers, enforced
  foreign keys, window functions, RIGHT/FULL joins, `information_schema`.
  Joins are nested-loop with index lookups; the lookups of a batch of up
  to 256 outer rows are read together, with one call per shard, and each
  key enters the read set as a separate lookup's would. Lookup parts of
  type DECIMAL, and global lookups with DECIMAL primary keys, retain per-row
  native lookups until exact batch matching supports them.
* Ordinary instant `ALTER TABLE` changes keep the physical layout; an index
  on a missing non-NULL fill appends the missing suffix with durable undo
  (§2.10). Conversions between type families and `DECIMAL` scale changes
  are refused. Dropped columns retain their fields (no space is reclaimed).
  Writes wait during PREPARE and, on memtx or on a replicated shard's
  vinyl table, index building, which no row limit bounds; an unreplicated
  shard's vinyl indexes build before that wait. On a cluster with
  replicated shards, a change that builds secondary indexes, with columns
  added, renamed or dropped, copies the table instead (§2.11), and needs
  room for a second copy of it; so does one that also narrows a column's
  type or makes it NOT NULL, whose copy checks each row it writes, and one
  that drops a global or lazy index or renews a lazy one. Other changes
  that build indexes on a replicated shard (with a new global unique index,
  or a renamed table) still build in place, where the followers'
  builds also hold the shard's other writes, and a build that takes them
  more than about a second makes the leader resign (#267).
  Checking or materializing existing rows
  (a narrower type, `NOT NULL`, indexed fills) is refused above
  `tarn.cfg.alter_check_rows` rows per shard. Engine changes use a separate
  full-table copy with a final write/read fence (§2.11), require capacity
  for both copies, and cannot combine with another schema alteration.
* Vinyl tables (§2.11): an autocommit read whose range a cross-shard
  transaction writes again and again while it scans runs again each time,
  and fails with 1213 after `lock_wait` (1 s); benchmarks with data larger
  than the cache are still to come (#23).
* Collations (§1.3): the server's default is `utf8mb4_bin`, which counts
  trailing spaces, unless `--default-collation` names another; collations
  other than `utf8mb4_bin`, `utf8mb4_general_ci` and `utf8mb4_unicode_ci`
  (and their NO PAD forms) compare like the closest of those. An index
  cannot be added on an existing case-insensitive column that is in no
  index yet, nor an indexed column's collation changed (1235), and an
  indexed case-insensitive column is stored twice (text and weights).
* Hash sharding: range predicates on the shard key and lookups through
  non-unique secondary indexes go to every shard.
* Global unique indexes (§1.4): writes to their tables touch the entries'
  shards too; adding one to a table with rows holds up the table's writes
  while it is built, and one cannot be renamed or changed; direct Tarantool
  writes do not maintain them.
* Serializable OCC: long read-only transactions that span shards can starve
  under heavy concurrent writes to what they read (they abort and retry);
  explicit transactions surface 1213 to the client like any serializable
  database. Sessions that need InnoDB's behaviour instead can use READ
  COMMITTED.
* READ COMMITTED: row locks are kept in the shard leaders' memory, so a
  leader change, or a lost connection between an SQL server and a shard,
  rolls back the transactions holding locks there (1213). There are no gap
  or next-key locks (as in InnoDB at READ COMMITTED). A serializable
  autocommit statement that must read before writing does not wait for a
  row lock: it retries briefly and then fails with 1213. Waits on prepared
  cross-shard transactions' W locks are bounded by timeouts but are not part
  of the deadlock detector's graph. A row lock costs about 400 bytes of
  Lua memory on the shard leader (InnoDB keeps a bit per row in a page
  bitmap), so a transaction that locks millions of rows should be split, as
  its write buffer in the SQL server already requires.
* Serializable transactions must commit within `max_txn_age` (120 s) of
  their first statement (stream transactions already time out after 60 s;
  READ COMMITTED transactions have no limit); protocol
  records have a retention horizon of at least `max_txn_age + 2*clock_skew`
  (four minutes at the defaults), and unresolved prepared work is retained
  longer. Size metadata memory for the commit rate and retained records.
* A commit or autocommit write interrupted by a lost connection is reported
  as "outcome unknown" (1180/40003), as in other distributed databases; the
  client has to check.
* Clock safety (§2.6): the configured cross-node/issuer bound and historical
  timestamp assumptions remain trusted. Uncertain local health or relevant
  writer coverage can refuse new work and delay GC. Raw native reads have
  no request-specific quorum barrier and may return stale confirmed data;
  opted-in lazy indexes may miss recent matches even with fresh base rows.
* Write paths read in `read-committed` isolation, so in a replicated shard a
  write can fail with a duplicate key (1062) because of an insert that is
  not yet confirmed by the quorum and is later rolled back by a failover (a
  spurious error, not an inconsistency).
* AUTO_INCREMENT values are allocated in blocks per SQL server: unique and
  increasing per server, with gaps across servers (as in TiDB). An explicit id
  inserted through one server inside another server's cached block is not
  detected until that server reaches it (duplicate-key error then).
* DDL is not transactional (as in MySQL). Each `CREATE TABLE`, `DROP
  TABLE` and `TRUNCATE` is atomic across shards (§2.10), but `DROP DATABASE`
  drops its tables one by one, and one that fails part way leaves the tables
  it had not reached. While a `DROP TABLE` or `TRUNCATE` waits for the
  prepared transactions holding locks on the table, autocommit reads of the
  table wait too, and fail with 1213 after `lock_wait` (1 s), where MySQL's
  metadata lock makes them wait up to `lock_wait_timeout`. `TRUNCATE` does
  not reset `AUTO_INCREMENT`.
* Bucket moves (§2.12): one bucket at a time per move, and writes to the
  bucket's rows wait from its fence to its send (refused and retried; the
  time to drain the prepared transactions and copy the last writes); a
  transaction that used the bucket while it moved is rolled back with 1213,
  as after a leader change. The number of buckets is fixed when a cluster
  is made. Every SQL server must run a version with bucket moves (an older
  one names no buckets: its writes are refused by their rows' `bucket_id`,
  but its reads are not checked) and have every shard in its
  configuration before buckets move. vshard compatibility is at the level
  of tuple layout and bucket hashing; the map is Tarn's own.
* No TLS, no `COM_CHANGE_USER`; users and passwords come from the command
  line.
