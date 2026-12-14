# Changelog

All notable changes to Tarn are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `global_index_backfill` in `cluster.json` sets the pace of an online
  unique index build's backfill
  ([#303](https://github.com/cstheorist/tarn/issues/303)): rows per page
  (`page_rows`, 64), pages of a shard in flight (`pages_in_flight`, 1) and
  shards at once (`shards_at_once`, 1; 0 for all). The defaults are the
  pace from before. A shard's stored cursor passes a page once that page
  and those before it have committed (`tla/GlobalUniqueWrites.tla` keeps
  two pages in flight, with a control that passes one early,
  `BugCursorOutOfOrder`), and once a shard's backfill fails, the pages in
  flight finish before the error is returned. A page whose transaction
  fails for a transient reason goes on in parts of 16 rows before a part
  goes a row at a time. On one 2-CPU host for six storage nodes, the
  fastest pace measured filled 2.9 times as fast, and made the table's
  writes' p99 2.7 times as long (design §1.4). `scripts/cluster.sh` takes
  the setting as `TARN_GLOBAL_INDEX_BACKFILL`.

- `ALTER TABLE ... RENAME TO ...` along with index builds copies the table
  on replicated shards too, as other index builds do there (#267), and
  publishes the copy under the new name
  ([#292](https://github.com/cstheorist/tarn/issues/292)); it used to build
  the indexes in place. The table's global unique indexes are kept, their
  spaces renamed after the copy before it takes the new name, and its lazy
  ones rebound to it; ABORT leaves the table under its old name.
  `tla/EngineCutover.tla` takes such a copy on every run, with a control
  that renames the kept spaces too late (`BugRenameBeforeKept`). A rename
  along with a new lazy index still builds in place.

- An opt-in profiler of READ COMMITTED transactions on a shard
  ([#186](https://github.com/cstheorist/tarn/issues/186)): with
  `TARN_RC_PHASES` set on the storage nodes, `tarn_lock` and
  `tarn_commit_rc` count each phase's wall time and Lua allocation (the
  freshness barrier, lock bookkeeping and waits, the row read, the commit's
  checks and plans, `box.commit`'s WAL, fsync and quorum, the lock
  release), which `tarn_rc_phases()` returns and `bench/rc_profile.py`
  records per window (`lua/tarn_phases.lua`, `bench/rc_phases.py`). Off by
  default; on, it cost 6-13% of the RF3/fsync goodput measured. On RF3 with
  fsync, without contention, a transaction spent 85-87% of its storage
  time in two waits, its lock calls' freshness barriers and its commit's
  WAL write and quorum, and about 13% in Lua work (`bench/RC_PHASES.md`).

- `ALTER TABLE ... ADD UNIQUE` (and `CREATE UNIQUE INDEX`) of a key without
  the shard key builds the key's global index while writes go on
  ([#292](https://github.com/cstheorist/tarn/issues/292)), with no row
  limit. On replicated shards, the step that makes the key enforcing copies
  the table, as other index builds do there, rather than build the key's
  local index in place (#267); where it cannot (a replica without the
  copy, or a lazy index of the table not ready), the limit of a fill
  behind the fence stays. The statement may add other indexes with the
  keys (not lazy ones): the step that makes the keys enforcing builds them
  too, the copy before any row of its space. While it builds, a write that
  gives a row a key another row holds records a conflict instead of
  failing, and a backfill gives the rows from before their entries in
  transactions that validate them, each with a query memory budget of its
  own (not the statement's, which would refuse a table of more than some
  tens of megabytes), in pages of 64 rows or 1 MiB of them. The key is
  published only once no conflict is left behind the table's drained
  fence; else the change fails with 1062, as in MariaDB, and leaves the
  table as it was. A server that takes the job over goes on from the
  backfill's stored cursors. `TLA+` models (`GlobalUniqueBuild`, `GlobalUniqueWrites`) and
  Verus proofs (`uix::leave_key`, `uix::join_key`) cover the design, and
  `tests/uniquebuild.sh` runs it through SQL, on memtx and on vinyl, with a
  takeover, with and without the copy, `tests/indexcopy.sh` on 2 shards
  × 3 replicas, and `tests/uniquefaults.sh` there through a leader crash
  during the copy, a lost PREPARE reply during the backfill, and a
  duplicate that another shard's row writes during it.
  `global_index_build = "fenced"` in `cluster.json` keeps the earlier fill
  behind the fence, which a change that does more also uses.
  A unique index whose build finds two rows with one key now names the key
  in its 1062, as MySQL does.

- The MySQL contract workflow checks which storage paths its histories
  took. With the native procedures, the memtx histories must include
  requests the native procedures served and requests they handed to the Lua
  procedures. The vinyl histories, which stay on the Lua path, must reach
  the native module and be handed back. The job's storage evidence keeps the
  counts ([#178](https://github.com/cstheorist/tarn/issues/178)).

- `bench/online_lazy_build.py` measures index builds on replicated shards.
  `--index plain` adds an ordinary index, and `--other-rate` inserts into
  another table meanwhile. Each run records the shards' leader changes, and
  an ALTER that returned 1180 and completed in the background. On 2 shards
  × 3 replicas with fsync, builds that took the followers more than about a
  second made the shards' leaders resign: a follower builds the index in
  its applier and acknowledges nothing until it finishes
  ([#267](https://github.com/cstheorist/tarn/issues/267)). The results are
  in `bench/results_build_wait_rf3_*.json`, and the docs describe the
  limitation ([#184](https://github.com/cstheorist/tarn/issues/184)).

- `tests/sql/resourcefaults.py` checks the SQL resource budgets alongside
  storage continuations, client disconnects and slow readers, reading back
  what each failure left. `tests/resources.sh` runs it, and CI runs that
  suite with the Lua procedures (`TARN_NATIVE=0`) too:
  - a scan refused at a later page rolls its explicit transaction back in
    full;
  - a disconnected `INSERT ... SELECT` leaves all of its rows or none;
  - a statement refused while a slow reader holds its result returns the
    exact rows once the reader is gone
  ([#134](https://github.com/cstheorist/tarn/issues/134)).

- `ALTER TABLE ... ADD INDEX ... COMMENT 'tarn:lazy'` builds the new lazy
  index while the table's writes go on, when the change leaves the columns
  the index reads as they are. A short drain turns on capture of the
  table's writes for the new index. The baseline scan then runs in bounded,
  resumable batches before PREPARE, and does not count against
  `tarn.cfg.alter_check_rows`. PREPARE's fence only waits for the remaining
  deliveries. Bucket moves wait while such a build runs on their shards.
  Other changes, and older storage nodes, still build behind the fence.
  `tla/LazyBaseline.tla` models writes during the build, with three new
  negative controls. `bench/online_lazy_build.py` measures a build above a
  million rows per shard with a writer
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- `bench/resource_overhead.py` compares one workload's goodput, tail
  latency and memory with the SQL resource budgets in force and out of
  reach, under identical admission. On a two-shard cluster, with every
  result checked:
  - p99 is the same within noise;
  - goodput is about 2% lower with the budgets on memtx, and not
    measurably on vinyl.

  The SQL server's idle RSS, about 30 MiB, is outside the managed budget
  ([#134](https://github.com/cstheorist/tarn/issues/134)).

- The generated MySQL contracts page (`docs/mysql-contracts.md`) lists the
  lazy-index contracts with the release manifest, each with its regression
  tests, from `tests/contracts/lazy-index.json`. A new entry,
  `lazy.move_drain`, and its test cover a bucket move while the bucket's
  lazy deliveries are stalled: the move fails with 1205 at the move timeout
  and the bucket stays, and a session's read-your-writes catch-up follows
  the bucket once it has moved
  ([#182](https://github.com/cstheorist/tarn/issues/182)).

- `bench/strong_kv_summary.py` summarizes a matched SQL / strong KV / raw
  native read study: per batch/clients cell and path, key throughput,
  operation p99, requests and bytes to storage, client protocol bytes and CPU
  per key, and strong KV against SQL paired by trial. The SQL phase now reads
  its gateway's storage counters, so SQL's requests to storage are counted
  like the KV clients' own. `docs/strong-kv.md` publishes the measured tables
  for memtx and vinyl, and the qualification's new `measurements` scope runs
  just the two measurement cohorts
  ([#181](https://github.com/cstheorist/tarn/issues/181)).

- Every 1412 ("Table definition has changed") that does not come from a
  schema change's own steps is logged at info level with its origin: a
  storage node's fence (the table, its fence and the write's version), a
  read naming a missing index, a transaction's buffered writes meeting a
  newer definition, or a statement failing while the catalog changed. The
  failover test reports these lines, and the banks' unexpected errors in
  full, when it fails
  ([#215](https://github.com/cstheorist/tarn/issues/215)).

- `SET SESSION tarn_lazy_consistency='strong'` selects ordinary SQL reads
  on lazy-index tables without rebuilding indexes (#182). The default
  `eventual` policy retains explicit schema opt-in; prepared statements
  observe changes at execution, EXPLAIN reports consistency/fallback
  reasons, and switching policies preserves session catch-up obligations.

- Explicit composite lazy-index routing with `COMMENT 'tarn:lazy=N'`,
  bounded typed merging for partial prefixes, single-destination complete
  keys, routing diagnostics and guarded incarnation migration (#185).

- A churn and outage soak test for lazy indexes, `lua/test/lazy_soak.sh`,
  on memtx and vinyl ([#177](https://github.com/cstheorist/tarn/issues/177)).
  Single-shard writes and cross-shard transactions run over many protocol
  record lifetimes and checkpoints. The run includes a stopped destination
  with a capped outbox, and a killed and restarted shard with transactions
  in flight. Then the rows and the index must converge exactly, and
  tombstones and records must be reclaimed. `bench/lazy_footprint.py
  study` measures two commits in matched pairs, with source and build
  receipts. It reports memory, disk, latency tails, WAL bytes per change
  and restart time. See [Memory and disk](docs/lazy-indexes.md#memory-and-disk).

- A versioned, read-only strong Key/Value API for full-primary-key points
  and bounded independent-point batches, with dedicated-reader grants,
  ownership/schema handles and a generic Rust client. Complete responses
  preserve input positions, duplicates and misses; unsupported snapshot,
  transaction and mutation requests fail explicitly. The client reads
  routes through the states of bounded moves, and refuses an advertised
  response frame above 1 MiB plus 4 KiB before reading its body. RF3 fault
  and clock-fault histories run in CI; matched SQL, strong KV and raw
  native read measurements run from a manual CI input. See the
  [contract and raw-native visibility boundaries](docs/strong-kv.md)
  ([#181](https://github.com/cstheorist/tarn/issues/181)).

- Reject new unsupported FOREIGN KEY, CHECK and ENUM/SET declarations before
  schema effects. Expose legacy integrity history with SHOW TARN INTEGRITY
  and SHOW CREATE; legacy SQL writes require explicit session opt-in. Preserve
  old catalog decoding and provide inspection/migration and pinned-reference
  mutation/refusal controls. Declaration provenance does not certify old data.

- A quiescent whole-cluster backup/restore workflow with durable replica fences,
  complete membership/routing and transaction/DDL/lazy drain checks, source-bound
  physical manifests, exact isolated restore audits and guarded activation
  ([#137](https://github.com/cstheorist/tarn/issues/137)). Interrupted copies and
  restores remain unavailable; source release requires explicit process restart.
  See [the procedure and RPO/RTO boundaries](docs/cluster-backup.md).

- An explicit Linux production profile with fsync/RF/quorum and declared
  failure-domain validation, private-file credentials, required MySQL TLS,
  mutual TLS bridges for Community Edition storage/replication, restricted
  service/replication roles, resource/clock deployment checks, certificate
  rotation and driver/failure tests ([#139](https://github.com/cstheorist/tarn/issues/139)).
  See [the deployment procedure and proof boundaries](docs/production.md).

### Fixed

- A shard leader that built a vinyl index no longer hangs when it next
  restarts ([#331](https://github.com/cstheorist/tarn/issues/331)). While
  it builds, the leader lets one synchronous transaction into the queue at
  a time (#254). A build that committed while a write waited for its quorum
  waited for room, and the write's CONFIRM released it, but its row kept
  the flag to wait for the queue and was written after that CONFIRM.
  Replaying its WAL, the leader held the build in the queue until the next
  CONFIRM, and a later DDL on the same table written before that (its next
  index, say) waited for it for good: `box.cfg` never returned, on any
  restart until a checkpoint covered that part of the WAL. Each build now
  ends with a synchronous write that returns once it is confirmed, whose
  CONFIRM commits the build in the replay. `lua/test/build_replay_test.lua`
  restarts on such a WAL, with a control that hangs without the write, and
  `tla/ReplicatedVinylBuild.tla` replays the leader's log (`LeaderReplays`),
  with a control without the write (`BugNoBuildBarrier`). Followers write
  their own flags and were not affected.

- A statement on a table that an `ALTER TABLE ... RENAME TO` renames now
  fails with 1146 once the old name is gone, as in MySQL, rather than with
  1412 ([#221](https://github.com/cstheorist/tarn/issues/221)). An
  autocommit statement that meets a newer catalog runs again up to three
  times before a catalog that keeps changing is reported as 1412, and the
  retries after the ALTER's own refusals (1412) counted toward those
  three: a statement the ALTER's steps had refused three times got 1412
  when the rename published.

- A storage process no longer crashes in Lua's garbage collector after the
  engine's tickets cut is replaced
  ([#160](https://github.com/cstheorist/tarn/issues/160)). The engine's
  constructor called the function that replaces the cut before returning,
  and that function stored the new cut into a local of the constructor.
  When LuaJIT happened to trace the function then, the trace stored into
  the local as into an open upvalue, without the collector's barrier, and
  it kept doing so after the constructor returned: on each box.status or
  election change, and each engine copy's cut. A store between the
  collector's marking of the closed upvalue and its atomic phase left the
  new cut unmarked, so it was freed while still referenced, and a later
  collection crashed on the reused memory (`gc_traverse_trace` in the
  stack). The cut is now held in a table's field, whose store always takes
  the barrier. `lua/test/jit_upvalue_test.lua` traces eagerly and checks
  that no trace stores a collectable value through an open upvalue, in the
  engine's constructor or while the storage module loads; it fails on the
  old code. `docs/native-gc-investigation.md` has the evidence.

- On vinyl tables, a unique index with a nullable column no longer loses
  rows after an `ALTER TABLE`
  ([#305](https://github.com/cstheorist/tarn/issues/305)). Tarantool's
  vinyl loses such an index's entries once it alters the index in place: a
  rename, or a format that lowers the field count every row must have,
  which alters every index of the space. From then on, a transaction that
  deleted a row and inserted another with the row's key (an `UPDATE` of
  the primary key, say) left the index without the new row: a lookup by
  the key missed the row, and the key took a duplicate of it. Every
  in-place build renamed its index from a temporary name: `ADD UNIQUE`,
  the online unique build's enforcing step, and a change that rebuilt a
  key under its own name (a column of it made nullable, or dropped), on
  unreplicated shards or with `index_build` `in_place`. The shard now
  builds such an index under its own name. When an index the change drops
  still holds the name, APPLY builds it again under that name once the old
  one is gone, behind the fence, with the fence stored first; the first
  shard, whose catalog the SQL servers read, now applies every `ALTER
  TABLE` last, so no write with the new definition reaches a shard still
  applying it. In place, the shards refuse (1846) `RENAME INDEX` of such a
  key, and dropping a `NOT NULL` case-insensitive indexed column or making
  it nullable while such a key stays, when its weight field is the last
  field every row has; dropping the key and adding it again in the same
  statement does either. Copies were not affected. A key that an earlier
  version built in place, renamed or altered so keeps losing rows on each
  node until the node restarts from a checkpoint taken after that change,
  and the rows lost stay lost: the operations guide shows how to find such
  keys and build them anew.

- Terminal SQL errors remain available through `SHOW WARNINGS`, `SHOW
  ERRORS` and the diagnostic counts, including failed preparation and
  execution of prepared statements. Diagnostic retention respects the
  session and gateway memory limits without replacing the original error
  when its message cannot be retained
  ([#135](https://github.com/cstheorist/tarn/issues/135)).

- Aggregate result metadata describes the result rather than copying the
  source column's constraints. `MIN` and `MAX` are nullable even over a
  `NOT NULL` column; integer and decimal `SUM` report their widened decimal
  precision, and `COUNT` reports a nonnullable integer. Qualified grouped
  queries distinguish prepared aggregate descriptors from execution's
  temporary-field descriptors. The typed-read
  contract checks compare ordinary and pushed execution, including their
  wire descriptors, with MariaDB 10.11
  ([#135](https://github.com/cstheorist/tarn/issues/135)).

- On a cluster where an `ALTER TABLE` copies the table, a shard whose copy
  ended first no longer leaves the other shards fenced while it catches
  up. Each shard's PREPARE first catches up on the writes to its rows, then
  fences them. The writes made while the other shards were still copying
  were caught up only then, and a shard whose capture outgrew its limits
  meanwhile copied its table again. The shards that had already prepared
  kept their writes fenced throughout. The SQL server now sends BUILD to
  every shard once more before PREPARE, so that this happens while no
  shard has fenced
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- In the production profile, a plain column projection over a range scan
  (`SELECT v FROM t WHERE id >= 0` on a table with more columns) no longer
  fails with storage error 42. Storage grants the SQL server's user only the
  procedures `BK.production_functions` lists, and the list did not name
  `tarn_select_projected`, which such a scan reads through. A unit test now
  checks that the list names every storage procedure the SQL server calls,
  and `tests/production.py` runs such a scan through the service ACL
  ([#285](https://github.com/cstheorist/tarn/issues/285)).

- Final planned-write freshness checks inspect replication mode once per
  nonyielding guard, reducing repeated allocation while still checking every
  control and planned space. Independent space checks remain current
  ([#186](https://github.com/cstheorist/tarn/issues/186)).

- On a cluster with replicated shards, an `ALTER TABLE` or `CREATE INDEX`
  that adds secondary indexes no longer stalls the shard or makes its
  leader resign. Each follower used to build the new index on the populated
  table in its applier, acknowledging nothing until it finished: the
  shard's synchronous writes waited for the first follower, and a build
  that took the followers more than about a second made the leader resign
  under strict fencing. Such a change now copies the table, in its own
  engine, into a new space that has every index before its first row, as
  an engine change copies it: followers apply only DDL on an empty space
  and ordinary batches of rows, writes go on during the copy, and the final
  fence rereads only the keys written meanwhile. Engine changes create
  their copy's indexes before the copy too, so their final fence no longer
  builds them. A unique index the change adds fails it with 1062 only for a
  value two rows held at once: one the copy finds in two rows, or one the
  fenced table holds twice. The copy takes changes to secondary indexes
  alone (new ones, with drops and renames) of tables without global or
  lazy indexes, needs room for a second copy of the table until the change
  is published, and writes every row once more through the WAL and
  replication. `index_build` in `cluster.json` chooses `auto` (copy when a
  shard has replicas, the default), `copy` or `in_place`.
  `tla/ShadowUnique.tla` models the copy's unique index, and
  `tests/indexcopy.sh` runs it on 2 shards x 3 replicas
  ([#267](https://github.com/cstheorist/tarn/issues/267)).

- On a cluster with replicated shards, an `ALTER TABLE` that adds, renames
  or drops columns along with new secondary indexes now copies the table
  as well, rather than having each follower build the indexes in its
  applier. The new space takes the new format, and the copy writes each row
  with the fills its indexes need. So an index on a column added with a
  non-NULL default no longer materializes rows behind the table's fence,
  and is not limited by `alter_check_rows`. A change that checks rows
  against a new type still builds in place, as does a change while a
  replica lacks `tarn_engine_rebuild_format_capabilities`. Storage from
  before this refuses such a copy at every step (1210) rather than copy the
  old layout; finish or abort these ALTERs before downgrading storage
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- On a cluster with replicated shards, an `ALTER TABLE` that adds secondary
  indexes to a table with a unique key that does not contain the shard key
  (which has a global index of its own) now copies the table too, rather
  than having each follower build the indexes in its applier. The copy
  keeps the global index's space, ID and entries, which writes go on
  through during the copy, and renames the space after the table's new
  space as it publishes. A change that makes or drops such a key still
  builds in place, as does a change while a replica lacks
  `tarn_engine_rebuild_aux_capabilities`. Storage from before this refuses
  such a copy at every step (1210); finish or abort these ALTERs before
  downgrading storage. `tla/EngineCutover.tla` models the kept spaces'
  names through publication
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- On a cluster with replicated shards, an `ALTER TABLE` that adds secondary
  indexes to a table with lazy indexes now copies the table too, rather
  than having each follower build the indexes in its applier. The copy
  keeps each lazy index's incarnation, with its target and entries: the
  table's writes go on capturing for it during the copy, and publication
  binds it to the table's new space. A change that adds, drops or changes
  a lazy index still builds in place, as does a change while a replica
  lacks `tarn_engine_rebuild_lazy_capabilities`. Storage from before this
  refuses such a copy at every step (1210); finish or abort these ALTERs
  before downgrading storage. `tla/EngineCutover.tla` models the kept
  incarnation's binding through publication and ABORT, and the capture
  registry each shard keeps, which refuses the new space's writes until
  it has read the publication
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- On a cluster with replicated shards, an `ALTER TABLE` that adds a lazy
  index now copies the table too, so that no follower builds the index's
  local index, which serves strong reads, in its applier. The new
  incarnation is built as in place, online against the table's space
  before the copy, and the copy's publication binds it to the new space
  with the table's other lazy indexes; an ABORT retires it. A shard that
  did not build it online scans the table behind the copy's fence, within
  `alter_check_rows`. A lazy index on a column the same `ALTER` adds or
  retypes, or added together with an index on a column added with a
  non-NULL default, still builds in place, as does any such change while
  a replica lacks `tarn_engine_rebuild_lazy_made_capabilities`. An SQL
  server from before this that takes such an ALTER over sends no READY:
  APPLY then ends the incarnation's scan and waits for its deliveries
  itself. Storage from before this refuses such a copy before it begins,
  and its ABORT retires nothing: finish or abort these ALTERs before
  downgrading storage. `tla/EngineCutover.tla` models the new
  incarnation's binding, publication and retirement
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- An `ALTER TABLE` whose new lazy index had finished its online scan, taken
  over by another SQL server before READY, failed with 1412 ("Stale lazy
  bootstrap owner") and rolled back: the new owner's start now takes the
  build over, and its scan's next call finds it done
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- A copy of a table (an engine change, or an `ALTER TABLE` that copies on
  replicated shards) used to reread every key written during it behind its
  final fence. A table that took writes to more keys than the copy's
  capture holds (`engine_dirty_keys`, 65,536) made the copy start over, and
  after eight times the change failed with 1205. Catch-up passes now copy
  the keys written so far again, from the confirmed source, while writes
  go on. They run during the copy once the capture holds
  `engine_catchup_keys` (16,384, and at most half of `engine_dirty_keys`)
  keys, and after it until the capture holds at most `engine_fence_keys`
  (1,024), so the final fence rereads at most that many. Writes that
  outpace the passes fail the change with 1205, and the table stays as it
  was: `engine_catchup_passes` (16) passes before the fence that don't get
  there, or as many in a row during the copy after which the capture still
  holds `engine_catchup_keys` keys. `tla/EngineCopy.tla` and
  `tla/ShadowUnique.tla` model the passes
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- An `ALTER TABLE` that copies a table failed with 1205 ("Lock wait timeout
  exceeded") when a shard's copy took longer than the SQL server's storage
  RPC deadline (`rpc.timeout_secs`, 120 s) and the lock wait together. On a
  small host that took about 1.5 million rows per shard. The SQL server sent
  the step again past the deadline, and the new call waited for the first
  one, which still held the table. The copy's BUILD and PREPARE now run in
  slices (`ddl_step_slice`: a quarter of the RPC deadline, at most 30 s).
  Each call returns once it has run that long, and the SQL server sends it
  again, until the copy is done. A step's catch-up passes before the fence
  have a budget across its calls, as do the copy's restarts until it
  reaches the end of the table
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- A table copy (an engine change, or an `ALTER TABLE` that copies) started
  over when its leader changed or restarted before PREPARE, since it kept
  the keys written to the table during it only in memory. It now also keeps
  them durably, in the write's own transaction, with the generation of the
  catch-up passes they were written in, and a pass records the generation
  it settled. A copy whose capture is lost rebuilds it from the keys above
  that generation, once the writes in flight have ended, and goes on from
  its cursor, also behind its fence. Each write to the table during a copy
  writes one row more, and passes delete the entries they settled once
  there are many. The SQL server asks for this only when every replica can
  note its writes (`tarn_engine_durable_capabilities`), and logs a replica
  that can't. `tla/EngineCopy.tla` models the durable capture, with ten
  controls TLC must fail ([#184](https://github.com/cstheorist/tarn/issues/184)).

- A `COUNT` or aggregate read that yielded while a table copy was published
  could fail with a storage error (1105, "attempt to index a nil value")
  instead of running again. Both engine changes and ALTERs that copy the
  table drop the old space when they publish. Such a read now fails with
  1412, as other reads of a replaced table do, and the SQL server runs it
  again with the new definition. One that races a DROP TABLE fails with
  1146, as a read that holds the dropped table's index does
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- An engine change whose copy took longer than the session's lock wait
  timeout (50 s by default) could fail with 1205 ("Engine-change
  transactions have not drained") instead of finishing. When another engine
  change on the node made it wait for the commits in flight again, or
  writes outgrew its capture so that the copy started over, that wait had
  only what was left of the timeout, and failed at once if any commit was
  in flight on the node. The wait after a long final pass had the same
  problem. Each such wait now gets the whole timeout. Index builds that
  copy the table (above) take the same path
  ([#267](https://github.com/cstheorist/tarn/issues/267)).

- An ALTER TABLE or engine change that builds several vinyl indexes on a
  replicated shard no longer splits the shard's old leader from its replica
  set. If the followers took more than about a second to apply one build
  (#267), the leader resigned while it was building the next one. That
  build still committed on it, as an asynchronous DDL row the others never
  got: they refused it later ("Split-Brain discovered: got an async
  transaction from an old term"), and the old leader kept an index nobody
  else had. Before each further build, the leader now waits until a quorum
  of the replica set has applied what it wrote, so it doesn't resign in the
  middle of one, and a build commits only if its node is still writable
  once it has built; a leader that resigned while it waited or built
  refuses the build and writes nothing. The SQL server now also sends
  BUILD and PREPARE again on transient refusals, as it does APPLY, so the
  next leader goes on with the indexes left instead of the change being
  aborted. A follower that does not get a build's DDL row before the
  shard's next election can still refuse it, as with any schema change,
  and more often while #267 makes the leader resign during builds
  ([#271](https://github.com/cstheorist/tarn/issues/271)).

- A schema change no longer reports 1180 when one of its shards has no
  leader for a moment as it finishes. A replicated shard whose leader
  resigned while its followers applied an index build (#267) made an ALTER
  TABLE or engine change report "did not finish on every shard", because
  APPLY was sent again only after a transaction conflict, five times at
  once. Or, when it was the first shard, the change reported "another
  server took the schema change over", because a failed write of its
  decision was read as a takeover. Both are now sent again on every
  transient refusal (a conflict, no leader yet, a lost connection, a
  transaction a new leader rolled back, a new leader still applying the
  build, storage admission) for up to a minute, except to a shard none of
  whose replicas answers, which is down and fails at once as before. Both
  may be repeated ([#267](https://github.com/cstheorist/tarn/issues/267)).

- Inside a transaction, a read of a shard it had already read no longer
  asks for 4096 rows in one page whatever their size. Such a read (a scan,
  or a non-unique prefix) used plain IPROTO SELECT, which cuts pages by
  count alone. 4096 rows of over 2 KiB exceeded the 8 MiB storage frame, so
  the statement failed with 1041 ("storage reply exceeds 8 MiB") whatever
  the budgets. Narrower wide rows made pages of up to 8 MiB, twice the pager
  target, which the default 64 MiB budget refused for a filtered scan. Such a
  read now asks for no more rows than the table's widest rows fit in 4 MiB.
  Reads of rows that TEXT, BLOB, JSON or dropped columns leave unbounded go
  to the procedures that cut pages by size
  ([#259](https://github.com/cstheorist/tarn/issues/259)).

- An online lazy-index build no longer fails its ALTER when a shard's leader
  changes during it. A start, scan batch or publication that the new leader
  rolled back took no effect, and now returns 1213, which the gateway sends
  again (it returned "storage error 217"). The waits for the scan's
  deliveries and the publication are also sent again on a transient refusal
  (1213, 2003, 2013, storage admission), and so is a step refused for the
  Vinyl memory quota, for up to a minute each
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- An online lazy-index build also rides out a leader change in the middle
  of its start, a scan batch or its publication. Such a step found its
  replica read-only at its write, which changed nothing, but returned the
  refusal as an error status, so the ALTER failed with 1105 ("storage error
  7"). It now raises ER_READONLY, as every other storage procedure does,
  and the SQL server sends it to the new leader
  ([#221](https://github.com/cstheorist/tarn/issues/221)).

- A secondary index that ALTER TABLE adds to a vinyl table of a replicated
  shard no longer misses rows. Tarantool's vinyl index build waits for the
  transactions already in the WAL, not for their quorum. A synchronous write
  that changed a row before the build began, and still waited for its
  quorum, was neither in the build's read view nor caught by its trigger.
  So the new index lacked the row's new key, and reads through it missed
  the row: a strong read of a lazy index's columns, for one. Replicated
  shards now build such indexes in PREPARE, behind the fence, once the
  table's commits have drained; writes to the table wait for the build.
  Unreplicated shards still build while writes go on
  ([#263](https://github.com/cstheorist/tarn/issues/263)).

- ALTER TABLE no longer stops a replicated shard's replicas when it builds
  an index on a vinyl table while the shard takes writes. A replica applies
  the build, which ends with a vinyl dump that waits for every synchronous
  transaction the replica holds prepared until its CONFIRM arrives. The
  leader wrote the build's DDL row behind any write still waiting for its
  quorum, of any table, so the replica waited for a CONFIRM queued behind
  the row it was applying and never applied another row. With both
  followers stopped, the leader lost its quorum and resigned, and the shard
  could stay without a leader. While it builds a vinyl index, a replicated
  shard's leader now lets one synchronous transaction at a time reach the
  WAL, each once the ones before it are confirmed; writes to the shard go
  on, slower, until the build ends. Engine changes build their shadow's
  indexes the same way ([#254](https://github.com/cstheorist/tarn/issues/254)).

- A scan whose WHERE the SQL server evaluates (one it cannot push to the
  shards) is now charged for the rows it keeps, not for every page it reads.
  Each page stayed charged until the statement ended, so a scan of 50,000
  rows with a 180-character column that kept 5,003 of them was refused
  (1041) under the default 64 MiB query budget. The kept rows are now
  copied out of their page and charged on their own, and the page is
  refunded. `bench/resource_scale.py` runs the same filtered scan,
  high-fanout join and sort at 1× and 10× data with one and eight sessions,
  and checks every result. Under the default budgets each one either
  completes with the exact result or is refused with 1041: none returns a
  clipped result ([#134](https://github.com/cstheorist/tarn/issues/134)).

- A replicated shard no longer stays without a leader while the only
  replicas that could win its election do not stand. This happened when a
  leader resigned under strict fencing holding a transaction its followers
  never received. It refused their votes, and each of their failed
  elections restarted its election timer, so it never stood. Every
  candidate now stands itself after `TARN_ELECTION_WATCHDOG` seconds
  without a leader (default three election timeouts, 15 s), if it receives
  from a quorum of its replica set. `tarn_info().stats.election_stands`
  counts these. `lua/test/election_watchdog_test.lua` covers when a
  replica stands. `tests/election.sh` checks on a shard of three replicas
  that none stands while the shard has a leader, nor without its quorum
  ([#254](https://github.com/cstheorist/tarn/issues/254)).

- A lazy read of many rows no longer exhausts the statement's memory
  budget (1041) where the strong read succeeds. Each candidate page and
  each recheck stayed charged until the statement ended. Now each is
  refunded once its candidates are rechecked, and the lazy limit counts
  kept rows at the memory they are charged, so a large result falls back
  to the strong read ([#247](https://github.com/cstheorist/tarn/issues/247)).

- A strong KV read (`tarn_kv_v1.get`, `get_many`) no longer describes its
  table again before and after every key: decoding the catalog row and its
  JSON, comparing format and key, and computing two SHA-256 digests each
  time. A request describes the table once, reusing a description while the
  catalog row, schema version and space are unchanged, and between points
  rechecks the caller's READ access, the definition fence, DDL holds and
  ownership. The reply's size is counted as slots are added instead of
  encoding the whole reply after each one. On one RF1 node with nothing
  else running, a 32-key `get_many` fell from about 210 to 70 µs per key,
  and a single-key request from about 650 to 310 µs (medians of three). In
  CI's matched study (RF3, 16 clients, batches of 32), strong KV now reads
  18,300 keys/s on memtx and 9,020 on vinyl, 1.9 and 2.0 times SQL's rate,
  where it read 3,910 and 3,980 before (`docs/strong-kv.md`)
  ([#249](https://github.com/cstheorist/tarn/issues/249)).

- A statement reading two or more shards is no longer refused by its memory
  budget (1041) just because its shards' reads overlapped. Each concurrent
  read reserves a whole reply (16 MiB) before it is sent; with a full page
  decoded from each of two shards, the second shard's next read was refused
  whenever the first shard's was still reserved, and went through when it
  was not. Such a reservation now waits while another read of the statement
  holds one (for at most `read_timeout_ms`), and a read whose reply has
  arrived keeps only twice the reply's size reserved. A statement is
  refused when what it keeps leaves no room for one read
  ([#238](https://github.com/cstheorist/tarn/issues/238)).

- A storage node's restart no longer keeps a memtx MVCC transaction story,
  300 to 400 bytes, per recovered row of a memtx table with a secondary
  index that precedes another memtx table with rows: about 380 MiB for a
  million rows. With MVCC on, Tarantool built such a table's secondary keys
  inside the next table's first recovered transaction, tracking a read of
  every row. Storage nodes now write sort data with each checkpoint
  (`memtx_use_sort_data`) and build secondary keys from it, which also
  restarts faster; the file backup accepts the `.sortdata` files
  ([#218](https://github.com/cstheorist/tarn/issues/218)).

- A lazy-index read whose rows outgrow its limit falls back to the strong
  path before the statement's memory budget refuses it, and the fallback
  gets back the memory the lazy attempt used. The limit is 16 MiB, or an
  eighth of the statement's memory budget if less (decoded rows are
  charged about four times their bytes): with the default 64 MiB budget,
  such reads used to fail with 1041 instead of falling back.

- A SQL server that takes over a bucket move whose server stopped gives the
  move up when a step fails before the send, as the move's own server does.
  It used to only try to go forward, so a move that could not go on (its
  shards refuse to begin one while a replica of either is down) stayed half
  done: the bucket could not move again until the replica was back. The
  failover test, which kills replicas for good, failed on this
  intermittently ([#221](https://github.com/cstheorist/tarn/issues/221)).

- A SQL server's catalog poller no longer reloads a catalog that a
  statement already reloaded when it met the new version. Each such reload
  discarded every cached plan once more after a schema change made on
  another server, and made a statistics test's plan-cache check fail
  intermittently ([#221](https://github.com/cstheorist/tarn/issues/221)).

- Storage nodes delete the tombstone floors of retired lazy incarnations
  once the target is dropped ([#177](https://github.com/cstheorist/tarn/issues/177)).
  They used to keep them forever, one per target and source bucket, for
  every index a DROP or a rotation retired. The deletion runs in the
  background, at most 128 in a transaction, only in buckets the node may
  write. Late frames for a retired incarnation are still acknowledged from
  its retirement (`tla/LazyBaseline.tla`, `Bug_LazyBaselineClearLiveFloors`).

- A schema change sends APPLY again at once, up to five times, to a shard
  where a transaction conflict rolled it back. A DDL statement of APPLY, such
  as an index rename, can be aborted by a conflict while writers use the
  table; the statement used to report 1180 ("did not finish on every shard")
  and leave the change to finish in the background about 30 s later
  ([#221](https://github.com/cstheorist/tarn/issues/221)).

- Prepared administrative assignments capture prior diagnostic counts before
  clearing messages on each execution, including reused statement handles.
  Register the exact text/binary diagnostic-reader differences from pinned
  MySQL, with explicit unsupported-expression refusals.

- Preserve 1180/40003 for native commit uncertainty, missing write DATA and
  malformed mutation replies. Require complete error and handback envelopes
  before retry/fallback so a plausible prefix cannot replay an increment.
  Register the cross-client outcome contract and RF3/fsync fault histories,
  including statement/transaction rollback, pending APPLY and operation IDs.
  The primary contract manifest includes SQL/public-KV/Rust-SDK outcome
  histories with preserved error domains and exact strong/raw visibility.

- Initial timing-policy installation waits for the confirmed shard marker and
  configured replicas to finish joining, avoiding an early synchronous write
  that can block a joining replica's first checkpoint. Existing confirmed
  policies can still load during restart with an unavailable voter (#209).

- Gateway sockets now grow on demand and share a hard physical-connection
  budget with completion capacity. Idle eviction preserves transaction and
  pending-reply owners. Read fanouts have bounded windows and admission;
  response frames retain byte charges until their last owner drops.
  Concurrent refreshes coalesce and diagnostic polling rotates through a
  fixed shard budget. Saturation returns an explicit failure, preserving
  unknown mutation outcomes ([#188](https://github.com/cstheorist/tarn/issues/188)).
  See [configuration and limits](docs/gateway-resources.md).

- Lazy-index owner hints now expire immediately when the local bucket map
  changes. A completed handoff can no longer leave immediate garbage
  collection contacting the old source owner until the cache TTL expires;
  frontier and floor proof checks remain unchanged
  ([#163](https://github.com/cstheorist/tarn/issues/163)).
- The native RF3 freshness fixture distinguishes a controlled native-path
  witness from a legitimate post-barrier stale-bucket handback (#170).
  It schedules the actual production status callback without replacing
  freshness/cache checks, preserves stream/read-set and no-replay assertions,
  records the real status payload, and exports source/module/process and
  pre-pause/pending/post-yield evidence from CI on success or failure.
- Exact decimal comparisons, grouping keys, integer assignments and typed
  index probes preserve distinctions above 2^53; VARBINARY length checks
  preserve byte limits. Invalid UTF-8 SQL text is refused before effects
  instead of replacing bytes inside keys ([#180](https://github.com/cstheorist/tarn/issues/180)).
  The opt-in `tarn_key_contract=MYSQL` profile admits a documented bounded
  key subset and `utf8mb4_0900_bin`, refusing legacy approximations before
  execution. Legacy encodings remain unchanged and visible in EXPLAIN.
  See [key semantics](docs/key-semantics.md) for migration and proof limits.

- The Vinyl pressure fixture reserves and paces its existing 20,000 attempts
  across the warmup, limited-I/O and release windows, so fast writers cannot
  consume later phases' work ([#174](https://github.com/cstheorist/tarn/issues/174)).
  Exact bounded acknowledged/refused-key readback and raw attempt evidence
  are retained before a failed pressure assertion, without replaying unknown
  writes. Virtual-time controls exercise the same scheduler and finalizer.

- An engine BUILD could return 1213 after a status notification revoked its
  transaction cut between successful stages
  ([#165](https://github.com/cstheorist/tarn/issues/165)). The original BUILD
  now reacquires the terminal/native cut at pre-effect checkpoints, rereads
  its receipt and capture, and discards stale sampled pages before recopying.
  Certified images and the original deadline/reset limit remain intact.
  Exceptions from a submitted transaction or commit still leave the call;
  no mutation or uncertain result is replayed.

- An unrelated ALTER could invalidate the lazy registry while an existing
  serializable stream committed a plain table, causing a definite 1412
  refusal ([#161](https://github.com/cstheorist/tarn/issues/161)). CommitLocal
  now binds catalog, capture and pending-definition evidence for every
  written table inside the original marked transaction before its first
  write. Applicable metadata changes still conflict through MVCC; active
  or pending lazy indexes keep the strict path. The global registry stays
  stale, and SQL COMMIT is never replayed.

- RF3 storage fixtures refresh volatile lazy capture/quota readiness at an
  ordinary empty entry before comparing exact durable totals
  ([#165](https://github.com/cstheorist/tarn/issues/165)). The UNKNOWN probe
  holds rebuild while observing the real admission guard. Engine-copy
  timeouts retain the original single BUILD result or exception, fiber and
  job/capture/queue state, and bounded owned-process logs. Live controls
  preserve the original deadlines and never replay BUILD.

- Shard withdrawal now drains every unresolved participant dependency
  ([#130](https://github.com/cstheorist/tarn/issues/130)). New promises are
  fenced when any dependency is draining, and removal counts in-flight,
  PREPARED and STAGING references across all surviving shards. A participant
  that released its own locks remains available while another participant
  still needs it for recovery. Existing receipts and decided completion
  remain finishable.

- Recovery and garbage collection could be held up by what they cannot
  resolve ([#129](https://github.com/cstheorist/tarn/issues/129)). While a
  shard was down, 200 undecided transactions that needed it, the first ones
  each recovery pass took, kept every newer one from being resolved; and
  records that could not be collected could fill garbage collection's scan
  window. Each pass now continues where the previous one stopped,
  `recovery_workers` fibers resolve transactions at once, and a
  transaction or a shard that failed waits before it is tried again (up to
  `recovery_backoff_max`). Garbage collection runs on its own fiber, with
  its own budget (`gc_interval`, `gc_time_budget`). What recovery does
  with a transaction, and what garbage collection may delete, are
  unchanged. `tarn_info().recovery` reports the backlog, the age of its
  oldest transaction, the shards in backoff and garbage collection's laps;
  `stats.recovered` counts the participants recovery resolved (it counted
  the attempts that did not raise). `tla/RecoveryFairness.tla` models the
  order of the passes, and `lua/test/recovery_faults.sh` stops one of
  three shards.

- Native-to-Lua autocommit fallback reuses the selected physical connection
  after a matched handback or cached native unavailability. It no longer
  advances an even-sized pool twice per write, leaving half its connections
  unused. Explicit read-only refusals still discover a leader; lost replies
  remain unknown outcomes and are never replayed
  ([#155](https://github.com/cstheorist/tarn/issues/155)).

- IPROTO reply integrity ([#128](https://github.com/cstheorist/tarn/issues/128)):
  malformed frames, unsupported response types and unknown/duplicate SYNCs
  retire the connection instead of certifying a result. Every length-prefix
  width is bounded before payload allocation. Pushes retain the pending
  request's identity, including after caller cancellation. A sent mutation
  whose reply is invalid remains 1180/40003 and is never replayed.

### Added

- Exact integer SUM/MIN/MAX partials and filtered column projections over
  eligible range scans ([#135](https://github.com/cstheorist/tarn/issues/135)).
  Preserve NULLs, buffered writes, physical-layout defaults, full scanned
  ranges and the existing snapshot/lock/routing checks. Unsupported SQL
  shapes and missing optional storage procedures retain ordinary execution.
  Opt in with `query_pushdown: true` after measuring the workload; the
  default `false` retains ordinary execution because narrow-row cases can
  regress. New status counters
  expose reduction RPCs and projected scan attempts.
- Define a tested rolling-upgrade/rollback pair with protocol/format
  admission on every new gateway storage connection, explicit native
  fallback diagnostics, and RF3/fsync mixed-version regressions for memtx
  and vinyl. See [rolling upgrades](docs/upgrades.md).
- Bounded SQL execution ([#134](https://github.com/cstheorist/tarn/issues/134)):
  configurable query, transaction and gateway allocation/work envelopes refuse
  oversized operations with 1041/HY000 before commit. Eligible unindexed
  `ORDER BY ... LIMIT` scans retain bounded top-K candidates. Pending reads,
  results awaiting socket delivery, prepared state and transaction buffers
  retain their charges until released. See [resource limits](docs/resources.md)
  for defaults, cleanup, supported shapes and proof boundaries.
- Optional bounded cardinality hints and conservative two-table inner-join
  reordering ([#136](https://github.com/cstheorist/tarn/issues/136)).
  `ANALYZE TABLE` now collects gateway-local integer-prefix statistics,
  invalidates plans by generation and reports MariaDB analyze status.
  `SHOW TARN STATISTICS`/EXPLAIN expose uncertainty, and query diagnostics
  count actual decoded storage tuples separately from RPCs.
- Add a pinned MySQL 8.4 executable compatibility manifest and RF3 native/Lua,
  memtx/vinyl release controls for text/binary protocols. Expose effective,
  active and pending isolation, refuse an exact MySQL-isolation mode, and
  report gateway-global isolation/lock timeout independently of session values.
  Duplicate rows skipped by `INSERT IGNORE` now report 1062 warnings; retain
  at most 64 messages while preserving the total count, without accumulating
  diagnostics from aborted autocommit attempts.

- Physical per-shard file backups and verified restores with bounded copy
  rates, owned expiring GC leases and incomplete-directory refusal
  ([#56](https://github.com/cstheorist/tarn/issues/56)). Backups can seed a
  separately registered replica identity; the seed starts as a voter until
  an operator verifies WAL catch-up. The agent preserves SQL tuples and
  protocol metadata, with native/Lua RF3 recovery tests and opt-in scale
  evidence. This does not provide a coordinated cross-shard SQL snapshot.
- Source-bound RF3 native-GC crash investigation controls
  ([#160](https://github.com/cstheorist/tarn/issues/160)), with historical,
  Lua-only, JIT-off and current-source trials, retained successful/failed
  logs and crash cores. The original fault remains unexplained; no
  production fix or successful-repeat-as-fix claim is made. See
  [the investigation boundary](docs/native-gc-investigation.md).

- Request-specific quorum freshness for default SQL and strong storage
  reads ([#130](https://github.com/cstheorist/tarn/issues/130)). An empty
  transaction establishes the confirmed prefix before data access; a first
  stream read retains that transaction and its MVCC read set. Existing
  unmarked ambient transactions are refused without a late refresh.
  Both engines use the pinned empty-barrier/confirmed-view composition;
  raw native reads retain local visibility and lazy indexes retain their
  documented eventual semantics. Replicated transaction completion proves
  another current prefix before validating the original read set. Immutable
  clock bounds fence uncertain new votes and garbage collection; decided
  completion preserves every receipt's timestamp and retention horizon.
  New gateways require the storage
  `strong_reads` V1 capability. See [the rollout and trusted
  configuration boundary](docs/operations.md#strong-reads-and-storage-rollout).

- Distributed transactions spread decision records across active writing
  participants using a stable hash of the transaction ID
  ([#132](https://github.com/cstheorist/tarn/issues/132)). Durable shard IDs
  determine the candidate order; every PREPARE and recovery operation uses
  the one selected identity. Atomic local commits keep their existing path.
  Placement models, lost-reply/coordinator-crash tests and a repeated
  record/WAL/GC benchmark cover the change.

- Query routing diagnostics ([#133](https://github.com/cstheorist/tarn/issues/133)):
  `EXPLAIN FORMAT=JSON` reports physical access paths, shard/bucket bounds,
  colocation eligibility and possible global-index participants without
  executing the query. `SHOW TARN PLAN FOR` diagnoses unbound prepared
  statements, and bounded `SHOW TARN QUERIES` observations distinguish
  completed runtime fanout from compile-time constraints.

- An opt-in native primary-key batch prototype
  ([#141](https://github.com/cstheorist/tarn/issues/141)) replaces the Lua
  lookup loop for complete memtx autocommit batches of up to 128 keys.
  `native_batch_reads` in the gateway configuration enables it; older
  modules and unsupported requests use the existing Lua path. The model
  checks missing-key locks, snapshot consistency and complete results;
  the executed budget checks are verified with Verus. See the
  [native storage inventory](docs/native-storage.md).

- Bounded storage RPCs ([#127](https://github.com/cstheorist/tarn/issues/127)):
  connection/shard/gateway count and byte admission, reserved completion
  capacity, and deadlines that retire stalled physical connections while
  preserving cancelled identities and 40001 versus 40003. `SHOW TARN RPCS`
  and cached status counters expose charges, age, refusals and retirements.

- Online engine replacement ([#57](https://github.com/cstheorist/tarn/issues/57)):
  `ALTER TABLE ... ENGINE=vinyl` or `memtx` copies physical tuples while
  writes continue, then fences writes for catch-up and secondary-index
  builds. The final pause depends on the table and indexes. The replacement
  preserves native index IDs, frozen defaults and counter identities, with
  fresh global and lazy index generations. Confirmed publication rolls
  forward after a failure; a predecision abort retains the original table.
  Request engine changes separately from other schema alterations; the
  existing engine remains a no-op. See
  [the operational procedure](docs/operations.md#online-engine-changes).

- Why the native storage procedures hand requests to Lua
  ([#131](https://github.com/cstheorist/tarn/issues/131)):
  `tarn_info().native.fallbacks` counts, for each procedure, the requests
  it handed back by reason. The reasons include a lock on what the request
  touches (by kind), state being read again (the lock index, the bucket
  map, the fences), a table that lazy capture or a DDL holds, a vinyl
  table, reads of more than a page, and request shapes left to Lua.
  See [operations](docs/operations.md).
- Vinyl write admission ([#58](https://github.com/cstheorist/tarn/issues/58)):
  storage shards share a pressure-sensitive admission budget across SQL
  servers, refusing new writes before user data changes and preserving
  decided APPLY and recovery. SQL servers briefly wait only after explicit
  before-effect refusals; overload and rolled-back native quota waits
  return 1205. `tarn_info()` and cached `SHOW TARN STATUS` expose regulator,
  compaction, run and admission statistics. See
  [the operational limits and measurements](docs/operations.md#vinyl-write-admission).

- `tla/StreamMarks.tla` models how a shard knows that a stream began in
  its current election term and after any `TRUNCATE` or `DROP TABLE` of a
  table it read (the transaction numbers `TERM_TXN` and `DDL_TXN`), for the
  Lua procedures that commit a stream's reads and for the native ones, with
  the premises of Tarantool's elections that the native ones rely on. TLC
  must fail each of its ten protection switches
  ([#120](https://github.com/cstheorist/tarn/issues/120)).
- `tla/NativeHandback.tla` models the contract between the SQL server and
  the native procedures that commit writes: a step served as the Lua
  procedure would make it, or handed back unchanged and never once its
  commit began, and no call sent again after a lost connection. TLC must
  fail each of its three protection switches
  ([#120](https://github.com/cstheorist/tarn/issues/120)).
- The native storage procedures read and write MessagePack with a codec
  verified with Verus (`crates/tarn-verified/src/mp.rs`). Its writers emit
  Tarantool's shortest encodings, its readers read them back, and its
  `skip` follows any nesting. No function can panic or read past its
  buffer, whatever bytes it is given
  ([#120](https://github.com/cstheorist/tarn/issues/120)).

- Lazy secondary indexes ([#82](https://github.com/cstheorist/tarn/issues/82)):
  `COMMENT 'tarn:lazy'` on a non-unique key creates an asynchronous global
  copy while retaining the strong local index. Eligible nonlocking
  autocommit SELECTs fetch and recheck current base rows, refill pages
  after stale candidates and can opt into bounded session catch-up.
  Durable commit-atomic outboxes, reserved PREPARE capacity, versioned
  delivery and collection floors survive retry, restart and bucket moves.
  Bootstrap uses a bounded write fence; TRUNCATE rotates index generations.
  See [the consistency and operational limits](docs/lazy-indexes.md).

- Native storage procedures
  ([#28](https://github.com/cstheorist/tarn/issues/28)): `crates/tarn-storage`
  builds a Tarantool C module, `libtarn_storage.so`, that the storage nodes
  load (`TARN_NATIVE`; by default the release build of the checkout). Its
  `tarn_storage.ts_select` serves the reads of memtx tables that have
  nothing to wait for -- point reads, the rows equal to a key, and ranges
  from a key, to an end key or not, autocommit or inside a transaction --
  without running Lua, and hands every other read back to `tarn_select`.
  Its `tarn_storage.ts_autocommit` makes the autocommit writes to memtx
  tables (`INSERT`, `REPLACE`, and `UPDATE` and `DELETE` by primary key),
  on shards with replicas or without, when nothing would make
  `tarn_autocommit` wait or refuse them, and hands the others to
  `tarn_autocommit` unwritten. Its `tarn_storage.ts_commit_local` commits
  the transactions that wrote memtx tables on one shard, in the
  transaction's stream (whose reads it commits, as `tarn_commit_local`
  does), and hands the others back with the stream's transaction as it
  was. Its `tarn_storage.ts_validate` validates and commits read-only
  transactions in their streams, and `ts_select` also serves the first read
  of a stream, which begins its transaction.
  On one shard, point selects reach a quarter to over a third more
  statements a second, the transactions of `oltp_read_only`,
  `oltp_read_write` and `oltp_write_only` half again as many or more, and
  autocommit writes 71% to 76% more (on a shard of three replicas, about a
  third more), while the shard's CPU per statement falls to 29% to 50% of
  what the Lua procedures take, and those transactions run no Lua. `bench/profile.py` (run by `bench/profile.sh`) measures
  what the storage side of a workload costs a shard's transaction thread:
  CPU and Lua allocations per statement, and where the time goes.

- Rebalancing ([#25](https://github.com/cstheorist/tarn/issues/25)): `TARN
  REBALANCE [BY SIZE | BY LOAD] [MAX MOVES n] [MAX RATE bytes]` moves
  buckets in the background, in rounds, from the heaviest active shard to
  the lightest until the shards are even -- in the bytes of their rows, or
  in the requests to their buckets, which the shards count -- and hold even
  shares of the buckets, with at most n moves at a time and a limit of
  bytes per second. One runs at a time; `TARN REBALANCE PAUSE`, `RESUME`
  and `CANCEL` control it, `SHOW TARN REBALANCE`, `SHOW TARN MOVES` and
  `information_schema.TARN_MOVES` show it, and another SQL server takes it
  over if its server stops. A schema change or a change of the shards that
  waits for moves now holds new moves back. `tests/growshrink.sh` grows a
  cluster from two shards to four and shrinks it to three under the bank
  workloads of `txntest.py` and `rctest.py`.

- Shards leave a running cluster
  ([#25](https://github.com/cstheorist/tarn/issues/25)): `TARN REMOVE SHARD
  id` marks the shard draining (no bucket moves to it, and participants
  refuse it as a decision shard), moves its buckets to the active shards
  eight at a time, waits until no participant needs it to learn an outcome,
  and marks it removed on every shard. SQL servers then leave it out, also
  when they learn of it by finding it unreachable, and start without it when
  their configuration still lists it. `tests/jointest.sh` removes a shard
  under load and stops its storage.

- Shards join a running cluster
  ([#25](https://github.com/cstheorist/tarn/issues/25)): `TARN ADD SHARD id
  'replica,...'` checks the new shard's storage, creates every table there,
  gives it a bucket map with no buckets and records the new membership on
  every shard; buckets then move to it with `TARN MOVE BUCKETS`, and `SHOW
  TARN SHARDS` lists the shards. SQL servers learn new shards from the
  shards, with no restart or change of configuration. Every shard keeps the
  membership's version: a transaction that read every shard names the
  version it was routed with when it commits, as does a read of every shard
  outside a transaction, and shards with a newer one refuse them (it may
  have missed a shard that joined since; model-checked, `Join*` and
  `Bug_JoinNoCheck*` configurations). `tests/jointest.sh` adds a shard
  under the workload of `tests/sql/movetest.py`, `tests/joinfaults.sh`
  kills the SQL server driving a join (another server gives it up or
  finishes it), and `scripts/cluster.sh add-shard` starts a new shard's
  storage.

- Online bucket moves ([#24](https://github.com/cstheorist/tarn/issues/24)):
  `TARN MOVE BUCKET n TO SHARD id` and `TARN MOVE BUCKETS BETWEEN n AND m TO
  SHARD id` move buckets between shards while transactions run, to add a
  shard, remove one or take load off one; `SHOW TARN BUCKETS` shows the map
  and the moves in progress. The shards keep the bucket map, made by the
  first SQL server on a new cluster (or on one from an earlier version);
  requests name the buckets they were routed by, a shard refuses those it
  does not own, and the server reads the map again and runs the statement
  again. A move copies the bucket while the old shard serves it, fences it,
  waits for the prepared transactions on its rows, copies the last writes
  and switches; another server finishes a move whose server stopped. The
  protocol is model-checked (`Move_*` configurations, three `Bug_Move*`
  ones that TLC must fail) and `tarn_verified::route::build_owner`, which
  checks the shards' reports, is proven in Verus. `tests/sql/movetest.py`
  moves buckets under transfers, READ COMMITTED read-modify-writes and
  scans of every shard (also during `tests/failover.sh`), and
  `tests/movefaults.sh` kills the SQL server driving a move.

- The number of buckets is chosen when a cluster is made
  ([#24](https://github.com/cstheorist/tarn/issues/24)): `bucket_count` in
  `cluster.json`, now 30,000 by default (it was 3,000), so that the shards
  of a large cluster can be balanced to about 1%. The first SQL server
  makes the map with it, and the map keeps it. A cluster made by an earlier
  version keeps the count its rows were stored with: 3,000, or the
  `bucket_count` it set. Two servers making the map at once agree on one
  count. `SHOW STATUS` reports it (`Tarn_buckets`), and the `kvbench`
  example routes by the shards' map.

- Table trees ([#85](https://github.com/cstheorist/tarn/issues/85)): a
  table's `COMMENT 'tarn:parent=<table>'` declares that its rows nest under
  the parent's. `CREATE TABLE`, `ALTER TABLE` and `DROP TABLE` check that
  each child's primary key starts with its parent's, with key types that
  hash alike, and that the tree is sharded by the root's key, and report
  what does not line up as warnings; `SET tarn_tree_checks = 'ERROR'` refuses
  such statements instead. `tarn-server --check-schema FILE` runs the checks
  over a schema file without a cluster. `SHOW WARNINGS`, `SHOW ERRORS`,
  `@@warning_count` and the OK packet's warning count report a statement's
  warnings.

- An ordered read with `LIMIT` over an index whose equality prefix does not
  fix the shard key pages that index on every shard and merges the shards'
  pages ([#86](https://github.com/cstheorist/tarn/issues/86)), instead of
  reading every matching row of every shard and sorting them: each shard
  reads `LIMIT` + `OFFSET` rows in index order (backwards for `DESC`), and
  only a shard whose page the merge used up is asked for more. `OFFSET`,
  residual filters, the transaction's own writes, READ COMMITTED's one
  committed state per range and serializable range recording (per shard, up
  to the last row it returned) work as on one shard. The pager retains one
  routing snapshot across refill rounds, so a bucket move or membership change cannot mix pages from different maps.
- A join reads its inner table for a batch of outer rows at once
  ([#84](https://github.com/cstheorist/tarn/issues/84)): when the inner side
  is reached by equality on an index key or key prefix (`Point`, `Prefixes`
  or an unbounded equality prefix), the distinct keys of up to 256 outer
  rows go to their shards in one `tarn_select_keys` call per shard, in
  parallel (to every shard for a key without the shard key; through the
  global index for a unique key without it), and the rows are matched back
  to their outer rows in memory. Join order, `LEFT JOIN` padding, NULL keys,
  duplicates and residual `ON` / `WHERE` predicates are as before; in a
  transaction each key enters the read set as its separate lookup did, and
  the transaction's own rows are merged into every outer row's lookup. A
  READ COMMITTED batch longer than one storage page reads its outer rows'
  lookups one by one, as before. DECIMAL lookup parts, and global lookups
  whose base primary key contains DECIMAL, keep per-row reads to preserve
  exact native key matching. All keys in a batch use one routing snapshot.
  `SHOW STATUS` reports `Tarn_storage_reads`, attempted index-scan and
  multi-key page reads, including failed or discarded attempts.

- `ALTER TABLE ... ADD UNIQUE` and `CREATE UNIQUE INDEX` of a unique key
  without the shard key on a table with rows, and dropping one
  ([#88](https://github.com/cstheorist/tarn/issues/88)): the global index is
  built from the existing rows while the table's writes wait, and a value
  two rows hold fails the change with 1062 (refused above
  `tarn.cfg.alter_check_rows` rows per shard, as row checks are). Lookups by
  the full key of such a unique key read its global index instead of asking
  every shard.
- An ordered read with `LIMIT` chooses between an index with a longer
  equality prefix, which it must read whole and sort, and the index that
  follows `ORDER BY`, which it pages until `LIMIT` (+ `OFFSET`) rows
  qualify, by row counts: the shard counts both ranges (`tarn_estimate`, an
  index count on memtx, a sample and a capped scan on vinyl) and the read
  pages the ordered index when about `want * n_ordered / n_prefix` rows are fewer than
  `n_prefix` ([#81](https://github.com/cstheorist/tarn/issues/81)). With
  300,000 rows under one tenant, a page of its 112,726 open rows reads 204
  rows instead of all of them. `SHOW STATUS` reports
  `Tarn_path_estimates`. On vinyl the estimate samples the ordered index's
  first page (`4 * want` rows) to measure what paging would read, and
  counts the prefix only up to that
  ([#93](https://github.com/cstheorist/tarn/issues/93)): that page takes
  about 2 ms there instead of 15-19 ms.

- Unique keys that do not contain the shard key
  ([#14](https://github.com/cstheorist/tarn/issues/14)), such as
  `PRIMARY KEY (id), UNIQUE KEY (tenant_id, handle)`, are accepted and
  enforced across shards: each gets a global index, a hidden space sharded
  by the key, whose entries are written in the same transaction as the rows.
  1062 names the unique key; `INSERT IGNORE`, `ON DUPLICATE KEY UPDATE`,
  `REPLACE` and updates find the holder of a value through it; NULLs take
  no entry. READ COMMITTED transactions lock the value on the entry's shard.
  Writes to such tables touch one more shard per such key. `ALTER TABLE`
  cannot add one to an existing table yet (1503), nor change one (1846). The
  TLA+ model gains inserts and the `UniqueHolds` invariant (`Uniq*`,
  `Bug_InsertNoExistCheck`); Verus proves the entry maintenance (61
  verified).
- `col IS NULL` and `col <=> x` on a nullable index column are used as an
  equality whose NULL selects the column's NULLs when choosing the access
  path (the index lookup reads them), so an index
  `(a, b, c)` serves `a = 1 AND b IS NULL AND c = 0` with one prefix
  instead of scanning all of `a = 1`
  ([#51](https://github.com/cstheorist/tarn/issues/51)). A unique key, which
  holds any number of NULLs, is then read as a range. `IS NOT NULL` and
  comparisons with NULL keep their semantics.
- `ORDER BY <index columns> DESC ... LIMIT n` reads the index backwards, from
  the upper bound of the range, a page at a time, and stops after `n`
  (+ `OFFSET`) qualifying rows instead of reading the whole range forwards
  and sorting it ([#50](https://github.com/cstheorist/tarn/issues/50)).
  Locking reads page backwards too.
- Ordered pages read only the page: a `SELECT ... WHERE <index prefix>
  [AND <other conditions>] ORDER BY <next index columns> LIMIT n` picks the
  index that returns rows in `ORDER BY` order, reads it a page at a time,
  filters each page and stops once `n` (+ `OFFSET`) rows qualify, in
  autocommit, in transactions (with their own writes merged in) and under
  both isolation levels ([#41](https://github.com/cstheorist/tarn/issues/41)).
  Serializable reads record only the part of the range they read. With
  300,000 rows under one key prefix, the first page used to read all of
  them. `SHOW STATUS` reports `Tarn_rows_read`.
- Collations ([#13](https://github.com/cstheorist/tarn/issues/13)): text
  columns compare, sort, group and are unique under the collation they
  declare (`COLLATE`, `CHARACTER SET`), the table's (`DEFAULT CHARSET` /
  `COLLATE`) or the server's (`--default-collation`, `utf8mb4_bin` unless
  set). `utf8mb4_general_ci` and `utf8mb4_unicode_ci` (and their NO PAD
  forms) behave exactly as in MariaDB 10.11, from its weight tables; other
  collation names map to the closest one. A unique key refuses `'a'` next
  to `'A'` under a `_ci` collation, `WHERE handle = 'Foo'` finds `'foo'`
  through the index, and a case-insensitive primary key routes both to the
  same shard: such a column, when indexed, gets a weight field that its
  indexes and the shard key use. Literals take `collation_connection` from
  the client's handshake or `SET NAMES`; `COLLATE`, MySQL's coercibility
  rules (1267 for an illegal mix), `COLLATION()`, `COERCIBILITY()`,
  `CHARSET()` and `WEIGHT_STRING()` are supported, and `SHOW CREATE TABLE`,
  `SHOW FULL COLUMNS` and `SHOW COLLATION` report collations. `ALTER TABLE`
  refuses (1235) an index on an existing case-insensitive column that is in
  no index yet and a collation change of an indexed column. Upgrade every
  SQL server before creating tables with indexed case-insensitive columns:
  older servers do not write weight fields.
- Row-value comparisons `(a, b) < | <= | > | >= | <=> (x, y)`, with MySQL's
  NULL semantics; a keyset cursor `(a, b) > (?, ?)` on an index reads from
  the cursor instead of the whole index prefix. They failed with 1235
  ([#40](https://github.com/cstheorist/tarn/issues/40)).
- SQL-level prepared statements: `PREPARE name FROM 'text' | @var`,
  `EXECUTE name [USING @a, ...]`, `DEALLOCATE | DROP PREPARE name`. Every
  MySQL 8 dump runs them around its MyRocks bulk-load probes; they failed
  with 1064 and 1235 ([#34](https://github.com/cstheorist/tarn/issues/34)).
- `information_schema.TABLES`, read from the catalog, and `SELECT ... INTO
  @var`: the query at the top of every MySQL 8 dump and the ones Rails' MySQL
  adapter sends (`data_source_exists?`, `tables`, `table_comment`) used to
  fail with 1146 ([#33](https://github.com/cstheorist/tarn/issues/33)).
- Tables without a `PRIMARY KEY`, keyed as InnoDB keys them: by the first
  `UNIQUE` key with only `NOT NULL` columns, or else by a hidden row id that
  statements do not see ([#32](https://github.com/cstheorist/tarn/issues/32)).
  Rails' `schema_migrations` used to fail with 1173.
- Vinyl settings and sizing: storage nodes take vinyl's read and write
  threads, page and range size and bloom filter false-positive rate from
  `TARN_VINYL_*` variables, and `docs/operations.md` gives the memory and
  disk a vinyl shard needs, measured
  ([#23](https://github.com/cstheorist/tarn/issues/23)). CI runs the
  fault-injection and failover tests with vinyl tables too.
- `bench/RESULTS.md`: sysbench on vinyl tables, cached and with data ten
  times the cache, against memtx and against TiDB on the same host
  ([#23](https://github.com/cstheorist/tarn/issues/23)).
- `ALTER TABLE ... ADD INDEX` on a vinyl table builds the index before it
  holds the table's writes, which then wait only for the switch at the end
  instead of the whole build ([#23](https://github.com/cstheorist/tarn/issues/23)).
  Meanwhile a new unique index already refuses rows that would break it
  (1062); a committed cross-shard transaction whose row it refuses drops it
  and lands, and the schema change then fails on the duplicate. Checking
  the existing rows of a table for a narrower type or `NOT NULL`, which
  holds its writes for the scan, is refused (1846) above
  `tarn.cfg.alter_check_rows` rows per shard (a million by default).
- Tables on disk: `CREATE TABLE ... ENGINE=vinyl` stores a table in
  Tarantool's vinyl engine (an LSM tree with a RAM cache) instead of memtx,
  for data larger than RAM; `--default-engine` sets what `ENGINE=InnoDB`
  and tables without the option get
  ([#23](https://github.com/cstheorist/tarn/issues/23)). One transaction may
  span both engines. The commit steps that the TLA+ model takes as atomic
  now read and write first and check and lock in one step that does not
  yield, since vinyl reads yield; autocommit reads of vinyl tables check the
  history of W locks taken while they ran. `SHOW CREATE TABLE`,
  `SHOW TABLE STATUS` and `SHOW ENGINES` report the engine.
  `TARN_VINYL_MEMORY_MB` and `TARN_VINYL_CACHE_MB` size vinyl's memory.

- READ COMMITTED with InnoDB's locking behaviour, chosen per session, per
  transaction or globally (`transaction_isolation` / `tx_isolation`,
  `SET [GLOBAL | SESSION] TRANSACTION ISOLATION LEVEL`, `--isolation`); strict
  serializability stays the default
  ([#17](https://github.com/cstheorist/tarn/issues/17)). Plain reads see the
  latest committed data per statement and never cause an abort. Writes and
  locking reads take row locks with FIFO wait queues; `innodb_lock_wait_timeout`
  (1205), deadlock detection on each shard and across shards (1213); `UPDATE`
  and `DELETE` re-read and re-check each row under its lock, so `SET n = n - 1`
  waits instead of aborting and loses nothing; `INSERT`, `REPLACE` and upserts
  lock unique-key values, so concurrent inserts of one value wait for each
  other. Commits stay atomic across shards, durable on a quorum and visible in
  real time. The TLA+ model covers it, with five new protection switches.
- `FOR UPDATE`, `FOR SHARE` and `LOCK IN SHARE MODE` lock rows, with `NOWAIT`
  (3572) and `SKIP LOCKED`, which skips rows other transactions hold and keeps
  scanning until `LIMIT` is filled
  ([#12](https://github.com/cstheorist/tarn/issues/12)). At SERIALIZABLE the
  rows read this way stay validated at commit.
- `SAVEPOINT`, `ROLLBACK TO [SAVEPOINT]` and `RELEASE SAVEPOINT`, and
  statement-level rollback inside transactions
  ([#15](https://github.com/cstheorist/tarn/issues/15)).
- MySQL 8.0.19's row alias in upserts, `INSERT ... VALUES (...) AS new [(cols)]
  ON DUPLICATE KEY UPDATE c = new.c`, which Rails' `upsert_all` sends to
  servers that report MySQL 8 (as Tarn does).
- `tests/sql/rctest.py`: concurrent tests of READ COMMITTED against InnoDB's
  behaviour; `bench/locking.py`, a contention benchmark;
  `Tarn_cross_shard_deadlocks` in `SHOW TARN STATUS`.
- Online `ALTER TABLE`: add, drop, modify, change and rename columns,
  defaults, add, drop and rename indexes, foreign keys, `RENAME TABLE`,
  `DROP INDEX ... ON`, table options
  ([#16](https://github.com/cstheorist/tarn/issues/16)). No row is
  rewritten (added columns get new fields after the existing ones, filled
  with their default in older rows); existing rows are checked against
  narrower types (1264 / 1265); new indexes are built on every shard before
  the change takes effect. Every write carries the version of its table's
  definition and the shards refuse writes made with a replaced one (1412),
  so SQL servers that have not reloaded their catalog cannot write in an
  old layout; their statements are run again with the new definition. A
  transaction that wrote a table and then meets a newer definition of it
  fails with 1412 and rolls back. Schema changes run one at a time; those
  sent from several connections at once wait for each other.
  Conversions that would need rows rewritten (`INT` to `VARCHAR`, a
  different `DECIMAL` scale) and primary key changes are refused (1235).
- Loading `mysqldump` files: MySQL's executable comments `/*!NNNNN ... */`,
  user-defined variables (`SET @v = expr`, `@v` in statements), session
  variables set and read back (`SET var = @saved`), `NO_AUTO_VALUE_ON_ZERO`,
  `LOCK TABLES`, `CREATE TABLE` options `AUTO_INCREMENT = n` and `COMMENT`,
  `INVISIBLE` indexes, and foreign keys (recorded, not enforced).
- Multi-statement batches (`CLIENT_MULTI_STATEMENTS`, `COM_SET_OPTION`).
- `tests/sql/ddltest.py`: dumps, batches, and `ALTER TABLE` while two SQL
  servers write the table.

- Co-located primary-prefix joins ([#83](https://github.com/cstheorist/tarn/issues/83))
  use one bounded storage call when their full shard key is bound and their
  join equalities prove identical native hash inputs. The shard reads child
  prefixes derived from earlier primary-key rows; Rust retains the original
  INNER/LEFT joins, filters and projection. Autocommit and READ COMMITTED
  reads share one snapshot and prepared-write/DDL lock-history check across
  all tables, including empty probes. Reads across yields also retry if DDL
  holds change or their cache is rebuilt, so a released hold cannot hide a
  TRUNCATE. Serializable streams retain their MVCC transaction and record
  every prefix. Buffered writes, locking reads,
  unsupported accesses and exhausted shared reply budgets use the existing
  executor. Focused TLA+ workloads and broken-guard controls check the
  grouped-read assumptions; native memtx, vinyl and mixed-engine tests cover
  snapshot consistency, locks, paging bounds and routing.

### Changed

- READ COMMITTED lock calls (`tarn_lock`, `tarn_lock_range`) no longer wait
  for the newest transaction in the shard's synchronous queue before they
  lock ([#314](https://github.com/cstheorist/tarn/issues/314)). Their
  freshness barrier was Tarantool's `linearizable` barrier.
  - Now a round of `tarn_peer_vclock` calls goes to as many of the shard's
    other replicas as a quorum needs. The round is shared by the lock calls
    that began before it. The local WAL then catches up to their vclocks.
  - The call checks, as before, that it is still writable in the same term.
  - On hosted runners, with unrelated keys in flight, READ COMMITTED
    transactions committed 20–35% more often and their p99 fell 12–20%.
    With one client or a hot key they committed about as often. TX CPU per
    transaction rose by up to 10% (`bench/LOCK_BARRIER.md`).
  - `tla/StrongReadFreshness.tla` checks it under two premises of
    Tarantool's queue. `lua/test/owner_barrier.sh` checks it on an RF3
    shard.
  - A replica without `tarn_peer_vclock` (during a rolling upgrade), or
    fewer replicas configured than a quorum needs, sends the call to the
    full barrier.
  - `TARN_LOCK_BARRIER=queue` on the storage nodes keeps the full barrier.
    `auto` runs the full barrier while the queue is empty, and the round
    otherwise. `.github/workflows/rc-guard-cost.yml` compares them
    (hypotheses `lock-barrier` and `lock-barrier-auto`).

- An online unique index build's backfill does less work per row
  ([#310](https://github.com/cstheorist/tarn/issues/310)). A page's
  transaction reads its rows as one range of the shard's primary key, so
  its commit validates one range, and its PREPARE holds one range lock
  where it held a durable lock per row. The shards' checks that the
  spaces a PREPARE, a validation or a local commit names may serve it now
  read the replication mode once per request rather than once per read and
  write, which every transaction that reads or writes several rows gains
  from. On 2 shards × 3 replicas with fsync, in three alternating pairs, a
  default-pace backfill of 300,000 rows per shard took 9–16% less time
  (medians 215 and 236 s) and 6–18% less host CPU per entry.

- On a cluster with replicated shards, an `ALTER TABLE` that builds
  secondary indexes and also drops a global unique index or a lazy index
  copies the table instead of building in place. So does one that renews a
  lazy index, such as an index on a column made nullable, which gets a new
  generation. The dropped index takes the table's writes until PREPARE.
  Publication retires it: a lazy generation in the catalog's transaction,
  and a global index's space at cleanup. ABORT leaves it as it was. The
  storage refuses a descriptor that drops anything but the table's own
  indexes. Every replica must answer
  `tarn_engine_rebuild_drops_capabilities`; otherwise the change builds in
  place, as before. `tla/EngineCutover.tla` checks that nothing the table's
  definition still names is retired, with two controls TLC must fail
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- On a cluster with replicated shards, an `ALTER TABLE` that builds
  secondary indexes and also narrows a column's type or makes it `NOT NULL`
  copies the table, as other such ALTERs do, instead of building in place.
  The copy checks every row it writes, from a page, a catch-up pass or the
  final pass, and fails the change with the in-place error (1264, 1265) for
  a row the new type refuses. ABORT then leaves the table as it was. Writes
  go on during the checks, and `alter_check_rows` no longer limits such a
  change. Every replica must answer `tarn_engine_rebuild_checks_capabilities`;
  otherwise the change builds in place, as before.
  `tla/EngineCopy.tla` models the checks, with three controls TLC must fail
  ([#184](https://github.com/cstheorist/tarn/issues/184)).

- Lazy indexes keep no per-row state on the source
  ([#177](https://github.com/cstheorist/tarn/issues/177)). Every captured
  write used to keep an entry for its row in `_tarn_lazy_version`, in
  memtx even for vinyl tables, only for bootstrap to give the row's
  baseline assignment its last sequence. A bootstrap now gives it the
  bucket's counter, read in the same view as the row. Any sequence up to
  the counter is correct, which `tla/LazyBaseline.tla` checks
  (`Bug_LazyBaselineAboveCounter` must fail it). Storage nodes delete the
  entries older releases left, in bounded batches, in the background. In
  three matched pairs at 1,000,000 rows on one storage node, the ledger
  held 83 bytes a row of memtx (79 MiB) and cost 80 MiB of process RSS
  with a memtx table and 72 MiB with a vinyl one. After a restart, which
  also brought back an MVCC story per ledger entry, the vinyl node's RSS
  falls from 595 to 54 MiB and its restart from 1.6 to 0.1 s. See
  [the measurements](docs/lazy-indexes.md#memory-and-disk) and
  `bench/lazy_footprint.py`.
- The native storage procedures check locks key by key
  ([#28](https://github.com/cstheorist/tarn/issues/28)): a read with the
  lock check, a commit or a validation goes to Lua only when a prepared
  transaction holds a W lock on what it read (a key it read, or a key in a
  range it read), and a write only when a lock is on a key it writes or a
  range lock's range holds one -- no longer whenever its table has any
  lock. The native module keeps a copy of the lock index, which the Lua
  module changes in the same step as the index; its counts, the checks on
  them and the decision whether a key lies in a range are verified with
  Verus (`crates/tarn-verified/src/locks.rs`). `TARN_CHECK_LOCKS` makes
  the Lua module compare the copy with the index after each change; the
  storage tests, the SQL suites and the failover tests in CI run with it.
  On two shards under `oltp_write_only` (16 threads), the native procedures
  now commit 99.9% of the one-shard transactions, where they handed 93% to
  Lua, and the transactions per second rise 10%. Next to cross-shard
  transactions that read ranges, one-shard autocommit writes go to Lua
  0.4% of the time, where 37% did (`oltp_update_non_index` next to
  `oltp_read_write`: 28% more transactions per second), and the validations
  of read-only transactions next to writers 0.4-1.7% of the time, where
  53-81% did.
- A READ COMMITTED `SELECT ... WHERE <primary key prefix> [ORDER BY
  <primary key>] LIMIT n FOR UPDATE | FOR SHARE [NOWAIT | SKIP LOCKED]`
  makes one storage call: the shard scans the range and takes the locks
  itself (`tarn_lock_range`), where the SQL server used to read a page of
  candidates and then send a lock request for them. The parts of a `UNION
  ALL` of such reads go together, in one call per shard, and under `SKIP
  LOCKED` or `NOWAIT` the shards' calls run in parallel
  ([#49](https://github.com/cstheorist/tarn/issues/49)). A two-part
  reservation query went from 4 sequential storage calls to 1. Under `SKIP
  LOCKED` such a read now skips a row a prepared cross-shard transaction
  W-locks instead of waiting for it (or failing with 1213 after
  `lock_wait`). Reads of more than 256 rows keep the paged path.
- Vinyl reads from disk on several threads by default
  ([#74](https://github.com/cstheorist/tarn/issues/74)): a storage instance
  sets `vinyl_read_threads` to the machine's CPUs divided by
  `TARN_HOST_INSTANCES` (1 unless set; `scripts/cluster.sh` sets it), at
  least 1 and at most 8, instead of Tarantool's single thread.
  `TARN_VINYL_READ_THREADS` still overrides it. Point selects of a vinyl
  table holding 13 times its cache went from 8.6k/s to 25.3k/s at 8 clients.
- Schema changes run as jobs with one record per table on the first shard,
  instead of one at a time cluster-wide: an `ALTER TABLE` that builds an
  index on a large table no longer holds up DDL on other tables. A job
  records its phase, and a server that finds one abandoned
  (`ddl_job_stale`, 30 s, in `cluster.json`) rolls it back before every
  shard prepared and forward after; every SQL server looks for them every
  10 s ([#30](https://github.com/cstheorist/tarn/issues/30)).
- Under READ COMMITTED, a row lock grant waits only for the local commits
  in flight that write the locked row or unique value, not for every one on
  the shard: transactions writing different rows no longer queue behind
  each other's WAL writes ([#47](https://github.com/cstheorist/tarn/issues/47)).
- Under READ COMMITTED, `UPDATE` and `DELETE` by full primary key (`WHERE
  id = ?`, `id IN (...)`) lock and read their rows in one storage call per
  shard, without reading candidates first: a read-modify-write transaction
  of two such updates makes 3 storage calls instead of 5
  ([#48](https://github.com/cstheorist/tarn/issues/48)).
- `SELECT COUNT(*)` (and `COUNT(col)`, `COUNT(1)`) of one table without
  `GROUP BY` is counted by the shards, which return one number each instead
  of every matching row, when the `WHERE` clause is an index range plus
  simple comparisons, `IN` lists and `IS [NULL | NOT NULL]` tests of integer
  and character columns; an equality prefix alone is counted by the index
  ([#52](https://github.com/cstheorist/tarn/issues/52)). Counts see the
  transaction's own writes and are validated at commit as reads of their
  ranges. Counting a 300,000-row prefix takes 85 ms instead of 305 ms with
  a residual condition, and 0.2 ms instead of 330 ms without one.
  `SHOW STATUS` reports them as `Tarn_storage_counts`.
- `col IN (...)`, `OR`s of equalities and row-value `IN` are index lookups
  on any index, batched into one storage call per shard, and an `OR` across
  indexes is a union of lookups (MySQL's `index_merge`); they used to scan
  the whole table. Long scans inside transactions yield, and autocommit
  scans no longer fail with "fiber slice is exceeded"
  ([#10](https://github.com/cstheorist/tarn/issues/10)).
- The cross-shard deadlock detector follows the wait-for graph from each
  SQL server's own waiting transactions instead of asking every shard for
  its lock waits every second
  ([#26](https://github.com/cstheorist/tarn/issues/26)). Lock requests name
  the other shards where their transaction holds row locks, so a server
  asks only the shards where its waiting transactions wait or hold locks,
  then those where the transactions waiting for them hold locks. A server
  whose transactions do not wait makes no storage call (each one used to
  make one per shard per second: 50,000 calls/s for 50 servers and 1,000
  shards), and with contention the calls grow with the number of waits.
  A cycle is confirmed only if a second look finds each of its waits still
  pending and still waiting for the next transaction of the cycle; the
  same wait id alone no longer suffices. `Tarn_deadlock_detector_calls` in
  `SHOW TARN STATUS` counts the detector's storage calls.

### Fixed

- Native storage procedures retain their CALL arguments across the yielding
  freshness barrier. ABI 14/392 enters current policy, space and exact
  transaction guards through a protected public Lua C API shim, replacing
  stored LuaJIT FFI callback addresses with reserved zero words. ABI 13/12/11
  modules use the guarded Lua implementation. The later CI storage SIGSEGV
  has no proven cause; this API correction is not a demonstrated crash fix.
- Clock policy and the GC rejection floor persist with the receipt
  transitions they protect. Retention uses two skew margins, timing policy
  changes fail closed, and expiring work requires coverage of its relevant
  logical writers. Clock uncertainty never prevents completion of an
  already decided transaction. See [verification boundaries](docs/verification.md).
- Small raw wall corrections within the unchanged drift allowance retain a
  nondecreasing logical wall and exact nanosecond native mirror. Probes
  publish one accepted pair; first-fault diagnostics distinguish raw and
  logical samples. Exact drift/gap checks reject violations hidden by
  epoch-scale double rounding. Retention assumes a fixed common historical
  raw-clock band of width the configured skew; probes cannot prove it.
- Uncertain PREPARE receipt checks return no vote and preserve a borrowed
  stream. Fresh refusal and GC boundaries recheck current durability
  eligibility; a concurrent confirmed YES cannot become a contradictory NO.

- Database administration matches MariaDB affected-row counts and result
  metadata ([#149](https://github.com/cstheorist/tarn/issues/149)):
  CREATE DATABASE reports one row for a new database and zero for an
  existing IF NOT EXISTS target. SHOW DATABASES LIKE filters
  `information_schema` too, and includes the pattern in its column name.

- Quoted administrative SQL tokens preserve UTF-8
  ([#142](https://github.com/cstheorist/tarn/issues/142)): SHOW, USE,
  savepoints and quoted variable names retain multibyte characters.
  Doubled quotes and string backslash escapes are decoded without changing
  the original byte offsets used for SET expressions. Unterminated quoted
  tokens return syntax error 1064.

- A duplicate PREPARE on a participant without an open stream could vote
  YES from an unconfirmed record, then lose that promise when the original
  PREPARE rolled back. It now reads confirmed participant state while
  retaining the read set of an existing stream. Quorum-overlap and stream
  continuity controls cover both engines and both native modes.

- An expired PREPARE whose stream is gone is rejected before a fresh
  NO/tombstone can be created. After a committed transaction's records
  were collected, that earlier refusal could resurrect an aborted decision
  over committed history. Runtime controls retain the committed row and
  verify both the absent-history and collected-history cases.
- Hexadecimal literals (`X'4142'`, the form in which PyMySQL 1.2.3 sends
  bytes), strings with the `_binary` or a UTF-8 introducer (`_binary 'ab'`,
  `_binary X'4142'`, `_utf8mb4 'ab'`) and national strings (`N'ab'`) failed
  in text queries with 1064 or 1235. They are binary strings, or text ones,
  as in MariaDB: typed as such, compared as such, and named by their text
  (`SELECT X'41'` is a column `X'41'`). An odd number of digits, or another
  character, is 1064, as in MariaDB. A binary string is coercible: a column's
  collation, or an explicit one, wins over it, so a case-insensitive column
  compared with `X'41'` compares as text; between two literals the binary
  one wins, also in `LIKE` and `LOCATE`. A prepared statement executed with
  a binary parameter is planned for it. `0x123` is `0x0123`
  ([#122](https://github.com/cstheorist/tarn/issues/122)).
- A cached plan served statements whose literals were of another kind: after
  `SELECT 1`, `SELECT 'abc'` came back as an integer column, which PyMySQL
  could not convert. Plans are cached per kind of each parameter too
  ([#122](https://github.com/cstheorist/tarn/issues/122)).
- A local commit or PREPARE of the reads of a stream that began before the
  shard's leader was demoted and elected again is refused, as a validation
  is: the stream may have missed writes of the leader in between. They
  relied on MVCC there, and on Tarantool electing no node that misses a
  confirmed write. Both also refuse reads whose stream's transaction no
  longer exists, which they committed in a new transaction
  ([#120](https://github.com/cstheorist/tarn/issues/120)).
- `tarn_validate` checks that the node has been the leader since the
  stream began right before its probe write. It checked before reading the
  lock index again, which may yield: a node demoted meanwhile could still
  validate ([#28](https://github.com/cstheorist/tarn/issues/28)).
- A transaction whose row lock request a shard refused without granting
  anything (`NOWAIT`, a lock wait timeout) left row-lock state there when
  it then rolled back, or committed without that shard: the SQL server now
  releases the row locks of every shard its lock requests went to
  ([#28](https://github.com/cstheorist/tarn/issues/28)).
- An `UPDATE` in a transaction that set a `FLOAT` or `DOUBLE` column to the
  value it held counted the row as changed when that value was an integer.
  The shards store such values as integers, which the SQL server now reads
  as doubles ([#28](https://github.com/cstheorist/tarn/issues/28)).
- An autocommit read on a shard's new leader (of a range, of several keys,
  or a count) now reads the tables held by a `TRUNCATE` or `DROP TABLE`
  from storage first, as writes do, and so does a validation. Until a write
  read them, such a read could return rows of a table that a prepared
  `TRUNCATE` or `DROP TABLE` held, instead of waiting for it, and a
  validation could accept reads of that table
  ([#28](https://github.com/cstheorist/tarn/issues/28)).
- A `DROP TABLE` whose APPLY failed on a shard after dropping the table, and
  ran again, did not fail the open transactions that had read the table
  there (vinyl, which keeps them open): now it does
  ([#28](https://github.com/cstheorist/tarn/issues/28)).
- An OK packet's info string, such as `PREPARE`'s "Statement prepared",
  is length-encoded, as MySQL and MariaDB write it. MariaDB's client
  checked the length and failed every `PREPARE` with 2027 (malformed
  packet) ([#61](https://github.com/cstheorist/tarn/issues/61)).
- Indexes on instant-added non-NULL fills now include existing rows
  ([#70](https://github.com/cstheorist/tarn/issues/70)). PREPARE appends missing
  suffixes behind a persistent write fence, preserving present values,
  explicit NULLs and older frozen fills. Durable original-length undo
  restores failed changes before releasing the fence, including duplicate
  UNIQUE builds; a later ALTER cannot inherit an aborted default. Recovery
  and generation checks protect retries and takeover, and serialized ALTER
  RPCs prevent late native index builds from escaping cleanup. The existing
  row-count limit and unweighted CI-column retrofit restriction remain.
- A large scan no longer kills a storage node. A read returned its whole
  range in one reply, held in the node's Lua heap, so reads of millions of
  rows (an unindexed `WHERE` over a big table) took the heap to Tarantool's
  Lua memory limit, and the node then exited with a Lua panic. Reads now
  return at most 4096 rows or 4 MiB per call and the SQL server continues
  after the last one, applying a single-table `WHERE` page by page; a read
  that finds the node's Lua heap nearly full fails with 1041 and the node
  stays up ([#77](https://github.com/cstheorist/tarn/issues/77)).
  Autocommit reads that need more than one page run as implicit read-only
  transactions, and a READ COMMITTED `SELECT` that does reads in one
  read-only snapshot overlaid with its transaction's writes, so that rows
  moved within an index meanwhile are neither missed nor returned twice.
  Both may therefore fail with 1213 (after 20 retries) when writes keep
  changing what they read, which rolls back the READ COMMITTED transaction
  as any 1213 does; short reads are unchanged.
- `SET @var = literal` after a leading `--`, `#` or `/* ... */` comment
  failed with 1064 because literal normalization turned the value into an
  unbound placeholder ([#71](https://github.com/cstheorist/tarn/issues/71)).
  Administrative recognition now skips comments while preserving the
  original assignment expressions and quoted values.
- `col <=> NULL` (and `col <=> ?` bound to NULL) on an indexed nullable
  column found no rows: the index lookup it became drops a NULL key part.
  It now matches the rows whose column is NULL in `SELECT`, `UPDATE` and
  `DELETE` ([#72](https://github.com/cstheorist/tarn/issues/72)).
- `SELECT ... HAVING <condition> LIMIT n` without aggregation pushed the
  `LIMIT` down to storage before `HAVING` filtered, and returned too few
  rows, often none ([#38](https://github.com/cstheorist/tarn/issues/38)).
- `DATETIME` and `TIMESTAMP` values compared by their spelling: a stored
  `'2025-01-01 00:00:01.000000'` did not equal `'2025-01-01 00:00:01'`, so
  keyset pagination repeated rows ([#37](https://github.com/cstheorist/tarn/issues/37)).
  Values are now stored in one form, with exactly the column's fractional
  digits (`DATETIME(6)` keeps its precision, which the catalog used to drop),
  and constants compared with date and datetime columns, in `WHERE`, `IN`,
  `BETWEEN` and index lookups, compare by value. Rows written before this
  change keep their old spelling.
- `CLIENT_FOUND_ROWS` was ignored: an `UPDATE` that matched a row without
  changing it reported 0 affected rows to drivers that ask for matched rows
  (Rails, Go's `clientFoundRows=true`), which read it as a missing row. It now
  reports matched rows, in every `UPDATE` path, and 1 for an upsert that
  changes nothing ([#39](https://github.com/cstheorist/tarn/issues/39)).
- A READ COMMITTED lock request that failed (1205, 3572 or 1213) after some
  of its rows were locked kept those locks after its transaction ended when
  it was the transaction's first lock request on that shard: they were
  released only when the SQL server's connection to the shard closed or the
  leader changed, and until then other transactions waited for those rows
  and timed out. The failed request now reports the locks' generation and
  the transaction releases them when it ends.
- `CREATE TABLE`, `DROP TABLE` and `TRUNCATE` were sent to every shard at
  once: a shard that failed left the table on some shards only, a
  `TRUNCATE` between a cross-shard transaction's PREPARE and its APPLY left
  that transaction's rows, and a transaction that had read the table could
  still commit after it. They now run in steps like `ALTER TABLE` and take
  effect on every shard or on none. A `DROP TABLE` or `TRUNCATE` first waits
  for the prepared transactions holding locks on the table; until it is
  applied, reads of the table wait and transactions that read it fail
  validation; `TRUNCATE` refuses writes encoded before it (1412)
  ([#30](https://github.com/cstheorist/tarn/issues/30)).
  `tests/ddlfaults.sh` interrupts each with a shard failure.
- Bootstrapping a replicated shard could stop storage instances: the new
  leader's first synchronous write, made while its replicas were still
  joining, timed out (stopping the leader), or reached a joining replica,
  whose first checkpoint then timed out waiting for its confirmation
  (stopping the replica). The leader now waits for its replicas before that
  write, and creates the schema in the background, retrying, so that a
  leadership change or a timeout during bootstrap no longer stops it.
  `scripts/cluster.sh start` returns once every replica has joined.
- `DROP TABLE` between a cross-shard transaction's PREPARE and its APPLY left
  the transaction unfinished for good: APPLY failed on the missing table at
  every attempt, so the transaction's writes to other tables never landed
  and their row locks stayed. APPLY now skips the dropped table's writes. A
  write that meets a table dropped through another SQL server fails with
  1146 instead of "storage error 36".
- A cross-shard transaction that wrote a row with NULL in a nullable unique
  key failed its PREPARE ("Supplied key type of part 0 does not match index
  part type"), and two of them conflicted on the NULL value; NULLs now take
  no unique value, as in MySQL.
- `DECIMAL(p, s)` values with more than p - s digits before the point were
  stored; they now fail with 1264, as in MySQL.
- A statement on one SQL server right after another server created or
  recreated a table, a column or a database failed until the next catalog
  poll (up to 0.3 s) with "doesn't exist" errors; it is now re-planned with
  the newer catalog, also while other schema changes reload the catalog at
  the same moment, and `SHOW TABLES`, `SHOW CREATE TABLE`, `SHOW INDEX`,
  `SHOW COLUMNS` and `DESCRIBE` check for a newer catalog first.
- `REPLACE` into a table with a unique key besides the primary key failed
  with 1062 when the new row collided with another row on that key; it now
  deletes that row, as MySQL does. Commits apply deletes before inserts, so
  a new row can take over a deleted row's unique value.
- `UPDATE ... SET c = c - 1` failed with 1264 when a signed `BIGINT` result
  was negative. Arithmetic on an unsigned integer now fails with 1690 below
  zero and BIGINT overflow with 1690, as in MySQL
  ([#11](https://github.com/cstheorist/tarn/issues/11)).

- An index's `COMMENT` (in `CREATE TABLE`, `ALTER TABLE ... ADD INDEX` and
  `CREATE INDEX`) is stored, kept by `ALTER TABLE`, and shown by
  `SHOW CREATE TABLE` and `SHOW INDEX`, so dump/reload preserves it
  ([#80](https://github.com/cstheorist/tarn/issues/80)). `CREATE INDEX`
  decodes MySQL string escapes; `SHOW CREATE TABLE` escapes quotes,
  backslashes, NUL, newline and carriage return as MariaDB does.

- A storage node whose Lua heap was left full of garbage near the limit
  failed every call, its recovery fiber's too, with "not enough memory"
  until a manual `collectgarbage()`: LuaJIT starts a collection cycle only
  when the heap reaches twice what the last cycle left, which was above the
  limit. A fiber now checks the heap every 100 ms and collects it when less
  than the read reserve (1/16 of the limit, at least 16 MiB) is free, at
  most once a second; `tarn_info` counts these in `heap_collects`
  ([#73](https://github.com/cstheorist/tarn/issues/73)).

## [0.1.0] - 2026-10-25

First public release: a research prototype.

### Added

- `tarn-server`: MySQL protocol front end (handshake, `mysql_native_password`,
  text and binary protocol, prepared statements) over Tarantool shards.
- SQL: sysbench-level statements plus joins, aggregates, `GROUP_CONCAT`,
  subqueries without outer references, `UNION [ALL]`, `INSERT ... SELECT`,
  `ON DUPLICATE KEY UPDATE`, `REPLACE`, `AUTO_INCREMENT`, `SHOW` and `SET`
  statements; checked against MariaDB 10.11 by differential and randomized
  tests.
- Storage: every table is a plain Tarantool space, hash-sharded with vshard's
  bucket function, readable directly as key/value. Replicated shards use
  synchronous replication and Raft leader election.
- Transactions: strictly serializable across shards. Autocommit reads wait
  for W-locks of committed but not yet applied transactions. Single-shard
  commits are validated by memtx MVCC. Read-only commits validate. Cross-shard
  commits use a parallel-commit two-phase commit with recovery, an
  optional `--ack-on-prepare` mode, and expiry-based garbage collection of
  protocol records.
- `tarn-iproto`: an async, pipelined Tarantool IPROTO client with streams,
  `MP_DECIMAL` and zero-copy decoding.
- TLA+ specification `tla/TarnCommit.tla` with 33 TLC configurations,
  including 10 protection switches that TLC must catch.
- Verus proofs for shard routing, coordinator decisions and recovery steps,
  and the MySQL wire codec (59 verified).
- Tests: storage protocol (74), IPROTO integration, SQL differential and
  fuzzing against MariaDB, transaction anomalies, a ledger-checked bank
  workload, failover (live leader change and leader kills), fault injection.
- sysbench harness and results against MariaDB 10.11 and MySQL 9.7.

### Fixed during development

Found by TLC, by tests, by benchmarking, and by an independent code review
before the release; see [docs/design.md](docs/design.md) §2.3–§2.8.

- Single-shard reads ignored W-locks of committed but unapplied cross-shard
  transactions, breaking strict serializability (found by TLC).
- Cross-shard read-only commits could validate stale reads that memtx had
  moved into a read view (found by a targeted test).
- Lock checks read the lock spaces through MVCC, so unrelated PREPAREs
  conflicted and `oltp_read_write` collapsed under concurrency (found by
  benchmarking).
- Recovery could abort a committed transaction already applied on one shard
  after a participant record was garbage-collected (critical; found by the
  review).
- Read-only commits could validate on a demoted leader whose connection
  survived (found by the review).
- Autocommit DML could be applied twice after a lost connection; such
  outcomes are now reported as unknown (1180 / SQLSTATE 40003) (found by the
  review).
- The in-memory lock index could keep locks after a failed PREPARE, and lost
  the locks of PREPAREs waiting for a quorum when rebuilt (found by the
  review).
- An expired PREPARE could vote NO and contradict a commit whose records were
  already collected (found by TLC while modelling the fix above).

[Unreleased]: https://github.com/cstheorist/tarn/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/cstheorist/tarn/releases/tag/v0.1.0
