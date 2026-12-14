-- tarn.lua -- Tarn storage-node module for Tarantool 3.x.
--
-- Every SQL table is a plain Tarantool space (named "<db>.<table>") with real
-- Tarantool indexes. Committed rows are ordinary tuples, so any Tarantool
-- client can read them directly (space.index.primary:get{...}). Uncommitted
-- writes never touch those spaces: single-shard transactions apply their
-- writes inside one local transaction, and cross-shard transactions park
-- their writes as intents in _tarn_locks until they are known to be
-- committed. The protocol is specified in tla/TarnCommit.tla; function
-- names below match the actions of that spec.
--
-- System spaces (all synchronous when the shard is replicated):
--   _tarn_meta     key -> value                 (shard id, counters, DDL jobs
--                                                and table holds)
--   _tarn_catalog  table name -> definition     (written by DDL)
--   _tarn_locks    R/W point locks and space locks of prepared txns;
--                  W locks carry the intent (op + new tuple)
--   _tarn_rlocks   R locks on primary-key ranges of prepared txns
--   _tarn_part     participant records: prepared / applied / aborted(tombstone)
--   _tarn_txn      transaction records on the decision shard:
--                  staging / committed / aborted
--
-- Record lifecycle (TarnCommit: GC configurations). A PREPARE is refused once
-- its transaction is older than max_txn_age, so every record carries an
-- expiry time beyond which no PREPARE of its transaction can be accepted any
-- more (expires = effective write time + max_txn_age + 2 * clock_skew).
-- Completion preserves prior receipt timestamps/horizons. Records are only
-- garbage-collected after their expiry, and
--   * a prepared participant record is never collected (recovery resolves it);
--   * an applied participant record only once the decision record is final
--     (COMMITTED) or gone -- otherwise recovery could read "no record" as
--     "never prepared" and abort a committed transaction;
--   * a decision record only once no participant is still prepared.
-- The decision shard's APPLY marks the record COMMITTED (TarnCommit:
-- ApplyMarksCommitted), so committed records become final without recovery.

local fiber = require('fiber')
local log = require('log')
local msgpack = require('msgpack')
local key_def_lib = require('key_def')
local net_box = require('net.box')
local clock = require('clock')
local ffi = require('ffi')
local decimal = require('decimal')
local uuid = require('uuid')

local M = {
    compatibility = require('tarn_compat'),
    phases = require('tarn_phases'),   -- profiling: a READ COMMITTED transaction's phases (issue #186)
    cfg = {
        shard_id = 0,
        peers = {},              -- shard_id -> {uri, uri, ...} (all replicas)
        user = 'tarn', password = 'tarn',
        sync = false,            -- create spaces with is_sync (replicated shards)
        read_freshness_timeout = 5, -- quorum wait before a strong autocommit read
        recovery_interval = 0.5, -- seconds between recovery scans
        recovery_after = 2.0,    -- age before an undecided txn is recovered
        recovery_batch = 200,    -- transactions a recovery pass tries, of each kind
        recovery_workers = 4,    -- transactions resolved at once
        recovery_backoff_max = 5, -- longest wait before a failed transaction, or shard, is tried again
        gc_interval = 0.5,       -- seconds between garbage-collection passes
        gc_time_budget = 0.5,    -- a GC pass makes no more status calls after this many seconds
        lock_wait = 1.0,         -- max wait for a conflicting lock (autocommit)
        max_txn_age = 120.0,     -- PREPAREs of transactions older than this are refused
        clock_skew = 60.0,       -- assumed bound on clock differences between nodes
        clock_max_gap = 2.0,    -- local monitor stall / peer certificate lifetime
        clock_max_drift = .25,  -- wall-minus-monotonic change per observation
        gc_batch = 500,          -- records deleted per GC transaction
        lazy_outbox_entries = 65536, -- committed plus PREPARE-promised assignments
        lazy_outbox_bytes = 64 * 1024 * 1024,
        vinyl_attempt_timeout = .25, -- fresh Vinyl physical-write attempt; APPLY is already decided
        alter_check_rows = 1000000, -- ALTER TABLE refuses to check more existing rows than this per shard
        -- A read returns at most this many rows, or rows of this many bytes,
        -- per call; the SQL server continues it after the last one (issue #77).
        scan_page_rows = 4096,
        scan_page_bytes = 4 * 1024 * 1024,
        move_batch_rows = 512,
        move_batch_bytes = 1024 * 1024,
        move_slots = 4,
        move_staging_bytes = 16 * 1024 * 1024 * 1024,
        move_total_staging_bytes = 32 * 1024 * 1024 * 1024,
        move_delta_keys = 16384,
        move_delta_bytes = 4 * 1024 * 1024,
        move_total_delta_bytes = 8 * 1024 * 1024,
        move_disk_reserve_bytes = 1024 * 1024 * 1024,
        -- The rebalancer's load of each bucket covers the requests of the
        -- last one or two windows of this many seconds (tarn_bucket_stats).
        load_window = 60,
        -- The native procedures' module (lua/storage.lua: TARN_NATIVE), or
        -- false (see "Native procedures").
        native = false,
        check_yields = false,    -- tests: an atomic section that yields is an error
        test_hooks = false,      -- tests: tarn_test_hook may hold yield points
        check_locks = false,     -- tests: the native module's copy of the lock index is checked (BK.ns_check_locks)
        rc_phases = false,       -- profiling: count the phases of tarn_lock and tarn_commit_rc (lua/tarn_phases.lua)
        -- The freshness barrier of tarn_lock and tarn_lock_range: 'owner',
        -- Tarantool's linearizable barrier without its wait for the
        -- synchronous queue (lua/tarn_fresh.lua, issue #314); 'queue', the
        -- full barrier; or 'auto', 'owner' while the queue holds
        -- transactions, which that wait would be for, else 'queue'.
        lock_barrier = 'owner',
        -- election_watchdog: seconds without a leader before a candidate
        -- stands itself (nil: three election timeouts; 0: never; see
        -- "Election watchdog").
    },
    stats = {commit_local = 0, prepare_yes = 0, prepare_no = 0, apply = 0,
             abort = 0, conflicts = 0, recovered = 0, recovery_attempts = 0, recovery_failures = 0,
             recovery_shard_backoffs = 0, lock_waits = 0,
             gc_part = 0, gc_txn = 0, validate_changed = 0, protocol_errors = 0,
             plock_waits = 0, deadlocks = 0, lock_timeouts = 0, commit_rc = 0, commit_waits = 0,
             stale_defs = 0, alters = 0, vy_rereads = 0, apply_dropped = 0, alter_conflicts = 0,
             creates = 0, drops = 0, truncates = 0, ddl_doomed = 0, read_oom = 0, heap_collects = 0,
             moved = 0, move_broken_locks = 0, bucket_sends = 0, bucket_recvs = 0, lock_copy_errors = 0,
             election_stands = 0},
}

local RW = {txn_isolation = 'read-committed'}

-- Buckets (see "Buckets" below; one table, as the main chunk is at Lua's
-- limit of 200 locals). Declared here because the key definitions and the
-- lock index use it: the lock index counts the locks of prepared
-- transactions on each bucket's rows (nl[bucket] = n).
local BK = {nl = {}, state = {}, peer = {}, move = {}, held = 0, partial = 0, physical_gen = 0, staged = {}, count = 0, epoch = 0,
            stale = true, track = {}, track_n = 0, fields = {}}

-------------------------------------------------------------------------------
-- Schema
-------------------------------------------------------------------------------

-- Every replica configured for this shard has joined and follows this node.
local function replicas_follow()
    local cfg = box.cfg.replication
    local want = type(cfg) == 'table' and #cfg - 1 or 0   -- the list names this node too
    local n = 0
    for id, r in pairs(box.info.replication) do
        if id ~= box.info.id and r.downstream ~= nil and r.downstream.status == 'follow' then
            n = n + 1
        end
    end
    return n >= want
end

local function ensure_schema()
    local sync = M.cfg.sync
    local function space(name, format)
        local s = box.schema.space.create(name, {if_not_exists = true, is_sync = sync, format = format})
        return s
    end
    local meta = space('_tarn_meta', {{'key', 'string'}, {'value', 'any', is_nullable = true}})
    meta:create_index('pk', {parts = {'key'}, if_not_exists = true})

    if meta:get{'shard_id'} == nil then
        -- The first synchronous write must wait until joining replicas can
        -- acknowledge it. Keep shard_id as the completed-schema signal below.
        local deadline = clock.monotonic() + 60
        while M.cfg.sync and not replicas_follow() and clock.monotonic() < deadline do
            fiber.sleep(0.1)
        end
    end
    -- The synchronous format marker must precede any format-2 DDL/data.
    M.compatibility.persist()

    local cat = space('_tarn_catalog', {{'name', 'string'}, {'def', 'map'}})
    cat:create_index('pk', {parts = {'name'}, if_not_exists = true})

    -- SQL allocates IDs from 10001 upward. On an upgraded, populated node
    -- auto-ID allocation would consume its next planned SQL ID instead.
    local undo = box.space._tarn_alter_undo
    if undo == nil then
        local id = box.schema.SYSTEM_ID_MAX + 1
        while id < 10000 and box.space[id] ~= nil do id = id + 1 end
        if id >= 10000 then error('tarn: no free internal space ID for ALTER undo') end
        undo = box.schema.space.create('_tarn_alter_undo', {id = id, is_sync = sync,
            format = {{'space_id', 'unsigned'}, {'ver', 'unsigned'}, {'key', 'string'}, {'oldlen', 'unsigned'}}})
    end
    undo:create_index('pk', {parts = {'space_id', 'ver', 'key'}, if_not_exists = true})

    -- A space made by an earlier version gets the fields added since (at
    -- the end, nullable: its tuples stay valid).
    local function extend(s, format)
        if #s:format() < #format then s:format(format) end
        return s
    end
    -- bucket: the bucket of the row a lock is on, when its request named
    -- one (a bucket move waits for these, see "Buckets").
    local lock_format = {
        {'space_id', 'unsigned'}, {'index_id', 'unsigned'}, {'key', 'string'},
        {'txid', 'string'}, {'mode', 'string'},
        {'op', 'string', is_nullable = true}, {'tuple', 'any', is_nullable = true},
        {'bucket', 'unsigned', is_nullable = true}}
    local locks = extend(space('_tarn_locks', lock_format), lock_format)
    locks:create_index('pk', {parts = {'space_id', 'index_id', 'key', 'txid'}, if_not_exists = true})
    locks:create_index('txid', {parts = {'txid'}, unique = false, if_not_exists = true})

    local rlock_format = {
        {'txid', 'string'}, {'n', 'unsigned'}, {'space_id', 'unsigned'}, {'index_id', 'unsigned'},
        {'lo', 'any', is_nullable = true}, {'hi', 'any', is_nullable = true},
        {'lo_incl', 'boolean'}, {'hi_incl', 'boolean'}, {'bucket', 'unsigned', is_nullable = true}}
    local rlocks = extend(space('_tarn_rlocks', rlock_format), rlock_format)
    rlocks:create_index('pk', {parts = {'txid', 'n'}, if_not_exists = true})
    rlocks:create_index('space', {parts = {'space_id', 'index_id'}, unique = false, if_not_exists = true})

    -- Buckets (see "Buckets"): the ones this shard has or is moving, and the
    -- rows of incoming ones, kept aside until they are taken over.
    local buckets = space('_tarn_buckets', {
        {'bucket', 'unsigned'}, {'state', 'string'}, {'peer', 'unsigned', is_nullable = true},
        {'move', 'string', is_nullable = true}})
    buckets:create_index('pk', {parts = {'bucket'}, if_not_exists = true})
    M.move.schema()

    -- ts: time of the last state change; expires: see "Record lifecycle".
    local part = space('_tarn_part', {
        {'txid', 'string'}, {'state', 'string'}, {'dshard', 'unsigned'},
        {'parts', 'array'}, {'ts', 'double'}, {'expires', 'double'}})
    part:create_index('pk', {parts = {'txid'}, if_not_exists = true})
    part:create_index('state', {parts = {'state', 'ts'}, unique = false, if_not_exists = true})
    part:create_index('exp', {parts = {'expires'}, unique = false, if_not_exists = true})

    local txn = space('_tarn_txn', {
        {'txid', 'string'}, {'status', 'string'}, {'parts', 'array'}, {'ts', 'double'},
        {'expires', 'double'}})
    txn:create_index('pk', {parts = {'txid'}, if_not_exists = true})
    txn:create_index('status', {parts = {'status', 'ts'}, unique = false, if_not_exists = true})
    txn:create_index('exp', {parts = {'expires'}, unique = false, if_not_exists = true})

    -- Target of the probe write in tarn_validate (data-temporary: no WAL,
    -- not replicated; the definition reaches replicas).
    local scratch = box.schema.space.create('_tarn_scratch', {if_not_exists = true, type = 'data-temporary',
                                                              format = {{'k', 'unsigned'}}})
    scratch:create_index('pk', {parts = {'k'}, if_not_exists = true})
    if M.lazy then M.lazy.schema() end
end

-------------------------------------------------------------------------------
-- Lock table
-------------------------------------------------------------------------------

local kd_cache = {}  -- "space_id/index_id" -> key_def for comparisons

local function index_key_def(space_id, index_id)
    local ck = space_id * 1000 + index_id
    local kd = kd_cache[ck]
    if kd == nil then
        local idx = box.space[space_id].index[index_id]
        kd = key_def_lib.new(idx.parts)
        kd_cache[ck] = kd
    end
    return kd
end

local function invalidate_key_defs()
    kd_cache = {}; BK.fields = {}
    if M.lazy then M.lazy.invalidate() end
end

-- Canonical byte form of a key: the msgpack encoding of the key array.
local function kbin(key) return msgpack.encode(key) end

local function in_range(kd, key, lo, hi, lo_incl, hi_incl)
    if lo ~= nil then
        local c = kd:compare_keys(key, lo)
        if c < 0 or (c == 0 and not lo_incl) then return false end
    end
    if hi ~= nil then
        local c = kd:compare_keys(key, hi)
        if c > 0 or (c == 0 and not hi_incl) then return false end
    end
    return true
end

-- Lock records ---------------------------------------------------------------
-- A prepared transaction holds, on each participant:
--   W point locks  (space, 0, pk) carrying the intent (op + new tuple), and
--                  (space, idx, key) for every secondary-index key of the old
--                  and the new version of each row it writes;
--   R point locks  (space, idx, key) for every point lookup it made;
--   R range locks  (space, idx, lo, hi) in _tarn_rlocks for every scan.
-- Conflicts (TarnCommit Prepare.writesOK / readsOK, CommitLocal.noConf):
--   a writer conflicts with any lock on the primary key or on a unique key of
--   its new tuple, with R locks on any secondary key of its old/new tuple, and
--   with R range locks covering any of those keys;
--   a reader conflicts with W locks on the keys / within the ranges it read.

-- Index keys of a tuple for every secondary index: {{index_id, key, unique}}.
-- A unique key with a NULL part takes no value: MySQL lets any number of
-- rows have NULL there (and an index lookup with a NULL part is an error).
local function has_null(key)
    for i = 1, #key do
        if key[i] == nil then return true end   -- also box.NULL
    end
    return false
end

local function secondary_keys(space, tuple, out)
    if tuple == nil then return out end
    for id, idx in pairs(space.index) do
        if type(id) == 'number' and id ~= 0 then
            out[#out + 1] = {id, index_key_def(space.id, id):extract_key(tuple):totable(), idx.unique}
        end
    end
    return out
end

-- Volatile lock index ---------------------------------------------------------
-- Lock checks consult only this in-memory index of the lock records, never the
-- _tarn_locks/_tarn_rlocks spaces. Reading those spaces inside a transaction
-- creates MVCC read trackers, so two PREPAREs on one shard that locked
-- *different* keys of a table conflicted with each other (a range check
-- scanned every lock record of the table): correct, but it collapsed
-- throughput under concurrency. The index is
--   * updated in the same non-yielding step as the checks (check-and-lock is
--     atomic, as in TarnCommit!Prepare) and shows the locks of PREPAREs still
--     waiting for their WAL write or quorum (conservative);
--   * undone if a PREPARE's local transaction rolls back, released when the
--     APPLY/ABORT that deletes the durable records commits;
--   * rebuilt from the durable records at startup and after any election or
--     read-only state change, before the next check, and only while this
--     instance is writable (replicas never maintain it, and a new leader is
--     writable only once it owns the synchronous queue). The rebuild takes
--     the union of the read-confirmed and the read-committed view of the
--     lock spaces: it keeps the locks of PREPAREs still waiting for WAL or
--     quorum (visible only in the read-committed view; their on_rollback
--     undo removes them if they fail) and the locks that a pending
--     APPLY/ABORT is deleting (visible only in the read-confirmed view;
--     their on_commit release removes them).
-- Pessimistic row locks (see "Row locks" below), declared here because the
-- write checks consult them.
local PL = {}       -- PL[sid][iid][kbin] = {holders = {[txid] = 'S' | 'X'}, queue = {request, ...}}
local PL_N = 0      -- row locks currently held

local LK = {}       -- LK[sid][iid][kbin] = {[txid] = 'R' | 'W'}
local RL = {}       -- RL[sid][iid][txid] = {{lo, hi, lo_incl, hi_incl}, ...}
local BYTX = {}     -- BYTX[txid] = {{sid, iid, kbin, bucket} | {sid, iid, nil, bucket}, ...}
local NLOCK = 0     -- point + range locks currently held
local LK_STALE = true


-- W-lock history, for autocommit reads of vinyl tables (checked_read): while
-- one runs (VY_SCANS > 0), every W lock taken or released is logged, so that
-- a read whose scan yielded can tell whether a W lock covered what it read
-- at any moment of the scan. A ring of LOG_N entries; entries before
-- LOG_FLOOR are gone (overwritten, or the lock index was rebuilt).
local LOG_N = 8192
local LOG_SID, LOG_IID, LOG_KB = {}, {}, {}
local LOG_SEQ, LOG_FLOOR = 0, 1
local VY_SCANS = 0

local function lk_log(sid, iid, kb)
    LOG_SEQ = LOG_SEQ + 1
    local slot = LOG_SEQ % LOG_N
    LOG_SID[slot], LOG_IID[slot], LOG_KB[slot] = sid, iid, kb
    if LOG_SEQ - LOG_N >= LOG_FLOOR then LOG_FLOOR = LOG_SEQ - LOG_N + 1 end
end

-- A lock record names the bucket of its row when its request did (a read
-- or write routed to one bucket; nil for a read of every shard).
local function lk_tag(bucket, d)
    if bucket ~= nil and bucket ~= box.NULL then BK.nl[bucket] = (BK.nl[bucket] or 0) + d end
end

local function lk_point(txid, sid, iid, kb, mode, bucket)
    local s = LK[sid]; if s == nil then s = {}; LK[sid] = s end
    local i = s[iid]; if i == nil then i = {}; s[iid] = i end
    local e = i[kb]; if e == nil then e = {}; i[kb] = e end
    local was = e[txid]
    if was == nil then NLOCK = NLOCK + 1 end
    if was ~= 'W' then e[txid] = mode end
    if mode == 'W' and VY_SCANS > 0 then lk_log(sid, iid, kb) end
    local b = BYTX[txid]; if b == nil then b = {}; BYTX[txid] = b end
    b[#b + 1] = {sid, iid, kb, bucket}
    if was == nil then BK.ns_lock(sid, 1) end
    BK.ns_point(sid, iid, kb, was, e[txid])
    lk_tag(bucket, 1)
    BK.ns_check_key('lk_point', sid, iid, kb)
end

local function lk_range(txid, sid, iid, lo, hi, lo_incl, hi_incl, bucket)
    local s = RL[sid]; if s == nil then s = {}; RL[sid] = s end
    local i = s[iid]; if i == nil then i = {}; s[iid] = i end
    local r = i[txid]; if r == nil then r = {}; i[txid] = r end
    r[#r + 1] = {lo, hi, lo_incl, hi_incl}
    NLOCK = NLOCK + 1
    local b = BYTX[txid]; if b == nil then b = {}; BYTX[txid] = b end
    b[#b + 1] = {sid, iid, nil, bucket}
    BK.ns_lock(sid, 1)
    BK.ns_range(sid, iid, lo, hi, 1)
    lk_tag(bucket, 1)
    BK.ns_check_ranges('lk_range', sid, iid)
end

local function lk_release(txid)
    local b = BYTX[txid]
    if b == nil then return end
    BYTX[txid] = nil
    for _, x in ipairs(b) do
        lk_tag(x[4], -1)
        if x[3] ~= nil then
            local i = LK[x[1]] and LK[x[1]][x[2]]
            local e = i and i[x[3]]
            if e ~= nil and e[txid] ~= nil then
                if e[txid] == 'W' and VY_SCANS > 0 then lk_log(x[1], x[2], x[3]) end
                BK.ns_point(x[1], x[2], x[3], e[txid], nil)
                e[txid] = nil
                NLOCK = NLOCK - 1
                BK.ns_lock(x[1], -1)
                if next(e) == nil then i[x[3]] = nil end
            end
        else
            local i = RL[x[1]] and RL[x[1]][x[2]]
            if i ~= nil and i[txid] ~= nil then
                NLOCK = NLOCK - #i[txid]
                BK.ns_lock(x[1], -#i[txid])
                for _, r in ipairs(i[txid]) do BK.ns_range(x[1], x[2], r[1], r[2], -1) end
                i[txid] = nil
            end
        end
    end
    BK.ns_check_locks('lk_release')
end

-- Raise ER_READONLY unless this instance is writable. Every lock check and
-- every protocol step that relies on the lock index starts with it.
local function writable()
    if box.info.ro then box.error(box.error.READONLY) end
end
M.fresh = require('tarn_fresh').new{cfg = M.cfg, writable = writable,
    movement = function() return BK.physical_gen, BK.partial > 0 end,
    peers = function() return BK.shard_replicas() end, own_uris = function() return BK.own_uris() end}

-- All lock records visible under one isolation level (no yields: memtx
-- scans and a read-only commit do not yield).
local function lk_scan(isolation)
    box.begin({txn_isolation = isolation})
    local pts, rgs = {}, {}
    for _, l in box.space._tarn_locks:pairs() do pts[#pts + 1] = l end
    for _, r in box.space._tarn_rlocks:pairs() do rgs[#rgs + 1] = r end
    box.commit()
    return pts, rgs
end

local function lk_reload()
    writable()
    BK.term_mark()   -- (in this fiber: outside the caller's transaction)
    -- Reads in progress cannot trust the history: it starts again here.
    LOG_SEQ = LOG_SEQ + 1
    LOG_SID[LOG_SEQ % LOG_N] = nil
    LOG_FLOOR = LOG_SEQ + 1
    local p1, r1 = lk_scan('read-confirmed')
    local p2, r2 = lk_scan('read-committed')
    LK, RL, BYTX, NLOCK = {}, {}, {}, 0
    BK.ns_lock(nil)
    BK.ns_clear(1)
    BK.nl = {}
    local seen = {}
    for _, set in ipairs({p1, p2}) do
        for _, l in ipairs(set) do
            local id = l.space_id .. '\0' .. l.index_id .. '\0' .. l.key .. '\0' .. l.txid
            if not seen[id] then
                seen[id] = true
                lk_point(l.txid, l.space_id, l.index_id, l.key, l.mode, l.bucket)
            end
        end
    end
    for _, set in ipairs({r1, r2}) do
        for _, r in ipairs(set) do
            local id = 'r\0' .. r.txid .. '\0' .. r.n
            if not seen[id] then
                seen[id] = true
                lk_range(r.txid, r.space_id, r.index_id, r.lo, r.hi, r.lo_incl, r.hi_incl, r.bucket)
            end
        end
    end
    LK_STALE = false
    BK.ns_check_locks('lk_reload')
    BK.ns_sync()
end

-- Make the index current; reads the spaces in a separate fiber so that a
-- caller inside a transaction gets no read trackers on them. Refuses to run
-- (ER_READONLY) on a read-only instance.
local function lk_fresh()
    writable()
    if not LK_STALE then return end
    local f = fiber.new(lk_reload)
    f:set_joinable(true)
    local ok, err = f:join()
    if not ok then error(err) end
end

-- Definition fences (online ALTER TABLE, see "Schema changes" below) ------
-- FENCE[space_id] is the oldest table definition version a write may have
-- been encoded with: the version of the table's last ALTER TABLE (`ver` in
-- its _tarn_catalog entry), raised in memory by an ALTER in progress.
local FENCE = {}
local FENCE_STALE = true   -- rebuilt from _tarn_catalog before the next check
-- M.uix_building[space_id]: a global index of the table is building (issue
-- #292, `building` in its _tarn_catalog entry), or the step that publishes
-- it building has prepared here (`building` in its stored fence): writes to
-- the table must come from SQL servers that maintain building indexes,
-- which say so with the pair {0, 2^64 - 1} in their fence list
-- (stale_definition). From PREPARE on, since a SQL server from before may
-- already have read the building definition from a shard that applied it.
-- Rebuilt with FENCE.
M.uix_building = {}

-- Tables held by a TRUNCATE or DROP TABLE (see "CREATE TABLE, DROP TABLE and
-- TRUNCATE" below). From its PREPARE to its APPLY on this shard, a TRUNCATE
-- or DROP holds the whole table as a prepared transaction holds the rows it
-- writes: reads that check W locks wait for it, and transactions that read
-- the table fail validation. DDL_HELD[space_id] = what holds it (for
-- messages). The holds are also stored ('hold:<space_id>' in _tarn_meta), so
-- that they survive a restart or a leader change.
local DDL_HELD, DDL_N = {}, 0
-- A scan may span a hold and its release, or another fiber rebuilding the
-- cache. A fresh identity retains that history even when no hold remains;
-- unlike a numeric counter it cannot wrap while an older scan retains it.
local DDL_GEN = {}
-- A TRUNCATE or DROP applied here also fails the validation of the open
-- stream transactions that read the table before it: memtx MVCC aborts the
-- readers of a space that changes, vinyl only its writers. Transactions are
-- numbered as they begin (box.txn_id(), see BK.txn_mark): DDL_TXN[space_id]
-- = the number of one begun once a TRUNCATE or DROP of the table was
-- applied, above that of every transaction that began before.
local DDL_TXN = {}
-- Only a leader that has been the leader since a stream transaction began
-- may validate it (TarnCommit: lost; see tarn_validate): TERM_TXN = the
-- number of a transaction begun once this node saw election term LAST_TERM.
-- A stream transaction below it may have begun in an earlier term.
local TERM_TXN, LAST_TERM = 0, nil

-- The number of a transaction begun now: Tarantool numbers transactions as
-- they begin (box.txn_id()), so every one that began before is below it.
-- Outside a transaction.
function BK.txn_mark()
    box.begin()
    local ok, id = pcall(box.txn_id)
    box.rollback()
    if not ok then error(id) end
    return id
end

-- After a change of the election term (or at start): TERM_TXN. Outside a
-- transaction.
function BK.term_mark()
    local t = box.info.election.term
    if t == LAST_TERM then return end
    TERM_TXN, LAST_TERM = BK.txn_mark(), t
    BK.ns_sync()
end

local function fence_rebuild()
    local f, building = {}, {}
    for _, t in box.space._tarn_catalog:pairs() do
        local sp = box.space[t.name]
        if sp ~= nil and t.def.ver ~= nil then f[sp.id] = t.def.ver end
        if sp ~= nil and t.def.building == true then building[sp.id] = true end
    end
    M.uix_building = building
    local held, n = {}, 0
    for _, t in box.space._tarn_meta:pairs({'hold:'}, {iterator = 'GE'}) do
        if t.key:sub(1, 5) ~= 'hold:' then break end
        local sid = tonumber(t.key:sub(6))
        if sid ~= nil and box.space[sid] ~= nil then
            held[sid], n = t.value.label, n + 1
            if (f[sid] or 0) < t.value.ver then f[sid] = t.value.ver end
        end
    end
    -- An ALTER TABLE that fills a new global index keeps its fence stored
    -- until APPLY or ABORT (tarn_alter_prepare): only the new definition
    -- writes the index's entries, so writes made with the old one must stay
    -- refused across a restart or a leader change.
    for _, t in box.space._tarn_meta:pairs({'fence:'}, {iterator = 'GE'}) do
        if t.key:sub(1, 6) ~= 'fence:' then break end
        local sid, v = tonumber(t.key:sub(7)), t.value
        if sid ~= nil and (box.space[sid] ~= nil or (type(v) == 'table' and v.engine_retired))
           and type(v) == 'table' and not v.aborted
           and (f[sid] or 0) < v.ver then f[sid] = v.ver end
        if sid ~= nil and type(v) == 'table' and not v.aborted and v.building == true then building[sid] = true end
    end
    DDL_GEN = {}
    FENCE, FENCE_STALE = f, false
    DDL_HELD, DDL_N = held, n
    BK.ns_fence(nil)
    BK.ns_sync()
end

-- Rebuild the fences and the holds from storage before their next use (as
-- after a restart or a leader change; tests).
function M.stale_fences()
    FENCE_STALE = true
    if M.lazy then M.lazy.invalidate() end
    if M.engine then M.engine.invalidate(false) end
    BK.ns_sync()
end

-- Like lk_fresh: in a separate fiber, so that a caller inside a transaction
-- gets no read trackers on _tarn_catalog.
local function fence_fresh()
    if not FENCE_STALE then
        if M.lazy then M.lazy.fresh() end
        if M.engine then M.engine.fresh() end
        return
    end
    local f = fiber.new(fence_rebuild)
    f:set_joinable(true)
    local ok, err = f:join()
    if not ok then error(err) end
    if M.lazy then M.lazy.fresh() end
    if M.engine then M.engine.fresh() end
end

local STALE_DEF_MSG = 'Table definition has changed, please retry transaction'

-- A read naming an index its table does not have: refused with 1412 like a
-- write the fence refuses. Both are logged with what they found, so that one
-- no schema change explains can be traced (issue #215).
local function no_such_index(sid, iid)
    log.info('a read of space %s refused (1412): it has no index %s', tostring(sid), tostring(iid))
    return {'error', 1412, STALE_DEF_MSG}
end

local function ddl_hold(sid, label)
    DDL_GEN = {}
    if DDL_HELD[sid] == nil then DDL_N = DDL_N + 1 end
    DDL_HELD[sid] = label
    BK.ns_sync()
end

local function ddl_release(sid)
    if DDL_HELD[sid] == nil then return end
    DDL_GEN = {}
    DDL_HELD[sid] = nil
    DDL_N = DDL_N - 1
    BK.ns_sync()
    M.unlock_cond:broadcast()
end

-- The open stream transactions may have read space `sid` before a TRUNCATE
-- or DROP that is applied now: their validation fails if they did. They
-- began before now (DDL_TXN). Outside a transaction.
local function doom_readers(sid)
    BK.ddl_last = BK.txn_mark()
    DDL_TXN[sid] = BK.ddl_last
    BK.ns_sync()
end

-- Why reads {points, ranges} of the current stream transaction fail
-- validation because of a TRUNCATE or DROP TABLE, or nil: one holds a table
-- they read, or one was applied to it since the stream began. Does not yield.
local function reads_ddl_conflict(points, ranges)
    if DDL_N == 0 and next(DDL_TXN) == nil then return nil end
    local id = box.txn_id() or 0
    local function bad(sid)
        if DDL_HELD[sid] ~= nil then return 'read a table held by ' .. DDL_HELD[sid] end
        if id < (DDL_TXN[sid] or 0) then
            M.stats.ddl_doomed = M.stats.ddl_doomed + 1
            return 'read a table that a TRUNCATE or DROP TABLE changed since'
        end
        return nil
    end
    for _, r in ipairs(points or {}) do
        local h = bad(r[1])
        if h then return h end
    end
    for _, r in ipairs(ranges or {}) do
        local h = bad(r[1])
        if h then return h end
    end
    return nil
end

-- The writes of a transaction name, per table, the definition version they
-- were encoded with: fence = {space_id, ver, space_id, ver, ...}. Returns
-- the 1412 status if one of them is older than the table's fence. Call
-- fence_fresh() first: it may yield; this does not, so nothing can raise a
-- fence between this check and the writes that follow it. `reads`: the
-- fence of a request that only reads (strong KV), which a building index
-- does not concern.
local function stale_definition(fence, reads)
    if fence == nil or fence == box.NULL then return nil end
    local building = false   -- (the pair {0, 2^64 - 1}: see M.uix_building)
    for i = 1, #fence, 2 do
        if fence[i] == 0 then building = true end
    end
    for i = 1, #fence, 2 do
        local cur = FENCE[fence[i]]
        if cur ~= nil and cur > fence[i + 1] then
            M.stats.stale_defs = M.stats.stale_defs + 1
            log.info('a write to space %s refused (1412): its fence is version %s, the write was made with %s',
                     tostring(fence[i]), tostring(cur), tostring(fence[i + 1]))
            return {'error', 1412, STALE_DEF_MSG}
        end
        if not building and not reads and M.uix_building[fence[i]] then
            M.stats.stale_defs = M.stats.stale_defs + 1
            log.info('a write to space %s refused (1412): a global index of the table is building, '
                     .. 'and the SQL server that made the write does not maintain building indexes',
                     tostring(fence[i]))
            return {'error', 1412, STALE_DEF_MSG}
        end
    end
    return nil
end

-- Buckets (issue #24) --------------------------------------------------------
-- A row's bucket is crc32c(shard key) % count + 1, and buckets are what moves
-- between shards. _tarn_buckets holds the buckets this shard owns or is
-- moving, each in a state:
--   active     owned and served
--   sending    owned and served; a move to `peer` is copying it, and the
--              writes to its rows are noted (BK.track) for the last copy
--   fenced     owned, behind the move's fence: reads are served; writes, row
--              locks and PREPAREs that read or write its rows are refused
--   sent       moved to `peer`; its rows were deleted here
--   receiving  a move from `peer` copies its rows into _tarn_recv, which
--              nothing reads
--   held       receiving, and held: the validation of a read of every shard
--              that covers one of its rows fails (the row may already be gone
--              from the sender, and is not here yet)
-- (TarnCommit: place, Fenced, HoldOK, MoveFence, MoveDrained, MoveSendFlip,
-- MoveRecvFlip.) Requests name the buckets they were routed by, and a shard
-- refuses ('moved') one it does not own; the SQL server loads the map again
-- and routes the request anew. A read of every shard outside a transaction
-- names instead the epoch of the shard in its server's map (`_tarn_meta`
-- 'buckets'.epoch, which every send and receive bumps), and is refused when
-- it changed: its reads of different shards could otherwise straddle a move.
-- A shard without a map (made by an earlier version, before an SQL server
-- made the map) refuses nothing.

-- The stored state, read with the given isolation: {state, peer, move,
-- staged (held buckets' rows kept aside), count, epoch}.
function BK.read_view(isolation)
    local v = {state = {}, peer = {}, move = {}, staged = {}}
    box.begin({txn_isolation = isolation})
    for _, t in box.space._tarn_buckets:pairs() do
        v.state[t.bucket], v.peer[t.bucket], v.move[t.bucket] = t.state, t.peer, t.move

    end
    local m = box.space._tarn_meta:get{'buckets'}
    box.commit()
    v.count = m ~= nil and m.value.count or 0
    v.epoch = m ~= nil and m.value.epoch or 0
    return v
end

-- How much of a bucket a state serves (a bucket in no state here: 2).
BK.SERVES = {active = 4, sending = 4, fenced = 3, receiving = 2, sent = 2, aborting = 2, held = 1, installing = 1, reclaiming = 1}
function BK.is_held(s) return s == 'held' or s == 'installing' or s == 'reclaiming' end
function BK.is_partial(s) return s == 'installing' or s == 'reclaiming' end

-- Rebuild the state in memory from the stored one. A step stores its
-- state in a commit and applies it in memory once the commit is done
-- (BK.set, or BK.applied after a step's last batch), so while the commit
-- waits for the WAL or the quorum, the stored state is ahead of the one in
-- memory: a send's 'reclaiming' or 'sent' serves less than the state
-- before it, and a receive's 'active' must not serve before its rows are
-- seen. So the rebuild reads the state as confirmed and with the commits
-- in progress (read-committed), and takes for each bucket the one that
-- serves less, the newer epoch, and for a held bucket the rows kept aside
-- in either. (Either view alone would undo a send in progress, or serve a
-- bucket whose rows are not seen yet.) A step whose commit then fails
-- makes the state stale again (BK.commit).
function BK.rebuild()
    local a, c = BK.read_view('read-confirmed'), BK.read_view('read-committed')
    local function serves(v, b) return BK.SERVES[v.state[b]] or 2 end
    local st, peer, mv, held, seen = {}, {}, {}, {}, {}
    for _, v in ipairs({a, c}) do
        for b in pairs(v.state) do
            if not seen[b] then
                seen[b] = true
                local from = serves(c, b) <= serves(a, b) and c or a
                st[b], peer[b], mv[b] = from.state[b], from.peer[b], from.move[b]
            end
        end
    end
    local old_partial = BK.partial
    BK.held, BK.partial = 0, 0
    for b, state in pairs(st) do
        if BK.is_held(state) then held[b] = true; BK.held = BK.held + 1 end
        if BK.is_partial(state) then BK.partial = BK.partial + 1 end
    end
    BK.state, BK.peer, BK.move, BK.staged = st, peer, mv, held
    if BK.partial > 0 or old_partial > 0 then BK.physical_gen = BK.physical_gen + 1 end
    BK.count = math.max(a.count, c.count)
    BK.epoch = math.max(a.epoch, c.epoch)
    BK.load_members()
    BK.stale = false
    BK.ver = BK.ver + 1
    BK.ns_serves_all()
    BK.ns_sync()
end

-- Membership (issue #25): the shards of the cluster, kept on every shard
-- ('members' in _tarn_meta: {ver, shards = {{id, replicas, state}, ...}},
-- state 'active' or 'removed'), written on every shard by the SQL server
-- that adds or removes one (as a job). Its version only rises. A
-- transaction that read every shard it knows names the version it was
-- routed with in its commit requests (mver), as does a read of every shard
-- in its route; a shard with a newer version refuses them: they may have
-- missed a shard that joined since (TarnCommit: MemberOK, docs/design.md
-- §2.13). A shard without a membership record has version 0: the shards of
-- the SQL servers' configuration.
BK.members, BK.mver = {ver = 0, shards = {}}, 0
function BK.load_members()
    local old = BK.mver
    local m = box.space._tarn_meta:get{'members'}
    BK.members = m ~= nil and m.value or {ver = 0, shards = {}}
    BK.mver = BK.members.ver or 0
    if old ~= BK.mver and M.clock then M.clock.invalidate('storage membership changed') end
    BK.ns_sync()
end

-- The status refusing a request routed with membership version `mv`, or
-- nil.
function BK.member_refused(mv)
    if type(mv) ~= 'number' or mv >= BK.mver then return nil end
    M.stats.moved = M.stats.moved + 1
    return {'moved', 1213, string.format("the cluster's shards changed (version %d; the request's %d)",
                                         BK.mver, mv), box.NULL}
end

-- The state of shard `id` in this shard's membership: 'active', 'draining'
-- (it is leaving: its buckets move away) or 'removed'; nil when the
-- membership does not name it (version 0: the configuration's shards).
function BK.member_state(id)
    for _, m in ipairs(BK.members.shards or {}) do
        if m.id == id then return m.state or 'active' end
    end
    return nil
end

-- Recovery needs both the decision writer and every participant, including
-- a missing participant it must fence. A shard leaves only after all shards
-- acknowledge draining, reject new promises depending on it, and count no
-- remaining in-flight, PREPARED or STAGING dependency (tarn_shard_records).
-- Cover the whole promise commit wait: its durable row may not be visible
-- yet when the membership job asks whether the departing shard is needed.
BK.prep = {}
function BK.dependencies(parts, dshard)
    local deps = {[M.cfg.shard_id] = true}
    if type(dshard) == 'number' then deps[dshard] = true end
    if type(parts) == 'table' then
        for _, id in ipairs(parts) do if type(id) == 'number' then deps[id] = true end end
    end
    return deps
end
function BK.prep_enter(parts, dshard)
    local deps = BK.dependencies(parts, dshard)
    for id in pairs(deps) do BK.prep[id] = (BK.prep[id] or 0) + 1 end
    return deps
end
function BK.prep_leave(deps)
    for id in pairs(deps) do
        local n = BK.prep[id] - 1
        BK.prep[id] = n > 0 and n or nil
    end
end
function BK.depends_on(parts, dshard, id)
    if id == M.cfg.shard_id or id == dshard then return true end
    if type(parts) == 'table' then for _, p in ipairs(parts) do if p == id then return true end end end
    return false
end
function BK.inactive_dependency(deps, members)
    for _, m in ipairs(members and members.shards or {}) do
        if deps[m.id] and (m.state or 'active') ~= 'active' then return m.id end
    end
end
function BK.promise_dependency(parts, dshard)
    -- This read belongs to the promise's own transaction. It tracks a
    -- concurrent membership publication until MVCC validates the commit;
    -- the in-flight counter then covers the WAL/quorum wait. Also inspect
    -- the current cache, since a borrowed stream can have an older view.
    local row = box.space._tarn_meta:get{'members'}
    local deps = BK.dependencies(parts, dshard)
    return BK.inactive_dependency(deps, BK.members)
        or BK.inactive_dependency(deps, row ~= nil and row.value or nil)
end

-- Changes of the state in memory (states, epoch): tarn_buckets builds its
-- report once per change.
BK.ver = 0

-- Like lk_fresh: in a separate fiber, so that a caller inside a transaction
-- gets no read trackers on _tarn_buckets.
function BK.fresh()
    if not BK.stale then return end
    local f = fiber.new(BK.rebuild)
    f:set_joinable(true)
    local ok, err = f:join()
    if not ok then error(err) end
end

-- The writes to rows of the buckets being sent (BK.track[b] = {keys =
-- {[id] = true}, list = {{space_id, pk}, ...}}) are noted in memory only: a
-- leader change loses them, and the new generation tells the move to copy
-- the bucket again.
BK.gen = uuid.str()
function BK.reset()   -- (an election or read-only change)
    BK.stale = true
    BK.ns_sync()
    local st = tostring(box.info.election.term) .. '/' .. tostring(box.info.ro)
    if st == BK.lead then return end
    BK.lead = st
    BK.track, BK.track_n, BK.gen = {}, 0, uuid.str()
end

-- Whether this shard refuses bucket b: it does not own it, or (writes) it
-- takes no writes for it (fenced).
function BK.bad(b, writes)
    local s = BK.state[b]
    return not (s == 'active' or s == 'sending' or (s == 'fenced' and not writes))
end

-- The first bucket of the list that this shard refuses, or nil.
function BK.refused(buckets, writes)
    if BK.count == 0 or type(buckets) ~= 'table' then return nil end
    for _, b in pairs(buckets) do
        if type(b) == 'number' and BK.bad(b, writes) then return b end
    end
    return nil
end

-- The first bucket that the reads of a read set were routed by (point
-- reads: {space_id, index_id, key, bucket}; ranges: {space_id, index_id,
-- lo, hi, lo_incl, hi_incl, bucket}) that this shard refuses, or nil.
function BK.reads_refused(rpoints, rranges, writes)
    if BK.count == 0 then return nil end
    for _, r in ipairs(rpoints or {}) do
        if type(r[4]) == 'number' and BK.bad(r[4], writes) then return r[4] end
    end
    for _, r in ipairs(rranges or {}) do
        if type(r[7]) == 'number' and BK.bad(r[7], writes) then return r[7] end
    end
    return nil
end

-- The status refusing a request for bucket b.
function BK.moved(b)
    M.stats.moved = M.stats.moved + 1
    local s, peer = BK.state[b], BK.peer[b]
    local msg
    if s == 'fenced' then
        msg = string.format('bucket %d is moving to shard %s; try again', b, tostring(peer))
    elseif s == 'sent' then
        msg = string.format('bucket %d moved to shard %s', b, tostring(peer))
    else
        msg = string.format('bucket %d is not on shard %d', b, M.cfg.shard_id)
    end
    return {'moved', 1213, msg, peer or box.NULL}
end

-- route: the bucket a read was routed by, or a list of them, or {e =
-- epoch} for a read of every shard outside a transaction. The status that
-- refuses it, or nil.
function BK.check_read(route)
    BK.fresh()
    return BK.check_now(route)
end

-- BK.check_read without reading the map again (does not yield).
function BK.check_now(route)
    if not M.fresh.move_safe() then
        return {'moved', 1213, 'Read snapshot crossed bounded physical movement', box.NULL}
    end
    if BK.partial > 0 and (route == nil or route == box.NULL or
       (type(route) == 'table' and (route.e ~= nil or route.m ~= nil or #route == 0))) then
        return {'moved', 1213, 'Unscoped read refused during bounded physical movement', box.NULL}
    end
    if route == nil or route == box.NULL then return nil end
    if type(route) == 'table' and route.m ~= nil then
        local r = BK.member_refused(route.m)
        if r then return r end
    end
    if BK.count == 0 then return nil end
    if type(route) == 'number' then
        return BK.bad(route, false) and BK.moved(route) or nil
    end
    if route.e ~= nil then
        if route.e == BK.epoch then return nil end
        M.stats.moved = M.stats.moved + 1
        return {'moved', 1213, string.format('the buckets of shard %d changed', M.cfg.shard_id), box.NULL}
    end
    local b = BK.refused(route, false)
    return b and BK.moved(b) or nil
end

-- A read checks its route before it reads (to fail fast) and again after,
-- with no yield in between: a read that waited -- for a prepared
-- transaction's lock, or for vinyl -- may have read after a move sent a
-- bucket away or brought one in. (A move applies 'reclaiming' or
-- 'installing', with a new epoch, before it deletes or inserts the first
-- row.) fn's argument `i` is the route; a reply that is not 'ok' is
-- returned as it is.
function BK.recheck(fn, i)
    return function(...)
        local physical_gen = BK.physical_gen
        local r = fn(...)
        local route = select(i, ...)
        if type(r) == 'table' and r[1] == 'ok' then
            if physical_gen ~= BK.physical_gen then
                return {'moved', 1213, 'Read crossed bounded physical movement', box.NULL}
            end
            if BK.stale then   -- (a leader change: the map is read again on the next request)
                M.stats.moved = M.stats.moved + 1
                return {'moved', 1213, 'shard leadership changed during the read', box.NULL}
            end
            local mv = BK.check_now(route)
            if mv then return mv end
            BK.count_reads(route)
        end
        return r
    end
end

-- Load (issue #25): the requests of each bucket, for the rebalancer
-- (tarn_bucket_stats): the reads routed by the bucket, and the rows written
-- to it and their bytes, counted in memory over windows of cfg.load_window
-- seconds, the current one and the one before. A read of several buckets
-- counts once for each. (Cheap: a read's own cost is about 2 us; the bytes
-- it returns would cost half as much again to count, and fiber.clock(),
-- the event loop's, a tenth of clock.monotonic().) A window is three FFI
-- arrays by bucket -- r: reads, w: rows written, b: their bytes -- where
-- the native procedures count their reads too (see "Native procedures"),
-- and which the GC does not traverse.
BK.load = {t0 = 0, n = 0, prev_secs = 0, cur = nil, prev = nil}
function BK.load_rotate()
    local L, t, w, n = BK.load, fiber.clock(), M.cfg.load_window, BK.count
    if L.n ~= n or t - L.t0 >= w then
        if L.n ~= n then   -- (a map of another count: nothing counted for it)
            L.prev, L.prev_secs = nil, 0
        elseif t - L.t0 < 2 * w then
            L.prev, L.prev_secs = L.cur, t - L.t0
        else
            L.prev, L.prev_secs = nil, 0
        end
        if n > 0 then
            L.cur = {r = ffi.new('uint32_t[?]', n + 1), w = ffi.new('uint32_t[?]', n + 1),
                     b = ffi.new('double[?]', n + 1)}
        else
            L.cur = nil
        end
        L.n, L.t0 = n, t
        BK.ns_window()
    end
    -- (the native procedures count reads in the window until it ends, then
    -- hand them to the Lua ones, whose count starts the next window)
    if BK.ns ~= nil then BK.ns.load_until = L.t0 + w end
end
-- The current window's arrays, where the native procedures count.
function BK.ns_window()
    local ns, c = BK.ns, BK.load.cur
    if ns == nil then return end
    ns.reads = c ~= nil and c.r or nil
    ns.writes = c ~= nil and c.w or nil
    ns.wbytes = c ~= nil and c.b or nil
end
function BK.load_add(b, reads, writes, bytes)
    local c = BK.load.cur
    if c ~= nil and type(b) == 'number' and b >= 1 and b <= BK.load.n then
        c.r[b], c.w[b], c.b[b] = c.r[b] + reads, c.w[b] + writes, c.b[b] + bytes
    end
end
function BK.count_reads(route)
    if type(route) == 'number' then
        BK.load_rotate()
        BK.load_add(route, 1, 0, 0)
    elseif type(route) == 'table' and route[1] ~= nil then
        BK.load_rotate()
        for _, b in ipairs(route) do BK.load_add(b, 1, 0, 0) end
    end
end

-- Native procedures (issue #28) -------------------------------------------
-- A C module (crates/tarn-storage; cfg.native: its .so) serves the most
-- frequent requests without running Lua, which costs a shard's
-- transaction thread more than their storage work: tarn_storage.ts_select
-- serves the autocommit reads of memtx tables that tarn_select serves with
-- nothing to check or wait for (crates/tarn-storage/src/select.rs). It
-- decides from the state below (struct tarn_ns, crates/tarn-storage/src/
-- state.rs), which this module keeps current: BK.ns_sync() after every
-- change of what it holds. A request it cannot decide as the Lua procedure
-- would, it hands to it: its reply ["lua"] makes the SQL server call the
-- Lua procedure. Native reads establish their yielding freshness barrier
-- before borrowing this state, then reacquire and check it without yielding.
ffi.cdef[[
struct tarn_ns {
    uint32_t layout;
    uint8_t ready, bk_stale, lk_stale, fence_stale;
    uint32_t count, ddl_n, page_rows, scan_chunk;
    uint64_t page_bytes, epoch, mver;
    double load_until;
    uint8_t *serves;
    uint32_t *reads;
    uint32_t *space_locks;
    uint64_t served, to_lua;
    uint32_t pl_n, hooks;
    uint64_t commit_seq, oldest_inflight;
    uint32_t *writes;
    double *wbytes;
    uint64_t *fences;
    uint64_t w_served, w_to_lua;
    uint32_t *pl_spaces;
    uint32_t held, scratch;
    uint64_t c_served, c_to_lua;
    uint64_t term_txn;
    uint8_t capture_stale;
    uint8_t *write_excluded;
    uint64_t ddl_txn;
    uint64_t v_served, v_to_lua;
    void (*lk_point)(uint32_t, uint32_t, const char *, size_t, uint8_t, uint8_t);
    void (*lk_range)(uint32_t, uint32_t, const char *, size_t, const char *, size_t, int32_t);
    void (*pl_key)(uint32_t, uint32_t, const char *, size_t, int32_t);
    void (*locks_clear)(uint8_t);
    void (*locks_key)(uint32_t, uint32_t, const char *, size_t, uint32_t *);
    void (*locks_index)(uint32_t, uint32_t, uint32_t *);
    void (*locks_sizes)(uint32_t *);
    void (*locks_range)(uint32_t, uint32_t, const char *, size_t, const char *, size_t, uint32_t *);
    size_t (*fallbacks)(char *, size_t);
    uint8_t fresh_mode, fresh_clock_ok, fresh_reserved[6];
    double read_timeout;
    uint64_t clock_mono, clock_wall, clock_max_gap, clock_max_drift;
    uint64_t fresh_guard_reserved[4];
};
]]
BK.NS_LAYOUT = 14
M.NS_LAYOUT = BK.NS_LAYOUT   -- (tests: the layout this module declares)
BK.NS_SPACES = 65536
BK.ns = nil         -- the state (struct tarn_ns *), once the module is loaded
BK.ns_serves = nil  -- its `serves` array, kept alive here
-- The locks of prepared transactions by space (BK.NS_SPACES slots, a space
-- in slot id % BK.NS_SPACES: spaces that share a slot add up, so a count is
-- never below its space's): a read of a space without any is not checked
-- against them, as tarn_select would find none of them on what it read.
BK.ns_space_locks = nil

-- Count d more locks on space sid (nil: forget every count, as the lock
-- index is made again).
function BK.ns_lock(sid, d)
    local a = BK.ns_space_locks
    if a == nil then return end
    if sid == nil then
        ffi.fill(a, ffi.sizeof('uint32_t') * BK.NS_SPACES)
        return
    end
    if type(sid) ~= 'number' then return end   -- (not a space: no lock of one)
    local k = sid % BK.NS_SPACES
    a[k] = a[k] + d
end

-- The definition fences by slot (BK.NS_SPACES slots, a space in slot id %
-- BK.NS_SPACES): the highest FENCE of the spaces of each slot, as of space
-- sid's change (nil: of every change, as FENCE is read again). A write with
-- an older definition than its slot's goes to the Lua procedure, which
-- refuses it (1412) unless the fence is another space's.
BK.ns_fences = nil
function BK.ns_fence(sid)
    local a = BK.ns_fences
    if a == nil then return end
    local spaces = BK.NS_SPACES
    -- (A table with a building global index: the highest fence there is, so
    -- that the native procedures hand its writes to stale_definition.)
    local function fence_of(s, v)
        if M.uix_building[s] then return 0xffffffffffffffffULL end
        return v
    end
    if sid == nil then
        ffi.fill(a, ffi.sizeof('uint64_t') * spaces)
        for s, v in pairs(FENCE) do
            local k = s % spaces
            if box.space[s] ~= nil and fence_of(s, v) > a[k] then a[k] = fence_of(s, v) end
        end
        return
    end
    local k, m = sid % spaces, 0
    for s, v in pairs(FENCE) do
        if box.space[s] ~= nil and s % spaces == k and fence_of(s, v) > m then m = fence_of(s, v) end
    end
    a[k] = m
end

-- PL_N, after each change.
-- The row locks: their number, and by space (BK.NS_SPACES slots, as for
-- the locks of prepared transactions): d more held on space sid, or (sid
-- nil) none.
function BK.ns_pl(sid, d)
    local ns = BK.ns
    if ns == nil then return end
    ns.pl_n = PL_N
    local a = BK.ns_pl_spaces
    if sid == nil then
        ffi.fill(a, ffi.sizeof('uint32_t') * BK.NS_SPACES)
    else
        local k = sid % BK.NS_SPACES
        a[k] = a[k] + d
    end
end

-- The native module's copy of the lock index (crates/tarn-storage/src/
-- locks.rs), which its procedures check the keys they read and write
-- against: each change of LK, RL and PL is made to it in the same step (no
-- yield between them), through the functions of the state -- the point
-- locks on each key by mode (BK.NS_MODE), the range locks of each index by
-- their bounds, the transactions with a row lock on each key. A lock of
-- what is not a space or an index (not a number of 32 bits), or of a key
-- that is not a string, is not copied: no native check is of one. (A bound
-- is copied as msgpack.encode writes it, nil for none: the native checks
-- compare keys with it, and take any key to be in a range whose bound is
-- not a key of its index.)
BK.NS_MODE = {R = 1, W = 2}
function BK.ns_ids(sid, iid)
    return type(sid) == 'number' and type(iid) == 'number' and sid >= 0 and iid >= 0
        and sid < 4294967296 and iid < 4294967296 and sid % 1 == 0 and iid % 1 == 0
end
-- A transaction's point lock on (sid, iid, kb) went from mode `from` to
-- mode `to` (nil: none).
function BK.ns_point(sid, iid, kb, from, to)
    local ns = BK.ns
    if ns == nil or from == to or type(kb) ~= 'string' or not BK.ns_ids(sid, iid) then return end
    ns.lk_point(sid, iid, kb, #kb, BK.NS_MODE[from] or 0, BK.NS_MODE[to] or 0)
end
-- A bound of a range lock as the copy has it: the bytes of msgpack.encode,
-- or nil for none.
function BK.ns_bound(b)
    if b == nil or b == box.NULL then return nil end
    return msgpack.encode(b)
end
-- d more range locks on index iid of space sid, from lo to hi.
function BK.ns_range(sid, iid, lo, hi, d)
    local ns = BK.ns
    if ns == nil or not BK.ns_ids(sid, iid) then return end
    local l, h = BK.ns_bound(lo), BK.ns_bound(hi)
    ns.lk_range(sid, iid, l, l and #l or 0, h, h and #h or 0, d)
end
-- d more transactions hold a row lock on (sid, iid, kb).
function BK.ns_row(sid, iid, kb, d)
    local ns = BK.ns
    if ns == nil or type(kb) ~= 'string' or not BK.ns_ids(sid, iid) then return end
    ns.pl_key(sid, iid, kb, #kb, d)
end
-- None of the point and range locks (which & 1: the index is made again) or
-- of the row locks (& 2).
function BK.ns_clear(which)
    local ns = BK.ns
    if ns ~= nil then ns.locks_clear(which) end
end
-- The row locks held now, into the copy (as the module is loaded: the point
-- and range locks are copied as the index is made again, lk_reload).
function BK.ns_rows_held()
    BK.ns_clear(2)
    for sid, s in pairs(PL) do
        for iid, i in pairs(s) do
            for kb, e in pairs(i) do
                for _ in pairs(e.holders) do BK.ns_row(sid, iid, kb, 1) end
            end
        end
    end
end

-- Why the native procedures handed requests to the Lua ones, for
-- tarn_info(): {read = {reason = count, ...}, write = ..., commit = ...,
-- validate = ...}, the reasons with a count above zero (their names in
-- crates/tarn-storage/src/fallback.rs).
function BK.ns_fallbacks()
    local ns = BK.ns
    if ns == nil then return {} end
    local buf = BK.ns_fb or ffi.new('char[4096]')
    BK.ns_fb = buf
    local n = tonumber(ns.fallbacks(buf, 4096))
    if n == 0 then return {} end
    local counts = msgpack.decode(ffi.string(buf, n))
    return counts
end

-- Tests (cfg.check_locks): the copy holds what the index holds. After a
-- change of one key's locks, that key's counts (BK.ns_check_key; of the
-- range locks of one space, BK.ns_check_ranges); after a change of a
-- transaction's locks (lk_release, pl_release_all) or of all of them
-- (lk_reload), all of it (BK.ns_check_locks: what each key, index and space
-- has, and how many of them the copy has). A difference is counted
-- (stats.lock_copy_errors) and logged ("lock copy differs"), without failing
-- the step that made it.
function BK.ns_check_differs(what, bad)
    if #bad == 0 then return end
    M.stats.lock_copy_errors = M.stats.lock_copy_errors + 1
    log.error('tarn: lock copy differs from the lock index after %s: %s', what, table.concat(bad, '; '))
end
function BK.ns_hex(b) return (b:gsub('.', function(c) return string.format('%02x', c:byte()) end)) end
-- (the R and W locks on (sid, iid, kb), and its row locks, by the index)
function BK.ns_key_counts(sid, iid, kb)
    local r, w, n = 0, 0, 0
    local e = LK[sid] and LK[sid][iid] and LK[sid][iid][kb]
    for _, m in pairs(e or {}) do
        if m == 'W' then w = w + 1 else r = r + 1 end
    end
    local p = PL[sid] and PL[sid][iid] and PL[sid][iid][kb]
    for _ in pairs(p and p.holders or {}) do n = n + 1 end
    return r, w, n
end
function BK.ns_check_key(what, sid, iid, kb)
    local ns = BK.ns
    if ns == nil or not M.cfg.check_locks or type(kb) ~= 'string' or not BK.ns_ids(sid, iid) then return end
    local q = BK.ns_q or ffi.new('uint32_t[8]')
    BK.ns_q = q
    local r, w, n = BK.ns_key_counts(sid, iid, kb)
    ns.locks_key(sid, iid, kb, #kb, q)
    if q[0] ~= r or q[1] ~= w or q[2] ~= n then
        BK.ns_check_differs(what, {string.format('%d/%d/%s: R %d W %d rows %d, copied R %d W %d rows %d', sid, iid,
                                                 BK.ns_hex(kb), r, w, n, q[0], q[1], q[2])})
    end
end
-- (the range locks on space sid, by the index)
function BK.ns_space_ranges(sid)
    local n = 0
    for _, i in pairs(RL[sid] or {}) do
        for _, ranges in pairs(i) do n = n + #ranges end
    end
    return n
end
-- (the range locks of index iid of space sid, by their encoded bounds:
-- {[lo .. '\0' .. hi] = {lo, hi, n}}, and how many bounds)
function BK.ns_index_ranges(sid, iid)
    local out, n = {}, 0
    for _, ranges in pairs(RL[sid] and RL[sid][iid] or {}) do
        for _, r in ipairs(ranges) do
            local l, h = BK.ns_bound(r[1]), BK.ns_bound(r[2])
            local id = (l and 'l' .. l or '-') .. '\0' .. (h and 'h' .. h or '-')
            local e = out[id]
            if e == nil then
                e = {l, h, 0}
                out[id] = e
                n = n + 1
            end
            e[3] = e[3] + 1
        end
    end
    return out, n
end
-- (a difference between the range locks of an index and the copy's, if any)
function BK.ns_ranges_differ(sid, iid, q)
    local ns = BK.ns
    local bounds, n = BK.ns_index_ranges(sid, iid)
    for _, e in pairs(bounds) do
        local l, h = e[1], e[2]
        ns.locks_range(sid, iid, l, l and #l or 0, h, h and #h or 0, q)
        if q[0] ~= e[3] then
            return string.format('%d/%d: %d ranges [%s, %s], copied %d', sid, iid, e[3], l and BK.ns_hex(l) or '-',
                                 h and BK.ns_hex(h) or '-', q[0])
        end
    end
    ns.locks_index(sid, iid, q)
    if q[3] ~= n then return string.format('%d/%d: range bounds %d, copied %d', sid, iid, n, q[3]) end
    return nil
end
function BK.ns_check_ranges(what, sid, iid)
    local ns = BK.ns
    if ns == nil or not M.cfg.check_locks or not BK.ns_ids(sid, iid) then return end
    local q = BK.ns_q or ffi.new('uint32_t[8]')
    BK.ns_q = q
    local n = BK.ns_space_ranges(sid)
    ns.locks_index(sid, iid, q)
    if q[1] ~= n then BK.ns_check_differs(what, {string.format('%d: ranges %d, copied %d', sid, n, q[1])}) end
    local d = BK.ns_ranges_differ(sid, iid, q)
    if d then BK.ns_check_differs(what, {d}) end
end
function BK.ns_check_locks(what)
    local ns = BK.ns
    if ns == nil or not M.cfg.check_locks then return end
    local q = BK.ns_q or ffi.new('uint32_t[8]')
    BK.ns_q = q
    local bad = {}
    local function differs(fmt, ...)
        if #bad < 5 then bad[#bad + 1] = string.format(fmt, ...) end
    end
    local keys, rows, windexes, rspaces, rindexes = 0, 0, 0, 0, 0
    -- (each key with point or row locks, once)
    local function key(sid, iid, kb, seen)
        local id = sid .. '\0' .. iid .. '\0' .. kb
        if seen[id] then return end
        seen[id] = true
        local r, w, n = BK.ns_key_counts(sid, iid, kb)
        if r + w > 0 then keys = keys + 1 end
        if n > 0 then rows = rows + 1 end
        ns.locks_key(sid, iid, kb, #kb, q)
        if q[0] ~= r or q[1] ~= w or q[2] ~= n then
            differs('%d/%d/%s: R %d W %d rows %d, copied R %d W %d rows %d', sid, iid, BK.ns_hex(kb), r, w, n,
                    q[0], q[1], q[2])
        end
    end
    local seen = {}
    for sid, s in pairs(LK) do
        for iid, i in pairs(s) do
            if BK.ns_ids(sid, iid) then
                local wn, wkeys = 0, 0
                for kb, e in pairs(i) do
                    if type(kb) == 'string' then
                        key(sid, iid, kb, seen)
                        local w = 0
                        for _, m in pairs(e) do
                            if m == 'W' then w = w + 1 end
                        end
                        wn = wn + w
                        if w > 0 then wkeys = wkeys + 1 end
                    end
                end
                if wn > 0 then windexes = windexes + 1 end
                ns.locks_index(sid, iid, q)
                if q[0] ~= wn or q[2] ~= wkeys then
                    differs('%d/%d: W %d on %d keys, copied %d on %d', sid, iid, wn, wkeys, q[0], q[2])
                end
            end
        end
    end
    for sid, s in pairs(PL) do
        for iid, i in pairs(s) do
            if BK.ns_ids(sid, iid) then
                for kb in pairs(i) do
                    if type(kb) == 'string' then key(sid, iid, kb, seen) end
                end
            end
        end
    end
    for sid, s in pairs(RL) do
        if BK.ns_ids(sid, 0) then
            local n = BK.ns_space_ranges(sid)
            if n > 0 then rspaces = rspaces + 1 end
            ns.locks_index(sid, 0, q)
            if q[1] ~= n then differs('%d: ranges %d, copied %d', sid, n, q[1]) end
            for iid in pairs(s) do
                if BK.ns_ids(sid, iid) then
                    local _, b = BK.ns_index_ranges(sid, iid)
                    if b > 0 then rindexes = rindexes + 1 end
                    local d = BK.ns_ranges_differ(sid, iid, q)
                    if d then differs('%s', d) end
                end
            end
        end
    end
    ns.locks_sizes(q)
    if q[0] ~= keys or q[1] ~= rows or q[2] ~= windexes or q[3] ~= rspaces or q[4] ~= windexes
            or q[5] ~= rindexes then
        differs('keys %d, row-locked keys %d, W-locked indexes %d, range-locked spaces %d and indexes %d; copied '
                .. '%d, %d, %d, %d, %d and %d', keys, rows, windexes, rspaces, rindexes, q[0], q[1], q[2], q[3],
                q[4], q[5])
    end
    BK.ns_check_differs(what, bad)
end

function BK.ns_sync()
    local ns = BK.ns
    if ns == nil then return end
    ns.bk_stale = BK.stale and 1 or 0
    ns.lk_stale = LK_STALE and 1 or 0
    ns.fence_stale = FENCE_STALE and 1 or 0
    ns.ddl_n = DDL_N
    ns.epoch, ns.mver = BK.epoch, BK.mver
    ns.page_rows, ns.page_bytes = M.cfg.scan_page_rows, M.cfg.scan_page_bytes
    ns.scan_chunk = BK.scan_chunk
    local supported, mode = pcall(M.fresh.controls)
    ns.fresh_mode = supported and mode or 3
    local healthy, mono, wall, gap, drift = M.fresh.native_state()
    ns.fresh_clock_ok = healthy and 1 or 0
    ns.clock_mono, ns.clock_wall = mono, wall
    ns.clock_max_gap, ns.clock_max_drift = gap, drift
    ns.read_timeout = M.cfg.read_freshness_timeout
    -- ABI14 no longer stores LuaJIT FFI callback pointers. Native guards
    -- enter the strongly rooted M.fresh functions through the public C API.
    for i = 0, 3 do ns.fresh_guard_reserved[i] = 0 end
    ns.load_until = BK.load.t0 + M.cfg.load_window
    ns.pl_n = PL_N
    ns.held = BK.held
    BK.ns_hooks()
    ns.term_txn, ns.ddl_txn = TERM_TXN, BK.ddl_last or 0
    local sc = box.space._tarn_scratch
    ns.scratch = sc ~= nil and sc.id or 0
    if ns.count ~= BK.count then BK.ns_serves_all() end
end

-- (tests: after changing cfg.scan_page_rows or scan_page_bytes)
function M.ns_sync() BK.ns_sync() end
-- An unknown capture registry excludes every native write. Slots
-- collide conservatively; a false positive only hands a write back to Lua.
BK.lazy_stale, BK.lazy_excluded, BK.ns_write_excluded = true, {}, nil
BK.engine_stale, BK.engine_excluded = true, {}
function BK.ns_capture_sync()
    if BK.lazy_stale or BK.engine_stale then
        if BK.ns ~= nil then BK.ns.capture_stale = 1 end
        return
    end
    local a = ffi.new('uint8_t[?]', BK.NS_SPACES)
    for sid in pairs(BK.lazy_excluded) do a[sid % BK.NS_SPACES] = 1 end
    for sid in pairs(BK.engine_excluded) do a[sid % BK.NS_SPACES] = 1 end
    BK.ns_write_excluded = a
    if BK.ns ~= nil then
        BK.ns.write_excluded = a
        BK.ns.capture_stale = 0
    end
end
function BK.ns_lazy(excluded, stale)
    BK.lazy_stale = stale == true
    if not stale then BK.lazy_excluded = excluded end
    BK.ns_capture_sync()
end
function BK.ns_engine(excluded, stale)
    BK.engine_stale = stale == true
    if not stale then BK.engine_excluded = excluded end
    BK.ns_capture_sync()
end
-- (tests: a native commit in flight, or none)
function M.ns_inflight(on)
    local ns = BK.ns
    if ns == nil then return end
    if on then
        ns.commit_seq = ns.commit_seq + 1
        ns.oldest_inflight = ns.commit_seq
    else
        ns.oldest_inflight = ffi.cast('uint64_t', -1)
    end
end

-- `serves` from the bucket states (BK.bad): 2 for an active bucket, whose
-- reads and writes the native procedures serve, 1 for one being sent or
-- fenced, whose reads they serve (a write to a bucket being sent is noted
-- for its move: BK.note), 0 for the others.
function BK.ns_serving(st)
    if st == 'active' then return 2 end
    return (st == 'sending' or st == 'fenced') and 1 or 0
end

function BK.ns_serves_all()
    local ns = BK.ns
    if ns == nil then return end
    local n = BK.count
    local a = n > 0 and ffi.new('uint8_t[?]', n + 1) or nil
    for b = 1, n do a[b] = BK.ns_serving(BK.state[b]) end
    -- (the new array and its count change together: nothing runs between)
    ns.serves, ns.count, BK.ns_serves = a, n, a
    BK.load_rotate()
end

function BK.ns_serve(b)
    local a = BK.ns_serves
    if a ~= nil and b >= 1 and b <= BK.ns.count then a[b] = BK.ns_serving(BK.state[b]) end
    BK.ns_sync()
end

-- Load the module and give it the state: on the leader (on a replica,
-- requests that need it are refused by the Lua procedures anyway). Its
-- functions are made by setup_schema; without the module (cfg.native
-- false, or its file missing) the SQL servers call the Lua procedures.
function BK.ns_init()
    if BK.ns ~= nil or not M.cfg.native then return end
    if M.lazy then M.lazy.fresh() end
    local f = box.func['tarn_storage.ts_state']
    if f == nil then return end
    local ok, addr = pcall(f.call, f, {BK.NS_LAYOUT})
    if not ok then
        BK.ns_status = 'load_failed'
        log.warn('tarn: native procedures not loaded (%s): the Lua ones serve every request', tostring(addr))
        M.cfg.native = false
        return
    end
    local ns = ffi.cast('struct tarn_ns *', addr)
    if ns.layout ~= BK.NS_LAYOUT then
        BK.ns_status = 'abi_mismatch'
        log.warn('tarn: native procedures of state layout %d, %d expected: not used', ns.layout, BK.NS_LAYOUT)
        M.cfg.native = false
        return
    end
    -- (the counts of the lock index as it is: it is made again before its
    -- next use, as lk_stale says until then)
    BK.ns_space_locks = ffi.new('uint32_t[?]', BK.NS_SPACES)
    ns.space_locks = BK.ns_space_locks
    LK_STALE = true
    -- (the fences as FENCE has them, which fence_stale says when stale)
    BK.ns_fences = ffi.new('uint64_t[?]', BK.NS_SPACES)
    ns.fences = BK.ns_fences
    BK.ns_pl_spaces = ffi.new('uint32_t[?]', BK.NS_SPACES)
    ns.pl_spaces = BK.ns_pl_spaces
    BK.ns = ns
    BK.ns_pl_held()
    BK.ns_rows_held()
    BK.ns_lazy(BK.lazy_excluded, BK.lazy_stale)
    BK.ns_fence(nil)
    BK.ns_serves_all()
    BK.ns_sync()
    BK.load_rotate()
    BK.ns_window()
    BK.ns_hooks()
    ns.ready = 1
    BK.ns_status = 'ready'
    log.info('tarn: native procedures loaded')
end

-- A coarse predicate hold replaces the unbounded Lua copy of staged rows.
-- Unscoped validations may conservatively conflict even for a disjoint range.
function BK.held_conflict(rpoints, rranges)
    if BK.held == 0 then return nil end
    for b in pairs(BK.staged) do
        for _, r in ipairs(rpoints or {}) do if type(r[4]) ~= 'number' then return b end end
        for _, r in ipairs(rranges or {}) do if type(r[7]) ~= 'number' then return b end end
    end
end

-- The bucket_id field of a data space (nil if it has none).
function BK.field(sp)
    local f = BK.fields[sp.id]
    if f == nil then
        local idx = sp.index.bucket_id
        f = idx ~= nil and idx.parts[1].fieldno or false
        BK.fields[sp.id] = f
    end
    return f or nil
end

-- Note a write of a row of space sp (old -> new) if its bucket is being
-- sent. (A row's old and new version are in one bucket: the primary key
-- determines it.)
function BK.note(sp, old, new)
    if BK.track_n == 0 then return end
    local f = BK.field(sp)
    local t = new or old
    if f == nil or t == nil then return end
    local tr = BK.track[t[f]]
    if tr == nil then return end
    local pk = index_key_def(sp.id, 0):extract_key(t):totable()
    local id = sp.id .. '\0' .. kbin(pk)
    M.move.note(tr, sp.id, pk, id)
end

local function range_locked(txid, sid, iid, key)
    local i = RL[sid] and RL[sid][iid]
    if i == nil then return nil end
    local kd
    for t, ranges in pairs(i) do
        if t ~= txid then
            kd = kd or index_key_def(sid, iid)
            for _, r in ipairs(ranges) do
                if in_range(kd, key, r[1], r[2], r[3], r[4]) then return t end
            end
        end
    end
    return nil
end

-- Conflicts of a write of `space` with primary key `pk`, old tuple `old`
-- (nil if none) and new tuple `new` (nil for delete). Returns holder or nil.
-- Another transaction's row lock on (sid, iid, key), if any.
local function plock_holder(txid, sid, iid, key)
    local i = PL[sid] and PL[sid][iid]
    local e = i and i[kbin(key)]
    if e == nil then return nil end
    for t in pairs(e.holders) do
        if t ~= txid then return t end
    end
    return nil
end

-- A write may not touch a row (or claim a unique value) that another
-- transaction holds a row lock on (TarnCommit: plocks in CommitLocal and
-- Prepare.writesOK).
local function write_plocked(txid, space, pk, new)
    if PL_N == 0 then return nil end
    local h = plock_holder(txid, space.id, 0, pk)
    if h then return h end
    if new ~= nil then
        for id, idx in pairs(space.index) do
            if type(id) == 'number' and id ~= 0 and idx.unique then
                h = plock_holder(txid, space.id, id, index_key_def(space.id, id):extract_key(new):totable())
                if h then return h end
            end
        end
    end
    return nil
end

local function write_conflict(txid, space, pk, old, new)
    local ph = write_plocked(txid, space, pk, new)
    if ph then return ph end
    if NLOCK == 0 then return nil end
    local sid = space.id
    local s = LK[sid]
    local e = s and s[0] and s[0][kbin(pk)]
    if e ~= nil then
        for t in pairs(e) do
            if t ~= txid then return t end
        end
    end
    local h = range_locked(txid, sid, 0, pk)
    if h then return h end
    local keys = secondary_keys(space, old, {})
    local nold = #keys
    secondary_keys(space, new, keys)
    for n, k in ipairs(keys) do
        -- a unique key the new tuple claims (a NULL part claims nothing)
        local any_mode = k[3] and n > nold and not has_null(k[2])
        local ee = s and s[k[1]] and s[k[1]][kbin(k[2])]
        if ee ~= nil then
            for t, m in pairs(ee) do
                if t ~= txid and (any_mode or m == 'R') then return t end
            end
        end
        h = range_locked(txid, sid, k[1], k[2])
        if h then return h end
    end
    return nil
end

-- Reads -----------------------------------------------------------------------
-- A read set from Tarn: points {{space_id, index_id, key}}, ranges
-- {{space_id, index_id, lo, hi, lo_incl, hi_incl}} (nil bound = unbounded).

local function point_w_locked(txid, space_id, index_id, key)
    local i = LK[space_id] and LK[space_id][index_id]
    local e = i and i[kbin(key)]
    if e ~= nil then
        for t, m in pairs(e) do
            if t ~= txid and m == 'W' then return t end
        end
    end
    return nil
end

local function range_w_locked(txid, space_id, index_id, lo, hi, lo_incl, hi_incl)
    local i = LK[space_id] and LK[space_id][index_id]
    if i == nil then return nil end
    local kd
    for kb, e in pairs(i) do
        for t, m in pairs(e) do
            if t ~= txid and m == 'W' then
                kd = kd or index_key_def(space_id, index_id)
                if in_range(kd, msgpack.decode(kb), lo, hi, lo_incl, hi_incl) then return t end
                break   -- other holders of the same key are equally out of range
            end
        end
    end
    return nil
end

-- TarnCommit NoWLocks: no other prepared txn holds a W lock on anything read.
local function reads_w_locked(txid, points, ranges)
    if NLOCK == 0 then return nil end
    for _, r in ipairs(points or {}) do
        local h = point_w_locked(txid, r[1], r[2], r[3])
        if h then return h end
    end
    for _, r in ipairs(ranges or {}) do
        local h = range_w_locked(txid, r[1], r[2], r[3], r[4], r[5], r[6])
        if h then return h end
    end
    return nil
end

-------------------------------------------------------------------------------
-- Errors returned to the Tarn server: {status, code, message}
-------------------------------------------------------------------------------

local OK = 'ok'
local function conflict(msg)
    M.stats.conflicts = M.stats.conflicts + 1
    return {'conflict', 1213, msg}
end
-- ER_READONLY always reaches the Tarn server as an IPROTO error (never as a
-- status table), so that it drops the connection to the stale leader.
local function reraise_readonly(e)
    if type(e) == 'cdata' and e.code == box.error.READONLY then error(e) end
end
-- Indexes that an ALTER TABLE is building, under temporary names (see
-- "Schema changes"): PENDING_NAME[space_id .. '/' .. index_id] = the name
-- they will get, for error messages.
local PENDING_NAME = {}
local TMP_PREFIX = '_tarn_tmp_'

local function pending_label(msg)
    return (msg:gsub('"(' .. TMP_PREFIX .. '(%d+))" in space "([^"]+)"', function(tmp, iid, space)
        local sp = box.space[space]
        local name = sp and PENDING_NAME[sp.id .. '/' .. iid]
        return '"' .. (name or tmp) .. '" in space "' .. space .. '"'
    end))
end

-- Indexes Tarantool's vinyl must not alter in place (issue #305). An alter
-- that needs no rebuild -- an index rename, or a space format that changes
-- the field count every tuple must have (min_field_count), which alters
-- every index of the space -- calls vinyl_index_update_def(). That copies
-- the index definition's cmp_def over the LSM tree's, undoing the
-- unique_part_count that vy_lsm_new() resets for a unique index with a
-- nullable part. From then on, a transaction that deletes a row and inserts
-- another with the same key loses the new row's entry: the two statements
-- compare equal in its write set, and one overwrites the other. So such an
-- index is built under its final name when no index has that name, and
-- otherwise built again under it at APPLY, after the changes that would
-- alter it; BUILD and PREPARE refuse a change that would alter one the
-- table had before (M.alter_refusal).

-- Whether an index of table space `sp` (unique or not, with key parts
-- `parts`) is one that Tarantool may not alter in place.
function M.alter_unsafe(sp, unique, parts)
    if sp.engine ~= 'vinyl' or unique ~= true then return false end
    for _, p in ipairs(type(parts) == 'table' and parts or {}) do
        if type(p) == 'table' and p.is_nullable == true then return true end
    end
    return false
end

-- Tarantool's min_field_count of a space with format `format` and indexes
-- with the key parts in `parts` (a list of part lists, by `fieldno` as an
-- index has them or by number in `field` as a build names them): the last
-- field that the format, or a key part, does not let be nil
-- (tuple_format_min_field_count).
function M.min_field_count(format, parts)
    local n = 0
    for i, f in ipairs(type(format) == 'table' and format or {}) do
        if type(f) == 'table' and f.is_nullable ~= true then n = i end
    end
    for _, list in ipairs(parts) do
        for _, p in ipairs(list) do
            local no = p.fieldno or p.field
            if type(no) == 'number' and p.is_nullable ~= true and no > n then n = no end
        end
    end
    return n
end

-- Whether index `idx` of table space `sp` is one that an ALTER TABLE builds
-- and has not published: under its temporary name, or, on vinyl, under a
-- name the table's catalog entry does not list (M.alter_unsafe).
function M.pending_index(sp, idx)
    if idx == nil then return false end
    if idx.name == TMP_PREFIX .. idx.id then return true end
    if not M.alter_unsafe(sp, idx.unique, idx.parts) then return false end
    -- (In another fiber, as fence_fresh: a caller inside a transaction gets
    -- no read tracker on _tarn_catalog.)
    local f = fiber.new(function()
        local t = box.space._tarn_catalog:get{sp.name}
        local defs = t ~= nil and type(t.def) == 'table' and t.def.indexes or nil
        if type(defs) ~= 'table' then return false end
        for _, d in ipairs(defs) do
            if type(d) == 'table' and d.name == idx.name then return false end
        end
        return true
    end)
    f:set_joinable(true)
    local ok, res = f:join()
    if not ok then error(res) end
    return res
end

-- The index under construction that refused a write of space sp with `err`
-- (TUPLE_FOUND), if one did: its id.
local function refused_by_pending(sp, err)
    if type(err) ~= 'cdata' or err.code ~= box.error.TUPLE_FOUND then return nil end
    local msg = tostring(err.message)
    local iid = tonumber(msg:match('"' .. TMP_PREFIX .. '(%d+)"'))
    local idx = iid and sp.index[iid]
    if idx == nil then
        local name = err.index or msg:match('unique index "([^"]+)"')
        idx = type(name) == 'string' and sp.index[name] or nil
    end
    if not M.pending_index(sp, idx) then return nil end
    return idx.id
end

-- Global indexes of unique keys without the shard key (issue #14): hidden
-- spaces '_tarn_uix_<table space id>_<index id>', one entry per row
-- whose key has no NULL part (the key, then the row's primary key), written
-- in the same transaction as the row by the SQL servers. The entry's
-- primary key is the unique key, so an insert of a value another row holds
-- fails here like any duplicate key.
local UIX = {prefix = '_tarn_uix_'}   -- (one local: the main chunk is near Lua's limit)

function UIX.key_text(v)
    if type(v) == 'cdata' then return (tostring(v):gsub('U?LL$', '')) end
    return tostring(v)
end

-- MySQL's message for an entry of global index space `sp` that `tuple`
-- could not take, "Duplicate entry '<key>' for key '<unique key>'" (the
-- space's primary index has the unique key's name), or nil for other spaces.
function UIX.dup(sp, tuple)
    if sp == nil or tuple == nil or sp.name:sub(1, #UIX.prefix) ~= UIX.prefix then return nil end
    local parts = {}
    for i = 1, #sp.index[0].parts do parts[i] = UIX.key_text(tuple[i]) end
    return string.format("Duplicate entry '%s' for key '%s'", table.concat(parts, '-'), sp.index[0].name)
end

-- MySQL's message for conflict `tuple` of a building global index's
-- conflicts space `c` (issue #292): its first fields are the key, which its
-- entries space (`c`'s name without the 'c') indexes.
function UIX.conflict_dup(c, tuple)
    local e = box.space[c.name:sub(1, -2)]
    local n = e ~= nil and #e.index[0].parts or #c.index[0].parts
    local parts = {}
    for i = 1, n do parts[i] = UIX.key_text(tuple[i]) end
    return string.format("Duplicate entry '%s' for key '%s'", table.concat(parts, '-'), c.index[0].name)
end

-- The first conflict left in the conflicts spaces `ids` of building global
-- indexes (issue #292), as MySQL's message for the key two rows share; nil
-- when none is left. (A space that is gone was dropped by the step that
-- checked it: the check had passed.)
function UIX.conflicts_left(ids)
    for _, id in ipairs(type(ids) == 'table' and ids or {}) do
        local cs = box.space[id]
        local t = cs ~= nil and cs:select({}, {limit = 1})[1] or nil
        if t ~= nil then return UIX.conflict_dup(cs, t) end
    end
    return nil
end

-- MySQL's message for row `tuple` (as a TUPLE_FOUND error carries it) that
-- unique index build `b` ({id, name, unique, parts}) could not take: with
-- its key, unless a part is a weight field, which is not the column's value.
function UIX.build_dup(b, tuple)
    local parts = {}
    for i, p in ipairs(b[4]) do
        local v = type(tuple) == 'table' and tuple[p.field] or nil
        if v == nil or p.type == 'varbinary' then return "Duplicate entry for key '" .. b[2] .. "'" end
        parts[i] = UIX.key_text(v)
    end
    return string.format("Duplicate entry '%s' for key '%s'", table.concat(parts, '-'), b[2])
end

-- The global index spaces of table space `sid`: the spaces named after it,
-- and those the catalog entry of the table it has the name of lists. A
-- rebuild keeps a table's global index spaces and renames them after its
-- new space as it publishes (lua/tarn_engine.lua E.apply): after the new
-- space took the table's name, and before the catalog names it, only the
-- catalog finds them. A rebuild that renames the table renames them first:
-- no catalog entry is under the new name until it publishes, so only their
-- names find them then.
function UIX.spaces(sid)
    local out, seen, tag = {}, {}, UIX.prefix .. sid .. '_'
    for _, s in box.space._space.index.name:pairs({tag}, {iterator = 'GE'}) do
        if s.name:sub(1, #tag) ~= tag then break end
        if s.name:sub(#tag + 1):match('^%d+$') then out[#out + 1], seen[s.id] = box.space[s.id], true end
    end
    local sp = box.space[sid]
    local t = sp ~= nil and box.space._tarn_catalog:get{sp.name}
    for _, u in ipairs(t and type(t.def.uix) == 'table' and t.def.uix or {}) do
        local x = type(u) == 'table' and box.space[u.id]
        if x and not seen[x.id] and x.name:sub(1, #UIX.prefix) == UIX.prefix then
            out[#out + 1], seen[x.id] = x, true
        end
    end
    return out
end

local function failure(e)
    if M.engine then
        local changed = M.engine.translate_error(e)
        if changed then return changed end
    end
    if type(e) == 'cdata' or type(e) == 'table' then
        local code = e.code or 0
        if code == box.error.TRANSACTION_CONFLICT then return conflict(tostring(e.message)) end
        if code == box.error.TUPLE_FOUND then
            local msg = tostring(e.message)
            local sp = box.space[e.space or msg:match('in space "([^"]+)"') or '']
            return {'duplicate', 1062, UIX.dup(sp, e.new_tuple) or pending_label(msg)}
        end
        return {'error', code, tostring(e.message or e)}
    end
    return {'error', 0, tostring(e)}
end

-- failure() for a local transaction that is the whole commit (CommitLocal,
-- CommitRC, autocommit) or a PREPARE: ER_SYNC_ROLLBACK means the leader
-- changed while the transaction waited for its quorum and the new leader
-- rolled it back -- it took no effect anywhere, so the client may retry
-- (1213). Not for APPLY, whose transaction is already decided.
local function commit_failure(e)
    if (type(e) == 'cdata' or type(e) == 'table') and e.code == box.error.VY_QUOTA_TIMEOUT then
        M.vinyl.quota_timeouts = M.vinyl.quota_timeouts + 1
        return {'error', 1205, 'Timed out waiting for Vinyl memory quota; transaction rolled back'}
    end
    if type(e) == 'cdata' and e.code == box.error.SYNC_ROLLBACK then
        return conflict('shard leader changed during the commit, retry the transaction (' .. tostring(e.message) .. ')')
    end
    return failure(e)
end

-------------------------------------------------------------------------------
-- Row locks: READ COMMITTED writes and locking reads (TarnCommit: plocks)
-------------------------------------------------------------------------------
-- InnoDB-style pessimistic locks, kept in memory on the leader only. A lock
-- is named by (space_id, index_id, key): a row's primary key, or a value of
-- a unique key (so that concurrent inserts of one value wait for each
-- other). Modes: S (shared) and X (exclusive). A request that conflicts
-- with a holder, or with an earlier waiter, queues; it fails with 1205
-- after its timeout, or with 1213 at once if waiting would close a cycle in
-- the wait-for graph of this shard (cross-shard cycles are found by the SQL
-- servers' detector, which picks a victim through tarn_lock_victim).
-- Locks end with the transaction: its local commit, APPLY or ABORT, an
-- explicit tarn_unlock, or the end of the connection that took them.
--
-- The table is volatile: a leader change empties it (new generation), and
-- a transaction whose locks were dropped is BROKEN. Commits carry the
-- generation the transaction locked under, and are refused unless that
-- generation is current and the transaction is not broken, so a write is
-- never applied after its lock was lost (TarnCommit: BugRCNoLockCheck).
--
-- Reading under a lock. TarnCommit takes a local commit as one atomic step;
-- here box.commit() yields until the WAL (and the replication quorum) has
-- the transaction, and until then other readers still see the previous
-- versions of its rows. Writers that hold no row lock (autocommit
-- statements, serializable commits) check for row locks before they write,
-- so the only commits that can touch a row whose lock was just granted are
-- those already in flight. tarn_lock waits for them before it reads
-- (wait_commits): otherwise it would return a version about to be replaced,
-- and a write computed from it would erase that commit's update. Only the
-- commits that write the locked key matter (TarnCommit: InFlight(k)): once a
-- commit has done its writes it records them (inflight_writes), and a grant
-- waits only for the commits whose writes touch its key, or that have not
-- recorded theirs yet.

-- A write's plan: its space, primary key, old and new tuple, result, and
-- whether it is skipped (an UPDATE of a missing row).
local P_SPACE, P_PK, P_OLD, P_NEW, P_RES, P_SKIP = 1, 2, 3, 4, 5, 6

-- The bucket checks of a commit step (see "Buckets"): the buckets of its
-- writes (wb[i]: the bucket of writes[i]) must take writes here, and so
-- must those of the rows it writes (their bucket_id: this also refuses the
-- writes of SQL servers that name no buckets); the buckets its reads were
-- routed by must be owned -- for a PREPARE (fence_reads) also take writes:
-- its read locks would hold a move up. Its reads of every shard must not
-- cover rows of a bucket held here. A status, or nil. Does not yield; call
-- BK.fresh() first.
function BK.commit_check(wb, rpoints, rranges, fence_reads, plans, mver)
    local r = BK.member_refused(mver)
    if r then return r end
    if BK.count == 0 then return nil end
    if not M.fresh.move_safe() and (#(rpoints or {}) > 0 or #(rranges or {}) > 0) then
        return conflict('Read snapshot crossed bounded physical movement')
    end
    local b = BK.refused(wb, true) or BK.reads_refused(rpoints, rranges, fence_reads) or BK.rows_refused(plans)
    if b then return BK.moved(b) end
    b = BK.held_conflict(rpoints, rranges)
    if b then return conflict(string.format('read the rows of bucket %d, which is moving to this shard', b)) end
    if plans ~= nil then BK.count_writes(plans) end
    return nil
end

-- (The writes of a commit step whose checks passed: see BK.load.)
function BK.count_writes(plans)
    BK.load_rotate()
    for _, p in ipairs(plans) do
        local b = BK.of_plan(p)
        if b ~= nil then
            local t = p[P_RES] or p[P_NEW]   -- (an update's row: its result, once applied)
            BK.load_add(b, 0, 1, type(t) == 'cdata' and t:bsize() or 0)
        end
    end
end

-- The bucket of the row a planned write writes (nil: none, or a space
-- without buckets).
function BK.of_plan(p)
    local t = p[P_NEW] or p[P_OLD]
    local f = t ~= nil and BK.field(p[P_SPACE]) or nil
    return f ~= nil and t[f] or nil
end

-- The first bucket of a row the planned writes write that takes no writes
-- here, or nil.
function BK.rows_refused(plans)
    for _, p in ipairs(plans or {}) do
        local b = BK.of_plan(p)
        if type(b) == 'number' and BK.bad(b, true) then return b end
    end
    return nil
end

-- INFLIGHT[seq], while that local commit is in flight: the plans of its
-- writes, or true while they are not known (it may write anything).
local INFLIGHT = {}
local INFLIGHT_SEQ = 0
local INFLIGHT_COND = fiber.cond()

-- A local commit that writes user rows is in flight from before its first
-- check to the end of its box.commit(): whatever starts meanwhile and must
-- not miss its writes (a row lock grant, a schema change) waits for it.
local function inflight_begin()
    INFLIGHT_SEQ = INFLIGHT_SEQ + 1
    INFLIGHT[INFLIGHT_SEQ] = true
    return INFLIGHT_SEQ
end

-- The commit `seq` has done all its writes (`plans`): from now on only lock
-- grants on what they write wait for it.
local yield_point
local function inflight_writes(seq, plans)
    if INFLIGHT[seq] then
        INFLIGHT[seq] = plans
        INFLIGHT_COND:broadcast()
    end
    yield_point('written')
end

local function inflight_end(seq)
    if INFLIGHT[seq] then
        INFLIGHT[seq] = nil
        INFLIGHT_COND:broadcast()
    end
end

-- box.commit() of a local transaction that wrote user rows and registered
-- nothing earlier.
local function tracked_commit()
    local seq = inflight_begin()
    local ok, err = pcall(box.commit)
    inflight_end(seq)
    if not ok then error(err) end
end

-- Yields ----------------------------------------------------------------------
-- A vinyl read that misses the cache yields while the page is read, and so
-- may a vinyl write (an insert's duplicate check, the old tuple a secondary
-- index needs). TarnCommit takes each commit step (CommitLocal, CommitRC,
-- autocommit writes, Prepare) as one atomic action, so each is split:
--   1. the storage reads and writes, which may yield -- inside the step's
--      local transaction, so MVCC aborts the commit if anything it read is
--      changed by another commit before this one is prepared;
--   2. the checks (definition fence, row locks, prepared transactions'
--      locks), the lock-index updates and the start of box.commit(), in one
--      section that does not yield (`atomic`): the checks see the state the
--      commit is prepared in, as in the model.
-- Local commits register as in flight before step 1 (inflight_begin).
-- `check_yields` makes a yield inside an atomic section an error (tests);
-- `yield_point` marks the places step 1 may yield, where tests can hold a
-- step (tarn_test_hook) to run another one in between.
local YIELD_HOOKS = {}   -- tests: name -> {cond = fiber.cond(), held = true}

function yield_point(name)
    local h = YIELD_HOOKS[name]
    if h == nil then return end
    h.reached = h.reached + 1
    h.cond:broadcast()
    if h.reached > 1 then return end   -- only the first step to get here is held
    local deadline = clock.monotonic() + 10
    while h.held and clock.monotonic() < deadline do h.cond:wait(0.05) end
end

local function atomic(what, fn, ...)
    if not M.cfg.check_yields then return fn(...) end
    local f = fiber.self()
    local c0 = f:csw()
    local r = fn(...)
    if f:csw() ~= c0 then error('tarn: ' .. what .. ' yielded inside its atomic section') end
    return r
end

-- tarn_test_hook(name, 'hold' | 'release' | 'reached'): tests only. 'hold'
-- holds the next step that reaches yield point `name` there (later ones pass)
-- until 'release'; 'reached' waits until one has.
function tarn_test_hook(name, action)
    if not M.cfg.test_hooks then return {'error', 0, 'test hooks are off'} end
    local h = YIELD_HOOKS[name]
    if action == 'hold' then
        YIELD_HOOKS[name] = {cond = fiber.cond(), held = true, reached = 0}
    elseif action == 'release' and h ~= nil then
        YIELD_HOOKS[name] = nil
        h.held = false
        h.cond:broadcast()
    elseif action == 'reached' then
        -- wait (up to 5 s) until a step reached the held point
        local deadline = clock.monotonic() + 5
        while h ~= nil and (h.reached or 0) == 0 and clock.monotonic() < deadline do h.cond:wait(0.05) end
        return {'ok', h ~= nil and h.reached or 0}
    end
    BK.ns_hooks()
    return {'ok'}
end

-- While a hook is held, the native procedures hand every request to the Lua
-- ones, whose steps it holds.
function BK.ns_hooks()
    if BK.ns == nil then return end
    local n = BK.partial > 0 and 1 or 0
    for _ in pairs(YIELD_HOOKS) do n = n + 1 end
    BK.ns.hooks = n
end

-- Does the in-flight commit `e` (INFLIGHT entry) write a row whose key in
-- index iid of space sid is `key` (before or after the write)? A tuple the
-- key definition cannot compare (written before ALTER TABLE added the
-- index's fields) counts as a match.
local function key_is(kd, t, key)
    if t == nil then return false end
    local ok, c = pcall(kd.compare_with_key, kd, t, key)
    return not ok or c == 0
end

local function writes_key(e, sid, iid, key)
    if e == true then return true end
    local kd
    for i = 1, #e do
        local p = e[i]
        if p[P_SPACE].id == sid then
            kd = kd or index_key_def(sid, iid)
            if key_is(kd, p[P_OLD], key) or key_is(kd, p[P_NEW], key) then return true end
        end
    end
    return false
end

-- Wait until every local commit in flight now has ended -- with sid, every
-- one of them that writes `key` of index iid of that space (false: deadline).
-- The native procedures' commits in flight now count as writing anything:
-- they end without a broadcast, so they are polled.
local function wait_commits(deadline, sid, iid, key)
    local upto = INFLIGHT_SEQ
    local ns = BK.ns
    local upto_native = ns ~= nil and ns.commit_seq or nil
    while true do
        local busy = false
        for seq, e in pairs(INFLIGHT) do
            if seq <= upto and (sid == nil or writes_key(e, sid, iid, key)) then
                busy = true
                break
            end
        end
        local native = upto_native ~= nil and ns.oldest_inflight <= upto_native
        if not busy and not native then return true end
        local left = deadline - clock.monotonic()
        if left <= 0 then return false end
        M.stats.commit_waits = M.stats.commit_waits + 1
        INFLIGHT_COND:wait(math.min(left, busy and 0.05 or 0.001))
    end
end

local PTX = {}        -- PTX[txid] = {keys = {[kid] = {sid, iid, kb}}, sessions = {}, waiting = request}
local PL_SESS = {}    -- PL_SESS[session id] = {[txid] = true}
local PL_BROKEN = {}  -- PL_BROKEN[txid] = time after which the entry can be forgotten
local PL_LIVE = {}    -- PL_LIVE[session id] = true: a connected session that took row locks
local PL_GEN = uuid.str()
local PL_STATE = nil  -- 'term/ro' the table belongs to
local PL_WAIT_SEQ = 0
M.pl_cond = fiber.cond()   -- broadcast whenever row locks are released

local LOCK_TIMEOUT_MSG = 'Lock wait timeout exceeded; try restarting transaction'
local DEADLOCK_MSG = 'Deadlock found when trying to get lock; try restarting transaction'
local NOWAIT_MSG = 'Statement aborted because lock(s) could not be acquired immediately and NOWAIT is set.'
local BROKEN_MSG = 'the transaction lost its row locks (leader change or lost connection); it was rolled back'

local function pl_conflict(a, b) return a == 'X' or b == 'X' end

local function pl_entry(sid, iid, kb, create)
    local s = PL[sid]
    if s == nil then
        if not create then return nil end
        s = {}; PL[sid] = s
    end
    local i = s[iid]
    if i == nil then
        if not create then return nil end
        i = {}; s[iid] = i
    end
    local e = i[kb]
    if e == nil and create then
        e = {holders = {}, queue = {}}
        i[kb] = e
    end
    return e
end

local function pl_drop_if_free(sid, iid, kb, e)
    if next(e.holders) == nil and #e.queue == 0 then
        local i = PL[sid] and PL[sid][iid]
        if i ~= nil and i[kb] == e then i[kb] = nil end
    end
end

local function pl_txn(txid)
    local p = PTX[txid]
    if p == nil then
        p = {keys = {}, sessions = {}}
        PTX[txid] = p
    end
    return p
end

-- Grantable now: compatible with every other holder and -- unless the
-- transaction already holds the lock (an upgrade jumps the queue) -- with
-- every earlier waiter among the first `upto` of the queue.
local function pl_grantable(e, req, upto)
    for t, m in pairs(e.holders) do
        if t ~= req.txid and pl_conflict(m, req.mode) then return false end
    end
    if e.holders[req.txid] == nil then
        for i = 1, upto do
            local q = e.queue[i]
            if q ~= req and q.txid ~= req.txid and pl_conflict(q.mode, req.mode) then return false end
        end
    end
    return true
end

local function pl_hold(txid, sid, iid, kb, e, mode)
    local cur = e.holders[txid]
    if cur == nil then
        PL_N = PL_N + 1
        BK.ns_pl(sid, 1)
        BK.ns_row(sid, iid, kb, 1)
        pl_txn(txid).keys[sid .. '\0' .. iid .. '\0' .. kb] = {sid, iid, kb}
    end
    if cur ~= 'X' then e.holders[txid] = mode end
    BK.ns_check_key('pl_hold', sid, iid, kb)
end

local function pl_grant_waiters(sid, iid, kb, e)
    local i = 1
    while i <= #e.queue do
        local q = e.queue[i]
        if q.failed ~= nil then
            table.remove(e.queue, i)   -- (failed: its fiber reports it)
        elseif pl_grantable(e, q, i - 1) then
            table.remove(e.queue, i)
            pl_hold(q.txid, sid, iid, kb, e, q.mode)
            q.granted = true
            q.cond:signal()
        else
            i = i + 1
        end
    end
end

local function pl_unqueue(sid, iid, kb, e, req)
    for i, q in ipairs(e.queue) do
        if q == req then
            table.remove(e.queue, i)
            break
        end
    end
    pl_grant_waiters(sid, iid, kb, e)
    pl_drop_if_free(sid, iid, kb, e)
end

local function pl_release_key(txid, sid, iid, kb)
    local p = PTX[txid]
    if p ~= nil then p.keys[sid .. '\0' .. iid .. '\0' .. kb] = nil end
    local e = pl_entry(sid, iid, kb, false)
    if e == nil or e.holders[txid] == nil then return end
    e.holders[txid] = nil
    PL_N = PL_N - 1
    BK.ns_pl(sid, -1)
    BK.ns_row(sid, iid, kb, -1)
    pl_grant_waiters(sid, iid, kb, e)
    pl_drop_if_free(sid, iid, kb, e)
    BK.ns_check_key('pl_release_key', sid, iid, kb)
    M.pl_cond:broadcast()
end

local function pl_release_all(txid)
    local p = PTX[txid]
    if p == nil then return end
    PTX[txid] = nil
    for sess in pairs(p.sessions) do
        local m = PL_SESS[sess]
        if m ~= nil then
            m[txid] = nil
            if next(m) == nil then PL_SESS[sess] = nil end
        end
    end
    if p.waiting ~= nil then
        p.waiting.failed = 'released'
        p.waiting.cond:signal()
    end
    for _, k in pairs(p.keys) do
        local e = pl_entry(k[1], k[2], k[3], false)
        if e ~= nil and e.holders[txid] ~= nil then
            e.holders[txid] = nil
            PL_N = PL_N - 1
            BK.ns_pl(k[1], -1)
            BK.ns_row(k[1], k[2], k[3], -1)
            pl_grant_waiters(k[1], k[2], k[3], e)
            pl_drop_if_free(k[1], k[2], k[3], e)
        end
    end
    BK.ns_check_locks('pl_release_all')
    M.pl_cond:broadcast()
end
M.pl_release_all = pl_release_all

-- A new leader term or a read-only change empties the table: its locks
-- belonged to the previous leadership (waiters fail, commits under the old
-- generation are refused).
local function pl_fresh()
    local st = tostring(box.info.election.term) .. '/' .. tostring(box.info.ro)
    if st == PL_STATE then return end
    for _, p in pairs(PTX) do
        if p.waiting ~= nil then
            p.waiting.failed = 'reset'
            p.waiting.cond:signal()
        end
    end
    PL, PTX, PL_SESS, PL_BROKEN, PL_LIVE, PL_N = {}, {}, {}, {}, {}, 0
    BK.ns_pl()
    BK.ns_clear(2)
    PL_GEN = uuid.str()
    PL_STATE = st
    M.pl_cond:broadcast()
end
M.pl_fresh = pl_fresh

-- The row locks held now, by space, into the native procedures' state (as
-- it is made: BK.ns_init).
function BK.ns_pl_held()
    BK.ns_pl(nil)
    for _, p in pairs(PTX) do
        for _, k in pairs(p.keys) do BK.ns_pl(k[1], 1) end
    end
end

-- The transactions a waiting request waits for: conflicting holders and,
-- unless it is an upgrade, conflicting requests queued before it.
local function pl_waits_for(req)
    local out, e = {}, req.entry
    for t, m in pairs(e.holders) do
        if t ~= req.txid and pl_conflict(m, req.mode) then out[t] = true end
    end
    if e.holders[req.txid] == nil then
        for _, q in ipairs(e.queue) do
            if q == req then break end
            if q.txid ~= req.txid and pl_conflict(q.mode, req.mode) then out[q.txid] = true end
        end
    end
    return out
end

-- Would `txid`, waiting on `req`, close a cycle of waiting transactions?
local function pl_deadlock(txid, req)
    local seen, stack = {}, {}
    for t in pairs(pl_waits_for(req)) do stack[#stack + 1] = t end
    while #stack > 0 do
        local t = table.remove(stack)
        if t == txid then return true end
        if not seen[t] then
            seen[t] = true
            local p = PTX[t]
            if p ~= nil and p.waiting ~= nil then
                for u in pairs(pl_waits_for(p.waiting)) do stack[#stack + 1] = u end
            end
        end
    end
    return false
end

-- Take one lock: 'granted', 'skipped', or an error status table.
local function pl_acquire(txid, sid, iid, kb, mode, opts, deadline, bucket)
    local e = pl_entry(sid, iid, kb, true)
    -- (the bucket of the row: a move breaks the locks on its rows)
    if e.bucket == nil and type(bucket) == 'number' then e.bucket = bucket end
    local cur = e.holders[txid]
    if cur == 'X' or cur == mode then return 'granted' end
    -- held: the other shards where txid holds row locks, as its SQL server
    -- sent them; reported with the wait to the cross-shard detector.
    local held = opts.held
    if type(held) ~= 'table' then held = nil end
    local req = {txid = txid, mode = mode, entry = e, cond = fiber.cond(), held = held}
    if pl_grantable(e, req, #e.queue) then
        pl_hold(txid, sid, iid, kb, e, mode)
        return 'granted'
    end
    if opts.skip then
        pl_drop_if_free(sid, iid, kb, e)
        return 'skipped'
    end
    if opts.nowait then
        pl_drop_if_free(sid, iid, kb, e)
        return {'locked', 3572, NOWAIT_MSG}
    end
    if cur ~= nil then table.insert(e.queue, 1, req) else e.queue[#e.queue + 1] = req end
    local p = pl_txn(txid)
    if pl_deadlock(txid, req) then
        pl_unqueue(sid, iid, kb, e, req)
        M.stats.deadlocks = M.stats.deadlocks + 1
        return {'deadlock', 1213, DEADLOCK_MSG}
    end
    PL_WAIT_SEQ = PL_WAIT_SEQ + 1
    req.id = PL_WAIT_SEQ
    p.waiting = req
    M.stats.plock_waits = M.stats.plock_waits + 1
    local w0, w1, w2 = M.phases.start()
    while not req.granted and req.failed == nil do
        local left = deadline - clock.monotonic()
        if left <= 0 then break end
        req.cond:wait(left)
    end
    M.phases.stop('lock_wait', w0, w1, w2)
    if p.waiting == req then p.waiting = nil end
    if req.granted then return 'granted' end
    if req.failed == 'reset' then error(box.error.new(box.error.READONLY)) end
    pl_unqueue(sid, iid, kb, e, req)
    if req.failed == 'deadlock' then
        M.stats.deadlocks = M.stats.deadlocks + 1
        return {'deadlock', 1213, DEADLOCK_MSG}
    end
    if req.failed == 'released' then return {'error', 1213, BROKEN_MSG} end
    M.stats.lock_timeouts = M.stats.lock_timeouts + 1
    return {'timeout', 1205, LOCK_TIMEOUT_MSG}
end

local function pl_register_session(txid)
    local sess = box.session.id()
    PL_LIVE[sess] = true
    local p = pl_txn(txid)
    if not p.sessions[sess] then
        p.sessions[sess] = true
        local m = PL_SESS[sess]
        if m == nil then m = {}; PL_SESS[sess] = m end
        m[txid] = true
    end
end

-- The generation of the locks a session takes: the lock table's generation
-- and the session id (session ids are never reused while the instance runs).
local function pl_session_gen()
    return PL_GEN .. '/' .. box.session.id()
end

-- Are the row locks `txid` took under generation `gen` all still held?
-- (nil gen: it took none on this shard.) They are lost when the table is
-- reset (new leader term, read-only change: PL_GEN changes) or when the
-- session that took them disconnects (PL_LIVE; PL_BROKEN also refuses the
-- transaction's further lock requests for a while).
local function pl_intact(txid, gen)
    if gen == nil or gen == box.NULL then return true end
    pl_fresh()
    if PL_BROKEN[txid] ~= nil then return false end
    local g, sess = string.match(gen, '^(.*)/(%d+)$')
    return g == PL_GEN and PL_LIVE[tonumber(sess)] == true
end

-- When the connection of a session that took row locks closes, they are
-- released and their transactions are broken (their commits are refused).
local function pl_on_disconnect()
    PL_LIVE[box.session.id()] = nil
    local m = PL_SESS[box.session.id()]
    if m == nil then return end
    PL_SESS[box.session.id()] = nil
    for txid in pairs(m) do
        if PTX[txid] ~= nil then
            PL_BROKEN[txid] = clock.monotonic() + M.cfg.max_txn_age + M.cfg.clock_skew
            pl_release_all(txid)
        end
    end
end

-- An error after locks were granted: they stay held until the transaction
-- ends (as in InnoDB), so the reply carries their generation as a fourth
-- element, and the SQL server releases them with the transaction's other
-- locks even when this was its first request here.
local function pl_failed(txid, r)
    local p = PTX[txid]
    if p ~= nil and next(p.keys) ~= nil then r[4] = pl_session_gen() end
    return r
end

-- tarn_lock(txid, keys, mode, opts): take row locks for txid, in order.
--   keys : {{space_id, index_id, key, bucket}, ...}   (index 0: primary key;
--          else a unique key value; bucket: of the row, see "Buckets")
--   mode : 'X' or 'S'
--   opts : {timeout = seconds (50), nowait = bool, skip = bool, read = bool,
--           held = {shard id, ...}: the other shards where txid holds row
--           locks, for the cross-shard deadlock detector (tarn_lock_waits)}
-- Returns {'ok', generation, results} (generation: see pl_session_gen; a
-- different one than before means the transaction's earlier locks on this
-- shard were lost); results[i] is, with read, the latest
-- committed tuple with that index key (box.NULL if none), else true; false
-- for a key skipped (skip: locked by another transaction). Before reading,
-- a granted request waits out prepared transactions' W locks on the key
-- (their value may already be committed: TarnCommit BugRCLockIgnoresWLocks).
-- Errors: {'locked', 3572} (nowait), {'timeout', 1205}, {'deadlock', 1213},
-- {'error', 1213} (the transaction's locks were lost). Locks granted before
-- an error stay held until the transaction ends (as in InnoDB); the error
-- then carries their generation (pl_failed).
-- The start of tarn_lock and tarn_lock_range: an error status, or nil and
-- the deadline of the request.
local function pl_begin(txid, opts)
    local b0, b1, b2 = M.phases.start()
    local lb = M.cfg.lock_barrier
    if lb == 'owner' or (lb == 'auto' and box.info.synchro.queue.len > 0) then
        M.fresh.owner_barrier()
    else
        M.fresh.barrier()
    end
    M.phases.stop('lock_barrier', b0, b1, b2)
    writable()
    lk_fresh()
    pl_fresh()
    BK.fresh()
    if PL_BROKEN[txid] ~= nil then return {'error', 1213, BROKEN_MSG} end
    local timeout = opts.timeout
    if timeout == nil or timeout == box.NULL then timeout = 50 end
    pl_register_session(txid)
    return nil, clock.monotonic() + timeout, pl_session_gen()
end

-- Take one row lock of tarn_lock: false (skipped), true (granted; with
-- opts.read the latest committed tuple, or box.NULL if none), or an error
-- status table (pl_failed).
local function pl_take(txid, sid, iid, key, kb, mode, opts, deadline, bucket)
    -- A bucket this shard does not own, or that a move fences, takes no
    -- row locks (TarnCommit: Fenced in RCLock).
    if type(bucket) == 'number' and BK.count > 0 and BK.bad(bucket, true) then
        return pl_failed(txid, BK.moved(bucket))
    end
    local PH = M.phases
    local q0, q1, q2 = PH.start()
    local r = pl_acquire(txid, sid, iid, kb, mode, opts, deadline, bucket)
    PH.stop('lock_acquire', q0, q1, q2)
    if r == 'skipped' then return false end
    if r ~= 'granted' then return pl_failed(txid, r) end
    q0, q1, q2 = PH.start()
    local waited = wait_commits(deadline, sid, iid, key)
    PH.stop('lock_commit_wait', q0, q1, q2)
    if not waited then
        M.stats.lock_timeouts = M.stats.lock_timeouts + 1
        return pl_failed(txid, {'timeout', 1205, LOCK_TIMEOUT_MSG})
    end
    -- (A table held by a TRUNCATE or DROP TABLE counts as W-locked.)
    if point_w_locked(txid, sid, iid, key) or DDL_HELD[sid] ~= nil then
        if opts.skip then
            pl_release_key(txid, sid, iid, kb)
            return false
        elseif opts.nowait then
            return pl_failed(txid, {'locked', 3572, NOWAIT_MSG})
        end
        while point_w_locked(txid, sid, iid, key) or DDL_HELD[sid] ~= nil do
            if clock.monotonic() > deadline then
                M.stats.lock_timeouts = M.stats.lock_timeouts + 1
                return pl_failed(txid, {'timeout', 1205, LOCK_TIMEOUT_MSG})
            end
            M.stats.lock_waits = M.stats.lock_waits + 1
            q0, q1, q2 = PH.start()
            M.unlock_cond:wait(0.01)
            PH.stop('lock_commit_wait', q0, q1, q2)
        end
    end
    if box.space[sid] == nil then   -- dropped while it waited (the lock is held)
        return pl_failed(txid, (M.engine.missing_space(sid) or {'error', 1146, 'no such space ' .. tostring(sid)}))
    end
    M.fresh.space(box.space[sid])
    if not opts.read then return true end
    q0, q1, q2 = PH.start()
    local t = box.space[sid].index[iid]:get(key)
    PH.stop('lock_read', q0, q1, q2)
    return (t == nil) and box.NULL or t
end

-- (tarn_lock, its phases counted: lua/tarn_phases.lua)
function M.rc_lock(txid, keys, mode, opts)
    opts = opts or {}
    local PH = M.phases
    local b0, b1, b2 = PH.start()
    local err, deadline, gen = pl_begin(txid, opts)
    PH.stop('lock_begin', b0, b1, b2)
    if err then return err end
    local results = {}
    for i, k in ipairs(keys) do
        local sid, iid, key = k[1], k[2], k[3]
        if box.space[sid] == nil then return pl_failed(txid, (M.engine.missing_space(sid) or {'error', 1146, 'no such space ' .. tostring(sid)})) end
        local r = pl_take(txid, sid, iid, key, kbin(key), mode, opts, deadline, k[4])
        if type(r) == 'table' then return r end
        results[i] = r
    end
    yield_point('lock_reply') -- tests: an election after rows were locked/read
    writable()
    if not pl_intact(txid, gen) then return pl_failed(txid, {'error', 1213, BROKEN_MSG}) end
    return {OK, gen, results}
end
function tarn_lock(txid, keys, mode, opts)
    local t0, a0, s0 = M.phases.start()
    local r = M.rc_lock(txid, keys, mode, opts)
    M.phases.stop('lock_total', t0, a0, s0)
    return r
end

-- The scans of tarn_select and their pages (below, with tarn_select; one
-- table, as lua/tarn.lua is at Lua's limit of 200 locals in a chunk).
local PG = {OOM = {}}   -- PG.OOM: raised by a scan that stops for want of heap

-- tarn_lock_range(txid, ranges, mode, opts): the locking reads of READ
-- COMMITTED `SELECT ... WHERE <primary key prefix> [ORDER BY <primary key>]
-- LIMIT n FOR UPDATE | FOR SHARE [NOWAIT | SKIP LOCKED]` statements in one
-- call (issue #49): for each range in order, scan the primary key from the
-- start of the range and lock each row as tarn_lock does with read (FIFO
-- queues, NOWAIT, SKIP LOCKED, waiting out in-flight commits and prepared
-- transactions' W locks), until `n` rows are locked or the range ends.
--   ranges : {{space_id, prefix, n, skip_keys, bucket}, ...}: the rows whose
--            primary key starts with `prefix` (not empty, and fixing the
--            shard key: one bucket), leaving out the primary keys
--            `skip_keys` (rows the transaction itself deleted).
--   mode, opts : as tarn_lock's (read is implied).
-- The candidates are read a page at a time, each page as tarn_select reads
-- with its lock check (RCRead; see below for SKIP LOCKED); each row is read
-- again under its lock
-- (RCLock), and one deleted meanwhile has its lock released at once unless
-- the transaction held it already. The rows found and the order of the
-- lock requests are those of a locking read that pages through the range
-- from the SQL server.
-- Under SKIP LOCKED a page is read without the lock check: a row that a
-- prepared transaction W-locks is skipped under its lock anyway, where the
-- separate read and lock request used to wait for it (or fail with 1213).
-- Returns {'ok', generation, {rows, ...}}: for each range, the rows locked
-- (their latest committed versions). Errors as tarn_lock's.
function tarn_lock_range(txid, ranges, mode, opts)
    opts = opts or {}
    local err, deadline, gen = pl_begin(txid, opts)
    if err then return err end
    local read = {timeout = opts.timeout, nowait = opts.nowait, skip = opts.skip, read = true, held = opts.held}
    local out = {}
    for i, rg in ipairs(ranges) do
        local sid, prefix, n, skip_keys, bucket = rg[1], rg[2], rg[3], rg[4], rg[5]
        local space = box.space[sid]
        if space == nil then return pl_failed(txid, (M.engine.missing_space(sid) or {'error', 1146, 'no such space ' .. tostring(sid)})) end
        -- (the prefix fixes the shard key: one bucket)
        if type(bucket) == 'number' and BK.count > 0 and BK.bad(bucket, true) then
            return pl_failed(txid, BK.moved(bucket))
        end
        M.fresh.space(space)
        local idx = space.index[0]
        local kd = index_key_def(sid, 0)
        local skip = {}
        for _, k in ipairs(skip_keys or {}) do skip[kbin(k)] = true end
        local rows, last = {}, nil
        while #rows < n do
            local page = math.min(math.max(2 * (n - #rows), 16), 512)
            local key, it = prefix, 'GE'
            if last ~= nil then key, it = last, 'GT' end
            local r = PG.read(function()
                if opts.skip then
                    -- Every candidate is read again under its lock, and one a
                    -- prepared transaction W-locks is skipped: no need to wait
                    -- for those (a row such a transaction inserts would be).
                    return {OK, PG.scan(idx, kd, it, key, page, prefix, true, nil, false, nil)}
                end
                return PG.checked(space, idx, kd, it, key, page, prefix, true, nil, false, nil)
            end)
            if r[1] ~= OK then return pl_failed(txid, r) end
            local cands = r[2]
            for j = 1, #cands do
                local pk = kd:extract_key(cands[j]):totable()
                last = pk
                local kb = kbin(pk)
                if not skip[kb] then
                    local e = pl_entry(sid, 0, kb, false)
                    local had = e ~= nil and e.holders[txid] ~= nil
                    local t = pl_take(txid, sid, 0, pk, kb, mode, read, deadline, bucket)
                    if type(t) == 'table' then return t end   -- an error status
                    if t == box.NULL then
                        if not had then pl_release_key(txid, sid, 0, kb) end   -- deleted meanwhile
                    elseif t then
                        rows[#rows + 1] = t
                        if #rows >= n then break end
                    end
                end
            end
            -- The end of the range (a page cut short by its bytes says more).
            if #cands < page and r[3] == nil then break end
            -- Not in a transaction or an atomic step: let other requests run
            -- between pages (the SQL server asks for at most 256 rows a range).
            fiber.yield()
        end
        out[i] = rows
        fiber.yield()   -- and between ranges
    end
    yield_point('lock_reply') -- tests: an election after rows were locked/read
    writable()
    if not pl_intact(txid, gen) then return pl_failed(txid, {'error', 1213, BROKEN_MSG}) end
    return {OK, gen, out}
end

-- tarn_unlock(txid[, keys]): release some row locks of txid ({{space_id,
-- index_id, key}, ...}: READ COMMITTED drops the locks of rows that turned
-- out not to match), or all of them (rollback, end of a read-only
-- transaction).
function tarn_unlock(txid, keys)
    if keys == nil or keys == box.NULL then
        pl_release_all(txid)
        PL_BROKEN[txid] = nil
    else
        for _, k in ipairs(keys) do pl_release_key(txid, k[1], k[2], kbin(k[3])) end
    end
    return {OK}
end

-- Wait-for edges of this shard for the cross-shard deadlock detector:
-- {{waiter, wait id, {holder, ...}, {shard id, ...}}, ...}, the last list
-- being the other shards where the waiter holds row locks (opts.held of its
-- request): there the detector looks for the transactions waiting for it.
function tarn_lock_waits()
    local out = {}
    for txid, p in pairs(PTX) do
        local q = p.waiting
        if q ~= nil and not q.granted and q.failed == nil then
            local hs = {}
            for t in pairs(pl_waits_for(q)) do hs[#hs + 1] = t end
            out[#out + 1] = {txid, q.id, hs, q.held or {}}
        end
    end
    return out
end

-- Fail the wait `wait_id` of `txid` with 1213 if it is still pending (the
-- detector found it on a cycle). Returns true if it was.
function tarn_lock_victim(txid, wait_id)
    local p = PTX[txid]
    local q = p and p.waiting
    if q ~= nil and q.id == wait_id and not q.granted and q.failed == nil then
        q.failed = 'deadlock'
        q.cond:signal()
        return true
    end
    return false
end

-------------------------------------------------------------------------------
-- Applying writes to the plain spaces
-------------------------------------------------------------------------------

-- One write: {op, space_id, payload[, ops]}
--   insert  payload = full tuple (fails on duplicate key)
--   replace payload = full tuple
--   delete  payload = primary key
--   update  payload = primary key, ops = Tarantool update ops (autocommit only)
local function apply_write(w)
    local op, space = w[1], box.space[w[2]]
    if space == nil then
        local gone = M.engine.missing_space(w[2])
        if gone then error(box.error.new{code = gone[2], reason = gone[3]}) end
        error(box.error.new(box.error.NO_SUCH_SPACE, tostring(w[2])))
    end
    if op == 'insert' then return space:insert(w[3])
    elseif op == 'replace' then return space:replace(w[3])
    elseif op == 'delete' then return space:delete(w[3])
    elseif op == 'update' then return space:update(w[3], w[4])
    end
    error('unknown write op ' .. tostring(op))
end

-- Primary key and new tuple (nil for delete) of a write {op, space_id, payload}.
local function write_target(space, w)
    if w[1] == 'delete' or w[1] == 'update' then return w[3], nil end
    local t = box.tuple.new(w[3])
    return index_key_def(space.id, 0):extract_key(t):totable(), t
end

-- Apply one write inside the current local transaction, refusing it if it
-- conflicts with a lock of another prepared transaction. Returns (result)
-- or (nil, holder); the caller rolls the local transaction back on conflict.
-- Tarantool update ops with MySQL semantics: '+' on a NULL field leaves it
-- NULL (NULL + d = NULL) instead of failing.
local function mysql_update_ops(old, ops)
    local out
    for i, op in ipairs(ops) do
        if op[1] == '+' and old[op[2]] == nil then
            if out == nil then
                out = {}
                for j = 1, i - 1 do out[j] = ops[j] end
            end
        elseif out ~= nil then
            out[#out + 1] = op
        end
    end
    return out or ops
end

-- Exact comparison of integers that may be Lua numbers or int64_t / uint64_t
-- cdata. LuaJIT compares a mix of signed and unsigned 64-bit values as
-- unsigned, so on its own -1 > 9223372036854775807ULL (issue #11).
local function int_negative(x)
    if type(x) == 'number' then return x < 0 end
    return ffi.istype('int64_t', x) and x < 0
end

local function int_lt(a, b)
    local na, nb = int_negative(a), int_negative(b)
    if na ~= nb then return na end
    if na then return ffi.cast('int64_t', a) < ffi.cast('int64_t', b) end
    return ffi.cast('uint64_t', a) < ffi.cast('uint64_t', b)
end
M.int_lt = int_lt

-- (check_arith's helpers are local to its block: the main chunk is at
-- Lua's limit of 200 locals)
local check_arith
do
local D_I64_MIN = decimal.new('-9223372036854775808')
local D_I64_MAX = decimal.new('9223372036854775807')
local D_U64_MAX = decimal.new('18446744073709551615')
local EXACT = 2 ^ 52

-- a + b without rounding: a Lua number when both are small, else a decimal.
local function exact_add(a, b)
    if type(a) == 'number' and type(b) == 'number' and a > -EXACT and a < EXACT and b > -EXACT and b < EXACT then
        return a + b
    end
    return decimal.new(a) + decimal.new(b)
end

-- MySQL's checks for an integer column changed by arithmetic (UPDATE ...
-- SET c = c + d): the arithmetic is BIGINT -- BIGINT UNSIGNED for an
-- unsigned column -- and fails with 1690 outside that domain; the result
-- must then fit the column type, else 1264. ranges: {{field, min, max,
-- column name}}.
function check_arith(old, ops, ranges)
    for _, r in ipairs(ranges) do
        local f, lo, hi = r[1], r[2], r[3]
        local name = r[4] or f
        local v = old[f]
        for _, op in ipairs(ops) do
            if op[2] == f and v ~= nil then
                if op[1] == '+' then
                    v = exact_add(v, op[3])
                    local unsigned = not int_negative(lo)
                    local bad
                    if type(v) == 'number' then
                        bad = unsigned and v < 0
                    elseif unsigned then
                        bad = v < 0 or v > D_U64_MAX
                    else
                        bad = v < D_I64_MIN or v > D_I64_MAX
                    end
                    if bad then
                        error(box.error.new({code = 1690, reason = string.format(
                            "BIGINT%s value is out of range in '`%s` + %s'",
                            unsigned and ' UNSIGNED' or '', tostring(name), tostring(op[3]))}))
                    end
                elseif op[1] == '=' then
                    v = op[3]
                end
            end
        end
        if v ~= nil then
            local out
            if type(v) == 'number' then
                out = int_lt(v, lo) or int_lt(hi, v)
            elseif decimal.is_decimal(v) then
                out = v < decimal.new(lo) or v > decimal.new(hi)
            end
            if out then
                error(box.error.new({code = 1264,
                    reason = "Out of range value for column '" .. tostring(name) .. "' at row 1"}))
            end
        end
    end
end
end   -- (check_arith)

-- Step 1 of one write (see "Yields"): read the row it replaces, work out the
-- tuple it leaves and apply it in the current transaction; may yield.
-- Returns its plan {space, pk, old, new, res, skip} (indexes P_*): `res` is
-- what the write returned, `skip` marks an update of a missing row (nothing
-- written).

-- (write_step is local to write_steps' block: the main chunk is near Lua's
-- limit of 200 locals)
local write_steps
do
local function write_step(w, deadline)
    local space = box.space[w[2]]
    if space == nil then
        local gone = M.engine.missing_space(w[2])
        if gone then error(box.error.new{code = gone[2], reason = gone[3]}) end
        error(box.error.new(box.error.NO_SUCH_SPACE, tostring(w[2])))
    end
    local pk, new = write_target(space, w)
    local old = space:get(pk)
    yield_point('write')
    M.vinyl.check_deadline(deadline)
    if w[1] ~= 'update' then
        local res = apply_write(w)
        BK.note(space, old, new)
        return {space, pk, old, new, res, false}
    end
    if old == nil then return {space, pk, nil, nil, nil, true} end
    -- w[6]: {n, v1, v2, ...}: rows written before ALTER TABLE added the
    -- fields past the n-th end early; they hold the values v1, v2, ...
    local pad = w[6]
    if pad ~= nil and pad ~= box.NULL and #old < #pad - 1 + pad[1] then
        local t = old:totable()
        for f = math.max(#t + 1, pad[1] + 1), #pad - 1 + pad[1] do t[f] = pad[f - pad[1] + 1] end
        for f = 1, #t do if t[f] == nil then t[f] = box.NULL end end
        old = box.tuple.new(t)
    end
    -- w[5]: {{field, min, max}} for integer columns changed by arithmetic
    if w[5] ~= nil and #w[5] > 0 then check_arith(old, w[4], w[5]) end
    new = old:update(mysql_update_ops(old, w[4]))
    M.vinyl.check_deadline(deadline)
    local res = space:replace(new)
    BK.note(space, old, new)
    return {space, pk, old, new, res, false}
end

-- write_step for every write, in order, except that a write a unique index
-- refuses (TUPLE_FOUND) is tried again after the others: a transaction may
-- move a unique value from one row to another, and the row giving it up may
-- come later. Returns the plans in the order of `writes`.
function write_steps(writes, deadline, plain)
    local plans, todo = {lazy_plain = plain, lazy_initial = M.lazy.initial(writes, write_target, plain)}, {}
    for i = 1, #writes do todo[#todo + 1] = i end
    while true do
        local again, err = {}, nil
        for _, i in ipairs(todo) do
            local ok, p = pcall(write_step, writes[i], deadline)
            if ok then plans[i] = p
            elseif type(p) == 'cdata' and p.code == box.error.TUPLE_FOUND then
                again[#again + 1], err = i, p
            else error(p) end
        end
        if #again == 0 then return plans end
        if #again == #todo then
            -- Values that go round in a cycle (rows that swap them): take
            -- the rows out, then write them (as their old versions' plans).
            local old = {}
            for _, i in ipairs(again) do
                local w = writes[i]
                if w[1] ~= 'replace' then error(err) end
                local sp = box.space[w[2]]
                local pk = write_target(sp, w)
                old[i] = sp:get(pk)
                M.vinyl.check_deadline(deadline)
                sp:delete(pk)
            end
            for _, i in ipairs(again) do
                plans[i] = write_step(writes[i], deadline)
                plans[i][P_OLD] = old[i]
            end
            return plans
        end
        todo = again
    end
end
end

-- Step 2 (no yield): the holder of a lock that one of the writes conflicts
-- with -- a row lock, or a prepared transaction's lock (TarnCommit:
-- writesOK) -- or nil.
local function writes_locked(txid, plans)
    for i = 1, #plans do
        local p = plans[i]
        if not p[P_SKIP] then
            local h = write_conflict(txid, p[P_SPACE], p[P_PK], p[P_OLD], p[P_NEW])
            if h then return h end
        end
    end
    return nil
end

-- The lock index and the fences were current when the step began (lk_fresh,
-- fence_fresh); a leader change since then makes them stale.
local function still_fresh()
    writable()
    return not LK_STALE and not FENCE_STALE and not BK.stale
end
-- The spaces a request writes and reads may serve it: the replication mode
-- read once, then each space checked once, in the order the request names
-- them, all in this one call, which does not yield (tla/PlanGuardBatch.tla,
-- as BK.fresh_plans). A page of the online unique build's backfill reads
-- tens of rows of one space; reading the mode for each of them was a fifth
-- of a leader's Lua time (issue #310).
function BK.fresh_spaces(writes, points, ranges)
    local mode, seen = nil, {}
    local function fresh(id)
        if seen[id] then return end
        seen[id] = true
        local sp = box.space[id]
        if sp == nil then return end
        if mode == nil then mode = M.fresh.mode() end
        M.fresh.space_in(sp, mode)
    end
    for _, w in ipairs(writes or {}) do fresh(w[2]) end
    for _, reads in ipairs({points or {}, ranges or {}}) do
        for _, r in ipairs(reads) do fresh(r[1]) end
    end
end
function BK.fresh_plans(plans)
    M.fresh.clock_check(); M.fresh.plans(plans, P_SPACE)
end
function BK.clock_ids(parts, dshard)
    if type(parts) ~= 'table' then return nil end -- legacy unknown scope: conservative full coverage
    local ids, seen = {M.cfg.shard_id}, {[M.cfg.shard_id] = true}
    local function add(id)
        if type(id) == 'number' and id > 0 and not seen[id] and BK.member_state(id) ~= 'removed' then
            ids[#ids + 1], seen[id] = id, true
        end
    end
    add(dshard); for _, id in ipairs(parts) do add(id) end
    return ids
end
local FRESH_MSG = 'shard leadership changed during the commit'

-- A step that commits the reads of a stream (TarnCommit!ValidateRO,
-- CommitLocal, Prepare) runs on a node that has been the leader since the
-- stream began (TarnCommit: s \notin lost[t]): a demoted leader whose
-- connection to the SQL server survived, and that is the leader again, may
-- have missed writes of the leader in between. The stream's transaction is
-- numbered below TERM_TXN if it began before this node saw its term; the
-- term itself is compared as well, for the moment before the election
-- trigger notes it (tla/StreamMarks.tla). Inside the transaction, after the
-- step's last yield.
function BK.stream_lost()
    return box.info.election.term ~= LAST_TERM or box.txn_id() < TERM_TXN
end
BK.LOST_MSG = 'shard leader changed during the transaction'
-- Reads whose stream transaction no longer exists cannot be validated.
BK.GONE_MSG = 'the stream transaction of these reads no longer exists'
function BK.has_reads(rpoints, rranges)
    return #(rpoints or {}) > 0 or #(rranges or {}) > 0
end

-- MySQL affected-rows convention for one write: REPLACE of a different row
-- counts 2, an UPDATE or REPLACE that changes nothing counts 0 / 1. With
-- `found_rows` (the client's CLIENT_FOUND_ROWS), an UPDATE counts the row it
-- matched even when it changes nothing.
local function affected(op, old, new, found_rows)
    if op == 'insert' then return 1 end
    if op == 'delete' then return old ~= nil and 1 or 0 end
    local same = old ~= nil and new ~= nil and msgpack.encode(old) == msgpack.encode(new)
    if op == 'replace' then
        if old == nil or same then return 1 end
        return 2
    end
    -- update
    if old == nil or new == nil then return 0 end
    if same and not found_rows then return 0 end
    return 1
end

-- TarnCommit!CommitLocal: called inside the transaction's IPROTO stream after
-- its reads. Validates the read set against W locks (a W lock may belong to a
-- transaction that is committed but not yet applied here), applies the writes
-- with lock checks, and commits; Tarantool's MVCC validates the reads
-- themselves. Returns {'ok', n} or {status, code, message}; on failure the
-- stream's transaction is rolled back.
-- Step 2 of CommitLocal (see "Yields"): its checks, on the state the commit
-- is prepared in.
local function commit_local_checks(txid, lock_gen, fence, rpoints, rranges, plans, wb, mver)
    if not still_fresh() then return conflict(FRESH_MSG) end
    BK.fresh_plans(plans)
    if BK.has_reads(rpoints, rranges) and BK.stream_lost() then return conflict(BK.LOST_MSG) end
    local mv = BK.commit_check(wb, rpoints, rranges, false, plans, mver)
    if mv then return mv end
    -- Rows the transaction locked (FOR UPDATE / FOR SHARE) were read under
    -- those locks, outside its stream: the locks must have survived.
    if not pl_intact(txid, lock_gen) then return {'error', 1213, BROKEN_MSG} end
    local stale = stale_definition(fence) or M.lazy.guard(plans, fence, true) or M.engine.check(plans, true)
    if stale then return stale end
    local h = reads_w_locked(txid, rpoints, rranges)
    if h then return conflict('read row locked by prepared transaction ' .. h) end
    h = reads_ddl_conflict(rpoints, rranges)
    if h then return conflict(h) end
    h = writes_locked(txid, plans)
    if h then return conflict('row locked by prepared transaction ' .. h) end
    return nil
end

-- wb: the bucket of each write (see "Buckets"; nil from SQL servers that
-- predate them, which name none). mver: the membership version a
-- transaction that read every shard was routed with (see "Membership").
function tarn_commit_local(txid, writes, rpoints, rranges, lock_gen, fence, wb, mver)
    writable()
    local stream = box.is_in_txn() and tostring(ffi.cast('uint64_t', ffi.C.box_txn_id())) or nil
    if stream then M.fresh.fence_stream() else M.fresh.barrier() end
    BK.fresh_spaces(writes, rpoints, rranges)
    writable()
    local seq = inflight_begin()
    local ok, res = pcall(function()
        lk_fresh()
        fence_fresh()
        BK.fresh()
        -- Checked again below, where it counts; here to fail before writing.
        if not pl_intact(txid, lock_gen) then return {'error', 1213, BROKEN_MSG} end
        local stale = stale_definition(fence) or BK.commit_check(wb, rpoints, rranges, false, nil, mver)
        if stale then return stale end
        -- Without reads on this shard the coordinator sends no stream: the
        -- commit is then its own local transaction.
        if not box.is_in_txn() then
            if BK.has_reads(rpoints, rranges) then return conflict(BK.GONE_MSG) end
            box.begin(RW)
        end
        local engine = M.engine.guard(writes)
        if engine then box.rollback(); return engine end
        local throttle, write_deadline = M.vinyl.guard(writes)
        if throttle then return throttle end
        -- Only an existing, marked READ_CONFIRMED stream can bind this
        -- negative proof. Read its metadata before the first row image,
        -- retaining the original stream's MVCC read set through commit.
        local plain = stream and M.lazy.prove_plain(writes, fence, stream) or nil
        local plans, n = write_steps(writes, write_deadline, plain), 0
        M.lazy.capture(plans)
        for i = 1, #plans do
            if plans[i][P_RES] ~= nil then n = n + 1 end
        end
        inflight_writes(seq, plans)
        local r = atomic('CommitLocal', commit_local_checks, txid, lock_gen, fence, rpoints, rranges, plans, wb,
                         mver)
        if r ~= nil then return r end
        box.on_commit(function() pl_release_all(txid) end)
        box.commit()
        M.stats.commit_local = M.stats.commit_local + 1
        return {OK, n}
    end)
    inflight_end(seq)
    if not ok then
        if box.is_in_txn() then box.rollback() end
        reraise_readonly(res)
        local f = commit_failure(res)
        if f[2] == 1205 then pl_release_all(txid) end
        return f
    end
    if res[1] ~= OK and box.is_in_txn() then box.rollback() end
    if res[2] == 1205 then pl_release_all(txid) end
    return res
end


-- Commit of a read-only single-shard transaction (TarnCommit!SnapshotRead):
-- the lock check runs in the same MVCC view as the reads.
-- TarnCommit!ValidateRO (cross = true) / the commit of a single-shard
-- read-only stream (cross = false). Runs inside the reader's stream.
-- Only a writable leader that has been the leader since the stream began
-- may validate: a demoted leader whose connection survived can still serve
-- the stream's reads, but it misses writes committed by its successor, and
-- the probe write below goes to a data-temporary space, which Tarantool
-- accepts even on read-only instances.
function tarn_validate(txid, rpoints, rranges, cross, lock_gen, mver)
    writable()
    if box.is_in_txn() then M.fresh.fence_stream() end
    M.fresh.clock_check()
    M.fresh.controls()
    BK.fresh_spaces(nil, rpoints, rranges)
    writable()
    if not pl_intact(txid, lock_gen) then
        if box.is_in_txn() then box.rollback() end
        pl_release_all(txid)
        return {'error', 1213, BROKEN_MSG}
    end
    lk_fresh()
    -- (the tables held by a TRUNCATE or DROP TABLE, which a new leader or a
    -- restarted node reads from storage: reads_ddl_conflict)
    fence_fresh()
    BK.fresh()
    -- From here on nothing yields: the checks, the probe write and the
    -- commit are one step, on a node that is the leader, and has been since
    -- the stream began (TERM_TXN).
    writable()
    if box.is_in_txn() and BK.stream_lost() then
        box.rollback()
        return conflict(BK.LOST_MSG)
    end
    M.fresh.clock_check(); M.fresh.controls(); BK.fresh_spaces(nil, rpoints, rranges)
    if not box.is_in_txn() and BK.has_reads(rpoints, rranges) then return conflict(BK.GONE_MSG) end
    if box.is_in_txn() then
        -- "The reads are unchanged": memtx MVCC moves a read-only transaction
        -- whose reads were overwritten into a read view (it keeps seeing the
        -- old values and could commit), but refuses any write from a read
        -- view. A probe write turns that state into a conflict. Needed for
        -- single-shard read-only transactions too: the lock check below sees
        -- the current lock index, not the reads' snapshot.
        local ok, err = pcall(function() box.space._tarn_scratch:replace{1} end)
        if not ok then
            if box.is_in_txn() then box.rollback() end
            M.stats.validate_changed = M.stats.validate_changed + 1
            return conflict('read set changed before commit: ' .. tostring(err))
        end
    end
    local h = reads_w_locked(txid, rpoints, rranges)
    if h then
        if box.is_in_txn() then box.rollback() end
        return conflict('read row locked by prepared transaction ' .. h)
    end
    h = reads_ddl_conflict(rpoints, rranges)
    if h then
        if box.is_in_txn() then box.rollback() end
        return conflict(h)
    end
    -- A read routed to a bucket this shard no longer owns, or a read of
    -- every shard that may have missed the rows of a bucket moving here.
    local mv = BK.commit_check(nil, rpoints, rranges, false, nil, mver)
    if mv then
        if box.is_in_txn() then box.rollback() end
        return mv
    end
    if box.is_in_txn() then box.commit() end
    pl_release_all(txid)
    return {OK}
end

M.unlock_cond = fiber.cond()

local ITER = {[0] = 'EQ', [1] = 'REQ', [2] = 'ALL', [3] = 'LT', [4] = 'LE', [5] = 'GE', [6] = 'GT'}

-- tarn_select: a bounded index scan, rows from `key` in `iterator` order,
-- stopping after `limit` rows or once past `end_key` (inclusive if
-- end_incl). Inside a stream the reads are tracked by MVCC. With lock_check
-- (autocommit reads, TarnCommit!SnapshotRead), the scan waits while another
-- transaction holds a W lock on anything it covers; on memtx, scan and lock
-- check run without a yield in between, so they observe one state (vinyl:
-- checked_read). Returns {'ok', tuples[, position]}: one page (see
-- "Pages").
-- Scans longer than this many tuples yield inside stream transactions.
local SCAN_CHUNK = 1000
BK.scan_chunk = SCAN_CHUNK   -- (for the native procedures: BK.ns_sync)
-- Fiber slice of a long autocommit scan, which may not yield (seconds).
local LONG_SCAN_SLICE = {warn = 1.0, err = 30.0}

-- Pages (issue #77). A read returns at most cfg.scan_page_rows rows, or
-- rows of cfg.scan_page_bytes bytes, per call, and then the position of
-- its last row (`index:tuple_pos`); the caller continues after it. Every
-- row a call returns is held in the Lua heap until the reply is sent, so
-- without pages the heap grew with the range scanned, up to Tarantool's
-- Lua memory limit, where an allocation that failed outside a protected
-- call killed the instance. A read that finds the heap nearly full anyway
-- fails with 1041 instead (PG.read) and frees what it read.

-- Whether less than a reserve of the Lua heap is free (1/16 of the limit,
-- at least 16 MiB): what the replies, other requests and the node itself
-- need while reads run.
-- (A full collection runs at most every 100 ms: a heap that stays near the
-- reserve must not make every read collect it.)
--
-- A heap of garbage near the limit does not empty by itself (issue #73):
-- LuaJIT starts a collection cycle when the heap reaches a threshold, twice
-- what the last cycle left by default, and does not collect when an
-- allocation fails. With the threshold above the limit, every allocation
-- fails, the heap never reaches it, and every call (the recovery fiber's
-- too) fails with "not enough memory" until a manual collect. The heap
-- watchdog (PG.watch_heap) collects such a heap.
do
    local alloc_ok, alloc = pcall(require, 'internal.alloc')
    local collected = -math.huge
    local function reserve() return math.max(alloc.getlimit() / 16, 16 * 1024 * 1024) end
    -- A full collection when the heap is short and none ran for `every` s.
    local function collect(every)
        if clock.monotonic() - collected > every then
            collectgarbage()   -- (what is in use may be mostly garbage)
            collected = clock.monotonic()
        end
    end
    function PG.heap_low()
        if not alloc_ok then return false end
        if alloc.unused() >= reserve() then return false end
        collect(0.1)
        return alloc.unused() < reserve()
    end
    -- Native eligibility callbacks cannot run a collector/finalizer while
    -- preparing to borrow State. The watchdog owns pressure recovery.
    function PG.heap_available()
        return not alloc_ok or alloc.unused() >= reserve()
    end
    -- Check the heap every 100 ms (with no allocation while it is fine) and
    -- collect it when less than the reserve is free, at most every second
    -- (a heap that is full of live data is collected for nothing).
    function PG.watch_heap()
        if not alloc_ok then return end
        fiber.create(function()
            fiber.name('tarn_heap')
            while true do
                fiber.sleep(0.1)
                if alloc.unused() < reserve() then
                    local ok = pcall(collect, 1)
                    if ok and alloc.unused() >= reserve() then
                        M.stats.heap_collects = M.stats.heap_collects + 1
                    end
                end
            end
        end)
    end
end

function PG.full(n, bytes)
    return n >= M.cfg.scan_page_rows or bytes >= M.cfg.scan_page_bytes
end

-- Run read(...) and return its result, or the 1041 error status when it
-- ran out of heap (it stopped at heap_low, or an allocation failed).
function PG.read(read, ...)
    local ok, r
    if PG.heap_low() then ok, r = false, PG.OOM else ok, r = pcall(read, ...) end
    if ok then return r end
    if r == PG.OOM or tostring(r):find('not enough memory', 1, true) then
        M.stats.read_oom = M.stats.read_oom + 1
        return {'error', 1041, 'Out of memory: the storage node is short of Lua memory for this read'}
    end
    if M.engine then
        local changed = M.engine.translate_error(r)
        if changed then return changed end
    end
    error(r)
end

-- The storage call `fn`, failing with 1041 instead when the heap runs out.
function PG.bounded(fn) return function(...) return PG.read(fn, ...) end end

-- Whether a W lock was taken or released on a key of [lo, hi] of the index
-- since history entry `since` (an autocommit read of a vinyl table): true,
-- or 'gone' when that history is no longer complete.
local function w_logged_since(since, sid, iid, kd, lo, hi, lo_incl, hi_incl)
    if since + 1 < LOG_FLOOR then return 'gone' end
    for seq = since + 1, LOG_SEQ do
        local slot = seq % LOG_N
        if LOG_SID[slot] == sid and LOG_IID[slot] == iid
                and in_range(kd, msgpack.decode(LOG_KB[slot]), lo, hi, lo_incl, hi_incl) then
            return true
        end
    end
    return false
end

-- An autocommit read of a vinyl table, with the lock check (TarnCommit!
-- SnapshotRead): the rows `scan()` returns, read in a state in which no
-- prepared transaction holds a W lock on anything they cover. A memtx scan
-- does not yield, so it and its check see one state (tarn_select). A vinyl
-- scan may (see "Yields"): it runs inside a read-only transaction, so MVCC
-- gives it one snapshot, taken at some moment while it ran, and
-- `locked(rows, since)` covers every W lock taken or released meanwhile (a
-- table) as well as those held now (the holder). When none covered what it
-- read at any moment of the scan, the snapshot is a state in which
-- SnapshotRead could have read the same rows. DDL cache invalidation or a
-- generation change also discards the snapshot: a hold may already have
-- been released by its final check. Otherwise the read waits for the lock
-- and runs again (bounded by lock_wait).
local function checked_read(scan, locked)
    local deadline = clock.monotonic() + M.cfg.lock_wait
    while true do
        VY_SCANS = VY_SCANS + 1
        local s0, d0 = LOG_SEQ, DDL_GEN
        local ok, rows, more = pcall(function()
            box.begin({txn_isolation = 'read-confirmed'})
            return scan()
        end)
        if box.is_in_txn() then box.rollback() end
        VY_SCANS = VY_SCANS - 1
        if not ok then error(rows) end
        local h = atomic('SnapshotRead', function()
            if LK_STALE or FENCE_STALE then return {'stale'} end
            if DDL_GEN ~= d0 then return {'ddl'} end
            if NLOCK == 0 and LOG_SEQ == s0 and DDL_N == 0 then return nil end
            return locked(rows, s0, more)
        end)
        if h == nil then return {OK, rows, more} end
        if type(h) == 'table' and h[1] == 'stale' then
            if clock.monotonic() > deadline then
                return conflict('lock or table definition cache changed during the read')
            end
            lk_fresh()   -- a leader change meanwhile (raises ER_READONLY if demoted)
            fence_fresh()
            if clock.monotonic() > deadline then
                return conflict('lock or table definition cache changed during the read')
            end
        elseif type(h) == 'table' then
            -- A cross-shard write or DDL hold changed while the scan ran:
            -- read again (locks still held are waited out).
            if clock.monotonic() > deadline then
                return conflict('rows or DDL claims changed during the read')
            end
            M.stats.vy_rereads = M.stats.vy_rereads + 1
        else
            if clock.monotonic() > deadline then
                return conflict('row locked by prepared transaction ' .. h)
            end
            M.stats.lock_waits = M.stats.lock_waits + 1
            M.unlock_cond:wait(0.01)
        end
    end
end

-- Bounded index scan of tarn_select: rows from `key` in `it` order (after
-- the position `after` if given), stopping after `limit` rows or once past
-- `end_key`, skipping `offset` rows. At most one page (see "Pages"): returns
-- the rows, and the position of the last one when the page ended the scan
-- before its end.
function PG.scan(idx, kd, it, key, limit, end_key, end_incl, offset, reverse, after)
    local in_txn = box.is_in_txn()
    local unbounded = limit == nil or limit > SCAN_CHUNK
    if unbounded and not in_txn then
        -- A long autocommit scan must be atomic, so it cannot yield: give it
        -- time instead of failing with "fiber slice is exceeded" (#10).
        fiber.set_slice(LONG_SCAN_SLICE)
    end
    local skip = (offset ~= nil) and offset or 0   -- msgpack nil arrives as box.NULL
    if after == box.NULL then after = nil end   -- (msgpack nil)
    if after ~= nil then skip = 0 end   -- (the first page skipped them)
    local max_bytes = M.cfg.scan_page_bytes
    local n = limit
    if n == nil or n > M.cfg.scan_page_rows then n = M.cfg.scan_page_rows end
    if end_key == nil and n > 0 and skip == 0 and not (unbounded and in_txn) then
        local rows = idx:select(key, {iterator = it, limit = n, after = after})
        yield_point('scan')
        local bytes = 0
        for i = 1, #rows do
            bytes = bytes + rows[i]:bsize()
            if bytes >= max_bytes and i < #rows then
                for j = #rows, i + 1, -1 do rows[j] = nil end
                return rows, idx:tuple_pos(rows[i])
            end
        end
        if #rows == n and n ~= limit then return rows, idx:tuple_pos(rows[n]) end
        return rows
    end
    local rows, seen, bytes = {}, 0, 0
    for _, t in idx:pairs(key, {iterator = it, after = after}) do
        seen = seen + 1
        -- Inside a transaction MVCC keeps the view consistent across yields:
        -- let other requests run during long scans.
        if in_txn and seen % SCAN_CHUNK == 0 then fiber.yield() end
        if seen % 256 == 0 and PG.heap_low() then error(PG.OOM) end
        if end_key ~= nil then
            local c = kd:compare_with_key(t, end_key)
            if reverse then
                if c < 0 or (c == 0 and not end_incl) then break end
            else
                if c > 0 or (c == 0 and not end_incl) then break end
            end
        end
        if skip > 0 then skip = skip - 1
        else
            rows[#rows + 1] = t
            if limit ~= nil and #rows >= limit then break end
            bytes = bytes + t:bsize()
            if PG.full(#rows, bytes) then return rows, idx:tuple_pos(t) end
        end
    end
    return rows
end

-- The holder of a W lock on what a tarn_select scan covered, a table when a
-- W lock was there at some moment since history entry `since` (vinyl), or
-- nil. Covered: from the start key to the end key, or to the last row
-- returned when the limit or the page (`more`) cut the scan short. (A page
-- that continues an earlier one is checked from the start key: more than
-- it covered, which can only make it wait more.)
local function select_locked(space_id, index_id, idx, kd, it, key, limit, end_key, reverse, rows, since, more)
    if DDL_HELD[space_id] ~= nil then return DDL_HELD[space_id] end
    local lo, hi, h
    if (it == 'EQ' or it == 'REQ') and idx.unique and #key == #idx.parts then
        lo, hi = key, key
        h = point_w_locked('', space_id, index_id, key)
    else
        local first = (#key > 0) and key or nil
        local last = end_key
        if ((limit ~= nil and #rows >= limit) or more ~= nil) and #rows > 0 then
            last = kd:extract_key(rows[#rows]):totable()
        end
        if it == 'EQ' or it == 'REQ' then lo, hi = first, first
        elseif reverse then lo, hi = last, first
        else lo, hi = first, last end
        h = range_w_locked('', space_id, index_id, lo, hi, true, true)
    end
    if h == nil and since ~= nil then
        local w = w_logged_since(since, space_id, index_id, kd, lo, hi, true, true)
        if w then return {w} end
    end
    return h
end

-- The lock-checked scan of tarn_select (TarnCommit!SnapshotRead, RCRead):
-- {OK, rows[, position]} read in a state in which no prepared transaction
-- W-locks what they cover, or the conflict after waiting lock_wait.
function PG.checked(space, idx, kd, it, key, limit, end_key, end_incl, offset, reverse, after)
    local space_id, index_id = space.id, idx.id
    if space.engine == 'vinyl' and not box.is_in_txn() then
        return checked_read(
            function() return PG.scan(idx, kd, it, key, limit, end_key, end_incl, offset, reverse, after) end,
            function(rows, since, more)
                return select_locked(space_id, index_id, idx, kd, it, key, limit, end_key, reverse, rows, since, more)
            end)
    end
    -- memtx: scan and check without a yield in between observe one state.
    local deadline = clock.monotonic() + M.cfg.lock_wait
    while true do
        local rows, more = PG.scan(idx, kd, it, key, limit, end_key, end_incl, offset, reverse, after)
        if NLOCK == 0 and DDL_N == 0 then return {OK, rows, more} end
        local h = select_locked(space_id, index_id, idx, kd, it, key, limit, end_key, reverse, rows, nil, more)
        if h == nil then return {OK, rows, more} end
        if clock.monotonic() > deadline then
            return conflict('row locked by prepared transaction ' .. h)
        end
        M.stats.lock_waits = M.stats.lock_waits + 1
        M.unlock_cond:wait(0.01)
    end
end

-- tarn_select(space_id, index_id, key, iterator, limit, end_key, end_incl,
-- lock_check, offset, begin, after, route): one page of the scan (see
-- "Pages"), {'ok', tuples[, position]}; with a position, call again with it
-- as `after` for the next page. route: the bucket the read was routed by,
-- or {e = epoch} (see "Buckets").
function tarn_select(space_id, index_id, key, iterator, limit, end_key, end_incl, lock_check, offset, begin, after,
                     route)
    M.fresh.read(begin, lock_check)
    local mv = BK.check_read(route)
    if mv then return mv end
    -- A first stream request retains the fresh transaction; an autocommit
    -- barrier left none, so the existing memtx scan remains nonyielding.
    if lock_check == true then
        -- Refresh claims only after the request's quorum wait.
        lk_fresh()
        -- (and the tables held by a TRUNCATE or DROP TABLE, which the
        -- check below consults, are current: also for ts_select)
        fence_fresh()
    end
    local space = box.space[space_id]
    if space == nil then return (M.engine.missing_space(space_id) or {'error', 1146, 'no such space ' .. tostring(space_id)}) end
    M.fresh.space(space)
    local idx = space.index[index_id]
    if idx == nil then return no_such_index(space_id, index_id) end   -- dropped by ALTER TABLE
    local it = type(iterator) == 'number' and ITER[iterator] or string.upper(tostring(iterator or 'EQ'))
    key = key or {}
    local kd = index_key_def(space_id, index_id)
    local reverse = (it == 'LT' or it == 'LE' or it == 'REQ')
    if lock_check ~= true then
        return {OK, PG.scan(idx, kd, it, key, limit, end_key, end_incl, offset, reverse, after)}
    end
    return PG.checked(space, idx, kd, it, key, limit, end_key, end_incl, offset, reverse, after)
end

tarn_select = PG.bounded(BK.recheck(tarn_select, 12))

-- Rows of several keys of one index in one call (issue #10: IN lists, ORs of
-- equalities, row-value IN). For each key: the row with that key when it is
-- a full key of a unique index, else every row whose index key starts with
-- it (at most `limit` per key). Rows come back key by key. lock_check,
-- begin and route as in tarn_select (route: the keys' buckets, when they
-- were routed). One page at a time (see "Pages"): the reply
-- {'ok', rows[, resume]} carries, when the page ended early, where the next
-- call starts: resume = {i, position, n} continues with keys[i], after the
-- row at `position` (box.NULL: from its first row), n of its rows returned
-- already; pass it as `after`.
local function keys_scan(idx, keys, limit, after)
    local in_txn = box.is_in_txn()
    local nparts = #idx.parts
    local rows, n, bytes = {}, 0, 0
    local first, pos, done = 1, nil, 0
    if after ~= nil and after ~= box.NULL then
        first, done = after[1], after[3]
        if after[2] ~= box.NULL then pos = after[2] end
    end
    for i = first, #keys do
        local key = keys[i]
        if PG.full(#rows, bytes) then return rows, {i, box.NULL, 0} end
        if idx.unique and #key == nparts then
            local t = idx:get(key)
            if t ~= nil then
                rows[#rows + 1] = t
                bytes = bytes + t:bsize()
            end
        else
            local got = (i == first) and done or 0
            for _, t in idx:pairs(key, {iterator = 'EQ', after = (i == first) and pos or nil}) do
                rows[#rows + 1] = t
                got = got + 1
                if limit ~= nil and got >= limit then break end
                bytes = bytes + t:bsize()
                if got % 256 == 0 and PG.heap_low() then error(PG.OOM) end
                if PG.full(#rows, bytes) then return rows, {i, idx:tuple_pos(t), got} end
            end
        end
        n = n + 1
        -- Inside a transaction MVCC keeps the view consistent across yields;
        -- let other requests run on long key lists.
        if in_txn and n % 256 == 0 then fiber.yield() end
    end
    return rows
end

local function keys_locked(space_id, index_id, idx, kd, keys, since)
    if DDL_HELD[space_id] ~= nil then return DDL_HELD[space_id] end
    local nparts = #idx.parts
    for _, key in ipairs(keys) do
        local h
        if idx.unique and #key == nparts then
            h = point_w_locked('', space_id, index_id, key)
        else
            h = range_w_locked('', space_id, index_id, key, key, true, true)
        end
        if h ~= nil then return h end
        if since ~= nil then
            local w = w_logged_since(since, space_id, index_id, kd, key, key, true, true)
            if w then return {w} end
        end
    end
    return nil
end

function tarn_select_keys(space_id, index_id, keys, limit, lock_check, begin, after, route)
    M.fresh.read(begin, lock_check)
    local mv = BK.check_read(route)
    if mv then return mv end
    if lock_check == true then
        lk_fresh()
        fence_fresh()   -- (the tables held by a TRUNCATE or DROP TABLE)
    end
    local space = box.space[space_id]
    if space == nil then return (M.engine.missing_space(space_id) or {'error', 1146, 'no such space ' .. tostring(space_id)}) end
    M.fresh.space(space)
    local idx = space.index[index_id]
    if idx == nil then return no_such_index(space_id, index_id) end   -- dropped by ALTER TABLE
    if lock_check ~= true then return {OK, keys_scan(idx, keys, limit, after)} end
    -- (The lock check covers every key, also those of other pages.)
    if space.engine == 'vinyl' and not box.is_in_txn() then
        local kd = index_key_def(space_id, index_id)
        return checked_read(
            function() return keys_scan(idx, keys, limit, after) end,
            function(_, since) return keys_locked(space_id, index_id, idx, kd, keys, since) end)
    end
    local deadline = clock.monotonic() + M.cfg.lock_wait
    while true do
        local rows, more = keys_scan(idx, keys, limit, after)
        if NLOCK == 0 and DDL_N == 0 then return {OK, rows, more} end
        local h = keys_locked(space_id, index_id, idx, nil, keys, nil)
        if h == nil then return {OK, rows, more} end
        if clock.monotonic() > deadline then
            return conflict('row locked by prepared transaction ' .. h)
        end
        M.stats.lock_waits = M.stats.lock_waits + 1
        M.unlock_cond:wait(0.01)
    end
end

tarn_select_keys = PG.bounded(BK.recheck(tarn_select_keys, 8))

-- A co-located join (issue #83), read as dependent primary-key prefixes.
-- reads[i] = {space_id, parent, bindings}; parent is 0 (constants only),
-- or an earlier 1-based slot. A binding is {0, native_value} or
-- {1, native_field_of_parent}. Rust proves co-location, types/collations
-- and SQL eligibility; storage never evaluates SQL or joins tuples.
-- Reply slots[i] = {prefixes_actually_read, tuples}. All slots share the
-- same snapshot, W-lock-history interval, and row/key/byte budget. A cap
-- or an absent physical source field discards everything: {OK, {}, false}
-- asks Rust to use its existing executor, never a partial SQL result.
function PG.join_plan(reads)
    local bad = {'error', 1210, 'Incorrect arguments to tarn_select_join'}
    if type(reads) ~= 'table' or #reads == 0 or #reads > 16 then return nil, bad end
    local plan = {}
    for i, r in ipairs(reads) do
        if type(r) ~= 'table' or #r ~= 3 or type(r[1]) ~= 'number' or r[1] % 1 ~= 0
           or r[1] <= 0 or type(r[2]) ~= 'number' or r[2] % 1 ~= 0 or r[2] < 0 or r[2] >= i
           or type(r[3]) ~= 'table' or #r[3] == 0 then return nil, bad end
        local sp = box.space[r[1]]
        if sp == nil then return nil, (M.engine.missing_space(r[1]) or {'error', 1146, 'no such space ' .. tostring(r[1])}) end
        M.fresh.space(sp)
        local idx = sp.index[0]
        if idx == nil then return nil, no_such_index(r[1], 0) end
        if #r[3] > #idx.parts then return nil, bad end
        for _, b in ipairs(r[3]) do
            if type(b) ~= 'table' or #b ~= 2 then return nil, bad end
            if b[1] == 1 then
                if r[2] == 0 or type(b[2]) ~= 'number' or b[2] % 1 ~= 0 or b[2] < 1
                   or b[2] > plan[r[2]].fields then return nil, bad end
            elseif b[1] ~= 0 or b[2] == nil or type(b[2]) == 'table' then
                return nil, bad
            end
        end
        plan[i] = {space = sp, idx = idx, kd = index_key_def(sp.id, 0), parent = r[2], bindings = r[3],
                   fields = #sp:format()}
    end
    return plan
end

function PG.join_scan(plan)
    local slots, nrows, nkeys, bytes, work = {}, 0, 0, 0, 0
    local in_txn = box.is_in_txn()
    local function progress()
        work = work + 1
        if work % 256 == 0 and PG.heap_low() then error(PG.OOM) end
        if in_txn and work % SCAN_CHUNK == 0 then fiber.yield() end
    end
    for i, p in ipairs(plan) do
        local keys, rows, seen = {}, {}, {}
        slots[i] = {keys, rows}
        local parents = p.parent == 0 and {false} or slots[p.parent][2]
        for _, parent in ipairs(parents) do
            local key, null = {}, false
            for j, b in ipairs(p.bindings) do
                local v = b[2]
                if b[1] == 1 then
                    -- An instant-added field can be absent but hold a
                    -- non-NULL SQL fill: only Rust knows that fill.
                    if b[2] > #parent then return {}, false end
                    v = parent[b[2]]
                end
                if v == nil or v == box.NULL then null = true; break end
                key[j] = v
            end
            if not null then
                local kb = msgpack.encode(key)
                if not seen[kb] then
                    if nkeys >= 4096 or bytes + #kb > M.cfg.scan_page_bytes then return {}, false end
                    seen[kb] = true
                    nkeys, bytes = nkeys + 1, bytes + #kb
                    keys[#keys + 1] = key -- includes a probe that finds no row
                    for _, t in p.idx:pairs(key, {iterator = 'EQ'}) do
                        local size = t:bsize()
                        if nrows >= M.cfg.scan_page_rows or bytes + size > M.cfg.scan_page_bytes then
                            return {}, false
                        end
                        rows[#rows + 1] = t
                        nrows, bytes = nrows + 1, bytes + size
                        progress()
                    end
                end
            end
            progress() -- duplicate and NULL source keys must also yield fairly
        end
        yield_point('join_scan') -- tests: after one table, before the next
    end
    return slots, true
end

function tarn_select_join(reads, lock_check, begin, route)
    if type(lock_check) ~= 'boolean' or type(begin) ~= 'boolean' or (lock_check and begin) then
        return {'error', 1210, 'Incorrect arguments to tarn_select_join'}
    end
    M.fresh.read(begin, lock_check)
    local mv = BK.check_read(route)
    if mv then return mv end
    if lock_check then
        lk_fresh()
        -- A restart or new leader may know no cached DDL holds yet.
        -- Restore them before checked_read can use its no-lock fast path.
        fence_fresh()
    end
    local plan, bad = PG.join_plan(reads)
    if bad then return bad end
    if not lock_check then
        if not box.is_in_txn() then return {'error', 1210, 'tarn_select_join needs a stream transaction'} end
        return {OK, PG.join_scan(plan)}
    end
    -- Every engine uses one read-confirmed transaction: memtx scans may
    -- yield too, and mixing individually checked tables would fracture it.
    if box.is_in_txn() then return {'error', 1210, 'tarn_select_join lock check needs no stream transaction'} end
    return checked_read(function() return PG.join_scan(plan) end, function(slots, since, complete)
        if not complete then return nil end -- discarded, no rows observed
        for i, p in ipairs(plan) do
            if #slots[i][1] > 0 then
                local h = keys_locked(p.space.id, 0, p.idx, p.kd, slots[i][1], since)
                if h ~= nil then return h end
            end
        end
        return nil
    end)
end

tarn_select_join = PG.bounded(BK.recheck(tarn_select_join, 4))

-- tarn_count: the number of rows a tarn_select scan (`key`, `iterator`,
-- `end_key`, `end_incl`) would return that satisfy every residual predicate
-- of `preds` and whose primary key is not in `exclude` (rows the calling
-- transaction has written, which it counts itself), without returning them
-- (issue #52). A predicate is {field, op, value, fill, int}: the tuple field
-- (1-based; `fill` when the tuple ends before it), 'eq' | 'ne' | 'lt' |
-- 'le' | 'gt' | 'ge' against `value`, 'in' against an array of values, or
-- 'null' | 'notnull'; `int` compares integers exactly, else strings by
-- bytes. A comparison with NULL never holds, as in SQL. An equality prefix
-- or a whole index without predicates is counted by the index. lock_check,
-- begin and route as in tarn_select, which it mirrors. Returns {'ok', n}.
local function pred_cmp(a, b, int)
    if int and not (type(a) == 'number' and type(b) == 'number') then
        if int_lt(a, b) then return -1 end
        if int_lt(b, a) then return 1 end
        return 0
    end
    if a < b then return -1 end
    if a > b then return 1 end
    return 0
end

local function preds_match(t, preds)
    local len = #t
    for i = 1, #preds do
        local p = preds[i]
        local op = p[2]
        local v
        if p[1] <= len then v = t[p[1]] else v = p[4] end
        if op == 'null' then
            if v ~= nil then return false end
        elseif v == nil then
            return false
        elseif op == 'in' then
            local any = false
            for _, x in ipairs(p[3]) do
                if pred_cmp(v, x, p[5]) == 0 then any = true; break end
            end
            if not any then return false end
        elseif op ~= 'notnull' then
            local c = pred_cmp(v, p[3], p[5])
            local ok
            if op == 'eq' then ok = c == 0
            elseif op == 'ne' then ok = c ~= 0
            elseif op == 'lt' then ok = c < 0
            elseif op == 'le' then ok = c <= 0
            elseif op == 'gt' then ok = c > 0
            else ok = c >= 0 end
            if not ok then return false end
        end
    end
    return true
end

-- Whether the scan (`key`, `it`, `end_key`, `end_incl`) covers tuple t.
local function scan_covers(kd, t, it, key, end_key, end_incl, reverse)
    if #key > 0 and it ~= 'ALL' then
        local c = kd:compare_with_key(t, key)
        if (it == 'EQ' or it == 'REQ') and c ~= 0 then return false end
        if (it == 'GE' and c < 0) or (it == 'GT' and c <= 0) then return false end
        if (it == 'LE' and c > 0) or (it == 'LT' and c >= 0) then return false end
    end
    if end_key ~= nil then
        local c = kd:compare_with_key(t, end_key)
        if reverse then
            if c < 0 or (c == 0 and not end_incl) then return false end
        else
            if c > 0 or (c == 0 and not end_incl) then return false end
        end
    end
    return true
end

-- The primary index of the table a COUNT or reduce scans. A copy's cutover
-- may have dropped the space while the read yielded (a replaced table's old
-- space, lua/tarn_engine.lua). The read then fails as one holding the
-- space's index handle does, with the space's NO_SUCH_SPACE: PG.read turns
-- that into 1412 for a space a copy replaced (M.engine.translate_error),
-- which the SQL server runs again with the new definition.
function PG.scanned_primary(space_id)
    local space = box.space[space_id]
    if space == nil then
        error(box.error.new{code = box.error.NO_SUCH_SPACE, space = space_id,
            reason = "Space '" .. tostring(space_id) .. "' does not exist"})
    end
    return space.index[0]
end

local function count_scan(space_id, idx, kd, it, key, end_key, end_incl, reverse, preds, exclude)
    local in_txn = box.is_in_txn()
    if not in_txn then fiber.set_slice(LONG_SCAN_SLICE) end   -- see PG.scan
    local n = 0
    if #preds == 0 and end_key == nil and (it == 'EQ' or it == 'ALL') then
        n = idx:count(key, {iterator = it})
        yield_point('scan')
    else
        local seen = 0
        for _, t in idx:pairs(key, {iterator = it}) do
            seen = seen + 1
            -- Inside a transaction MVCC keeps the view consistent across
            -- yields: let other requests run during long scans.
            if in_txn and seen % SCAN_CHUNK == 0 then fiber.yield() end
            if end_key ~= nil then
                local c = kd:compare_with_key(t, end_key)
                if reverse then
                    if c < 0 or (c == 0 and not end_incl) then break end
                else
                    if c > 0 or (c == 0 and not end_incl) then break end
                end
            end
            if preds_match(t, preds) then n = n + 1 end
        end
    end
    -- The stored versions of rows the caller wrote are not its to count.
    -- (In a stream these gets are reads MVCC tracks: a concurrent commit to
    -- such a row can only abort the caller earlier, as it writes the row.)
    local pk = PG.scanned_primary(space_id)
    for _, k in ipairs(exclude) do
        local t = pk:get(k)
        if t ~= nil and scan_covers(kd, t, it, key, end_key, end_incl, reverse) and preds_match(t, preds) then
            n = n - 1
        end
    end
    return n
end

-- Typed partials preserve SQL NULLs and exact signed/unsigned integers.
-- DECIMAL/DOUBLE expressions and collation-sensitive extrema stay in Rust.
-- A guard below 38 decimal digits refuses a partial before arithmetic could
-- round; the caller discards every partial and repeats only read-only work.
do
local SUM_GUARD = decimal.new('1000000000000000000000000000000000000') -- 10^36
local EXACT = 2 ^ 52
local function add(a, b)
    if type(a) == 'number' and type(b) == 'number' and math.abs(a) < EXACT and math.abs(b) < EXACT then
        return a + b
    end
    return decimal.new(a) + decimal.new(b)
end
function PG.reduce_scan(space_id, idx, kd, it, key, end_key, end_incl, reverse, preds, exclude, aggs)
    local in_txn = box.is_in_txn()
    if not in_txn then fiber.set_slice(LONG_SCAN_SLICE) end
    local pk, omitted = PG.scanned_primary(space_id), {}
    local pkd = index_key_def(space_id, 0)
    for _, k in ipairs(exclude) do
        local t = pk:get(k)
        if t ~= nil then omitted[msgpack.encode(pkd:extract_key(t))] = true end
    end
    local out = {}
    for i, a in ipairs(aggs) do out[i] = (a[1] == 'count' or a[1] == 'countstar') and 0ULL or box.NULL end
    local seen = 0
    for _, t in idx:pairs(key, {iterator = it}) do
        seen = seen + 1
        if in_txn and seen % SCAN_CHUNK == 0 then fiber.yield() end
        if end_key ~= nil then
            local c = kd:compare_with_key(t, end_key)
            if (reverse and (c < 0 or (c == 0 and not end_incl)))
                or (not reverse and (c > 0 or (c == 0 and not end_incl))) then break end
        end
        if (next(omitted) == nil or not omitted[msgpack.encode(pkd:extract_key(t))]) and preds_match(t, preds) then
            for i, a in ipairs(aggs) do
                local op, field = a[1], a[2]
                local v
                if field <= #t then v = t[field] else v = a[3] end
                if op == 'countstar' or (op == 'count' and v ~= nil) then out[i] = out[i] + 1ULL
                elseif v ~= nil and op ~= 'count' then
                    if op == 'sum' then
                        local s = out[i] == nil and 0 or out[i]
                        if s > SUM_GUARD or s < -SUM_GUARD then return {}, false end
                        out[i] = add(s, v)
                    elseif out[i] == nil or (op == 'min' and int_lt(v, out[i])) or (op == 'max' and int_lt(out[i], v)) then
                        out[i] = v
                    end
                end
            end
        end
    end
    yield_point('reduce_scan')
    for i, a in ipairs(aggs) do
        if a[1] == 'sum' and out[i] ~= nil then
            out[i] = tostring(decimal.new(out[i]))
        end
    end
    return out, true
end
end

function tarn_count(space_id, index_id, key, iterator, end_key, end_incl, preds, exclude, lock_check, begin, route, aggs)
    M.fresh.read(begin, lock_check)
    local mv = BK.check_read(route)
    if mv then return mv end
    if lock_check == true then
        lk_fresh()
        fence_fresh()   -- (the tables held by a TRUNCATE or DROP TABLE)
    end
    local space = box.space[space_id]
    if space == nil then return (M.engine.missing_space(space_id) or {'error', 1146, 'no such space ' .. tostring(space_id)}) end
    M.fresh.space(space)
    local idx = space.index[index_id]
    if idx == nil then return no_such_index(space_id, index_id) end   -- dropped by ALTER TABLE
    local it = type(iterator) == 'number' and ITER[iterator] or string.upper(tostring(iterator or 'EQ'))
    key = key or {}
    if end_key == box.NULL then end_key = nil end
    preds = preds or {}
    exclude = exclude or {}
    local kd = index_key_def(space_id, index_id)
    local reverse = (it == 'LT' or it == 'LE' or it == 'REQ')
    local function scan()
        if aggs ~= nil then
            return PG.reduce_scan(space_id, idx, kd, it, key, end_key, end_incl, reverse, preds, exclude, aggs)
        end
        return count_scan(space_id, idx, kd, it, key, end_key, end_incl, reverse, preds, exclude)
    end
    if lock_check ~= true then return {OK, scan()} end
    if space.engine == 'vinyl' and not box.is_in_txn() then
        return checked_read(scan, function(_, since)
            return select_locked(space_id, index_id, idx, kd, it, key, nil, end_key, reverse, nil, since)
        end)
    end
    -- memtx: count and check without a yield in between observe one state.
    local deadline = clock.monotonic() + M.cfg.lock_wait
    while true do
        local n, complete = scan()
        if NLOCK == 0 and DDL_N == 0 then return aggs and {OK, n, complete} or {OK, n} end
        local h = select_locked(space_id, index_id, idx, kd, it, key, nil, end_key, reverse, nil, nil)
        if h == nil then return aggs and {OK, n, complete} or {OK, n} end
        if clock.monotonic() > deadline then
            return conflict('row locked by prepared transaction ' .. h)
        end
        M.stats.lock_waits = M.stats.lock_waits + 1
        M.unlock_cond:wait(0.01)
    end
end

-- (A count holds no rows; it fails with 1041 like a read if the heap runs
-- out anyway.)
tarn_count = PG.bounded(BK.recheck(tarn_count, 11))

-- Optional procedure names let old storage refuse before beginning a stream.
-- Reuse the count scan's exact MVCC/lock-history/DDL/routing boundary.
tarn_reduce = tarn_count

-- A page is captured and checked by the ordinary SELECT before immutable
-- tuples are filtered/projected. Its continuation and coverage describe the
-- original page, including rows the residual predicate rejected. This keeps
-- empty qualifying pages from truncating the scan or weakening validation.
function tarn_select_projected(space_id, index_id, key, iterator, limit, end_key, end_incl,
                               lock_check, offset, begin, after, route, fields, preds, boundary)
    local r = tarn_select(space_id, index_id, key, iterator, limit, end_key, end_incl,
                          lock_check, offset, begin, after, route)
    if r[1] ~= OK then return r end
    local function project(t, fs)
        local row = {}
        for i, f in ipairs(fs) do
            if f[1] <= #t then row[i] = t[f[1]] else row[i] = f[2] end
        end
        return row
    end
    local rows, out = r[2], {}
    for _, t in ipairs(rows) do
        if preds_match(t, preds) then out[#out + 1] = project(t, fields) end
    end
    return {OK, out, r[3] or box.NULL, #rows, #rows > 0 and project(rows[#rows], boundary) or box.NULL}
end

tarn_select_projected = PG.bounded(BK.recheck(tarn_select_projected, 12))

-- tarn_estimate: row counts that choose the access path of an ordered read
-- with LIMIT (issue #81). Range A, the equality prefix `a_key` of index
-- `a_index`, would be read whole and sorted; range B, the prefix `b_key` of
-- `b_index`, follows ORDER BY and would be paged until enough rows qualify,
-- about budget/n_a * n_b rows when A's conditions are what B filters on.
-- Returns {'ok', n_a, n_b, nil}: memtx counts both in its index (no scan).
-- Vinyl, whose counts scan, measures instead what paging B would read
-- (issue #93), when `b_iter` ('EQ', or 'REQ' for a backwards page) says B
-- is its whole prefix: it reads B's first page (4 * budget rows, as the
-- paged read's first page): when it holds budget rows of A's prefix,
-- paging reads that page; with fewer, it reads about as many rows as their
-- share of the page says (the later pages, which double, may read up to
-- twice that); a B shorter than the page is read whole. Then it counts A
-- only up to that cost. Rows of A's prefix stand in for rows that satisfy
-- WHERE, which may be fewer: a selective condition outside A's index makes
-- paging read more than the cost, as with the counts of memtx. That returns
-- {'ok', n_a, 0, cost}: B wins when cost < n_a. Without a sample, or when
-- the page holds no row of A, it gives the index size as n_b (at least B's
-- rows) and counts A only up to the point where paging B is sure to read
-- fewer rows. Either count stops at one page (cfg.scan_page_rows, issue
-- #77): n_a is 0 when the answer lies past it, which keeps the plan.
-- Neither is a read of the transaction: the counts only pick between two
-- paths to the same rows.
function tarn_estimate(space_id, a_index, a_key, b_index, b_key, budget, b_iter)
    local space = box.space[space_id]
    if space == nil then return (M.engine.missing_space(space_id) or {'error', 1146, 'no such space ' .. tostring(space_id)}) end
    local a, b = space.index[a_index], space.index[b_index]
    if a == nil or b == nil then return no_such_index(space_id, a == nil and a_index or b_index) end
    if space.engine ~= 'vinyl' then
        return {OK, a:count(a_key, {iterator = 'EQ'}), b:count(b_key, {iterator = 'EQ'}), box.NULL}
    end
    local page = M.cfg.scan_page_rows
    fiber.set_slice(LONG_SCAN_SLICE)   -- see PG.scan
    if (b_iter == 'EQ' or b_iter == 'REQ') and budget <= page / 4 then
        local kd = index_key_def(space_id, a_index)
        local sample, seen, hits, cost = budget * 4, 0, 0, nil
        for _, t in b:pairs(b_key, {iterator = b_iter}) do
            seen = seen + 1
            if kd:compare_with_key(t, a_key) == 0 then
                hits = hits + 1
                -- (the paged read fetches its whole first page anyway)
                if hits == budget then cost = sample; break end
            end
            if seen >= sample then break end
        end
        if cost == nil and seen < sample then
            cost = seen                     -- B ends within its first page
        elseif cost == nil and hits > 0 then
            cost = math.ceil(sample * budget / hits)
        end
        if cost ~= nil then
            if cost >= page then return {OK, 0, 0, cost} end
            local na = 0
            for _ in a:pairs(a_key, {iterator = 'EQ'}) do
                na = na + 1
                if na > cost then break end
            end
            return {OK, na, 0, cost}
        end
    end
    local nb = b:len()
    -- (budget * nb > page^2 means cap > page; tested before the product,
    -- which a huge budget would overflow)
    if budget > page * page / math.max(nb, 1) then return {OK, 0, nb, box.NULL} end
    local cap = math.floor(math.sqrt(budget * nb)) + 1
    if cap > page then return {OK, 0, nb, box.NULL} end
    local na = 0
    for _ in a:pairs(a_key, {iterator = 'EQ'}) do
        na = na + 1
        if na >= cap then break end
    end
    return {OK, na, nb, box.NULL}
end

function tarn_read(space_id, index_id, key, iterator, limit, offset)
    return tarn_select(space_id, index_id, key, iterator, limit, nil, true, true, offset)
end

-- Step 2 of an autocommit write (see "Yields"). 'plocked': a row lock is in
-- the way (wait for it); 'locked': a prepared transaction's lock.
local function autocommit_checks(fence, plans, wb)
    if not still_fresh() then return conflict(FRESH_MSG) end
    BK.fresh_plans(plans)
    local st = stale_definition(fence) or M.lazy.guard(plans, fence, true) or M.engine.check(plans, true)
               or BK.commit_check(wb, nil, nil, false, plans)
    if st then return st end
    if PL_N > 0 then
        for i = 1, #plans do
            local p = plans[i]
            local ph = write_plocked('', p[P_SPACE], p[P_PK], p[P_NEW])
            if ph then return {'plocked', ph} end
        end
    end
    local h = writes_locked('', plans)
    if h then return {'locked', h} end
    return nil
end

-- Autocommit DML outside any stream: one local transaction. Waits (bounded)
-- for conflicting locks of prepared cross-shard txns to clear, then retries.
-- Returns {'ok', affected_rows, last_tuple}.
-- opts.wb: the bucket of each write (see "Buckets").
function tarn_autocommit(writes, opts)
    writable()
    -- Even a conditional no-op observes data without emitting synchronous
    -- WAL. Establish freshness before any cache/lock/data-dependent result.
    M.fresh.barrier()
    BK.fresh_spaces(writes)
    lk_fresh()   -- raises ER_READONLY before anything is written
    pl_fresh()
    local fence = opts and opts.fence
    local wb = opts and opts.wb
    local found_rows = opts and opts.found_rows == true
    local deadline = clock.monotonic() + M.cfg.lock_wait
    -- Rows held by another transaction's row lock: wait (holding nothing,
    -- so this cannot deadlock) up to the session's lock wait timeout, as an
    -- InnoDB autocommit statement waits for row locks.
    local lock_timeout = opts and opts.lock_timeout
    if lock_timeout == nil or lock_timeout == box.NULL then lock_timeout = 50 end
    local pl_deadline = clock.monotonic() + lock_timeout
    while true do
        local seq = inflight_begin()
        local ok, res = pcall(function()
            fence_fresh()
            BK.fresh()
            local stale = stale_definition(fence) or BK.commit_check(wb, nil, nil, false)
            if stale then return stale end
            box.begin(RW)
            local engine = M.engine.guard(writes)
            if engine then box.rollback(); return engine end
            local throttle, write_deadline = M.vinyl.guard(writes)
            if throttle then box.rollback(); return throttle end
            local plans, n, last = write_steps(writes, write_deadline), 0, nil
            M.lazy.capture(plans)
            for i = 1, #writes do
                local p = plans[i]
                n = n + affected(writes[i][1], p[P_OLD], p[P_RES], found_rows)
                if p[P_RES] ~= nil then last = p[P_RES] end
            end
            inflight_writes(seq, plans)
            local r = atomic('autocommit', autocommit_checks, fence, plans, wb)
            if r ~= nil then
                box.rollback()
                return r
            end
            box.commit()
            return {OK, n, last}
        end)
        inflight_end(seq)
        if not ok then
            if box.is_in_txn() then box.rollback() end
            reraise_readonly(res)
            return commit_failure(res)
        end
        if res[1] == 'plocked' then
            if clock.monotonic() > pl_deadline then
                M.stats.lock_timeouts = M.stats.lock_timeouts + 1
                return {'timeout', 1205, LOCK_TIMEOUT_MSG}
            end
            M.stats.plock_waits = M.stats.plock_waits + 1
            M.pl_cond:wait(math.min(0.1, math.max(0.001, pl_deadline - clock.monotonic())))
            deadline = clock.monotonic() + M.cfg.lock_wait
        elseif res[1] ~= 'locked' then
            return res
        else
            if clock.monotonic() > deadline then
                return conflict('row locked by prepared transaction ' .. res[2])
            end
            M.stats.lock_waits = M.stats.lock_waits + 1
            M.unlock_cond:wait(0.01)
        end
    end
end

-- Step 2 of CommitRC (see "Yields").
local function commit_rc_checks(txid, gen, fence, plans, wb)
    if not still_fresh() then return conflict(FRESH_MSG) end
    BK.fresh_plans(plans)
    if not pl_intact(txid, gen) then return {'error', 1213, BROKEN_MSG} end
    local st = stale_definition(fence) or M.lazy.guard(plans, fence, true) or M.engine.check(plans, true)
               or BK.commit_check(wb, nil, nil, false, plans)
    if st then return st end
    local h = writes_locked(txid, plans)
    if h then return {'locked', h} end
    return nil
end

-- TarnCommit!CommitRC: the commit of a READ COMMITTED transaction whose
-- writes are all on this shard. Its row locks must have survived (same
-- generation, not broken); prepared transactions' locks on what it writes
-- are waited out (bounded); the writes are applied in one local
-- transaction, and the row locks are released once it has committed.
-- Returns {'ok', n} or {status, code, message}.
-- wb: the bucket of each write (see "Buckets").
-- (tarn_commit_rc, its phases counted: lua/tarn_phases.lua)
function M.rc_commit(txid, writes, gen, fence, wb)
    writable()
    local seq   -- the attempt in flight, if any
    local PH = M.phases
    local ok, res = pcall(function()
        local p0, p1, p2 = PH.start()
        lk_fresh()
        if not pl_intact(txid, gen) then
            pl_release_all(txid)
            return {'error', 1213, BROKEN_MSG}
        end
        PH.stop('commit_fresh', p0, p1, p2)
        local deadline = clock.monotonic() + M.cfg.lock_wait
        while true do
            p0, p1, p2 = PH.start()
            fence_fresh()
            BK.fresh()
            local stale = stale_definition(fence) or BK.commit_check(wb, nil, nil, false)
            PH.stop('commit_fresh', p0, p1, p2)
            if stale then
                pl_release_all(txid)
                return stale
            end
            p0, p1, p2 = PH.start()
            seq = inflight_begin()
            box.begin(RW)
            local engine = M.engine.guard(writes)
            if engine then box.rollback(); pl_release_all(txid); return engine end
            local throttle, write_deadline = M.vinyl.guard(writes)
            if throttle then box.rollback(); pl_release_all(txid); return throttle end
            local plans, n = write_steps(writes, write_deadline), 0
            M.lazy.capture(plans)
            for i = 1, #plans do
                if plans[i][P_RES] ~= nil then n = n + 1 end
            end
            inflight_writes(seq, plans)
            PH.stop('commit_plan', p0, p1, p2)
            p0, p1, p2 = PH.start()
            local r = atomic('CommitRC', commit_rc_checks, txid, gen, fence, plans, wb)
            PH.stop('commit_checks', p0, p1, p2)
            if r == nil then
                box.on_commit(function()
                    local r0, r1, r2 = PH.start()
                    pl_release_all(txid)
                    PH.stop('commit_release', r0, r1, r2)
                end)
                p0, p1, p2 = PH.start()
                local okc, cerr = pcall(box.commit)
                PH.stop('commit_wal', p0, p1, p2)
                inflight_end(seq)
                if not okc then error(cerr) end
                M.stats.commit_rc = M.stats.commit_rc + 1
                return {OK, n}
            end
            box.rollback()
            inflight_end(seq)
            if r[1] ~= 'locked' then
                if r[2] == 1213 or r[2] == 1412 then pl_release_all(txid) end
                return r
            end
            if clock.monotonic() > deadline then
                return conflict('row locked by prepared transaction ' .. r[2])
            end
            M.stats.lock_waits = M.stats.lock_waits + 1
            p0, p1, p2 = PH.start()
            M.unlock_cond:wait(0.01)
            PH.stop('commit_lock_wait', p0, p1, p2)
        end
    end)
    if seq then inflight_end(seq) end
    if not ok then
        if box.is_in_txn() then box.rollback() end
        reraise_readonly(res)
        local f = commit_failure(res)
        if f[2] == 1205 then pl_release_all(txid) end
        return f
    end
    return res
end
function tarn_commit_rc(txid, writes, gen, fence, wb)
    local t0, a0, s0 = M.phases.start()
    local r = M.rc_commit(txid, writes, gen, fence, wb)
    M.phases.stop('commit_total', t0, a0, s0)
    return r
end

-------------------------------------------------------------------------------
-- Cross-shard commit: participant side
-------------------------------------------------------------------------------

local function now() return M.clock.now() end

-- Expiry of a record written now: no PREPARE of its transaction can be
-- accepted after this time (the transaction started before now, by at most
-- TWO skew margins cover changing offsets between issuance, record creation
-- and collection. The immutable policy and GC high-water survive promotion.

-- TarnCommit!Prepare. Runs inside the transaction's stream on this shard.
--   txid, dshard, parts : transaction id, decision shard, participant shards
--   writes  : {{op, space_id, tuple_or_key}, ...}  (op: insert/replace/delete)
--   rpoints : {{space_id, index_id, key}, ...}       point reads
--   rranges : {{space_id, index_id, lo, hi, lo_incl, hi_incl}, ...}  scans
--   txn_ts  : coordinator's start time (prepares older than max_txn_age refused)
-- Returns {'yes'}, {'no', code, message} (leaves a tombstone), or
-- {'expired', 1213, message} for a transaction older than max_txn_age: no
-- record is written and the reply is neither a YES nor a NO (TarnCommit:
-- Prepare requires t \notin expired), because a delayed or duplicated
-- PREPARE may meet a participant whose records were already collected after
-- the transaction committed. Raises ER_READONLY on a read-only instance.
-- Step 2 of Prepare (see "Yields"): readsOK, writesOK and recOK on the state
-- the PREPARE is prepared in, then the locks and the records. Returns
-- {code, message} for a NO vote, or nil.
local P_KEYS = 7
local function prepare_locks(txid, dshard, parts, writes, rpoints, rranges, lock_gen, fence, plans, wb, mver,
                             txn_ts, clock_epoch)
    local ce = M.clock.admit(txn_ts, clock_epoch, BK.clock_ids(parts, dshard))
    if ce then return {ce[2], ce[3], ce[1]} end
    if not still_fresh() then return {1213, FRESH_MSG} end
    BK.fresh_plans(plans)
    if BK.has_reads(rpoints, rranges) and BK.stream_lost() then return {1213, BK.LOST_MSG} end
    if not pl_intact(txid, lock_gen) then return {1213, BROKEN_MSG} end
    if stale_definition(fence) then return {1412, STALE_DEF_MSG} end
    local capture = M.lazy.guard(plans, fence, true) or M.engine.check(plans, true)
    if capture then return {capture[2], capture[3]} end
    capture = M.lazy.reserve(txid, plans)
    if capture then return capture end
    -- The buckets: owned, not fenced by a move (it would wait for these
    -- locks), and no read of every shard missing a moving bucket's rows.
    local mv = BK.commit_check(wb, rpoints, rranges, true, plans, mver)
    if mv then return {mv[2], mv[3], mv[1]} end
    -- No new promise may depend on ANY departing participant, even one
    -- that never prepared or holds no bucket locks (see BK.prep).
    local departing = BK.promise_dependency(parts, dshard)
    if departing ~= nil then
        M.stats.moved = M.stats.moved + 1
        return {1213, string.format('transaction depends on shard %d, which is leaving the cluster', departing), 'moved'}
    end
    -- readsOK: no W lock of another prepared txn on anything we read.
    local h = reads_w_locked(txid, rpoints, rranges)
    if h then return {1213, 'read row locked by ' .. h} end
    h = reads_ddl_conflict(rpoints, rranges)
    if h then return {1213, h} end
    -- writesOK
    h = writes_locked(txid, plans)
    if h then return {1213, 'write row locked by ' .. h} end
    -- recOK: the decision shard must not have a record yet (fenced => abort).
    if dshard == M.cfg.shard_id then
        if box.space._tarn_txn:get{txid} ~= nil then
            return {1213, 'transaction already resolved by recovery'}
        end
        local t, expires = M.clock.record_time()
        box.space._tarn_txn:insert{txid, 'staging', parts, t, expires}
    end
    -- If this local transaction does not commit, its locks never existed.
    -- Registered before the first index entry: any error from here on rolls
    -- the transaction back (vote_no), which undoes the entries.
    box.on_rollback(function() lk_release(txid) end)
    local L = box.space._tarn_locks
    local wlocked = {}
    -- Each lock names the bucket of its row when the request did (a move
    -- waits for the locks on its rows), msgpack.NULL otherwise.
    local function tag(b) return type(b) == 'number' and b or msgpack.NULL end
    for i, w in ipairs(writes) do
        local p = plans[i]
        local sid = p[P_SPACE].id
        local pkb = kbin(p[P_PK])
        -- (the request's bucket, else the row's: an older SQL server names none)
        local b = tag(type(wb) == 'table' and wb[i] or BK.of_plan(p))
        wlocked[sid .. ':0:' .. pkb] = true
        lk_point(txid, sid, 0, pkb, 'W', b ~= msgpack.NULL and b or nil)
        L:replace{sid, 0, pkb, txid, 'W', w[1], w[1] ~= 'delete' and w[3] or msgpack.NULL, b}
        for _, k in ipairs(p[P_KEYS]) do
            local kb = kbin(k[2])
            wlocked[sid .. ':' .. k[1] .. ':' .. kb] = true
            lk_point(txid, sid, k[1], kb, 'W', b ~= msgpack.NULL and b or nil)
            L:replace{sid, k[1], kb, txid, 'W', msgpack.NULL, msgpack.NULL, b}
        end
    end
    for _, r in ipairs(rpoints) do
        local kb = kbin(r[3])
        if not wlocked[r[1] .. ':' .. r[2] .. ':' .. kb] then
            local b = tag(r[4])
            lk_point(txid, r[1], r[2], kb, 'R', b ~= msgpack.NULL and b or nil)
            L:replace{r[1], r[2], kb, txid, 'R', msgpack.NULL, msgpack.NULL, b}
        end
    end
    for i, r in ipairs(rranges) do
        local lo_incl, hi_incl = r[5] ~= false, r[6] ~= false
        local b = tag(r[7])
        lk_range(txid, r[1], r[2], r[3], r[4], lo_incl, hi_incl, b ~= msgpack.NULL and b or nil)
        box.space._tarn_rlocks:replace{txid, i, r[1], r[2], r[3], r[4], lo_incl, hi_incl, b}
    end
    local t, expires = M.clock.record_time()
    box.space._tarn_part:insert{txid, 'prepared', dshard, parts, t, expires}
    return nil
end

-- wb: the bucket of each write (see "Buckets"); a PREPARE refused for a
-- bucket answers 'moved' (a NO vote, with a tombstone like any).
function tarn_prepare(txid, dshard, parts, writes, rpoints, rranges, txn_ts, lock_gen, fence, wb, mver)
    writable()
    rpoints, rranges = rpoints or {}, rranges or {}
    local metadata_current, clock_epoch = false, nil
    local function vote_no(code, msg, status)
        -- An entry check cannot authorize a NO after yielded planning.
        -- Expired/unknown history gives no vote and creates no new record.
        if not metadata_current then
            return {'clock_unknown', 1213, 'participant receipt freshness unavailable'}
        end
        if box.is_in_txn() then box.rollback() end
        if not pcall(M.fresh.controls) then
            pl_release_all(txid)
            return {'clock_unknown', 1213, 'participant refusal durability unavailable'}
        end
        local ce = M.clock.admit(txn_ts, clock_epoch, BK.clock_ids(parts, dshard))
        if ce then pl_release_all(txid); return ce end
        -- Tombstone: a late duplicate of this PREPARE must also fail.
        local durable = pcall(function()
            box.begin{txn_isolation = 'read-confirmed'}
            M.fresh.controls()
            ce = M.clock.admit(txn_ts, clock_epoch, BK.clock_ids(parts, dshard))
            if ce then box.rollback(); return end
            local existing = box.space._tarn_part:get{txid}
            if existing ~= nil and existing.state ~= 'aborted' then
                -- Another identical call may have promised since the
                -- initial MISS. Never contradict its confirmed YES with NO.
                ce = {'clock_unknown', 1213, 'participant receipt changed during preparation'}
                box.rollback(); return
            end
            if existing == nil then
                local t, expires = M.clock.record_time()
                box.space._tarn_part:insert{txid, 'aborted', dshard, parts, t, expires}
            end
            if dshard == M.cfg.shard_id and box.space._tarn_txn:get{txid} == nil then
                local t, expires = M.clock.record_time()
                box.space._tarn_txn:insert{txid, 'aborted', parts, t, expires}
            end
            M.fresh.controls()
            box.commit()
        end)
        if box.is_in_txn() then box.rollback() end
        if ce then pl_release_all(txid); return ce end
        if not durable then
            pl_release_all(txid)
            return {'clock_unknown', 1213, 'participant refusal could not be confirmed'}
        end
        pl_release_all(txid)   -- the transaction aborts: its row locks here can go
        M.stats.prepare_no = M.stats.prepare_no + 1
        return {status == 'moved' and 'moved' or 'no', code, msg}
    end
    local ok, res = pcall(function()
        -- A new participant view must not revote YES from another PREPARE
        -- whose synchronous commit can still roll back. Existing streams
        -- retain their transaction and its original read trackers.
        local in_stream = box.is_in_txn()
        -- The stream's older MVCC image must not certify protocol metadata.
        -- This separate fiber proves the current prefix, then reads a fresh
        -- confirmed receipt without replacing or marking the caller stream.
        local f = fiber.new(function()
            M.fresh.barrier(nil, true)
            box.begin{txn_isolation = 'read-confirmed'}
            local p = box.space._tarn_part:get{txid}
            box.rollback()
            return p
        end)
        f:set_joinable(true)
        local good, existing = f:join()
        if not good then error(existing) end
        metadata_current = true
        if existing ~= nil then   -- idempotent re-delivery (TarnCommit!Revote)
            if box.is_in_txn() then box.rollback() end
            if existing.state == 'aborted' then return {'no', 1213, 'transaction was aborted'} end
            return {'yes'}
        end
        if in_stream and BK.has_reads(rpoints, rranges) then
            local certified = pcall(M.fresh.stream)
            if not certified then
                -- Unsupported external context: no late proof, rollback,
                -- user effects or protocol refusal on the borrowed stream.
                return {'clock_unknown', 1213, 'ambient reads have no first-read freshness proof'}
            end
        end
        local borrowed = in_stream and box.is_in_txn()
        if not box.is_in_txn() then box.begin({txn_isolation = 'read-confirmed'}) end
        -- Every fresh NO/tombstone follows expiry: a missing participant
        -- record can belong to an old committed transaction after GC.
        local ce; ce, clock_epoch = M.clock.admit(txn_ts, nil, BK.clock_ids(parts, dshard))
        if ce then
            if ce[1] ~= 'clock_unknown' or not borrowed then box.rollback() end
            M.stats.prepare_no = M.stats.prepare_no + 1
            return ce
        end
        -- Known durable receipts above do not need a fresh stream proof.
        -- New read-bearing admissions must retain their first-read proof;
        -- write-only calls do not certify arbitrary ambient read contexts.
        if not in_stream and BK.has_reads(rpoints, rranges) then return vote_no(1213, BK.GONE_MSG) end
        BK.fresh_spaces(writes, rpoints, rranges)
        lk_fresh()
        fence_fresh()
        BK.fresh()
        -- The checks below run again in the atomic section, where they
        -- count; here they fail the PREPARE before it reads anything.
        -- RC transactions: their row locks must have survived (TarnCommit:
        -- Prepare.readsOK for t \in RC).
        if not pl_intact(txid, lock_gen) then return vote_no(1213, BROKEN_MSG) end
        -- Writes encoded with a table definition an ALTER TABLE replaced.
        if stale_definition(fence) then return vote_no(1412, STALE_DEF_MSG) end
        local mv = BK.commit_check(wb, rpoints, rranges, true, nil, mver)
        if mv then return vote_no(mv[2], mv[3], mv[1]) end
        local engine = M.engine.guard(writes)
        if engine then return vote_no(engine[2], engine[3]) end
        local throttle = M.vinyl.guard(writes)
        if throttle then return vote_no(throttle[2], throttle[3]) end
        -- Reads (may yield, see "Yields"): the rows the writes replace and the
        -- holders of the unique values the new rows take (tracked by MVCC).
        local plans = {}
        -- Rows this transaction deletes or rewrites here (by space and
        -- primary key: false, or the new tuple). A unique value such a row
        -- holds now is free for the transaction's other rows unless the
        -- row's new version keeps it (REPLACE, a value moved between rows).
        local mine = {}
        for _, w in ipairs(writes) do
            local sp = box.space[w[2]]
            if sp ~= nil then
                local wpk, wnew = write_target(sp, w)
                mine[w[2] .. kbin(wpk)] = wnew or false
            end
        end
        local function keeps(space, iid, cpk, key)
            local m = mine[space.id .. kbin(cpk)]
            if m == nil then return true end
            if type(m) == 'boolean' then return false end   -- (a tuple's == cannot take a boolean)
            return index_key_def(space.id, iid):compare_with_key(m, key) == 0
        end
        for i, w in ipairs(writes) do
            local space = box.space[w[2]]
            if space == nil then
                local gone = M.engine.missing_space(w[2])
                return vote_no(gone and gone[2] or 1146, gone and gone[3] or ('no such space ' .. tostring(w[2])))
            end
            local pk, new = write_target(space, w)
            local old = space:get(pk)
            yield_point('prepare')
            if w[1] == 'insert' and old ~= nil then
                return vote_no(1062, UIX.dup(space, new) or 'Duplicate entry for key PRIMARY')
            end
            local keys = secondary_keys(space, old, {})
            secondary_keys(space, new, keys)
            if new ~= nil then
                local pkd = index_key_def(space.id, 0)
                for _, k in ipairs(keys) do
                    if k[3] and not has_null(k[2]) then
                        local cur = space.index[k[1]]:get(k[2])
                        local cpk = cur ~= nil and pkd:extract_key(cur):totable()
                        if cur ~= nil and pkd:compare_keys(cpk, pk) ~= 0 and keeps(space, k[1], cpk, k[2]) then
                            local idx = space.index[k[1]]
                            return vote_no(1062, 'Duplicate entry for key '
                                .. (PENDING_NAME[space.id .. '/' .. k[1]] or idx.name))
                        end
                    end
                end
            end
            plans[i] = {space, pk, old, new, nil, false, keys}
        end
        -- TarnCommit!Prepare: the checks and the locks, then the commit, with
        -- no yield in between.
        local no = atomic('Prepare', prepare_locks, txid, dshard, parts, writes, rpoints, rranges,
                          lock_gen, fence, plans, wb, mver, txn_ts, clock_epoch)
        if no ~= nil then
            if no[3] == 'clock_unknown' or no[3] == 'expired' then
                box.rollback(); pl_release_all(txid)
                return {no[3], no[1], no[2]}
            end
            return vote_no(no[1], no[2], no[3])
        end
        -- MVCC validates every read this stream made; may raise conflict.
        -- Tracked: an ALTER TABLE waits for PREPAREs that passed its fence.
        tracked_commit()
        M.stats.prepare_yes = M.stats.prepare_yes + 1
        return {'yes'}
    end)
    if not ok then
        if not metadata_current then
            -- The separate receipt lookup never owns the caller's stream.
            -- A failed prefix proof cannot consume its original read set.
            reraise_readonly(res)
            return {'clock_unknown', 1213, 'participant receipt freshness unavailable'}
        end
        if box.is_in_txn() then box.rollback() end
        reraise_readonly(res)
        local f = commit_failure(res)
        return vote_no(f[2], f[3])
    end
    return res
end

-- Count every dependency before the first receipt barrier can yield.
do
    local prepare = tarn_prepare
    function tarn_prepare(txid, dshard, parts, ...)
        local deps = BK.prep_enter(parts, dshard)
        local ok, res = pcall(prepare, txid, dshard, parts, ...)
        BK.prep_leave(deps)
        if not ok then error(res) end
        -- Legacy gateways already understand expired as neither YES nor NO.
        -- Keep that wire tag for clock/freshness uncertainty as well; the
        -- message preserves the reason and no refusal record was created.
        if type(res) == 'table' and res[1] == 'clock_unknown' then res[1] = 'expired' end
        return res
    end
end

local function release_locks(txid)
    local L = box.space._tarn_locks
    for _, l in L.index.txid:pairs({txid}, {iterator = 'EQ'}) do
        L:delete{l.space_id, l.index_id, l.key, l.txid}
    end
    for _, r in box.space._tarn_rlocks:pairs({txid}, {iterator = 'EQ'}) do
        box.space._tarn_rlocks:delete{r.txid, r.n}
    end
    box.on_commit(function()
        lk_release(txid)
        pl_release_all(txid)   -- row locks end with the transaction (TarnCommit: RCApplied)
        M.unlock_cond:broadcast()
    end)
end

-- TarnCommit!ApplyAt: move intents into the plain spaces, release locks.
-- Only ever called once the transaction is known to be committed. On the
-- decision shard it also marks the record COMMITTED in the same local
-- transaction (TarnCommit: ApplyMarksCommitted), so that the record is final
-- before any participant record can be garbage-collected.
-- Returns {'ok', 'applied'} (now or earlier), {'ok', 'none'} (no record: it
-- was applied and then garbage-collected), or an error status.
function tarn_apply(txid, retries)
    writable()
    local refused   -- {space id, index id} of an index under construction that refused a row
    -- In flight from before its first write (until the commit ends): a move
    -- that starts noting the writes to a bucket waits for it (see "Buckets").
    M.engine.fresh()
    local seq = inflight_begin()
    local ok, res = pcall(function()
        -- A duplicate must not acknowledge another APPLY's unconfirmed
        -- 'applied' record: its synchronous commit can still roll back.
        -- Keep terminal proofs and the decided write in one confirmed view.
        box.begin({txn_isolation = 'read-confirmed'})
        local p = box.space._tarn_part:get{txid}
        if p == nil then
            box.rollback()
            return {OK, 'none'}
        end
        if p.state == 'applied' then
            box.rollback()
            return {OK, 'applied'}
        end
        if p.state ~= 'prepared' then
            box.rollback()
            M.stats.protocol_errors = M.stats.protocol_errors + 1
            log.error('tarn: APPLY of %s, but the participant is %s', txid, p.state)
            return {'error', 0, 'APPLY of a transaction whose participant record is ' .. p.state}
        end
        if p.dshard == M.cfg.shard_id then
            local r = box.space._tarn_txn:get{txid}
            if r == nil or r.status == 'aborted' then
                box.rollback()
                M.stats.protocol_errors = M.stats.protocol_errors + 1
                log.error('tarn: APPLY of %s, but its record is %s', txid, r and r.status or 'missing')
                return {'error', 0, 'APPLY of a transaction whose record is ' .. (r and r.status or 'missing')}
            end
            if r.status == 'staging' then
                local t, expires = M.clock.record_time(r)
                box.space._tarn_txn:replace{txid, 'committed', r.parts, t, expires}
            end
        end
        -- Deletes first: a new row may reuse a deleted row's unique values.
        -- A table dropped since the PREPARE took its rows with it, and space
        -- ids are never reused: its writes have nothing left to change (the
        -- transaction is ordered before the DROP TABLE), while the others
        -- must still land.
        -- A replace that a unique index refuses is tried again after the
        -- others: a value may move from one row to another (see write_steps).
        local later = {}
        for _, pass in ipairs({'delete', 'write'}) do
            for _, l in box.space._tarn_locks.index.txid:pairs({txid}, {iterator = 'EQ'}) do
                if l.mode == 'W' and l.op ~= nil and (l.op == 'delete') == (pass == 'delete') then
                    local space = box.space[l.space_id]
                    if space == nil then
                        M.stats.apply_dropped = M.stats.apply_dropped + 1
                    elseif l.op == 'delete' then BK.note(space, space:delete(msgpack.decode(l.key)), nil)
                    else
                        local wok, err = pcall(space.replace, space, l.tuple)
                        if wok then BK.note(space, nil, err) end
                        if not wok then
                            local iid = refused_by_pending(space, err)
                            if iid ~= nil then refused = {space.id, iid} end
                            if iid ~= nil or type(err) ~= 'cdata' or err.code ~= box.error.TUPLE_FOUND then
                                error(err)
                            end
                            later[#later + 1] = {space, l.tuple, err}
                        end
                    end
                end
            end
        end
        while #later > 0 do
            local again = {}
            for _, x in ipairs(later) do
                local wok, err = pcall(x[1].replace, x[1], x[2])
                if wok then BK.note(x[1], nil, err) else again[#again + 1] = {x[1], x[2], err} end
            end
            if #again == #later then
                -- Values that go round in a cycle (rows that swap them):
                -- take the rows out, then write them.
                for _, x in ipairs(again) do
                    x[1]:delete(index_key_def(x[1].id, 0):extract_key(box.tuple.new(x[2])))
                end
                for _, x in ipairs(again) do BK.note(x[1], nil, x[1]:replace(x[2])) end
                break
            end
            later = again
        end
        M.lazy.release(txid, true)
        release_locks(txid)
        local t, expires = M.clock.record_time(p)
        box.space._tarn_part:replace{txid, 'applied', p.dshard, p.parts, t, expires}
        box.commit()
        M.stats.apply = M.stats.apply + 1
        return {OK, 'applied'}
    end)
    inflight_end(seq)
    if not ok then
        if box.is_in_txn() then box.rollback() end
        reraise_readonly(res)
        retries = retries or 0
        if refused ~= nil and retries < 8 then
            -- A decided transaction writes a row that a unique index an
            -- ALTER TABLE builds refuses: the schema change loses (see
            -- "Schema changes"). Drop the index, outside the transaction,
            -- and apply again.
            local sp = box.space[refused[1]]
            local idx = sp and sp.index[refused[2]]
            if idx ~= nil and M.pending_index(sp, idx) then
                log.warn('tarn: APPLY of %s writes a row that index %s of %s, which ALTER TABLE is building, '
                         .. 'refuses: dropping the index (the schema change will fail on the duplicate)',
                         txid, PENDING_NAME[sp.id .. '/' .. refused[2]] or idx.name, sp.name)
                idx:drop()
                M.stats.alter_conflicts = M.stats.alter_conflicts + 1
            end
            return tarn_apply(txid, retries + 1)
        end
        return failure(res)
    end
    return res
end

-- TarnCommit!AbortAt: release locks; with no participant record, leave a
-- tombstone so that a PREPARE still in flight is refused.
function tarn_abort(txid, dshard, parts)
    writable()
    local ok, res = pcall(function()
        box.begin(RW)
        local p = box.space._tarn_part:get{txid}
        if p ~= nil and p.state ~= 'prepared' then
            box.rollback()
            pl_release_all(txid)
            if p.state == 'applied' then
                M.stats.protocol_errors = M.stats.protocol_errors + 1
                log.error('tarn: ABORT of %s, but the participant applied it', txid)
            end
            return {OK, p.state}
        end
        M.lazy.release(txid, false)
        release_locks(txid)
        local t, expires = M.clock.record_time(p)
        box.space._tarn_part:replace{txid, 'aborted', dshard or (p and p.dshard) or 0,
                                     parts or (p and p.parts) or {}, t, expires}
        box.commit()
        M.stats.abort = M.stats.abort + 1
        return {OK, 'aborted'}
    end)
    if not ok then
        if box.is_in_txn() then box.rollback() end
        reraise_readonly(res)
        return failure(res)
    end
    return res
end

-- TarnCommit!RecoverFenceParticipant: tombstone if never prepared.
function tarn_fence(txid, dshard, parts)
    M.fresh.barrier(nil, true)
    writable()
    local ok, res = pcall(function()
        box.begin{txn_isolation = 'read-confirmed'}
        local p = box.space._tarn_part:get{txid}
        if p == nil then
            local ce = M.clock.check(BK.clock_ids(parts, dshard))
            if ce then error(box.error.new{code = box.error.TRANSACTION_CONFLICT, reason = ce[3]}) end
            local t, expires = M.clock.record_time()
            box.space._tarn_part:insert{txid, 'aborted', dshard, parts, t, expires}
            box.commit()
            return 'aborted'
        end
        box.rollback()
        return p.state
    end)
    if not ok then
        if box.is_in_txn() then box.rollback() end
        reraise_readonly(res)
        error(res)
    end
    return res
end

-- Status reads for recovery run on the leader only: a replica may lag.
function tarn_part_status(txid)
    M.fresh.barrier(nil, true)
    writable()
    local p = box.space._tarn_part:get{txid}
    return p and p.state or 'none'
end

-- Batched form for garbage collection: statuses in the order of txids.
function tarn_part_statuses(txids)
    M.fresh.barrier(nil, true)
    writable()
    local out = {}
    for i, id in ipairs(txids) do
        local p = box.space._tarn_part:get{id}
        out[i] = p and p.state or 'none'
    end
    return out
end

-- Decision-shard record operations (TarnCommit: rec[t]).
function tarn_txn_status(txid)
    M.fresh.barrier(nil, true)
    writable()
    local r = box.space._tarn_txn:get{txid}
    return r and r.status or 'none', r and r.parts or nil
end

function tarn_txn_statuses(txids)
    M.fresh.barrier(nil, true)
    writable()
    local out = {}
    for i, id in ipairs(txids) do
        local r = box.space._tarn_txn:get{id}
        out[i] = r and r.status or 'none'
    end
    return out
end

-- Compare-and-set of the record status; 'none' -> X creates it.
function tarn_txn_cas(txid, from, to, parts)
    M.fresh.barrier(nil, true)
    writable()
    local ok, res = pcall(function()
        box.begin{txn_isolation = 'read-confirmed'}
        local r = box.space._tarn_txn:get{txid}
        local cur = r and r.status or 'none'
        if cur ~= from then box.rollback(); return cur end
        if cur == 'none' then
            local ce = M.clock.check(BK.clock_ids(parts, M.cfg.shard_id))
            if ce then error(box.error.new{code = box.error.TRANSACTION_CONFLICT, reason = ce[3]}) end
            if to == 'staging' then
                local departing = BK.promise_dependency(parts, M.cfg.shard_id)
                if departing ~= nil then
                    error(box.error.new{code = box.error.TRANSACTION_CONFLICT, reason = string.format(
                        'transaction depends on shard %d, which is leaving the cluster', departing)})
                end
            end
        end
        local t, expires = M.clock.record_time(r)
        box.space._tarn_txn:replace{txid, to, parts or (r and r.parts) or {}, t, expires}
        box.commit()
        return to
    end)
    if not ok then
        if box.is_in_txn() then box.rollback() end
        reraise_readonly(res)
        error(res)
    end
    return res
end

-- A public NONE -> STAGING creation is a new promise too. Its entry barrier
-- can yield, so register dependencies outside it and keep them until the
-- complete call (including commit/rollback) ends. Existing decisions and
-- recovery's NONE -> ABORT do not acquire a new promise admission fence.
do
    local cas = tarn_txn_cas
    function tarn_txn_cas(txid, from, to, parts)
        if from ~= 'none' or to ~= 'staging' then return cas(txid, from, to, parts) end
        local deps = BK.prep_enter(parts, M.cfg.shard_id)
        local ok, res = pcall(cas, txid, from, to, parts)
        BK.prep_leave(deps)
        if not ok then error(res) end
        return res
    end
end

-------------------------------------------------------------------------------
-- Recovery (TarnCommit: Timeout, RecoverFenceRecord, RecoverFenceParticipant,
-- RecoverDecide). Runs on every writable node; idempotent and safe to run
-- concurrently with a live coordinator and with other recovery agents.
--
-- Scheduling (issue #129): transactions that cannot be resolved -- one of
-- their shards is down -- must not keep the others from being resolved, nor
-- records that cannot be collected the others from being collected.
--   * A recovery pass looks at the undecided transactions from where the
--     previous one stopped (RV.pos: a position in the index of prepared
--     participants, 'part', and in that of STAGING records, 'txn'), at most
--     recovery_batch of them and five times as many records; one that
--     reaches the end, or the transactions younger than recovery_after,
--     ends a lap, and the next pass starts from the oldest again.
--   * A transaction whose resolution failed waits before it is tried again
--     (RV.wait, RV.tries), a shard that a call failed on before it is called
--     again (RV.down, RV.downs; RV.call: the other modules' calls are not
--     held back): recovery_interval, doubled with each failure in a row, up
--     to recovery_backoff_max. Once a shard's wait is over, one transaction
--     of the pass that needs it tries it. A transaction that meets a shard
--     waiting out a backoff is not made to wait itself: the shard's wait
--     says when it is tried again.
--   * recovery_workers fibers resolve the candidates of a pass, each a
--     different transaction.
--   * Garbage collection runs on its own fiber (tarn_gc), with its own work
--     and time budget, and continues where the previous pass stopped too
--     (RV.gc.pos); which records it may delete, and when, is unchanged.
-------------------------------------------------------------------------------

local conns = {}
local RV = {pos = {}, laps = {part = 0, txn = 0}, seen = {part = 0, txn = 0}, backlog = {part = 0, txn = 0},
            wait = {}, tries = {}, down = {}, downs = {}, conn_lock = {},
            gc = {pos = {}, laps = {part = 0, txn = 0}, scanned = 0, lap_at = {}}}

-- Raised by a call to a shard that waits out a backoff: the call was not
-- made.
RV.BACKOFF = setmetatable({}, {__tostring = function() return 'the shard waits out a backoff' end})

-- The replicas of shard `shard`: from the configuration, else from the
-- membership (a shard that joined since).
local function shard_uris(shard)
    local uris = M.cfg.peers[shard] or M.cfg.peers[tostring(shard)]
    if uris ~= nil then return uris end
    for _, m in ipairs(BK.members.shards or {}) do
        if m.id == shard then return m.replicas or {} end
    end
    return {}
end
-- This shard's replicas, and this instance's own addresses among them (the
-- owner barrier's rounds, lua/tarn_fresh.lua).
function BK.shard_replicas() return shard_uris(M.cfg.shard_id) end
function BK.own_uris()
    local own, listen = {}, M.cfg.production and M.cfg.production.public_uri or box.cfg.listen
    if type(listen) ~= 'table' then listen = {listen} end
    for _, uri in ipairs(listen) do
        if type(uri) == 'string' then own[(uri:gsub('^[^@]*@', ''))] = true end
    end
    return own
end

-- The wait after n failures in a row (RV.wait, RV.down).
function RV.backoff(n)
    return math.min(M.cfg.recovery_backoff_max, M.cfg.recovery_interval * 2 ^ math.min(n - 1, 30))
end

function RV.in_backoff(shard)
    local d = RV.down[shard]
    return d ~= nil and d > clock.monotonic()
end

function RV.shard_failed(shard)
    local n = (RV.downs[shard] or 0) + 1
    RV.downs[shard] = n
    RV.down[shard] = clock.monotonic() + RV.backoff(n)
    M.stats.recovery_shard_backoffs = M.stats.recovery_shard_backoffs + 1
end

function RV.shard_ok(shard)
    RV.down[shard] = nil
    RV.downs[shard] = nil
end

-- (one fiber connects to a shard at a time: recovery's workers, the GC
-- fiber and the other modules share the connections)
local function shard_conn(shard, recovery)
    if shard == M.cfg.shard_id then return nil end  -- local calls
    local c = conns[shard]
    if c ~= nil and c:is_connected() then return c end
    local lock = RV.conn_lock[shard]
    if lock == nil then
        lock = fiber.channel(1)
        RV.conn_lock[shard] = lock
    end
    lock:put(true)
    local ok, res = pcall(function()
        local c2 = conns[shard]
        if c2 ~= nil and c2:is_connected() then return c2 end
        -- (recovery: another fiber failed to connect meanwhile)
        if recovery and RV.in_backoff(shard) then error(RV.BACKOFF) end
        for _, uri in ipairs(shard_uris(shard)) do
            local ok1, cand = pcall(net_box.connect, M.cfg.resolve_uri and M.cfg.resolve_uri(uri) or uri, {fetch_schema = false, user = M.cfg.user, password = M.cfg.password,
                                                           wait_connected = 1, connect_timeout = 1})
            if ok1 and cand:is_connected() then
                local ok2, ro = pcall(cand.call, cand, 'tarn_role', {}, {timeout = 1})
                -- A development rolling upgrade may still recover through a
                -- legacy peer. Production never acquires EVAL privileges.
                if not ok2 and not M.cfg.production and type(ro) == 'cdata' and ro.code == box.error.NO_SUCH_PROC then
                    ok2, ro = pcall(cand.eval, cand, 'return box.info.ro', {}, {timeout = 1})
                end
                if ok2 and ro == false then
                    conns[shard] = cand
                    return cand
                end
                cand:close()
            end
        end
        error('no writable node for shard ' .. tostring(shard))
    end)
    lock:get()
    if not ok then error(res, 0) end
    return res
end

-- Call fn on the leader of `shard` (locally for this shard). A leader that
-- was demoted while the connection survived answers ER_READONLY: drop the
-- connection, find the new leader and retry once.
local function call_shard(recovery, shard, fn, ...)
    local c = shard_conn(shard, recovery)
    if c == nil then return _G[fn](...) end
    local args = {...}
    local ok, a, b = pcall(c.call, c, fn, args, {timeout = 2})
    if ok then return a, b end
    if type(a) == 'cdata' and a.code == box.error.READONLY then
        conns[shard] = nil
        c:close()
        c = shard_conn(shard, recovery)
        if c == nil then return _G[fn](unpack(args)) end
        return c:call(fn, args, {timeout = 2})
    end
    error(a)
end

-- (the lazy-index and engine modules' calls)
local function on_shard(shard, fn, ...)
    return call_shard(false, shard, fn, ...)
end

-- Recovery's and garbage collection's calls: a shard that cannot be reached,
-- or fails the call, waits out a backoff before they call it again
-- (RV.down); until then their calls to it fail at once, with RV.BACKOFF.
function RV.call(shard, fn, ...)
    if shard == M.cfg.shard_id then return _G[fn](...) end
    if RV.in_backoff(shard) then error(RV.BACKOFF) end
    local ok, a, b = pcall(call_shard, true, shard, fn, ...)
    if ok then
        RV.shard_ok(shard)
        return a, b
    end
    if not RV.in_backoff(shard) then RV.shard_failed(shard) end
    error(a, 0)
end

-- One recovery agent's attempt to finish txid. Returns 'committed',
-- 'aborted', 'gone' (no record and no prepared participant: nothing left
-- to do) or 'unresolved'.
local function resolve(txid, dshard, parts)
    for _ = 1, 4 do
        local status = RV.call(dshard, 'tarn_txn_status', txid)
        if status == 'committed' then
            for _, p in ipairs(parts) do RV.call(p, 'tarn_apply', txid) end
            return 'committed'
        elseif status == 'aborted' then
            for _, p in ipairs(parts) do RV.call(p, 'tarn_abort', txid, dshard, parts) end
            return 'aborted'
        end
        local all_prepared, any_aborted, any_prepared, missing = true, false, false, {}
        for _, p in ipairs(parts) do
            local st = RV.call(p, 'tarn_part_status', txid)
            if st == 'aborted' then any_aborted = true; all_prepared = false
            elseif st == 'none' then all_prepared = false; missing[#missing + 1] = p
            elseif st == 'prepared' then any_prepared = true end
        end
        if status == 'none' then
            -- RecoverFenceRecord: block D's PREPARE, then the txn is aborted.
            -- Only while some participant is prepared: then the record cannot
            -- have been garbage-collected (TarnCommit: GCRec), so "no record"
            -- means D never prepared.
            if not any_prepared then return 'gone' end
            RV.call(dshard, 'tarn_txn_cas', txid, 'none', 'aborted', parts)
        elseif all_prepared then
            RV.call(dshard, 'tarn_txn_cas', txid, 'staging', 'committed')
        elseif any_aborted then
            RV.call(dshard, 'tarn_txn_cas', txid, 'staging', 'aborted')
        else
            -- STAGING: a participant without a record never prepared (applied
            -- records are kept until the record is final), so fence it.
            for _, p in ipairs(missing) do RV.call(p, 'tarn_fence', txid, dshard, parts) end
        end
    end
    return 'unresolved'
end
M.resolve = resolve

-- Delete records by primary key, gc_batch per local transaction.
local function gc_delete(space, ids)
    local i, deleted = 1, 0
    while i <= #ids do
        local required, seen = {M.cfg.shard_id}, {[M.cfg.shard_id] = true}
        for j = i, math.min(i + M.cfg.gc_batch - 1, #ids) do
            local row = space:get{ids[j]}
            for _, id in ipairs(row and BK.clock_ids(row.parts, row.dshard) or {}) do
                if not seen[id] then required[#required + 1], seen[id] = id, true end
            end
        end
        local ticket = M.clock.gc_enter(required)
        if ticket == nil then return deleted end
        local ok, err = pcall(function()
            box.begin{txn_isolation = 'read-confirmed'}
            M.fresh.controls()
            local ce = M.clock.gc_commit(ticket)
            if ce then box.rollback(); return false end
            local n = 0
            for j = i, math.min(i + M.cfg.gc_batch - 1, #ids) do
                local row = space:get{ids[j]}
                if row ~= nil and M.clock.check(BK.clock_ids(row.parts, row.dshard)) then
                    box.rollback(); return false
                end
                -- Recheck current receipt after the yielding remote probes.
                if row ~= nil and M.clock.retained_until(row) < ticket.high
                   and ((space == box.space._tarn_part and (row.state == 'applied' or row.state == 'aborted'))
                        or (space == box.space._tarn_txn and (row.status == 'committed' or row.status == 'aborted'))) then
                    space:delete{ids[j]}; n = n + 1
                end
            end
            M.fresh.controls()
            box.commit()
            deleted = deleted + n
            return true
        end)
        if not ok then
            -- e.g. ER_READONLY after a leader change: never leave this
            -- (long-lived) fiber inside a transaction.
            if box.is_in_txn() then box.rollback() end
            error(err)
        end
        if err == false then return deleted end
        i = i + M.cfg.gc_batch
    end
    return deleted
end

-- Statuses of txids on `shard` via fn (tarn_txn_statuses/tarn_part_statuses);
-- nil if the shard cannot be asked right now (also while it waits out a
-- backoff: its records wait for the next lap).
local function statuses_on(shard, fn, ids)
    -- A shard that left the cluster was needed by no transaction when it
    -- left (see BK.prep), and may be gone: none of its records count.
    if BK.member_state(shard) == 'removed' then
        local out = {}
        for i = 1, #ids do out[i] = 'none' end
        return out
    end
    if RV.in_backoff(shard) then return nil end
    local ok, res = pcall(RV.call, shard, fn, ids)
    if ok then return res end
    if res ~= RV.BACKOFF then
        log.warn('tarn gc: %s on shard %s failed: %s', fn, tostring(shard), tostring(res))
    end
    return nil
end

-- Hand take(r) the expired records of `space` from where the previous pass
-- stopped (RV.gc.pos[which]): at most `scan` of them, until take returns
-- false. At the unexpired ones, or the end, the next pass starts from the
-- first again. (take must not yield.)
function RV.gc_expired(which, space, t, scan, take)
    local g, n = RV.gc, 0
    local exp = space.index.exp
    local lap = true
    local ok, err = pcall(function()
        for _, r in exp:pairs({}, {iterator = 'GE', after = g.pos[which]}) do
            if r.expires >= t then break end
            if n >= scan then
                lap = false
                break
            end
            n = n + 1
            g.pos[which] = exp:tuple_pos(r)
            if not take(r) then
                lap = false
                break
            end
        end
    end)
    g.scanned = g.scanned + n
    if not ok then
        g.pos[which] = nil
        log.warn('tarn gc: the expired records in %s: %s', which, tostring(err))
    elseif lap then
        g.pos[which] = nil
        g.laps[which] = g.laps[which] + 1
        g.lap_at[which] = clock.monotonic()
    end
end

-- Garbage collection of expired records (see "Record lifecycle"): at most
-- gc_batch * 40 records looked at, gc_batch * 4 deleted, of each space, and
-- no more status calls once gc_time_budget seconds have passed.
local function gc_pass(t)
    if M.clock.read_check() ~= nil then return end
    if not pcall(M.fresh.controls) then return end
    -- Forget broken transactions whose commits can no longer arrive.
    local mono = clock.monotonic()
    for txid, until_t in pairs(PL_BROKEN) do
        if until_t < mono then PL_BROKEN[txid] = nil end
    end
    local limit, scan = M.cfg.gc_batch * 4, M.cfg.gc_batch * 40
    local deadline = mono + M.cfg.gc_time_budget
    local function in_time() return clock.monotonic() < deadline end
    -- Participant records.
    local victims, waiting = {}, {}   -- waiting[dshard] = {txid, ...}
    RV.gc_expired('part', box.space._tarn_part, t, scan, function(p)
        if M.clock.retained_until(p) >= t then -- legacy rows used only one skew margin
        elseif M.clock.check(BK.clock_ids(p.parts, p.dshard)) ~= nil then
            -- Advance past unavailable relevant coverage without adding it
            -- to a union ticket that would hold back healthy neighbours.
        elseif p.state == 'aborted' then
            victims[#victims + 1] = p.txid
        elseif p.state == 'applied' then
            local w = waiting[p.dshard]
            if w == nil then w = {}; waiting[p.dshard] = w end
            w[#w + 1] = p.txid
        end   -- prepared: never collected
        return #victims < limit
    end)
    for dshard, ids in pairs(waiting) do
        local st = in_time() and statuses_on(dshard, 'tarn_txn_statuses', ids) or nil
        for i, id in ipairs(st and ids or {}) do
            -- Applied => committed: delete once the record is final or gone.
            if st[i] == 'committed' or st[i] == 'none' then
                victims[#victims + 1] = id
            elseif st[i] == 'aborted' then
                M.stats.protocol_errors = M.stats.protocol_errors + 1
                log.error('tarn gc: %s applied here but its record is aborted', id)
            end
        end
    end
    M.stats.gc_part = M.stats.gc_part + gc_delete(box.space._tarn_part, victims)
    -- Decision records: final ones, once no participant is still prepared.
    local cands, ask = {}, {}   -- ask[shard] = {txid, ...}
    RV.gc_expired('txn', box.space._tarn_txn, t, scan, function(r)
        if M.clock.retained_until(r) < t and (r.status == 'committed' or r.status == 'aborted')
           and M.clock.check(BK.clock_ids(r.parts, r.dshard)) == nil then
            cands[#cands + 1] = r
            for _, p in ipairs(r.parts) do
                local a = ask[p]
                if a == nil then a = {}; ask[p] = a end
                a[#a + 1] = r.txid
            end
        end
        return #cands < limit
    end)
    local prepared = {}   -- txid -> true if prepared (or unknown) somewhere
    for shard, ids in pairs(ask) do
        local st = in_time() and statuses_on(shard, 'tarn_part_statuses', ids) or nil
        for i, id in ipairs(ids) do
            if st == nil or st[i] == 'prepared' then prepared[id] = true end
        end
    end
    victims = {}
    for _, r in ipairs(cands) do
        if not prepared[r.txid] then victims[#victims + 1] = r.txid end
    end
    M.stats.gc_txn = M.stats.gc_txn + gc_delete(box.space._tarn_txn, victims)
end

-- Whether recovery tries `x` (a prepared participant record, or a STAGING
-- record of this decision shard: dshard) in this pass: not waiting out a
-- backoff, nor needing a shard that waits one out -- or whose wait is over,
-- and no other candidate of the pass tries it (`probing`).
function RV.eligible(x, dshard, mono, probing)
    local w = RV.wait[x.txid]
    if w ~= nil and w > mono then return false end
    local shards = {dshard}
    for _, p in ipairs(x.parts) do shards[#shards + 1] = p end
    for _, s in ipairs(shards) do
        local d = RV.down[s]
        if d ~= nil and (d > mono or probing[s]) then return false end
    end
    for _, s in ipairs(shards) do
        if RV.down[s] ~= nil then probing[s] = true end
    end
    return true
end

-- The candidates of a pass in index `index` of records in state `key`, from
-- RV.pos[which] on (see "Scheduling").
function RV.candidates(which, index, key, t, mono, probing, out, have)
    local seen, max_seen, max_out = 0, M.cfg.recovery_batch * 5, #out + M.cfg.recovery_batch
    local ok, err = pcall(function()
        for _, x in index:pairs({key}, {iterator = 'EQ', after = RV.pos[which]}) do
            if t - x.ts < M.cfg.recovery_after then break end
            RV.pos[which] = index:tuple_pos(x)
            RV.seen[which] = RV.seen[which] + 1
            seen = seen + 1
            local dshard = which == 'part' and x.dshard or M.cfg.shard_id
            if not have[x.txid] and RV.eligible(x, dshard, mono, probing) then
                have[x.txid] = true
                out[#out + 1] = {txid = x.txid, dshard = dshard, parts = x.parts, part = which == 'part'}
            end
            if #out >= max_out or seen >= max_seen then return end
        end
        -- (the end of the lap: the next pass starts from the oldest)
        RV.pos[which] = nil
        RV.laps[which] = RV.laps[which] + 1
        RV.backlog[which] = RV.seen[which]
        RV.seen[which] = 0
    end)
    if not ok then
        RV.pos[which] = nil
        log.warn('tarn recovery: the candidates in %s: %s', which, tostring(err))
    end
end

-- One attempt to resolve candidate c; a failure makes it wait (RV.wait),
-- unless a shard it needs waits out a backoff (then that shard's wait says
-- when it is tried again).
function RV.attempt(c)
    M.stats.recovery_attempts = M.stats.recovery_attempts + 1
    local ok, res = pcall(resolve, c.txid, c.dshard, c.parts)
    if ok and res ~= 'unresolved' then
        RV.wait[c.txid] = nil
        RV.tries[c.txid] = nil
        if c.part then M.stats.recovered = M.stats.recovered + 1 end
        return
    end
    M.stats.recovery_failures = M.stats.recovery_failures + 1
    if not ok and res == RV.BACKOFF then return end
    local n = (RV.tries[c.txid] or 0) + 1
    RV.tries[c.txid] = n
    RV.wait[c.txid] = clock.monotonic() + RV.backoff(n)
    -- (the first failure, then every tenth)
    if n % 10 == 1 then
        log.warn('tarn recovery of %s failed (%d times): %s', c.txid, n, tostring(res))
    end
end

local function recovery_pass()
    if box.info.ro or box.space._tarn_txn == nil then return end   -- (schema not made yet)
    local t, mono = now(), clock.monotonic()
    local cands, have, probing = {}, {}, {}
    -- Participants stuck in 'prepared'; records stuck in 'staging' on this
    -- decision shard.
    RV.candidates('part', box.space._tarn_part.index.state, 'prepared', t, mono, probing, cands, have)
    RV.candidates('txn', box.space._tarn_txn.index.status, 'staging', t, mono, probing, cands, have)
    -- recovery_workers fibers, each taking the next candidate
    local next_c, n = 0, math.min(math.max(M.cfg.recovery_workers, 1), #cands)
    local done = fiber.channel(math.max(n, 1))
    for _ = 1, n do
        fiber.create(function()
            fiber.name('tarn_recovery_w')
            while true do
                next_c = next_c + 1
                local c = cands[next_c]
                if c == nil then break end
                -- (the pass waits for every worker: none may end early)
                local ok, err = pcall(RV.attempt, c)
                if not ok then log.warn('tarn recovery of %s: %s', c.txid, tostring(err)) end
            end
            done:put(true)
        end)
    end
    for _ = 1, n do done:get() end
    -- (forget the waits that ended long ago: their transactions may be gone)
    for txid, w in pairs(RV.wait) do
        if w < mono - M.cfg.recovery_backoff_max then
            RV.wait[txid] = nil
            RV.tries[txid] = nil
        end
    end
end

-- Recovery's progress, for tarn_info().recovery: the undecided transactions
-- old enough to resolve (prepared participants, STAGING records) as the last
-- full lap found them, and the age of the oldest of each now; the
-- transactions waiting out a backoff; the shards whose last call failed
-- (they wait out a backoff, or one transaction tries them again); the laps,
-- and how many records garbage collection looked at, in how many laps, and
-- how long ago each space's last lap ended.
function RV.info()
    if box.space._tarn_txn == nil then return {} end
    local t, mono = now(), clock.monotonic()
    local function oldest(index, key)
        local x = index:min({key})
        return x and math.max(0, t - x.ts) or 0
    end
    local waiting, down = 0, {}
    for _, w in pairs(RV.wait) do
        if w > mono then waiting = waiting + 1 end
    end
    for s in pairs(RV.down) do down[#down + 1] = s end
    table.sort(down)
    local g = RV.gc
    local function ago(which) return g.lap_at[which] and (mono - g.lap_at[which]) or box.NULL end
    return {prepared = RV.backlog.part, staging = RV.backlog.txn,
            oldest_prepared = oldest(box.space._tarn_part.index.state, 'prepared'),
            oldest_staging = oldest(box.space._tarn_txn.index.status, 'staging'),
            waiting = waiting, shards_down = down, laps = {part = RV.laps.part, txn = RV.laps.txn},
            gc = {scanned = g.scanned, laps = {part = g.laps.part, txn = g.laps.txn},
                  lap_ago = {part = ago('part'), txn = ago('txn')}}}
end
M.recovery_info = RV.info

function M.start_recovery()
    if RV.fiber ~= nil then return end
    RV.fiber = fiber.create(function()
        fiber.name('tarn_recovery')
        while true do
            fiber.sleep(M.cfg.recovery_interval)
            local ok, err = pcall(recovery_pass)
            if not ok then log.warn('tarn recovery pass: %s', tostring(err)) end
        end
    end)
    RV.gc_fiber = fiber.create(function()
        fiber.name('tarn_gc')
        while true do
            fiber.sleep(M.cfg.gc_interval)
            if not box.info.ro and box.space._tarn_txn ~= nil then
                local ok, err = pcall(gc_pass, now())
                if not ok then log.warn('tarn gc pass: %s', tostring(err)) end
            end
        end
    end)
end

-------------------------------------------------------------------------------
-- Election watchdog (#254)
-------------------------------------------------------------------------------
-- An election succeeds only once a replica whose vclock the others accept
-- stands. The others refuse a stale candidate ("the vclock is not
-- acceptable"). But Tarantool restarts a replica's election timer whenever
-- it learns of a newer term, and each failed election bumps the term. So
-- while stale replicas keep standing, the timer of the one replica that
-- could win may never fire, and the shard stays without a leader as its
-- terms climb. (Seen: a leader resigned, by strict fencing, holding a
-- transaction its followers never received.)
--
-- A candidate that has seen no leader for cfg.election_watchdog seconds
-- (nil: three election timeouts; 0: off) therefore stands itself with
-- box.ctl.promote(), whatever its timer did meanwhile, if it receives from
-- a quorum of its replica set. A stale replica standing wins nothing:
-- it only bumps the term, as the stale replicas' own elections do. After
-- standing, a replica waits another period before it stands again. Each
-- period gets up to half of itself added at random, so that replicas
-- whose periods began together do not stand together.
local EW = {seen = nil, extra = 0, fiber = nil, standing = false,
            promote = function() return box.ctl.promote() end}
M.election_watchdog = EW   -- (tests)

function EW.period()
    local p = M.cfg.election_watchdog
    if p == nil then p = 3 * (box.cfg.election_timeout or 5) end
    return p
end

-- The random extra wait of a period of p seconds.
function EW.jitter(p) return math.random() * p / 2 end

function EW.restart(t)
    EW.seen, EW.extra = t, EW.jitter(EW.period())
end

-- Whether to stand at monotonic time t, in state s: {leader = the leader's
-- id or 0, leading = this replica leads, candidate = it is in candidate
-- mode, running = box.info.status is 'running', quorum = it receives from
-- a quorum of its replica set}.
function EW.decide(t, s)
    if EW.seen == nil or s.leader ~= 0 or s.leading or not s.candidate or not s.running or EW.standing then
        EW.restart(t)
        return false
    end
    local p = EW.period()
    if p <= 0 or t - EW.seen < p + EW.extra or not s.quorum then return false end
    EW.restart(t)
    return true
end

-- This replica and the replicas it receives from: a quorum?
function EW.quorum()
    local n = 1
    for id, r in pairs(box.info.replication) do
        if id ~= box.info.id and r.upstream ~= nil
                and (r.upstream.status == 'follow' or r.upstream.status == 'sync') then
            n = n + 1
        end
    end
    return n >= box.info.synchro.quorum
end

function EW.tick(t)
    local e = box.info.election
    local seen = EW.seen
    if not EW.decide(t, {leader = e.leader, leading = e.state == 'leader',
                         candidate = box.cfg.election_mode == 'candidate',
                         running = box.info.status == 'running', quorum = EW.quorum()}) then
        return
    end
    log.warn('tarn: no leader for %.1f s at term %d; standing (election watchdog)', t - (seen or t), e.term)
    M.stats.election_stands = M.stats.election_stands + 1
    EW.standing = true
    fiber.create(function()
        fiber.name('tarn_stand')
        local ok, err = pcall(EW.promote)
        if not ok then log.info('tarn: standing did not win: %s', tostring(err)) end
        EW.standing = false
    end)
end

function M.start_election_watchdog()
    if EW.fiber ~= nil then return end
    EW.fiber = fiber.create(function()
        fiber.name('tarn_election_watchdog')
        while true do
            fiber.sleep(0.5)
            local ok, err = pcall(EW.tick, fiber.clock())
            if not ok then log.warn('tarn election watchdog: %s', tostring(err)) end
        end
    end)
end

-------------------------------------------------------------------------------
-- DDL and catalog
-------------------------------------------------------------------------------
-- SQL servers run CREATE TABLE, DROP TABLE, TRUNCATE and ALTER TABLE as jobs
-- in steps on every shard (see "CREATE TABLE, DROP TABLE and TRUNCATE" and
-- "Jobs" below). tarn_create_table, tarn_drop_table and tarn_truncate do it
-- in one step, for SQL servers from before those jobs.

-- def = {name=, engine=, format={{name=,type=,is_nullable=}}, indexes={{name=,
--        unique=, parts={{field=,type=,is_nullable=,collation=}}}}, ...}
-- def.uix: the table's global index spaces, in the same form (no catalog
-- entry of their own).
local function create_space(def)
    local s = box.schema.space.create(def.name, {
        id = def.id, engine = def.engine or 'memtx', format = def.format,
        is_sync = M.cfg.sync, if_not_exists = true})
    require('tarn_production').readable(s)
    for i, idx in ipairs(def.indexes) do
        s:create_index(idx.name, {type = 'tree', unique = idx.unique, parts = idx.parts,
                                  id = i - 1, if_not_exists = true})
    end
    for _, u in ipairs(def.uix or {}) do create_space(u) end
    return s
end

function UIX.drop(sid)
    for _, u in ipairs(UIX.spaces(sid)) do u:drop() end
end

function tarn_create_table(def)
    if def.lazy ~= nil and #def.lazy > 0 then return {'error', 1412, 'Lazy indexes require the DDL job bootstrap'} end
    if box.space[def.name] ~= nil then
        return {'exists'}
    end
    local s = create_space(def)
    box.space._tarn_catalog:replace{def.name, def}
    invalidate_key_defs()
    return {OK, s.id}
end

function tarn_drop_table(name)
    local lazy = M.lazy.ddl_guard('legacy', name, {})
    if lazy then return lazy end
    if box.space[name] ~= nil then
        UIX.drop(box.space[name].id)
        box.space[name]:drop()
    end
    box.space._tarn_catalog:delete{name}
    invalidate_key_defs()
    return {OK}
end

-------------------------------------------------------------------------------
-- Schema changes (ALTER TABLE, RENAME TABLE, CREATE / DROP INDEX)
-------------------------------------------------------------------------------
-- Instant ADD normally leaves stored rows short: SQL supplies their frozen
-- fill values. An index that needs those values materializes missing suffixes
-- behind a durable write fence, with original-length undo until publication.
-- ALTER keeps dropped fields and changes names, types and indexes.
-- What makes it safe while transactions run is the table's definition
-- version (`ver`): writes carry the version of the definition they were
-- encoded with (FENCE above), and an ALTER TABLE to version V runs on every
-- shard in three steps, driven by one SQL server:
--   BUILD    on a vinyl table of an unreplicated shard, build the new
--            indexes under temporary names while writes go on (vinyl keeps
--            an index current while it builds it): no write waits for it,
--            however large the table. A memtx table builds in PREPARE: with
--            memtx MVCC, a write committed while an index build yields
--            aborts the build, and memtx builds at memory speed anyway. So
--            does a replicated shard's vinyl table: a write still waiting
--            for its quorum when the build begins would be missed
--            (tarn_alter_build);
--   PREPARE  raise the fence to V (writes made with an older definition are
--            refused from now on), wait for the local commits already past
--            the check and for the prepared cross-shard transactions holding
--            locks on the table, check the existing rows against the new
--            column types (refused above alter_check_rows rows: writes wait
--            for the scan), and build what BUILD has not (on a replicated
--            shard, a vinyl build lets one synchronous transaction at a time
--            reach the WAL: build_native_index);
--   APPLY    once every shard has prepared: drop the replaced indexes,
--            change the format, rename indexes and the table, and store the
--            new definition (version V, so the fence survives restarts).
-- A failed step anywhere is undone everywhere (ABORT). Each step can be
-- repeated; an APPLY that finds its fence gone (restart, new leader)
-- prepares again first.
-- From BUILD on, a new unique index refuses rows that would break it
-- (1062), as TiDB's write-only index state does: a write that the schema
-- change would make fail fails now. A decided one cannot fail: an APPLY
-- that such an index refuses drops it and runs again (tarn_apply), and
-- PREPARE then builds it again under the fence, where the duplicate fails
-- the schema change instead.

local function catalog_ver(name)
    local r = box.space._tarn_catalog:get{name}
    return r and r.def.ver or 0
end

-- Optional optimizer hints, never a user/transaction read. Size is an
-- estimate on vinyl; the first primary page is deliberately bounded and
-- biased. Prepared intents, bucket copies and concurrent writes may make
-- these hints stale. No read set or consistency guarantee relies on them.
function tarn_analyze(space_id, ver, limit, fields)
    local sp = box.space[space_id]
    if sp == nil then return {'error', 1146, 'no such space'} end
    if catalog_ver(sp.name) ~= ver then return {'error', 1412, STALE_DEF_MSG} end
    if type(limit) ~= 'number' or limit < 1 or limit > 256 or limit ~= math.floor(limit)
        or type(fields) ~= 'table' or #fields > 16 then
        return {'error', 1235, 'ANALYZE sample budget exceeded'}
    end
    local format = sp:format()
    for _, f in ipairs(fields) do
        if type(f) ~= 'number' or f < 1 or f > #format or f ~= math.floor(f)
            or (format[f].type ~= 'integer' and format[f].type ~= 'unsigned') then
            return {'error', 1235, 'ANALYZE supports integer fields only'}
        end
    end
    local size, rows = sp.index[0]:len(), {}
    for _, tuple in sp.index[0]:pairs({}, {iterator = 'ALL'}) do
        local row = {}
        for i, f in ipairs(fields) do row[i] = tuple[f] or box.NULL end
        rows[#rows + 1] = row
        if #rows >= limit then break end
    end
    if catalog_ver(sp.name) ~= ver then return {'error', 1412, STALE_DEF_MSG} end
    return {'ok', size, rows}
end

local function tmp_index_name(id) return TMP_PREFIX .. id end

local function has_locks(sid, uix)
    for _, i in pairs(LK[sid] or {}) do if next(i) ~= nil then return true end end
    for _, i in pairs(RL[sid] or {}) do if next(i) ~= nil then return true end end
    -- the table's global index entries on this shard, written by
    -- transactions whose rows may live on other shards
    for _, u in ipairs(uix or {}) do
        if has_locks(u.id) then return true end
    end
    return false
end

-- Wait until no commit that passed the fence check is in flight and no
-- prepared transaction holds locks on space sid.
local function drain(sid, deadline)
    if not wait_commits(deadline) then return false end
    local uix = UIX.spaces(sid)
    while true do
        lk_fresh()
        if not has_locks(sid, uix) then return true end
        local left = deadline - clock.monotonic()
        if left <= 0 then return false end
        M.unlock_cond:wait(math.min(left, 0.05))
    end
end

-- Digits before the decimal point of a decimal (0 for |d| < 1).
local function int_digits(d)
    local ip = tostring(decimal.abs(d)):match('^(%d+)') or ''
    return #(ip:gsub('^0+', ''))
end

-- One check of an existing value against a new column type:
--   {field, column, 'notnull'}         no NULL            (else 1265)
--   {field, column, 'chars', n}        <= n characters    (else 1265)
--   {field, column, 'range', lo, hi}   integer in range   (else 1264)
--   {field, column, 'digits', n}       decimal with <= n digits before the point (else 1264)
--   {field, column, 'indexed'}        field is physically present (else 1846)
-- with the column's fill value as the 6th element: the value of rows whose
-- tuple ends before the field.
local function check_value(c, v)
    local kind = c[3]
    if v == nil or v == box.NULL then
        return kind == 'notnull' and 1265 or nil
    end
    if kind == 'chars' then
        if type(v) == 'string' and (utf8.len(v) or #v) > c[4] then return 1265 end
    elseif kind == 'range' then
        if (type(v) == 'number' or type(v) == 'cdata') and not decimal.is_decimal(v)
            and (int_lt(v, c[4]) or int_lt(c[5], v)) then return 1264 end
    elseif kind == 'digits' then
        if decimal.is_decimal(v) and int_digits(v) > c[4] then return 1264 end
    end
    return nil
end

local function run_checks(sp, checks, before_materialize)
    if checks == nil or checks == box.NULL or #checks == 0 then return nil end
    local n = 0
    for _, t in sp.index[0]:pairs() do
        n = n + 1
        for _, c in ipairs(checks) do
            if not before_materialize and c[3] == 'indexed' and #t < c[1] then
                return {'error', 1846, string.format(
                    "Indexing column '%s' is not supported while existing rows omit its non-NULL fill "
                    .. "(row %d). The stored field must be materialized before adding the index", c[2], n)}
            end
            local v
            if #t < c[1] then v = c[6] else v = t[c[1]] end
            local code = check_value(c, v)
            if code == 1265 then
                return {'error', 1265, string.format("Data truncated for column '%s' at row %d", c[2], n)}
            elseif code then
                return {'error', 1264, string.format("Out of range value for column '%s' at row %d", c[2], n)}
            end
        end
        -- The table takes no writes meanwhile (fenced): yielding is safe.
        if n % 1000 == 0 then fiber.yield() end
    end
    return nil
end

-- A native index build on a populated space of a replicated shard
-- (issue #254). A replica applies a vinyl build in its applier, and the
-- build ends with a dump that waits for every in-memory tree a prepared
-- transaction pinned (Tarantool's vinyl_space_build_index). A synchronous
-- transaction stays prepared on the replica until the CONFIRM that follows
-- it in the leader's WAL. When the build's DDL row comes between the two,
-- the applier waits for a CONFIRM queued behind the row it applies, and the
-- replica never applies another row. The leader writes such a DDL row behind
-- any synchronous write still waiting for its quorum, whatever its table.
-- So while it builds a vinyl index, the leader submits one synchronous
-- transaction at a time (replication_synchro_queue_max_size = 1): each, the
-- DDL included, reaches the WAL only once the ones before it are confirmed.
-- Writes go on meanwhile, one in flight at a time. Builds may overlap: the
-- last one to finish restores the limit.
--
-- That limit leaves a mark in the leader's own WAL that its next restart
-- can stop at (issue #331). The build's DDL is asynchronous, and its row is
-- flagged to wait for the synchronous transactions queued before it. With
-- the queue full, it waits for room before it is written. The CONFIRM that
-- makes room releases it as an ordinary transaction, but its row, encoded
-- before it waited, keeps the flag and follows that CONFIRM in the WAL.
-- Replaying the WAL, the leader honors the flag: the DDL waits in the queue
-- for the next CONFIRM, ROLLBACK or PROMOTE row. A later DDL on the same
-- space that comes first (the next index of the same table, say) waits for
-- the earlier one to commit (alter_space_wait_not_being_altered in
-- Tarantool's alter.cc), and the replay never goes on. So after each build
-- the leader writes a synchronous transaction and waits until it is
-- confirmed (M.build_barrier): its CONFIRM follows the build's row and
-- commits it in the replay. Followers flag the rows they write themselves,
-- by their own queue, and never keep a stale flag. (Other DDL that commits
-- while a build holds the limit can get the stale flag too: issue #332.)
--
-- A replica set's followers apply each build in their applier, which
-- acknowledges nothing until it ends (issue #267). (So an ALTER that only
-- changes secondary indexes copies the table on a replicated cluster
-- instead, into a space whose indexes exist before its rows: the engine
-- copy of lua/tarn_engine.lua. What follows is about the builds that remain
-- in place.) One that takes more than
-- twice replication_timeout makes the leader resign, and a build the leader
-- started before it resigned still committed on it afterwards: Tarantool
-- checks that a node is writable only when a statement starts, and the
-- build's DDL row is asynchronous. That row never reached the replica set,
-- which a new leader then served without it; the followers refused it later
-- ("Split-Brain discovered"), and the old leader kept an index nobody else
-- had (issue #271). Two things prevent this:
--  - Before each build, the leader waits until a quorum of the replica set
--    has applied what it wrote. Otherwise it could build, and commit, the
--    next index while every follower still applies the one before, and they
--    could elect one of themselves meanwhile, which then refuses the row. A
--    follower that has finished keeps the leader's quorum while it builds;
--    if it resigns meanwhile, the build does not start (ER_READONLY).
--  - The build runs in a transaction that commits only if the node is still
--    writable once it has built, with no yield between the check and the
--    commit (M.build_while_writable). A leader that resigned meanwhile rolls
--    it back and refuses it (ER_READONLY).
-- Either way the shard's next leader goes on from there. Still possible
-- (tla/ReplicatedBuildFence.tla): a follower that does not get a build's
-- row before the shard's next election, cut off from the leader or
-- restarting, refuses it later if the new leader lacks it. The row is
-- asynchronous, Tarantool's default for DDL
-- (compat.box_consider_system_spaces_synchronous = 'old'): a synchronous
-- build would have to reach a quorum within replication_synchro_timeout,
-- and followers acknowledge it only once they have built it. Issue #267
-- makes that likelier: a node elected while it applies a build writes the
-- row after its PROMOTE.
-- (quorum_wait: seconds, as a schema change's own timeout)
local SERIAL_SYNC = {depth = 0, quorum_wait = 50}
-- (tests: replaces box.info.replication, box.info.ro and the quorum)
M.quorum_view = nil
function M.quorum_applied(timeout)
    local id, lsn = box.info.id, box.info.lsn
    local deadline = clock.monotonic() + timeout
    while true do
        local view = M.quorum_view and M.quorum_view()
            or {replication = box.info.replication, ro = box.info.ro, quorum = box.info.synchro.quorum}
        if view.ro then box.error(box.error.READONLY) end
        local need = math.max(0, (view.quorum or 1) - 1)
        local applied = 0
        for _, r in pairs(view.replication) do
            local v = r.id ~= id and r.downstream and r.downstream.vclock
            if v and (v[id] or 0) >= lsn then applied = applied + 1 end
        end
        if applied >= need then return end
        if clock.monotonic() >= deadline then
            error(box.error.new{code = box.error.TRANSACTION_CONFLICT,
                                reason = 'the replicas still apply an earlier index build'})
        end
        fiber.sleep(0.05)
    end
end
function M.build_while_writable(sp, name, opts)
    box.begin()
    local ok, res = pcall(sp.create_index, sp, name, opts)
    if ok then
        -- (From here to the commit, no yield: Tarantool would abort the
        -- transaction, which may yield only while the index builds.)
        local view = M.quorum_view and M.quorum_view()
        local ro = view == nil and box.info.ro or (view ~= nil and view.ro)
        if ro then ok, res = false, box.error.new(box.error.READONLY) end
    end
    if not ok then
        box.rollback()
        error(res, 0)
    end
    box.commit()
    return res
end
-- A synchronous write that returns once it is confirmed: its CONFIRM row
-- comes after every row the leader wrote before it (issue #331). One that
-- is rolled back leaves no CONFIRM, so it is written again while the node
-- is writable, up to the schema change's own timeout.
function M.build_barrier()
    local deadline = clock.monotonic() + SERIAL_SYNC.quorum_wait
    while true do
        local ok, err = pcall(box.atomic, {is_sync = true},
                              function() box.space._tarn_meta:replace{'build_barrier'} end)
        if ok then return end
        if box.info.ro or clock.monotonic() >= deadline then error(err, 0) end
        fiber.sleep(0.05)
    end
end
local function build_native_index(sp, name, opts)
    if sp.engine ~= 'vinyl' or not (M.cfg.sync or sp.is_sync) then return sp:create_index(name, opts) end
    M.quorum_applied(SERIAL_SYNC.quorum_wait)
    if SERIAL_SYNC.depth == 0 then
        SERIAL_SYNC.saved = box.cfg.replication_synchro_queue_max_size
        box.cfg{replication_synchro_queue_max_size = 1}
    end
    SERIAL_SYNC.depth = SERIAL_SYNC.depth + 1
    local ok, res = pcall(M.build_while_writable, sp, name, opts)
    SERIAL_SYNC.depth = SERIAL_SYNC.depth - 1
    if SERIAL_SYNC.depth == 0 then
        box.cfg{replication_synchro_queue_max_size = SERIAL_SYNC.saved}
        -- Raising the limit wakes none of the transactions it parked;
        -- changing a synchro parameter does (txn_limbo_on_parameters_change).
        local timeout = box.cfg.replication_synchro_timeout
        box.cfg{replication_synchro_timeout = timeout + 0.001}
        box.cfg{replication_synchro_timeout = timeout}
    end
    if not ok then error(res, 0) end
    M.build_barrier()
    return res
end
M.build_native_index = build_native_index

-- New indexes {id, name, unique, parts}, built under temporary names, but
-- one that Tarantool may not alter in place (M.alter_unsafe) under its own
-- name when no index has that name; a unique one fails on duplicates
-- (1062). May take long and yields.
local function build_indexes(sp, builds)
    for _, b in ipairs(builds or {}) do
        PENDING_NAME[sp.id .. '/' .. b[1]] = b[2]
        if sp.index[b[1]] == nil then
            local name = tmp_index_name(b[1])
            if M.alter_unsafe(sp, b[3], b[4]) and sp.index[b[2]] == nil then name = b[2] end
            local ok, err = pcall(build_native_index, sp, name,
                {id = b[1], type = 'tree', unique = b[3], parts = b[4]})
            if not ok then
                if type(err) == 'cdata' and err.code == box.error.TUPLE_FOUND then
                    return {'duplicate', 1062, UIX.build_dup(b, err.new_tuple)}
                end
                -- A leader that resigned (build_native_index): the step is
                -- refused as a whole, as by any other write on a replica,
                -- and sent to the shard's next leader.
                if type(err) == 'cdata' and err.code == box.error.READONLY then error(err) end
                return failure(err)
            end
        end
    end
    return nil
end

local function drop_built(sp, builds)
    for _, b in ipairs(builds or {}) do
        local idx = sp.index[b[1]]
        if idx ~= nil and (idx.name == tmp_index_name(b[1]) or (idx.name == b[2] and M.pending_index(sp, idx))) then
            idx:drop()
        end
        PENDING_NAME[sp.id .. '/' .. b[1]] = nil
    end
end

-- The change `a` of table space `sp` refused before anything changes
-- (1846), when its APPLY would make Tarantool alter in place an index of
-- the table's that vinyl then breaks (M.alter_unsafe, issue #305): one it
-- renames, or any it keeps while the new format lets a trailing field be
-- nil that every row has had (the min_field_count drops). The indexes it
-- builds are built again at APPLY instead (tarn_alter_apply).
function M.alter_refusal(sp, a)
    if sp.engine ~= 'vinyl' then return nil end
    local built, dropped = {}, {}
    for _, b in ipairs(a.builds or {}) do built[b[1]] = b end
    for _, id in ipairs(a.drop or {}) do dropped[id] = true end
    for _, r in ipairs(a.renames or {}) do
        local idx = sp.index[r[1]]
        if idx ~= nil and not built[r[1]] and idx.name ~= r[2] and M.alter_unsafe(sp, idx.unique, idx.parts) then
            return {'error', 1846, string.format(
                "Renaming unique key '%s' of '%s' in place is not supported. Reason: the key has a nullable "
                .. "column, and Tarantool's vinyl loses rows from such an index once it is renamed (Tarn issue "
                .. "#305). Drop the key and add it under the new name in one ALTER TABLE instead",
                idx.name, sp.name)}
        end
    end
    if a.format == nil or a.format == box.NULL then return nil end
    -- The indexes as APPLY changes the format, but for the builds it then
    -- builds again (and those a build under a temporary name replaces).
    -- (Tarn's key parts let a field be nil where its format does, so they
    -- change no min_field_count; they are counted anyway.)
    local parts = {}
    for i, idx in pairs(sp.index) do
        local b = built[i]
        if type(i) == 'number' and not dropped[i] and not (b and M.alter_unsafe(sp, b[3], b[4])) then
            parts[#parts + 1] = idx.parts
        end
    end
    for _, b in pairs(built) do
        if sp.index[b[1]] == nil and not M.alter_unsafe(sp, b[3], b[4]) then parts[#parts + 1] = b[4] end
    end
    local old = M.min_field_count(sp:format(), parts)
    if M.min_field_count(a.format, parts) == old then return nil end
    local keys = {}
    for i, idx in pairs(sp.index) do
        if type(i) == 'number' and i ~= 0 and not dropped[i] and not built[i]
           and M.alter_unsafe(sp, idx.unique, idx.parts) then
            keys[#keys + 1] = idx.name
        end
    end
    if #keys == 0 then return nil end
    table.sort(keys)
    local f = sp:format()[old]
    local names = "'" .. table.concat(keys, "', '") .. "'"
    return {'error', 1846, string.format(
        "This ALTER TABLE of '%s' in place is not supported. Reason: it lets the last field every stored row "
        .. "has (field %d, '%s', such as the collation weight of a NOT NULL case-insensitive column) hold nil, so "
        .. "Tarantool would alter every index of the table in place, and vinyl would then lose rows from unique "
        .. "%s %s, which %s a nullable column (Tarn issue #305). Drop %s and add %s again in the same ALTER "
        .. "TABLE instead, which builds %s anew",
        sp.name, old, f and f.name or '?', #keys > 1 and 'keys' or 'key', names, #keys > 1 and 'each have' or 'has',
        #keys > 1 and 'those keys' or 'that key', #keys > 1 and 'them' or 'it', #keys > 1 and 'them' or 'it')}
end


local function alter_space(name, a)
    return box.space[name] or (a.rename ~= nil and a.rename ~= box.NULL and box.space[a.rename]) or nil
end

-- Automatic materialization only appends a missing suffix. The SQL server
-- preserves the old definition's padding for old slots (even dropped ones)
-- and supplies frozen fills for new slots. Existing values, including NULL,
-- are never rewritten. Undo therefore needs the original length, not a copy
-- of the row. Its identity deliberately excludes the job's takeover gen.
function UIX.mat_args(sp, a, gen)
    local p, width = a.pad, a.old_width
    if type(p) ~= 'table' or type(p[1]) ~= 'number' or p[1] < 1 or p[1] % 1 ~= 0
       or type(width) ~= 'number' or width % 1 ~= 0 or width < p[1]
       or p[1] + #p - 1 < width then
        return nil, {'error', 1210, 'Incorrect ALTER materialization padding'}
    end
    for i = 2, #p do
        if type(p[i]) == 'nil' then return nil, {'error', 1210, 'Incomplete ALTER materialization padding'} end
    end
    local r = UIX.record(sp.id)
    if gen == nil or gen == box.NULL then gen = r and r.ver == a.ver and r.gen or 0 end
    return gen
end

-- Called INSIDE the same RW transaction as its row/journal mutations.
-- Reading this durable owner also makes native MVCC abort a batch whose
-- generation/phase changes while a vinyl operation or WAL wait yields.
function UIX.mat_owned(sp, a, gen, phase)
    local r = UIX.record(sp.id)
    if catalog_ver(sp.name) >= a.ver or r == nil or r.ver ~= a.ver or r.gen ~= gen
       or r.aborted or r.phase ~= phase then return {'error', 1412, STALE_DEF_MSG} end
    return nil
end

function UIX.mat_tx(fn)
    local ok, res = pcall(function()
        box.begin(RW)
        local bad = fn()
        if bad then box.rollback(); return bad end
        box.commit()
        return {OK}
    end)
    if box.is_in_txn() then box.rollback() end
    return ok and res or failure(res)
end

-- Persist ownership before raising the in-memory fence or changing rows.
-- Aborting remains a LIVE fence; only the final aborted tombstone releases
-- it. Applying is irreversible, even before catalog publication finishes.
function UIX.mat_phase(sp, a, gen, phase)
    local r = UIX.mat_tx(function()
        if catalog_ver(sp.name) >= a.ver then return {OK, 'applied'} end
        local had = UIX.record(sp.id)
        if had ~= nil and (had.ver > a.ver or (had.ver == a.ver and (had.gen or 0) > gen)) then
            return {'error', 1412, STALE_DEF_MSG}
        end
        if had ~= nil and had.ver == a.ver then
            if had.aborted or had.phase == 'aborting' then
                if phase ~= 'aborting' then return {'error', 1412, STALE_DEF_MSG} end
                if had.aborted then return {OK, 'aborted'} end
            elseif had.phase == 'applying' and phase ~= 'applying' then
                return {'error', 1412, STALE_DEF_MSG}
            end
        end
        if phase == 'applying' and (had == nil or had.ver ~= a.ver
           or (had.phase ~= 'prepared' and had.phase ~= 'applying')) then
            return {'error', 1412, 'ALTER has not durably prepared on this shard'}
        end
        box.space._tarn_meta:replace{'fence:' .. sp.id,
            {ver = a.ver, gen = gen, phase = phase, materialize = true}}
        return nil
    end)
    if r[1] == OK and r[2] == nil and (FENCE[sp.id] or 0) < a.ver then
        FENCE[sp.id] = a.ver
        BK.ns_fence(sp.id)
    end
    return r
end

function UIX.mat_rows(sp, a, gen, deadline)
    local after, seen, target = nil, 0, a.pad[1] + #a.pad - 1
    local padding_bytes = #msgpack.encode(a.pad)
    while true do
        if clock.monotonic() > deadline then return {'timeout', 1205, LOCK_TIMEOUT_MSG} end
        local n, bytes = 0, 0
        local r = UIX.mat_tx(function()
            local bad = UIX.mat_owned(sp, a, gen, 'preparing')
            if bad then return bad end
            yield_point('alter_backfill')
            for _, t in sp.index[0]:pairs(after or {}, {iterator = after and 'GT' or 'ALL'}) do
                local pk = index_key_def(sp.id, 0):extract_key(t):totable()
                local kb = kbin(pk)
                n, seen, after = n + 1, seen + 1, pk
                if seen > M.cfg.alter_check_rows then
                    return {'error', 1846, 'ALTER materialization exceeds tarn.cfg.alter_check_rows'}
                end
                if #t < a.pad[1] then return {'error', 1210, 'Stored tuple is shorter than ALTER padding base'} end
                if #t < target then
                    local undo = box.space._tarn_alter_undo
                    if undo:get{sp.id, a.ver, kb} == nil then undo:insert{sp.id, a.ver, kb, #t} end
                    local row = t:totable()
                    for f = #row + 1, target do row[f] = a.pad[f - a.pad[1] + 1] end
                    sp:replace(row)
                end
                bytes = bytes + t:bsize() + #kb + padding_bytes
                if n >= 128 or bytes >= 1024 * 1024 then break end
            end
            yield_point('alter_backfill_written')
            return UIX.mat_owned(sp, a, gen, 'preparing')
        end)
        if r[1] ~= OK then return r end
        if n == 0 then return {OK} end
        yield_point('alter_backfill_chunk')
        if PG.heap_low() then return {'error', 1041, 'Out of memory during ALTER materialization'} end
        fiber.yield()
    end
end

-- Cleanup is bounded and restartable. ABORT trims and deletes each undo
-- entry atomically under the live aborting owner. After publication only
-- journal deletion is allowed; it cannot change rows or a newer fence.
function UIX.mat_clean(sp, a, gen, abort)
    while true do
        local n, bytes = 0, 0
        local r = UIX.mat_tx(function()
            if abort then
                local bad = UIX.mat_owned(sp, a, gen, 'aborting')
                if bad then return bad end
            elseif catalog_ver(sp.name) < a.ver then
                return {'error', 1412, STALE_DEF_MSG}
            end
            local undo = box.space._tarn_alter_undo
            for _, u in undo.index[0]:pairs({sp.id, a.ver}, {iterator = 'EQ'}) do
                if abort then
                    local key = msgpack.decode(u.key)
                    local t = sp:get(key)
                    if t == nil or #t < u.oldlen then
                        return {'error', 1412, 'ALTER undo no longer matches its fenced tuple'}
                    end
                    if #t > u.oldlen then sp:update(key, {{'#', u.oldlen + 1, #t - u.oldlen}}) end
                end
                undo:delete{sp.id, a.ver, u.key}
                n, bytes = n + 1, bytes + #u.key + 32
                if n >= 128 or bytes >= 1024 * 1024 then break end
            end
            if abort then return UIX.mat_owned(sp, a, gen, 'aborting') end
            return nil
        end)
        if r[1] ~= OK or n == 0 then return r end
        yield_point(abort and 'alter_backfill_undo' or 'alter_backfill_gc')
        fiber.yield()
    end
end

function UIX.mat_prepare(sp, a, gen)
    local bad
    gen, bad = UIX.mat_args(sp, a, gen)
    if bad then return bad end
    local r = UIX.mat_phase(sp, a, gen, 'preparing')
    if r[1] ~= OK or r[2] ~= nil then return r end
    local deadline = clock.monotonic() + (a.timeout or 50)
    if not drain(sp.id, deadline) then return {'timeout', 1205, LOCK_TIMEOUT_MSG} end
    bad = run_checks(sp, a.checks, true)
    if bad then return bad end
    r = UIX.mat_rows(sp, a, gen, deadline)
    if r[1] ~= OK then return r end
    bad = run_checks(sp, a.checks)
    if bad then return bad end
    -- A failure keeps the fence and journal until the coordinator's ABORT.
    yield_point('alter_backfill_index')
    bad = build_indexes(sp, a.builds)
    if bad then return bad end
    for _, u in ipairs(a.uix or {}) do
        if UIX.mat_owned(sp, a, gen, 'preparing') then return {'error', 1412, STALE_DEF_MSG} end
        create_space(u)
    end
    return UIX.mat_tx(function()
        local lost = UIX.mat_owned(sp, a, gen, 'preparing')
        if lost then return lost end
        box.space._tarn_meta:replace{'fence:' .. sp.id,
            {ver = a.ver, gen = gen, phase = 'prepared', materialize = true}}
        return nil
    end)
end

-- a: {ver, checks, builds, timeout, drop = {index ids}, renames = {{id, name}},
--     format = new format or nil, rename = new space name or nil, def = catalog entry,
--     uix = new global index spaces (as create_space takes them), uix_drop = {space ids}}
-- New global indexes (unique keys without the shard key, issue #88): PREPARE
-- creates their spaces, empty and named by no catalog; once every shard has
-- prepared -- the table's writes are fenced everywhere -- the SQL server
-- fills them from the rows (tarn_uix_fill), where a value held twice fails
-- the change (1062); APPLY puts them to use with the new definition, ABORT
-- drops them. APPLY drops the spaces of dropped ones.
function tarn_alter_build(name, a)
    writable()
    local sp = alter_space(name, a)
    if sp == nil then return {'error', 1146, "Table '" .. name .. "' doesn't exist"} end
    if catalog_ver(sp.name) >= a.ver or sp.engine ~= 'vinyl' then return {OK} end
    local refused = M.alter_refusal(sp, a)
    if refused then return refused end
    -- On a replicated shard, vinyl's build while writes go on can miss a row
    -- (issue #263). Tarantool's vinyl_space_build_index waits for the
    -- transactions already in the WAL, not for their quorum: a write that
    -- changed a row before the build began and still waits for its quorum is
    -- neither in the build's read view nor caught by its trigger. A replica
    -- applying the build's DDL can miss, the same way, a write ahead of the
    -- DDL that still waits for its quorum. PREPARE builds behind the fence
    -- instead, once the table's commits have drained.
    if M.cfg.sync or sp.is_sync then return {OK} end
    -- An instant-ADD field may be missing in old tuples. Check it only after
    -- PREPARE fences and drains old-layout writes, then build behind that fence.
    if a.checks ~= nil and a.checks ~= box.NULL then
        for _, c in ipairs(a.checks) do
            if c[3] == 'indexed' then return {OK} end
        end
    end
    local bad = build_indexes(sp, a.builds)
    if bad then
        drop_built(sp, a.builds)
        return bad
    end
    return {OK}
end

-- gen: the job's generation (see tarn_job_touch): the fill of a new global
-- index is accepted only from the run that prepared last (UIX.filling).
function tarn_alter_prepare(name, a, gen)
    writable()
    local sp = alter_space(name, a)
    if sp == nil then return {'error', 1146, "Table '" .. name .. "' doesn't exist"} end
    local cur = catalog_ver(sp.name)
    if cur >= a.ver then return {OK, 'applied'} end
    local refused = not a.reprepare and M.alter_refusal(sp, a)
    if refused then return refused end
    -- A step of an online build of global indexes (issue #292): the spaces
    -- it makes are a building index's, which writes and the backfill fill
    -- while the index builds, not this fence's fill; but its fence is
    -- stored like a fill's, so that a restart or a leader change before
    -- APPLY keeps it (tla/GlobalUniqueBuild.tla, BugVolatileFence).
    local building = a.building == true
    -- A lazy index whose baseline scan has not run while writes went on
    -- (tarn_lazy_start) scans behind this fence.
    local uix_fill = not building and a.uix ~= nil and a.uix ~= box.NULL and #a.uix > 0
    local lazy_fill = M.lazy.needs_scan(a.def)
    local fills = uix_fill or lazy_fill
    -- (The SQL server asks for a limit when the online build's last step
    -- would build the key's local index in place on a replicated shard,
    -- where the followers' builds hold the shard's other writes: #267.)
    if building and a.building_limit == true then
        local rows = sp.index[0]:len()
        if rows > M.cfg.alter_check_rows then
            return {'error', 1846, string.format(
                "Building a global unique index on the existing rows of '%s' is not supported. Reason: a "
                .. "shard holds about %d rows of it (limit %d, tarn.cfg.alter_check_rows), and its replicated "
                .. "shards would build the key's local index in place, behind the table's fence. Include the "
                .. "shard key in the unique key, or set index_build to in_place",
                sp.name, rows, M.cfg.alter_check_rows)}
        end
    end
    if (a.checks ~= nil and a.checks ~= box.NULL and #a.checks > 0) or fills then
        -- Writes to the table wait while the rows are checked, or read to
        -- fill a new global or lazy index; vinyl's count is an estimate,
        -- which is enough for a limit.
        local rows = sp.index[0]:len()
        if rows > M.cfg.alter_check_rows then
            return {'error', 1846, string.format(
                "%s the existing rows of '%s' is not supported. Reason: a shard holds about %d rows "
                .. "of it (limit %d, tarn.cfg.alter_check_rows), and writes to the table would wait for "
                .. "the whole scan. %s",
                uix_fill and 'Building a global unique index from' or lazy_fill and 'Building a lazy index from'
                    or 'Checking',
                sp.name, rows, M.cfg.alter_check_rows,
                uix_fill and 'Add the unique key while the table is small, or include the shard key in it'
                    or lazy_fill and 'Add the lazy index in an ALTER TABLE that changes no column it indexes: '
                        .. 'that one builds it while writes go on'
                    or 'Try a change that needs no check, such as a wider type or a nullable column')}
        end
    end
    fence_fresh()
    if a.materialize == true then return UIX.mat_prepare(sp, a, gen) end
    fills = fills or building
    -- Stored first when a new global index is filled (see fence_rebuild).
    if fills then
        local had = UIX.record(sp.id)
        if gen == nil or gen == box.NULL then
            -- APPLY prepares again without one (the fill is done then).
            gen = had and had.ver == a.ver and had.gen or 0
        elseif had ~= nil and (had.ver > a.ver or (had.ver == a.ver and (had.aborted or (had.gen or 0) > gen))) then
            -- A run of the job that another one took over, a change that
            -- was aborted, or one older than a change begun since (catalog
            -- versions only grow): it may not fence the table again, nor fill.
            return {'error', 1412, STALE_DEF_MSG}
        end
        if had == nil or had.ver < a.ver or not had.aborted then
            -- (The step that publishes an index building: writes need the
            -- building pair from now on, see M.uix_building.)
            local publishes = building and type(a.def) == 'table' and a.def.building == true or nil
            box.space._tarn_meta:replace{'fence:' .. sp.id, {ver = a.ver, gen = gen, building = publishes}}
            if publishes then M.uix_building[sp.id] = true end
        end
    end
    if (FENCE[sp.id] or 0) < a.ver then FENCE[sp.id] = a.ver end
    BK.ns_fence(sp.id)
    local function undo(res)
        drop_built(sp, a.builds)
        -- Only while the fence is still this run's: a later run of the job
        -- (a takeover) may have prepared on this shard meanwhile.
        local mine = not fills
        if fills then
            local r = UIX.record(sp.id)
            mine = r ~= nil and r.ver == a.ver and r.gen == gen and not r.aborted
            if mine then box.space._tarn_meta:delete{'fence:' .. sp.id} end
        end
        if mine then
            FENCE[sp.id] = cur > 0 and cur or nil
            M.uix_building[sp.id] = UIX.catalog_building(sp.name)
            BK.ns_fence(sp.id)
        end
        return res
    end
    local deadline = clock.monotonic() + (a.timeout or 50)
    if not drain(sp.id, deadline) then
        M.stats.lock_timeouts = M.stats.lock_timeouts + 1
        return undo({'timeout', 1205, LOCK_TIMEOUT_MSG})
    end
    local bad = run_checks(sp, a.checks)
    if bad then return undo(bad) end
    bad = build_indexes(sp, a.builds)
    if bad then return undo(bad) end
    -- The step that publishes building indexes as enforcing (issue #292):
    -- behind the drained fence, their conflicts on this shard must be gone,
    -- or two rows share a key and the change fails. (A conflicts space that
    -- is gone was dropped by this step's APPLY, which runs this again after
    -- a restart: the check had passed.)
    local dup = UIX.conflicts_left(a.uix_check)
    if dup ~= nil then return undo({'duplicate', 1062, dup}) end
    if fills then
        -- The steps above may yield for long: a later run of the job may have
        -- prepared meanwhile, or the change been aborted.
        yield_point('alter_prepare')
        local r = UIX.record(sp.id)
        if r == nil or r.ver ~= a.ver or r.aborted or r.gen ~= gen then
            return undo({'error', 1412, STALE_DEF_MSG})
        end
    end
    for _, u in ipairs(a.uix or {}) do create_space(u) end
    if fills then
        -- (Creating them yields on the WAL: once more.)
        local r = UIX.record(sp.id)
        if r == nil or r.ver ~= a.ver or r.aborted or r.gen ~= gen then
            for _, u in ipairs(a.uix or {}) do
                if box.space[u.id] ~= nil then box.space[u.id]:drop() end
            end
            return undo({'error', 1412, STALE_DEF_MSG})
        end
    end
    return {OK}
end

-- Whether the published definition of table `name` has a building global
-- index (true or nil, for M.uix_building).
function UIX.catalog_building(name)
    local t = box.space._tarn_catalog:get{name}
    return t ~= nil and type(t.def) == 'table' and t.def.building == true or nil
end

-- The stored fence of table space `sid` (see tarn_alter_prepare):
-- {ver, gen} or {ver, aborted = true}, or nil. Materialization also records
-- preparing/prepared/applying/aborting/aborted; only the final aborted state
-- sets aborted=true, so a restart retains the fence throughout undo.
function UIX.record(sid)
    local t = box.space._tarn_meta:get{'fence:' .. sid}
    return t ~= nil and type(t.value) == 'table' and t.value or nil
end

-- Whether generation `gen` of the job still fills the new global indexes of
-- the ALTER TABLE of table space `sid` to version `ver` here: the change is
-- prepared (its fence stored) by that run, and not applied. A run that took
-- the job over prepares again on every shard before it fills, so a late fill
-- of the run it took the job from is refused everywhere -- including after
-- some shard applied, when rows written with the new definition change again.
function UIX.filling(sid, ver, gen)
    local sp = box.space[sid]
    if sp == nil or catalog_ver(sp.name) >= ver then return false end
    local v = UIX.record(sid)
    return v ~= nil and v.ver == ver and not v.aborted and v.gen == gen
           and (v.phase == nil or v.phase == 'prepared')
end

-- Insert entries `tuples` into new global index space `id` of the ALTER
-- TABLE of table space `sid` to `ver`, in one local transaction: {'ok'},
-- or {'duplicate', i} when the i-th entry's key is held by another row, of
-- `owner` (see UIX.filling). An entry already there as it is counts as
-- written. Until a shard applies the change, its rows cannot change, so
-- every fill writes the same entries: a call sent again after a lost
-- connection, and the fill of a server that took the job over. A space is
-- never emptied for a new fill (ABORT drops it, and PREPARE makes a new one).
-- A page of an online build's backfill (issue #292): up to `limit` rows of
-- table space `sid` after the primary key `after` (nil: from the first), in
-- the primary index's order, and none past key `bound`, which is the table's
-- last key now when nil (a row written once the index builds has its entry,
-- or is recorded as a conflict, already: the backfill stops at the rows that
-- were there when it began). Keys are the index's own (a case-insensitive
-- part is its weight), which the SQL server passes back as they are. Read
-- on the leader, as the backfill's transactions then read the rows. A page
-- also stops before its rows pass UIX.page_bytes, with one row at least: a
-- reply larger than a SQL server takes from storage (8 MiB) would close its
-- connection, and the page's transaction reads the same rows again.
-- {OK, rows, the last row's key (the next `after`), done (1 or 0), bound}.
UIX.page_bytes = 1024 * 1024
function tarn_uix_backfill_page(sid, after, bound, limit)
    writable()
    yield_point('uix_backfill_page')
    local sp = box.space[sid]
    if sp == nil then return {'error', 1146, 'no such space ' .. tostring(sid)} end
    local pk, kd = sp.index[0], index_key_def(sid, 0)
    if bound == nil or bound == box.NULL then
        local last = pk:max()
        if last == nil then return {OK, {}, box.NULL, 1, box.NULL} end
        bound = kd:extract_key(last):totable()
    end
    local rows, from, it = {}, {}, 'GE'
    if after ~= nil and after ~= box.NULL then from, it = after, 'GT' end
    local done, bytes = 1, 0
    for _, t in pk:pairs(from, {iterator = it}) do
        if kd:compare_with_key(t, bound) > 0 then break end
        if #rows >= limit or (#rows > 0 and bytes + t:bsize() > UIX.page_bytes) then done = 0; break end
        rows[#rows + 1], bytes = t, bytes + t:bsize()
    end
    local last = #rows > 0 and kd:extract_key(rows[#rows]):totable() or after
    return {OK, rows, last == nil and box.NULL or last, done, bound}
end

function tarn_uix_fill(id, tuples, sid, ver, gen)
    writable()
    local ok, res = pcall(function()
        box.begin(RW)
        -- The owner/phase/catalog read belongs to the same transaction as
        -- the entries. A takeover or APPLY cannot leave a late fill behind.
        if not UIX.filling(sid, ver, gen) then
            box.rollback()
            return {'error', 1412, STALE_DEF_MSG}
        end
        local sp = box.space[id]
        if sp == nil then
            box.rollback()
            return {'error', 1146, 'no such space ' .. tostring(id)}
        end
        yield_point('uix_fill')
        for i, t in ipairs(tuples) do
            local wrote, err = pcall(sp.insert, sp, t)
            if not wrote then
                local dup = type(err) == 'cdata' and err.code == box.error.TUPLE_FOUND
                if not (dup and msgpack.encode(err.old_tuple) == msgpack.encode(t)) then
                    box.rollback()
                    if dup then return {'duplicate', i} end
                    error(err)
                end
            end
        end
        yield_point('uix_fill_written')
        if not UIX.filling(sid, ver, gen) then
            box.rollback()
            return {'error', 1412, STALE_DEF_MSG}
        end
        box.commit()
        return {OK}
    end)
    if box.is_in_txn() then box.rollback() end
    return ok and res or failure(res)
end

function tarn_alter_apply(name, a, gen)
    writable()
    local sp = alter_space(name, a)
    if sp == nil then return {'error', 1146, "Table '" .. name .. "' doesn't exist"} end
    if catalog_ver(sp.name) >= a.ver then
        if a.materialize == true then
            local r = UIX.mat_clean(sp, a, gen, false)
            if r[1] ~= OK then return r end
        end
        return {OK, 'applied'}
    end
    fence_fresh()
    if a.materialize == true then
        local bad
        gen, bad = UIX.mat_args(sp, a, gen)
        if bad then return bad end
        local r = UIX.mat_phase(sp, a, gen, 'applying')
        if r[1] ~= OK or r[2] ~= nil then return r end
    elseif (FENCE[sp.id] or 0) < a.ver then
        -- The fence PREPARE raised is gone (restart, new leader): again.
        -- (It refuses nothing the first PREPARE let through: the change is
        -- decided, see M.alter_refusal.)
        a.reprepare = true
        local r = tarn_alter_prepare(sp.name, a)
        a.reprepare = nil
        if r[1] ~= OK then return r end
    end
    -- (PREPARE built them; an index dropped since is built again here,
    -- behind the fence.)
    local bad = build_indexes(sp, a.builds)
    if bad then return bad end
    -- A build that Tarantool may not alter in place (M.alter_unsafe, issue
    -- #305) and that it would -- renamed from its temporary name, or by a
    -- format that lowers the min_field_count -- is dropped first and built
    -- again under its own name once the rest has changed, behind the fence.
    -- (It was built from the same rows, so it builds again.)
    local again, gone, built = {}, {}, {}
    for _, id in ipairs(a.drop or {}) do gone[id] = true end
    for _, b in ipairs(a.builds or {}) do
        local idx = sp.index[b[1]]
        built[b[1]] = true
        if idx ~= nil and idx.name ~= b[2] and M.alter_unsafe(sp, b[3], b[4]) then
            again[#again + 1], gone[b[1]] = b, true
        end
    end
    local shortens = false
    if a.format ~= nil and a.format ~= box.NULL then
        local parts = {}
        for i, idx in pairs(sp.index) do
            if type(i) == 'number' and not gone[i] then parts[#parts + 1] = idx.parts end
        end
        shortens = M.min_field_count(a.format, parts) ~= M.min_field_count(sp:format(), parts)
    end
    for _, b in ipairs(shortens and a.builds or {}) do
        if not gone[b[1]] and sp.index[b[1]] ~= nil and M.alter_unsafe(sp, b[3], b[4]) then
            again[#again + 1], gone[b[1]] = b, true
        end
    end
    if #again > 0 then
        -- From here until the catalog names the new definition, the table
        -- lacks a unique index that enforces one of its keys: its fence is
        -- stored, so that a restart or a new leader still refuses the
        -- writes made with the old definition (fence_rebuild). (The SQL
        -- servers read the new one only once the first shard has applied
        -- it, which it does after every other shard.)
        local r = UIX.record(sp.id)
        if r == nil or r.ver < a.ver then box.space._tarn_meta:replace{'fence:' .. sp.id, {ver = a.ver}} end
        for _, b in ipairs(again) do sp.index[b[1]]:drop() end
    end
    yield_point('alter_rebuild')
    for _, id in ipairs(a.drop or {}) do
        if sp.index[id] ~= nil then sp.index[id]:drop() end
    end
    for _, id in ipairs(a.uix_drop or {}) do
        if box.space[id] ~= nil then box.space[id]:drop() end
    end
    -- (PREPARE refused a change that alters one the table had, but a shard
    -- from before that check may have prepared it: the change is decided,
    -- and goes on.)
    local function unsafe_kept(idx, why)
        log.warn('tarn: APPLY of version %d of %s %s index %s in place, from which vinyl may lose rows '
                 .. '(issue #305): drop it and add it again', a.ver, sp.name, why, idx.name)
    end
    if a.format ~= nil and a.format ~= box.NULL then
        for i, idx in pairs(shortens and sp.index or {}) do
            if type(i) == 'number' and i ~= 0 and not built[i] and M.alter_unsafe(sp, idx.unique, idx.parts) then
                unsafe_kept(idx, 'alters, with the format,')
            end
        end
        sp:format(a.format)
    end
    for _, r in ipairs(a.renames or {}) do
        local idx = sp.index[r[1]]
        if idx ~= nil and idx.name ~= r[2] then
            if M.alter_unsafe(sp, idx.unique, idx.parts) then unsafe_kept(idx, 'renames') end
            idx:rename(r[2])
        end
    end
    bad = build_indexes(sp, again)
    if bad then return bad end
    for _, b in ipairs(a.builds or {}) do
        local idx = sp.index[b[1]]
        if idx ~= nil and idx.name ~= b[2] then idx:rename(b[2]) end
        PENDING_NAME[sp.id .. '/' .. b[1]] = nil
    end
    if a.rename ~= nil and a.rename ~= box.NULL and sp.name ~= a.rename then sp:rename(a.rename) end
    yield_point('alter_schema')
    box.begin(RW)
    if a.materialize == true then
        local lost = UIX.mat_owned(sp, a, gen, 'applying')
        if lost then box.rollback(); return lost end
    end
    -- Native RENAME may already have committed before a crash/retry. Its
    -- current name then is the target; the request still binds the old key.
    if name ~= sp.name then box.space._tarn_catalog:delete{name} end
    M.lazy.retire(a.lazy_drop)
    M.lazy.activate(a.def)
    box.space._tarn_catalog:replace{sp.name, a.def}
    box.space._tarn_meta:delete{'fence:' .. sp.id}
    box.commit()
    if (FENCE[sp.id] or 0) < a.ver then FENCE[sp.id] = a.ver end
    M.uix_building[sp.id] = a.def.building == true or nil
    BK.ns_fence(sp.id)
    invalidate_key_defs()
    M.stats.alters = M.stats.alters + 1
    if a.materialize == true then
        yield_point('alter_backfill_apply')
        local r = UIX.mat_clean(sp, a, gen, false)
        if r[1] ~= OK then return r end
    end
    return {OK}
end

function tarn_alter_abort(name, a, gen)
    writable()
    local sp = alter_space(name, a)
    if sp == nil then return {OK} end
    local cur = catalog_ver(sp.name)
    if cur >= a.ver then return {OK, 'applied'} end
    if a.materialize == true then
        local bad
        gen, bad = UIX.mat_args(sp, a, gen)
        if bad then return bad end
        local r = UIX.mat_phase(sp, a, gen, 'aborting')
        if r[1] ~= OK or r[2] ~= nil then return r end
        drop_built(sp, a.builds)
        for _, u in ipairs(a.uix or {}) do
            if box.space[u.id] ~= nil then box.space[u.id]:drop() end
        end
        r = UIX.mat_clean(sp, a, gen, true)
        if r[1] ~= OK then return r end
        r = UIX.mat_tx(function()
            local lost = UIX.mat_owned(sp, a, gen, 'aborting')
            if lost then return lost end
            if box.space._tarn_alter_undo.index[0]:count{sp.id, a.ver} ~= 0 then
                return {'error', 1412, 'ALTER undo cleanup is not complete'}
            end
            box.space._tarn_meta:replace{'fence:' .. sp.id,
                {ver = a.ver, gen = gen, phase = 'aborted', materialize = true, aborted = true}}
            return nil
        end)
        if r[1] ~= OK then return r end
        M.stale_fences()
        fence_fresh()
        return {OK}
    end
    drop_built(sp, a.builds)
    for _, u in ipairs(a.uix or {}) do
        if box.space[u.id] ~= nil then box.space[u.id]:drop() end
    end
    -- The stored fence: a tombstone for this change (a late PREPARE of it,
    -- from a run of the job that lost it, may not fence the table again;
    -- the next ALTER TABLE of the table replaces it, or APPLY deletes it),
    -- unless a later change has begun since (a record of a later version
    -- stays as it is).
    local r = UIX.record(sp.id)
    local later = r ~= nil and r.ver > a.ver
    if not later and ((a.uix ~= nil and a.uix ~= box.NULL and #a.uix > 0) or a.building == true) then
        box.space._tarn_meta:replace{'fence:' .. sp.id, {ver = a.ver, aborted = true}}
    elseif not later and r ~= nil and not r.aborted then
        box.space._tarn_meta:delete{'fence:' .. sp.id}
    end
    fence_fresh()
    if later and not r.aborted then
        FENCE[sp.id] = r.ver
    else
        FENCE[sp.id] = cur > 0 and cur or nil
    end
    M.uix_building[sp.id] = UIX.catalog_building(sp.name)
        or (later and not r.aborted and r.building == true) or nil
    BK.ns_fence(sp.id)
    return {OK}
end

-- Native index/format DDL may yield before an index becomes visible in
-- box.space. Serialize the whole ALTER RPC, not just its final phase check:
-- ABORT cannot miss an in-flight build, and an older finisher cannot resume
-- after a later ALTER reused an index ID. The lock is process-local: a
-- restart also kills all the native DDL fibers it protects. Cache/election
-- refreshes must NOT reset it. APPLY -> PREPARE is reentrant on one fiber.
UIX.alter_locks, UIX.alter_cond = {}, fiber.cond()
function UIX.alter_admit(fn, op, name, a, gen, sid)
    writable()
    local current = alter_space(name, a)
    if current == nil or current.id ~= sid or (a.id ~= nil and a.id ~= box.NULL and a.id ~= current.id)
       or (type(a.def) == 'table' and a.def.id ~= nil
       and a.def.id ~= box.NULL and a.def.id ~= current.id) then return {'error', 1412, STALE_DEF_MSG} end
    -- Admission is checked AFTER acquiring the lock. In particular, a
    -- delayed ordinary BUILD must not touch a newer job's reused IDs.
    if catalog_ver(current.name) < a.ver then
        local r = UIX.record(sid)
        if r ~= nil and (r.ver > a.ver or (r.ver == a.ver and
           ((gen ~= nil and gen ~= box.NULL and (r.gen or 0) > gen)
            or ((r.aborted or r.phase == 'aborting') and op ~= 'abort')
            or (r.phase == 'applying' and op ~= 'apply')
            or (r.materialize and a.materialize ~= true)))) then
            return {'error', 1412, STALE_DEF_MSG}
        end
    end
    local lazy = M.lazy.ddl_guard(op, name, a)
    if lazy then return lazy end
    if op == 'prepare' then M.lazy.prepare(a.def, gen) end
    local result = fn(name, a, gen)
    if op == 'abort' and result[1] == OK and result[2] ~= 'applied' then M.lazy.abort(a.def) end
    return result
end
function UIX.serial_sid(sid, timeout, body, ...)
    local me = fiber.self()
    local deadline = clock.monotonic() + timeout
    while UIX.alter_locks[sid] ~= nil and UIX.alter_locks[sid].owner ~= me do
        local left = deadline - clock.monotonic()
        if left <= 0 then return {'timeout', 1205, LOCK_TIMEOUT_MSG} end
        UIX.alter_cond:wait(math.min(left, 0.05))
    end
    local lock = UIX.alter_locks[sid]
    if lock == nil then
        lock = {owner = me, depth = 0}
        UIX.alter_locks[sid] = lock
    end
    lock.depth = lock.depth + 1
    -- A named protected body avoids allocating a closure after acquisition.
    local ok, res = pcall(body, ...)
    local rollback_ok, rollback_error = true, nil
    if box.is_in_txn() then rollback_ok, rollback_error = pcall(box.rollback) end
    -- No result-table allocation between the protected call and release:
    -- even an allocation/native error must not leak the per-space mutex.
    lock.depth = lock.depth - 1
    if lock.depth == 0 then UIX.alter_locks[sid] = nil; UIX.alter_cond:broadcast() end
    if not rollback_ok then error(rollback_error) end
    if not ok then error(res) end
    return res
end
function UIX.alter_serial(fn, op, name, a, gen)
    local sp = alter_space(name, a)
    if sp == nil then return fn(name, a, gen) end
    return UIX.serial_sid(sp.id, a.timeout or 50, UIX.alter_admit, fn, op, name, a, gen, sp.id)
end
UIX.alter_build, UIX.alter_prepare = tarn_alter_build, tarn_alter_prepare
UIX.alter_apply, UIX.alter_abort = tarn_alter_apply, tarn_alter_abort
-- (opts.slice: how long a copy's BUILD or PREPARE copies before it returns
-- {'ok', 'more'}, to be sent again, lua/tarn_engine.lua E.build.)
function tarn_alter_build(name, a, gen, opts)
    if type(a.engine_change) == 'table' then return M.engine.run('build', name, a, gen, opts) end
    return UIX.alter_serial(UIX.alter_build, 'build', name, a, gen)
end
function tarn_alter_prepare(name, a, gen, opts)
    if type(a.engine_change) == 'table' then return M.engine.run('prepare', name, a, gen, opts) end
    return UIX.alter_serial(UIX.alter_prepare, 'prepare', name, a, gen)
end
function tarn_alter_apply(name, a, gen)
    if type(a.engine_change) == 'table' then return M.engine.run('apply', name, a, gen) end
    return UIX.alter_serial(UIX.alter_apply, 'apply', name, a, gen)
end
function tarn_alter_abort(name, a, gen)
    if type(a.engine_change) == 'table' then return M.engine.run('abort', name, a, gen) end
    return UIX.alter_serial(UIX.alter_abort, 'abort', name, a, gen)
end

-------------------------------------------------------------------------------
-- CREATE TABLE, DROP TABLE and TRUNCATE (issue #30)
-------------------------------------------------------------------------------
-- Each runs as a job (see "Jobs" below) in steps on every shard, as ALTER
-- TABLE does, so that it takes effect on every shard or on none:
--   CREATE    PREPARE creates the space and its indexes, which no catalog
--             names yet (the SQL servers read the first shard's); APPLY
--             names it in _tarn_catalog; ABORT drops it.
--   DROP,     PREPARE raises the table's fence (writes made with its current
--   TRUNCATE  definition get 1412) and holds the table (DDL_HELD: reads that
--             check W locks wait, and validation of transactions that read
--             it fails), then waits for the local commits in flight and for
--             the prepared transactions holding locks on it (drain). APPLY
--             drops or truncates it, dooms the open streams that may have
--             read it before (DDL_TXN) and releases it; TRUNCATE also stores
--             the table's definition under a new version, so that writes
--             encoded before it stay refused. ABORT lowers the fence and
--             releases the table.
-- A TRUNCATE or DROP thus acts like a cross-shard transaction that writes
-- every row of the table: no transaction sees it applied on one shard and
-- not yet on another. Every step can be repeated.

-- a = {def = the catalog entry, as tarn_create_table takes it}
function tarn_create_prepare(name, a, gen)
    writable()
    local sp = box.space[name]
    if sp ~= nil and sp.id ~= a.def.id then
        return {'error', 1050, "Table '" .. name .. "' already exists"}
    end
    create_space(a.def)   -- (again: whatever an earlier attempt left out)
    M.lazy.prepare(a.def, gen)
    return {OK}
end

function tarn_create_apply(name, a)
    writable()
    local lazy = M.lazy.ddl_guard('create_apply', name, a)
    if lazy then return lazy end
    yield_point('ddl_apply')   -- tests: a shard that fails while it applies
    local sp = box.space[name]
    if sp ~= nil and sp.id ~= a.def.id then
        return {'error', 1050, "Table '" .. name .. "' already exists"}
    end
    create_space(a.def)   -- (if anything is missing)
    if box.space._tarn_catalog:get{name} == nil then
        box.begin(RW)
        M.lazy.activate(a.def)
        box.space._tarn_catalog:replace{name, a.def}
        box.commit()
        invalidate_key_defs()
        M.stats.creates = M.stats.creates + 1
    end
    return {OK}
end

function tarn_create_abort(name, a)
    writable()
    local lazy = M.lazy.ddl_guard('abort', name, a)
    if lazy then return lazy end
    local sp = box.space[name]
    if sp == nil or sp.id ~= a.def.id then return {OK} end
    if box.space._tarn_catalog:get{name} ~= nil then return {OK, 'applied'} end
    M.lazy.abort(a.def)
    UIX.drop(sp.id)
    sp:drop()
    return {OK}
end

local function hold_key(sid) return 'hold:' .. sid end
local NO_TABLE = "Table '%s' doesn't exist"

-- The table a DROP or TRUNCATE (op) with arguments a = {ver, timeout, id[,
-- def]} acts on, or nil when it is gone or (TRUNCATE) already applied.
local function clear_target(op, name, a)
    local sp = box.space[name]
    if sp == nil or sp.id ~= a.id then return nil end
    if op == 'TRUNCATE' and catalog_ver(name) >= a.ver then return nil end
    return sp
end

local function clear_prepare(op, name, a, gen)
    writable()
    local lazy = M.lazy.ddl_guard(op == 'DROP' and 'drop' or 'truncate', name, a)
    if lazy then return lazy end
    if op == 'TRUNCATE' then M.lazy.prepare(a.def, gen) end
    local sp = clear_target(op, name, a)
    if sp == nil then
        if op == 'TRUNCATE' and box.space[name] == nil then return {'error', 1146, string.format(NO_TABLE, name)} end
        return {OK, 'applied'}
    end
    local sid, label = sp.id, string.format('(%s TABLE %s)', op, name)
    -- Stored first, so that the fence and the hold survive a restart or a
    -- leader change (fence_rebuild).
    box.space._tarn_meta:replace{hold_key(sid), {op = op, ver = a.ver, label = label}}
    fence_fresh()
    if (FENCE[sid] or 0) < a.ver then FENCE[sid] = a.ver; BK.ns_fence(sid) end
    ddl_hold(sid, label)
    if not drain(sid, clock.monotonic() + (a.timeout or 50)) then
        box.space._tarn_meta:delete{hold_key(sid)}
        local cur = catalog_ver(name)
        FENCE[sid] = cur > 0 and cur or nil
        BK.ns_fence(sid)
        ddl_release(sid)
        M.stats.lock_timeouts = M.stats.lock_timeouts + 1
        return {'timeout', 1205, LOCK_TIMEOUT_MSG}
    end
    return {OK}
end

local function clear_apply(op, name, a)
    writable()
    local lazy = M.lazy.ddl_guard(op == 'DROP' and 'drop' or 'truncate_apply', name, a)
    if lazy then return lazy end
    yield_point('ddl_apply')   -- tests: a shard that fails while it applies
    local sp = box.space[name]
    if sp ~= nil and sp.id ~= a.id then sp = nil end
    if sp == nil then
        M.lazy.retire(a.lazy_drop)
        if op == 'TRUNCATE' then return {'error', 1146, string.format(NO_TABLE, name)} end
        -- Dropped by an earlier APPLY: finish what it may have left.
        UIX.drop(a.id)
        M.lazy.clear_versions(a.id)
        doom_readers(a.id)   -- (it may have failed before)
        box.begin(RW)
        box.space._tarn_lazy_capture:delete{a.id}
        local c = box.space._tarn_catalog:get{name}
        if c ~= nil and c.def.id == a.id then box.space._tarn_catalog:delete{name} end
        box.space._tarn_meta:delete{hold_key(a.id)}
        box.commit()
        ddl_release(a.id)
        return {OK, 'applied'}
    end
    if op == 'TRUNCATE' and catalog_ver(name) >= a.ver then return {OK, 'applied'} end
    local sid = sp.id
    fence_fresh()
    if (FENCE[sid] or 0) < a.ver or DDL_HELD[sid] == nil then
        -- Fence or hold gone (a PREPARE that timed out, a lost one): again.
        local r = clear_prepare(op, name, a)
        if r[1] ~= OK or r[2] == 'applied' then return r end
    end
    if op == 'DROP' then
        M.lazy.retire(a.lazy_drop)
        UIX.drop(sid)
        sp:drop()
        -- Until the table is released below, the hold fails the validation
        -- of its readers; from now on, the streams that began before are
        -- doomed too (before the catalog's commit, which may fail: APPLY
        -- runs again).
        doom_readers(sid)
        yield_point('lazy_clear_schema')
        M.lazy.clear_versions(sid)
        box.begin(RW)
        box.space._tarn_lazy_capture:delete{sid}
        box.space._tarn_catalog:delete{name}
        box.space._tarn_meta:delete{hold_key(sid)}
        box.commit()
        FENCE[sid] = nil
        BK.ns_fence(sid)
        M.stats.drops = M.stats.drops + 1
    else
        for _, u in ipairs(UIX.spaces(sid)) do u:truncate() end
        sp:truncate()
        doom_readers(sid)
        yield_point('lazy_clear_schema')
        M.lazy.clear_versions(sid)
        box.begin(RW)
        M.lazy.retire(a.lazy_drop)
        M.lazy.activate(a.def)
        box.space._tarn_catalog:replace{name, a.def}
        box.space._tarn_meta:delete{hold_key(sid)}
        box.commit()
        FENCE[sid] = a.ver
        BK.ns_fence(sid)
        M.stats.truncates = M.stats.truncates + 1
    end
    invalidate_key_defs()
    ddl_release(sid)
    return {OK}
end

local function clear_abort(op, name, a)
    writable()
    local lazy = M.lazy.ddl_guard(op == 'DROP' and 'drop' or 'abort', name, a)
    if lazy then return lazy end
    local sp = box.space[name]
    if sp ~= nil and sp.id == a.id and op == 'TRUNCATE' and catalog_ver(name) >= a.ver then
        return {OK, 'applied'}
    end
    if op == 'TRUNCATE' then M.lazy.abort(a.def) end
    box.space._tarn_meta:delete{hold_key(a.id)}
    if sp ~= nil and sp.id == a.id then
        fence_fresh()
        local cur = catalog_ver(name)
        FENCE[sp.id] = cur > 0 and cur or nil
        BK.ns_fence(sp.id)
    end
    ddl_release(a.id)
    return {OK}
end

-- Clear uses native DDL too. Keep retries/finishers and source bootstrap
-- under the same reentrant lock as ALTER until metadata publication/release.
UIX.drop_prepare = function(name, a, gen) return clear_prepare('DROP', name, a, gen) end
UIX.drop_apply = function(name, a) return clear_apply('DROP', name, a) end
UIX.drop_abort = function(name, a) return clear_abort('DROP', name, a) end
UIX.truncate_prepare = function(name, a, gen) return clear_prepare('TRUNCATE', name, a, gen) end
UIX.truncate_apply = function(name, a) return clear_apply('TRUNCATE', name, a) end
UIX.truncate_abort = function(name, a) return clear_abort('TRUNCATE', name, a) end
function tarn_drop_prepare(name, a, gen) return UIX.alter_serial(UIX.drop_prepare, 'drop', name, a, gen) end
function tarn_drop_apply(name, a, gen) return UIX.alter_serial(UIX.drop_apply, 'drop', name, a, gen) end
function tarn_drop_abort(name, a, gen) return UIX.alter_serial(UIX.drop_abort, 'drop', name, a, gen) end
function tarn_truncate_prepare(name, a, gen)
    return UIX.alter_serial(UIX.truncate_prepare, 'truncate', name, a, gen)
end
function tarn_truncate_apply(name, a, gen)
    return UIX.alter_serial(UIX.truncate_apply, 'truncate_apply', name, a, gen)
end
function tarn_truncate_abort(name, a, gen)
    return UIX.alter_serial(UIX.truncate_abort, 'truncate', name, a, gen)
end

-------------------------------------------------------------------------------
-- Jobs (on the first shard)
-------------------------------------------------------------------------------
-- A job is a CREATE, DROP, TRUNCATE or ALTER TABLE in progress, or a bucket
-- move. It has one record per name it touches ('job:<name>' in _tarn_meta:
-- a table name, two for an ALTER TABLE that renames; 'bucket:<n>' for a
-- move), so that statements on other tables do not wait for it -- an ALTER
-- TABLE may build an index for hours. Moves and schema changes wait for
-- each other. Its phase is 'prepare' until every shard has prepared (a
-- move: until its last copy), then 'apply' ('flip': the move sends the
-- bucket), or 'abort' if one could not ('run': an ALTER TABLE begun by a
-- SQL server from before phases). A SQL server that finds a job abandoned
-- finishes it: back before 'apply' (or 'flip'), forward after.
--   job = {owner, kind, space, names, ver, a, phase}
local JOB = 'job:'
local JOB_COND = fiber.cond()
-- Schema changes and changes of the cluster's shards that wait for bucket
-- moves to end, by owner: when they last found a move in their way
-- (BK.want). New moves wait for them (tarn_job_begin), or a stream of moves
-- -- a rebalance, a drain -- could keep them waiting for ever. They wait in
-- calls of at most a few seconds, one after the other: an entry not
-- refreshed for BK.WANT_FRESH seconds is forgotten.
BK.want = {}
BK.WANT_FRESH = 1.0

-- The owner of a job other than `owner`'s that waits for moves (see
-- BK.want), or nil.
function BK.wanted(owner)
    local now = clock.monotonic()
    for o, t in pairs(BK.want) do
        if now - t >= BK.WANT_FRESH then
            BK.want[o] = nil
        elseif o ~= owner then
            return o
        end
    end
    return nil
end

local function job_value(key)
    local t = box.space._tarn_meta:get{key}
    return t and t.value or nil
end

-- The record keys of the job that `owner` runs.
local function job_keys(owner)
    local out = {}
    for _, t in box.space._tarn_meta:pairs({JOB}, {iterator = 'GE'}) do
        if t.key:sub(1, #JOB) ~= JOB then break end
        if t.value.owner == owner then out[#out + 1] = t.key end
    end
    return out
end

-- Update (ops) or delete (ops == nil) every record of the job that `owner`
-- runs, in one transaction that reads them too: of two SQL servers taking
-- over the same abandoned job, one finds it gone or fails on the conflict.
-- Field updates, so that the owner's keep-alive and its phase change do not
-- undo each other.
local function job_change(owner, ops, phase)
    local ok, res = pcall(function()
        box.begin(RW)
        local keys = job_keys(owner)
        for _, k in ipairs(keys) do
            -- (An engine change's decision, once the job made it, stands:
            -- the shards publish or abort the copy by it. E.job_decision.)
            local v = phase and job_value(k)
            local decided = v and M.engine.job_decision(v, v.phase)
            if decided ~= nil and M.engine.job_decision(v, phase) ~= decided then
                error(box.error.new{code = 1412, reason = 'Engine job decision is immutable'})
            end
            if ops == nil then box.space._tarn_meta:delete{k} else box.space._tarn_meta:update(k, ops) end
        end
        box.commit()
        return #keys
    end)
    if box.is_in_txn() then box.rollback() end
    if not ok then return {'conflict', 1213, tostring(res)} end
    if res == 0 then return {'gone'} end
    return {OK}
end

-- Begin a job, waiting up to `wait` seconds while another holds one of its
-- names: {'ok', mver}, or {'busy', owner, age} of the job in the way. mver:
-- this shard's membership version (see "Membership"); a job acts on every
-- shard, and its server reads a newer membership first.
function tarn_job_begin(job, wait)
    writable()
    BK.fresh()
    local deadline = clock.monotonic() + (tonumber(wait) or 0)
    while true do
        local busy
        -- Read-committed: a job that another call inserted and that still
        -- waits for its WAL write is invisible to a read-confirmed read, and
        -- the insert below would then fail on the key instead of finding it.
        local ok = pcall(function()
            box.begin({txn_isolation = 'read-committed'})
            for _, n in ipairs(job.names) do
                busy = job_value(JOB .. n)
                if busy ~= nil then break end
            end
            -- Bucket moves and schema changes wait for each other: a move
            -- copies the rows of every table, and a schema change of a
            -- table acts on its rows on every shard. A change of the
            -- cluster's shards (kind 'members') waits for every other job,
            -- and every job for it: it copies every table to a shard that
            -- joins, and moves wait until every shard knows it.
            if busy == nil then
                for _, t in box.space._tarn_meta:pairs({JOB}, {iterator = 'GE'}) do
                    if t.key:sub(1, #JOB) ~= JOB then break end
                    local k = t.value.kind
                    if t.value.owner ~= job.owner and
                       ((k == 'move') ~= (job.kind == 'move') or k == 'members' or job.kind == 'members') then
                        busy = t.value
                        break
                    end
                end
            end
            -- And a move waits while one of them waits for moves.
            if busy == nil and job.kind == 'move' and BK.wanted(job.owner) ~= nil then
                busy = {owner = '', ts = clock.realtime()}
            end
            if busy == nil then
                local v = {owner = job.owner, ts = clock.realtime(), kind = job.kind, space = job.space,
                           names = job.names, ver = job.ver, a = job.a, phase = job.phase or 'prepare', gen = 1}
                for _, n in ipairs(job.names) do box.space._tarn_meta:insert{JOB .. n, v} end
            end
            box.commit()
        end)
        if box.is_in_txn() then box.rollback() end
        if ok and busy == nil then
            BK.want[job.owner] = nil
            return {OK, BK.mver}
        end
        if job.kind ~= 'move' and busy ~= nil then
            BK.want[job.owner] = busy.kind == 'move' and clock.monotonic() or nil
        end
        -- (A repeated call whose first one began the job: see Cluster::call.)
        if busy ~= nil and busy.owner == job.owner then return {OK, BK.mver} end
        local left = deadline - clock.monotonic()
        if left <= 0 then
            if busy == nil then return {'busy', '', 0} end   -- (one began at the same moment)
            return {'busy', busy.owner, clock.realtime() - busy.ts}
        end
        JOB_COND:wait(math.min(left, 0.25))
    end
end

-- Change the phase of the job (and keep it alive).
function tarn_job_phase(owner, phase)
    writable()
    return job_change(owner, {{'=', '[2].phase', phase}, {'=', '[2].ts', clock.realtime()}}, phase)
end
-- The job's arguments (a bucket move learns them once it holds its bucket).
function tarn_job_args(owner, a)
    writable()
    return job_change(owner, {{'=', '[2].a', a}, {'=', '[2].ts', clock.realtime()}})
end

-- Keep the job alive (owner), or take over an abandoned one (owner, from):
-- then {'ok', generation}. Each takeover counts one more generation of the
-- job, which its steps carry, so that the shards can tell a later run of the
-- job from an earlier one (see UIX.filling).
function tarn_job_touch(owner, from)
    writable()
    if from ~= nil and from ~= box.NULL then
        local keys = job_keys(from)
        local cur = keys[1] and job_value(keys[1])
        local gen = ((cur and cur.gen) or 1) + 1
        local r = job_change(from, {{'=', '[2].owner', owner}, {'=', '[2].ts', clock.realtime()},
                                    {'=', '[2].gen', gen}})
        if r[1] == OK then return {OK, gen} end
        -- (A repeated call whose first one took it over.)
        local mine = job_keys(owner)
        if r[1] == 'gone' and #mine > 0 then return {OK, job_value(mine[1]).gen or 1} end
        return r
    end
    return job_change(owner, {{'=', '[2].ts', clock.realtime()}})
end

function tarn_job_end(owner)
    writable()
    local r = job_change(owner, nil)
    JOB_COND:broadcast()
    if r[1] == 'gone' then return {OK} end
    return r
end

-- The jobs in progress: {{owner, age, kind, space, phase, ver, a, names}, ...}
function tarn_jobs()
    M.fresh.barrier()
    local out, seen = {}, {}
    for _, t in box.space._tarn_meta:pairs({JOB}, {iterator = 'GE'}) do
        if t.key:sub(1, #JOB) ~= JOB then break end
        local v = t.value
        if not seen[v.owner] then
            seen[v.owner] = true
            out[#out + 1] = {v.owner, clock.realtime() - v.ts, v.kind, v.space, v.phase, v.ver, v.a, v.names}
        end
    end
    return out
end

-- For SQL servers from before per-table jobs, which run ALTER TABLE only
-- this way: job = {owner, space, ver, a}.
function tarn_ddl_begin(job)
    return tarn_job_begin({owner = job[1], kind = 'alter', space = job[2], names = {job[2]},
                           ver = job[3], a = job[4], phase = 'run'}, 0)
end
function tarn_ddl_touch(owner, from) return tarn_job_touch(owner, from) end
function tarn_ddl_end(owner) return tarn_job_end(owner) end
-- {OK, owner, age, space, ver, a} of an ALTER TABLE in progress, or {OK}.
function tarn_ddl_job()
    for _, j in ipairs(tarn_jobs()) do
        if j[3] == 'alter' then return {OK, j[1], j[2], j[4], j[6], j[7]} end
    end
    return {OK}
end

-- A job record from before per-table jobs ('ddl:job'), made one.
local function migrate_legacy_job()
    local old = box.space._tarn_meta:get{'ddl:job'}
    if old == nil then return end
    local v = old.value
    box.begin(RW)
    if box.space._tarn_meta:get{JOB .. v.space} == nil then
        box.space._tarn_meta:insert{JOB .. v.space, {owner = v.owner, ts = v.ts, kind = 'alter', space = v.space,
                                                     names = {v.space}, ver = v.ver, a = v.a, phase = 'run'}}
    end
    box.space._tarn_meta:delete{'ddl:job'}
    box.commit()
end

function tarn_truncate(name)
    local lazy = M.lazy.ddl_guard('legacy', name, {})
    if lazy then return lazy end
    if box.space[name] ~= nil then
        for _, u in ipairs(UIX.spaces(box.space[name].id)) do u:truncate() end
        box.space[name]:truncate()
    end
    return {OK}
end

function BK.catalog_snapshot()
    M.fresh.barrier()
    box.begin{txn_isolation = 'read-confirmed'}
    local ok, out = pcall(function()
        local rows = {}
        for _, t in box.space._tarn_catalog:pairs() do
            -- Native RENAME and catalog publication are separate durable
            -- steps. The confirmed definition binds the physical ID even
            -- while its canonical name temporarily names neither space,
            -- or already names the replacement with a newer definition.
            local sid = t.def.id
            local s = sid ~= nil and sid ~= box.NULL and box.space[sid] or nil
            if sid == nil or sid == box.NULL then
                s = box.space[t.name] -- legacy entries without an explicit ID
                sid = s and s.id or 0
            end
            if s ~= nil then M.fresh.space(s) end
            local bix = s and s.index.bucket_id and s.index.bucket_id.id or box.NULL
            rows[#rows + 1] = {t.name, sid, t.def.json or '', bix}
        end
        return rows
    end)
    if box.is_in_txn() then box.rollback() end
    if not ok then error(out) end
    return out
end
function tarn_catalog()
    if not box.is_in_txn() then return BK.catalog_snapshot() end
    -- Administrative callers in a stream do not lend its old/unconfirmed
    -- read view to a schema lookup, or lose its existing read trackers.
    local f = fiber.new(BK.catalog_snapshot)
    f:set_joinable(true)
    local ok, result = f:join()
    if not ok then error(result) end
    return result
end

-- Allocate `n` consecutive values of counter `name` (AUTO_INCREMENT batches).
function tarn_counter_alloc(name, n)
    box.begin(RW)
    name = M.engine.counter_name(name)
    local r = box.space._tarn_meta:get{'ctr:' .. name}
    local start = (r and r.value or 0) + 1
    box.space._tarn_meta:replace{'ctr:' .. name, start + n - 1}
    box.commit()
    return start
end

-- Make sure a counter is at least `v` (explicit ids inserted by clients).
function tarn_counter_bump(name, v)
    box.begin(RW)
    name = M.engine.counter_name(name)
    local r = box.space._tarn_meta:get{'ctr:' .. name}
    if r == nil or r.value < v then box.space._tarn_meta:replace{'ctr:' .. name, v} end
    box.commit()
    return true
end

function tarn_db_create(name)
    box.space._tarn_meta:replace{'db:' .. name, true}
    return {OK}
end

function tarn_db_drop(name)
    box.space._tarn_meta:delete{'db:' .. name}
    return {OK}
end

function tarn_db_list()
    M.fresh.barrier()
    local out = {}
    for _, t in box.space._tarn_meta:pairs({'db:'}, {iterator = 'GE'}) do
        if t.key:sub(1, 3) ~= 'db:' then break end
        out[#out + 1] = t.key:sub(4)
    end
    return out
end

function tarn_catalog_version()
    M.fresh.barrier()
    local r = box.space._tarn_meta:get{'ctr:catalog_version'}
    return r and r.value or 0
end

-------------------------------------------------------------------------------
-- Bucket moves (issue #24; see "Buckets")
-------------------------------------------------------------------------------
-- One SQL server moves bucket b from shard S to shard R as a job (kind
-- 'move', see "Jobs"), in steps that may each be repeated:
--   R  tarn_bucket_recv_begin  receiving: the rows are kept aside (_tarn_recv)
--   S  tarn_bucket_send_begin  sending: the writes to its rows are noted
--                              from now on, once the commits in flight end
--      copy                    tarn_bucket_rows on S, tarn_bucket_recv_rows
--                              on R, a page at a time, while S serves it
--   R  tarn_bucket_hold        held
--   S  tarn_bucket_fence       fenced (writes, row locks and PREPAREs that
--                              read or write it refused; the row locks on
--                              its rows broken), then drained: no local
--                              commit in flight, no prepared transaction's
--                              lock on its rows
--      last copy               tarn_bucket_delta on S: the rows written
--                              since the copy began ('lost' after a leader
--                              change: then all of them again)
--   S  tarn_bucket_send        the rows deleted: sent (the job's phase is
--                              'flip' first: from here on only forward)
--   R  tarn_bucket_recv        the rows inserted: active
-- A move given up before the send releases both sides (tarn_bucket_send_abort,
-- tarn_bucket_recv_abort). (TarnCommit: MoveFence, MoveDrained,
-- MoveSendFlip, MoveRecvFlip, MoveAbort.)

-- The data spaces (with a bucket_id index): the tables, their global
-- indexes and lazy metadata, in space id order. Only the no-map legacy
-- table report excludes lazy spaces; moves include them by default.
function BK.spaces(include_lazy)
    local ids = {}
    for _, t in box.space._tarn_catalog:pairs() do
        local sp = box.space[t.name]
        if sp ~= nil and sp.index.bucket_id ~= nil then
            ids[#ids + 1] = sp.id
            for _, u in ipairs(UIX.spaces(sp.id)) do
                if u.index.bucket_id ~= nil then ids[#ids + 1] = u.id end
            end
        end
    end
    if include_lazy ~= false then
        for _, id in ipairs(M.lazy.spaces()) do ids[#ids + 1] = id end
    end
    if #ids > 4096 then error(box.error.new{code=1041,reason='Movement space inventory exceeds 4096'}) end
    table.sort(ids)
    return ids
end

-- Write the state of bucket b (nil: forget it) in the current transaction,
-- and with bump the epoch; then, once committed, BK.applied(b, ...) makes
-- it the state in memory.
function BK.store(b, state, peer, move, bump)
    if state == nil then
        box.space._tarn_buckets:delete{b}
    else
        box.space._tarn_buckets:replace{b, state, peer or box.NULL, move or box.NULL}
    end
    if bump then
        local m = box.space._tarn_meta:get{'buckets'}
        box.space._tarn_meta:replace{'buckets', {count = m.value.count, epoch = m.value.epoch + 1}}
        return m.value.epoch + 1
    end
    return nil
end

function BK.applied(b, state, peer, move, epoch)
    local old = BK.state[b]
    if old ~= state and (BK.is_partial(old) or BK.is_partial(state)) then
        BK.physical_gen = BK.physical_gen + 1
    end
    if BK.is_held(old) and not BK.is_held(state) then
        BK.staged[b] = nil; BK.held = BK.held - 1
    elseif BK.is_held(state) and not BK.is_held(old) then
        BK.staged[b] = true; BK.held = BK.held + 1
    end
    if BK.is_partial(old) then BK.partial = BK.partial - 1 end
    if BK.is_partial(state) then BK.partial = BK.partial + 1 end
    BK.state[b], BK.peer[b], BK.move[b] = state, peer, move
    if epoch ~= nil then BK.epoch = epoch end
    BK.ns_serve(b)
    if state ~= 'sending' and state ~= 'fenced' and BK.track[b] ~= nil then
        BK.track[b] = nil
        BK.track_n = BK.track_n - 1
    end
    BK.ver = BK.ver + 1
end

-- Run fn(...) while no other step changes the state of a bucket here:
-- the steps that store a state run one at a time, and check the state
-- they expect under the latch (each bumps or reads the epoch, and the steps
-- of two moves, or of a move and its takeover, must not interleave).
BK.busy, BK.cond = nil, fiber.cond()
function BK.locked(fn, ...)
    local me = fiber.id()
    if BK.busy == me then return fn(...) end   -- (re-entered)
    while BK.busy ~= nil do BK.cond:wait() end
    BK.busy = me
    local ok, r = pcall(fn, ...)
    BK.busy = nil
    BK.cond:broadcast()
    if not ok then error(r) end
    return r
end

-- Store a state in a transaction of its own (under the latch).
function BK.set(b, state, peer, move, bump)
    BK.locked(function()
        box.begin(RW)
        local ok, r = pcall(BK.store, b, state, peer, move, bump)
        if not ok then
            box.rollback()
            error(r)
        end
        BK.commit()
        BK.applied(b, state, peer, move, r)
    end)
end

-- box.commit() of a step that stores a bucket state. If it fails, a
-- rebuild meanwhile may have read the state it stored (BK.rebuild reads the
-- commits in progress too): the state in memory is read again.
function BK.commit()
    local ok, err = pcall(box.commit)
    if not ok then
        if box.is_in_txn() then box.rollback() end
        BK.stale = true
        BK.ns_sync()
        error(err)
    end
end

-- One physical batch per modern RPC. Legacy private callers may run the
-- repeatable batches to completion; every transaction remains bounded.
function BK.move_loop(fn, once)
    repeat
        writable(); BK.fresh()
        local ok, r = pcall(function() return BK.locked(fn) end)
        if not ok then
            if box.is_in_txn() then box.rollback() end
            BK.stale = true; BK.ns_sync(); reraise_readonly(r)
            return failure(r)
        end
        if r[1] ~= 'more' or once then return r end
        fiber.yield()
    until false
end

-- Bucket b is not in the state a step expects (for move `move`).
function BK.unexpected(b, step)
    return {'error', 0, string.format('%s: bucket %d is %s on shard %d (move %s)', step, b,
                                      tostring(BK.state[b] or 'not here'), M.cfg.shard_id, tostring(BK.move[b]))}
end

-- Break the row locks on the rows of bucket b, and fail the requests that
-- wait for one: their transactions can no longer commit (TarnCommit:
-- MoveFence).
function BK.break_plocks(b)
    local victims = {}
    for txid, p in pairs(PTX) do
        local hit = p.waiting ~= nil and p.waiting.entry.bucket == b
        if not hit then
            for _, k in pairs(p.keys) do
                local e = pl_entry(k[1], k[2], k[3], false)
                if e ~= nil and e.bucket == b then
                    hit = true
                    break
                end
            end
        end
        if hit then victims[#victims + 1] = txid end
    end
    -- Their waiting requests fail first: the locks one of them releases
    -- must not be granted to another.
    for _, txid in ipairs(victims) do
        PL_BROKEN[txid] = clock.monotonic() + M.cfg.max_txn_age + M.cfg.clock_skew
        local q = PTX[txid].waiting
        if q ~= nil and not q.granted and q.failed == nil then
            q.failed = 'released'
            q.cond:signal()
        end
    end
    for _, txid in ipairs(victims) do pl_release_all(txid) end
    M.stats.move_broken_locks = M.stats.move_broken_locks + #victims
end

-- The map of a new cluster, made by the first SQL server: this shard's
-- buckets, as ranges {{lo, hi}, ...}, out of `count`. {'ok'}, or
-- {'exists', count} when the shard has a map (which stays as it is) -- also
-- when another server made it at the same moment, perhaps with another
-- count: the server then makes the other shards' maps with that one.
function BK.map_count()
    -- (read-committed: also a map whose WAL write is in progress)
    box.begin(RW)
    local m = box.space._tarn_meta:get{'buckets'}
    box.commit()
    return m and m.value.count
end

function tarn_bucket_init(count, ranges)
    writable()
    local ok, res = pcall(function()
        box.begin(RW)
        local m = box.space._tarn_meta:get{'buckets'}
        if m ~= nil then
            box.rollback()
            return {'exists', m.value.count}
        end
        for _, r in ipairs(ranges) do
            for b = r[1], r[2] do box.space._tarn_buckets:replace{b, 'active', box.NULL, box.NULL} end
        end
        -- (insert: of two servers making the map at once, one fails here or
        -- in its commit, and its bucket records go with it)
        box.space._tarn_meta:insert{'buckets', {count = count, epoch = 1}}
        box.commit()
        return {OK}
    end)
    if box.is_in_txn() then box.rollback() end
    if not ok then
        local c = BK.map_count()
        if c == nil then error(res) end
        return {'exists', c}
    end
    if res[1] == OK then BK.stale = true; BK.ns_sync() end
    return res
end

-- This shard's map: {'ok', count, epoch, owned, others, mver}: owned = the
-- buckets it owns, as ranges {{lo, hi}, ...}; others = {{bucket, state,
-- peer, move}, ...} for those it has in other states; mver = its
-- membership version (see "Membership"). Without a map {'ok',
-- 0, tables}: the number of Tarn tables on the shard, whose rows were
-- stored by a version from before the map (with the count of that time).
-- It reports the state in memory, which the shard's checks go by (a step's
-- change shows once its commit is done: BK.set, BK.applied), and builds the
-- report once per change: reading 15,000 buckets from _tarn_buckets takes
-- about 11 ms, and SQL servers read the map after every move.
function BK.bucket_report()
    if BK.count == 0 then return {OK, 0, #BK.spaces(false)} end
    local r = BK.report
    if r ~= nil and r.ver == BK.ver then return r.reply end
    local owned, others, lo, hi = {}, {}, nil, nil
    local st = BK.state
    for b = 1, BK.count do
        local s = st[b]
        if s == 'active' or s == 'sending' or s == 'fenced' then
            if hi ~= nil and b == hi + 1 then
                hi = b
            else
                if lo ~= nil then owned[#owned + 1] = {lo, hi} end
                lo, hi = b, b
            end
        end
        if s ~= nil and s ~= 'active' then
            others[#others + 1] = {b, s, BK.peer[b] or box.NULL, BK.move[b] or box.NULL}
        end
    end
    if lo ~= nil then owned[#owned + 1] = {lo, hi} end
    BK.report = {ver = BK.ver, reply = {OK, BK.count, BK.epoch, owned, others, BK.mver}}
    return BK.report.reply
end
function tarn_buckets()
    M.fresh.barrier()
    writable()
    BK.fresh()
    return BK.bucket_report()
end

-- R: receive bucket b from shard `from` in move `move`.
function tarn_bucket_recv_begin(b, from, move, protocol)
    writable(); BK.fresh()
    if BK.move[b] ~= move or (BK.state[b] ~= 'receiving' and BK.state[b] ~= 'held') then
        local gen = M.lazy.building()
        if gen then return {'timeout', 1205, string.format('Bucket moves wait for the lazy index build %d', gen)} end
        M.move.capable(from); M.move.capable(M.cfg.shard_id)
    end
    M.move.headroom(0)
    return BK.move_loop(function()
        local state = BK.state[b]
        if (state == 'receiving' or state == 'held') and BK.move[b] == move then
            if protocol == 2 and M.move.record(b,move).progress.protocol ~= 2 then
                return {'error',1412,'Cancel legacy movement before using durable page receipts'}
            end
            return {OK}
        end
        if BK.count == 0 or (state ~= nil and state ~= 'sent') then return BK.unexpected(b, 'receive') end
        if box.space._tarn_recv.index[0]:min({b}) ~= nil then
            local row = box.space._tarn_recv.index[0]:min({b})
            if row.bucket == b then return {'error', 1412, 'Previous staging must be reclaimed first'} end
        end
        box.begin(RW)
        M.move.reserve(b, move, 'receiver', protocol)
        BK.store(b, 'receiving', from, move)
        BK.commit(); BK.applied(b, 'receiving', from, move)
        return {OK}
    end, true)
end

-- S: send bucket b to shard `to` in move `move`. The writes to its rows
-- are noted from now on; the local commits in flight now (whose writes may
-- not be) are waited for, so that the copy, which starts after this, sees
-- them. {'ok', generation}: a delta needs the notes of that generation.
function tarn_bucket_send_begin(b, to, move, timeout)
    writable()
    BK.fresh()
    if BK.move[b] ~= move or (BK.state[b] ~= 'sending' and BK.state[b] ~= 'fenced') then
        -- A bucket that moves while an online build may not have scanned its
        -- rows would leave them out of the baseline (L.building).
        local gen = M.lazy.building()
        if gen then return {'timeout', 1205, string.format('Bucket moves wait for the lazy index build %d', gen)} end
        M.move.capable(to); M.move.capable(M.cfg.shard_id)
    end
    local lazy = M.lazy.move_ready(to)
    if lazy then return lazy end
    -- Capability discovery may yield or refresh a remote leader.
    writable()
    BK.fresh()
    local r = BK.move_loop(function()
        local s = BK.state[b]
        if not ((s == 'sending' or s == 'fenced') and BK.move[b] == move) then
            if s ~= 'active' then return BK.unexpected(b, 'send') end
            box.begin(RW)
            M.move.reserve(b, move, 'sender')
            BK.store(b, 'sending', to, move)
            BK.commit(); BK.applied(b, 'sending', to, move)
        end
        if BK.track[b] == nil then
            BK.track[b] = {keys = {}, list = {}, bytes = 0}
            BK.track_n = BK.track_n + 1
        end
        return {OK}
    end, true)
    if r[1] ~= OK then return r end
    if not wait_commits(clock.monotonic() + (tonumber(timeout) or 10)) then
        M.stats.lock_timeouts = M.stats.lock_timeouts + 1
        return {'timeout', 1205, LOCK_TIMEOUT_MSG}
    end
    return {OK, BK.gen}
end

-- S: a page of the rows of bucket b, from `after` ({space_id, position} of
-- the page before): {'ok', {{space_id, tuple}, ...}, next} (next: nil at
-- the end). Read-confirmed: only rows a quorum has.
function tarn_bucket_rows(b, after)
    M.fresh.barrier(); writable()
    yield_point('bucket_rows')
    local start, pos
    if after ~= nil and after ~= box.NULL then start, pos = after[1], after[2] end
    local nr, nb = M.move.limits()
    local out, bytes, last = {}, 0, box.NULL
    box.begin({txn_isolation = 'read-confirmed'})
    local ok, nxt = pcall(M.move.copy_batch, b, function()
        for _, sid in ipairs(BK.spaces()) do
            if start == nil or sid >= start then
                M.fresh.space(box.space[sid])
                local idx = box.space[sid].index.bucket_id
                local opts = {iterator = 'EQ'}
                if sid == start and pos ~= nil and pos ~= box.NULL then opts.after = pos end
                for _, t in idx:pairs({b}, opts) do
                    local cost = t:bsize() + #msgpack.encode(index_key_def(sid, 0):extract_key(t)) + 128
                    if cost > nb then error(box.error.new{code=1041,reason='Movement row exceeds batch budget'}) end
                    if #out >= nr or bytes + cost > nb then return last end
                    out[#out + 1] = {M.lazy.wire_space(sid), t}
                    bytes, last = bytes + cost, {sid, idx:tuple_pos(t)}
                    if #out >= nr then return last end
                end
            end
        end
        return box.NULL
    end)
    if box.is_in_txn() then box.commit() end
    if not ok then error(nxt) end
    return {OK, out, nxt}
end

-- R: rows of bucket b copied from the sender, kept aside: {space_id,
-- tuple}, or {space_id, nil, primary key} for a row deleted since.
function tarn_bucket_recv_rows(b, move, rows, checkpoint)
    writable(); BK.fresh()
    local bytes, hash = M.move.page(rows, checkpoint)
    M.move.headroom(bytes)
    return BK.move_loop(function()
        local state = BK.state[b]
        if (state ~= 'receiving' and state ~= 'held') or BK.move[b] ~= move then
            return BK.unexpected(b, 'receive rows')
        end
        box.begin(RW)
        local progress = M.move.record(b, move)
        if progress.progress.clearing then box.rollback(); return {'error', 1412, 'Staging reset in progress'} end
        if M.move.checkpoint(progress, checkpoint, hash) then box.rollback(); return {OK, 'duplicate'} end
        local delta, count = 0, 0
        local _, limit = M.move.limits()
        for _, r in ipairs(rows) do
            local sid = M.lazy.resolve_space(r[1])
            local space = box.space[sid]
            if space == nil then error(box.error.new{code=1412,reason='Movement space disappeared: '..tostring(r[1])}) end
            local tuple = r[2] ~= box.NULL and r[2] or nil
            if tuple and index_key_def(sid, space.index.bucket_id.id):extract_key(box.tuple.new(tuple))[1] ~= b then
                error(box.error.new{code=1412,reason='Movement row belongs to another bucket'})
            end
            local key = tuple and kbin(index_key_def(sid, 0):extract_key(box.tuple.new(tuple)):totable()) or kbin(r[3])
            local old = box.space._tarn_recv:get{b, sid, key}
            if old then delta, count = delta - old:bsize(), count - 1 end
            if tuple then
                local staged = box.tuple.new{b, sid, key, tuple}
                if staged:bsize() + 32 > limit then error(box.error.new{code=1041,reason='Movement row exceeds batch budget'}) end
                box.space._tarn_recv:replace(staged)
                delta, count = delta + staged:bsize(), count + 1
            else box.space._tarn_recv:delete{b, sid, key} end
        end
        M.move.account(progress, delta, count, checkpoint, hash)
        BK.commit(); M.move.observed(#rows, bytes)
        return {OK}
    end, true)
end

-- R: drop the rows of bucket b kept aside (the move copies them again).
function tarn_bucket_recv_clear(b, move, once, seq)
    return BK.move_loop(function()
        local state = BK.state[b]
        if (state ~= 'receiving' and state ~= 'held') or BK.move[b] ~= move then return BK.unexpected(b, 'clear') end
        box.begin(RW)
        local r = M.move.record(b, move)
        if r.progress.protocol == 2 and not seq then box.rollback(); return {'error', 1412, 'Staging reset receipt required'} end
        if seq and r.progress.reset_seq == seq and not r.progress.clearing then box.rollback(); return {OK} end
        if not r.progress.clearing then
            if seq and seq ~= r.progress.seq + 1 then box.rollback(); return {'error', 1412, 'Stale staging reset'} end
            box.space._tarn_move:replace{b, move, r.side, r.bytes, r.rows,
                {seq = r.progress.seq + 1, clearing = true, protocol = r.progress.protocol, reset_seq = seq}}
        elseif seq and r.progress.reset_seq ~= seq then
            box.rollback(); return {'error', 1412, 'Another staging reset is in progress'}
        end
        local done = M.move.clear_batch(b, move)
        if done then M.move.reset_progress(b, move) end
        BK.commit()
        return {done and OK or 'more'}
    end, once)
end

-- R: hold bucket b (see "Buckets").
function tarn_bucket_hold(b, move)
    writable()
    BK.fresh()
    return BK.locked(function()
        local s = BK.state[b]
        if s == 'held' and BK.move[b] == move then return {OK} end
        if s ~= 'receiving' or BK.move[b] ~= move then return BK.unexpected(b, 'hold') end
        BK.set(b, 'held', BK.peer[b], move)
        return {OK}
    end)
end

-- S: fence bucket b, break the row locks on its rows, and wait up to
-- `timeout` seconds until it is drained: no local commit in flight, and no
-- prepared transaction holding a lock on its rows ({'timeout', 1205} if
-- not: the move gives up). Writes that passed the fence's check before it
-- was raised are in flight; those after it are refused.
function tarn_bucket_fence(b, move, timeout)
    writable()
    lk_fresh()
    pl_fresh()
    BK.fresh()
    local r = BK.locked(function()
        local s = BK.state[b]
        if s == 'sent' and BK.move[b] == move then return {OK, 'sent'} end
        if (s ~= 'sending' and s ~= 'fenced') or BK.move[b] ~= move then return BK.unexpected(b, 'fence') end
        if s == 'sending' then BK.set(b, 'fenced', BK.peer[b], move) end
        BK.break_plocks(b)
        return nil
    end)
    if r ~= nil then return r end
    yield_point('bucket_fence')   -- (tests: a move held while its fence drains)
    local deadline = clock.monotonic() + (tonumber(timeout) or 10)
    if not wait_commits(deadline) then
        M.stats.lock_timeouts = M.stats.lock_timeouts + 1
        return {'timeout', 1205, LOCK_TIMEOUT_MSG}
    end
    while true do
        lk_fresh()
        if (BK.nl[b] or 0) == 0 then
            if M.lazy.flush(b, deadline) then return {OK} end
            return {'timeout', 1205, 'bucket lazy delivery has not drained'}
        end
        if clock.monotonic() > deadline then
            M.stats.lock_timeouts = M.stats.lock_timeouts + 1
            return {'timeout', 1205, string.format(
                'bucket %d: prepared transactions still hold locks on its rows', b)}
        end
        M.unlock_cond:wait(0.05)
    end
end

-- S: the rows of bucket b written since tarn_bucket_send_begin returned
-- generation `gen`, a page from the `from`-th noted row: {'ok', rows,
-- next} as tarn_bucket_recv_rows takes them (next: nil at the end), or
-- {'lost'} when the notes are not that generation's (a leader change):
-- the move copies the bucket again.
function tarn_bucket_delta(b, move, gen, from)
    M.fresh.barrier(); writable(); BK.fresh()
    local state = BK.state[b]
    if (state ~= 'sending' and state ~= 'fenced') or BK.move[b] ~= move then return BK.unexpected(b, 'delta') end
    local tr = BK.track[b]
    if tr == nil or tr.lost or gen ~= BK.gen then return {'lost'} end
    local i, out, bytes = tonumber(from) or 1, {}, 0
    local nr, nb = M.move.limits()
    box.begin({txn_isolation = 'read-confirmed'})
    local ok, err = pcall(M.move.copy_batch, b, function()
        while i <= #tr.list do
            local k = tr.list[i]
            local sp = box.space[k[1]]
            if sp ~= nil then M.fresh.space(sp) end
            local t = sp ~= nil and sp:get(k[2]) or nil
            local cost = (t and t:bsize() or 0) + #msgpack.encode(k[2]) * 2 + 128
            if cost > nb then error(box.error.new{code=1041,reason='Movement delta row exceeds batch budget'}) end
            if #out >= nr or bytes + cost > nb then break end
            out[#out + 1] = t and {M.lazy.wire_space(k[1]), t} or {M.lazy.wire_space(k[1]), box.NULL, k[2]}
            bytes, i = bytes + cost, i + 1
        end
    end)
    if box.is_in_txn() then box.commit() end
    if not ok then error(err) end
    if tr.lost or BK.track[b] ~= tr or gen ~= BK.gen then return {'lost'} end
    return {OK, out, i <= #tr.list and i or box.NULL}
end

-- Withdraw serving ownership first, then reclaim one bounded physical
-- transaction at a time. Unscoped reads are fenced until reclamation ends.
function tarn_bucket_send(b, move, once)
    writable(); yield_point('bucket_send'); BK.fresh()
    return BK.move_loop(function()
        local state = BK.state[b]
        if state == 'sent' and BK.move[b] == move then return {OK, 'sent'} end
        if BK.move[b] ~= move then
            local r = BK.unexpected(b, 'send'); r[1] = 'not_moving'; return r
        end
        if state ~= 'fenced' and state ~= 'reclaiming' then return BK.unexpected(b, 'send') end
        if state == 'fenced' then
            if M.lazy.bucket_obligations(b) ~= 0 then return {'timeout', 1205, 'Bucket lazy obligations remain'} end
            BK.set(b, 'reclaiming', BK.peer[b], move, true)
        end
        yield_point('move_reclaim_batch')
        box.begin(RW)
        local bytes, count = 0, 0
        local nr, nb = M.move.limits()
        for _, sid in ipairs(BK.spaces()) do
            local sp, keys = box.space[sid], {}
            for _, row in sp.index.bucket_id:pairs({b}, {iterator='EQ'}) do
                local cost = row:bsize() + 32
                if cost > nb then error(box.error.new{code=1041,reason='Reclamation row exceeds batch budget'}) end
                if count >= nr or bytes + cost > nb then break end
                keys[#keys + 1] = index_key_def(sid, 0):extract_key(row)
                count, bytes = count + 1, bytes + cost
            end
            for _, key in ipairs(keys) do sp:delete(key) end
            if count > 0 then break end
        end
        local peer = BK.peer[b]
        if count == 0 then
            BK.store(b, 'sent', peer, move); M.move.forget(b, move)
        end
        BK.commit(); M.move.observed(count, bytes)
        if count == 0 then
            BK.applied(b, 'sent', peer, move)
            M.stats.bucket_sends = M.stats.bucket_sends + 1
            return {OK}
        end
        return {'more'}
    end, once)
end

-- Install behind a durable visibility hold; only the empty staging tail
-- publishes ownership. Stage deletion and target insertion share a commit.
function tarn_bucket_recv(b, move, once)
    writable(); yield_point('bucket_recv'); BK.fresh()
    return BK.move_loop(function()
        local state = BK.state[b]
        if state == 'active' and BK.move[b] == move then return {OK, 'received'} end
        if (state ~= 'held' and state ~= 'installing') or BK.move[b] ~= move then return BK.unexpected(b, 'take over') end
        if state == 'held' then
            local p = M.move.record(b, move).progress
            if p.protocol == 2 and (not p.done or (p.phase ~= 'delta' and p.phase ~= 'frozen')) then
                return {'error', 1412, 'Movement copy has not completed'}
            end
            BK.set(b, 'installing', BK.peer[b], move, true)
        end
        yield_point('move_install_batch')
        local _, maxbytes = M.move.limits()
        M.move.headroom(maxbytes)
        box.begin(RW)
        local progress = M.move.record(b, move)
        local rows, bytes = M.move.staged_page(b)
        local removed = 0
        for _, t in ipairs(rows) do
            local sp = box.space[t.space_id]
            if not sp then error(box.error.new{code=1412,reason='Movement target space disappeared'}) end
            M.lazy.import(sp, t.tuple)
            box.space._tarn_recv:delete{b, t.space_id, t.key}
            removed = removed + t:bsize()
        end
        M.move.account(progress, -removed, -#rows)
        if #rows == 0 then
            assert(progress.rows == 0 and progress.bytes == 0, 'Incomplete movement accounting')
            BK.store(b, 'active', nil, move); M.move.forget(b, move)
        end
        BK.commit(); M.move.observed(#rows, bytes)
        if #rows == 0 then
            BK.applied(b, 'active', nil, move)
            M.stats.bucket_recvs = M.stats.bucket_recvs + 1
            return {OK}
        end
        return {'more'}
    end, once)
end

-- S: give the send of bucket b up (before tarn_bucket_send).
function tarn_bucket_send_abort(b, move)
    writable()
    BK.fresh()
    return BK.move_loop(function()
        local s = BK.state[b]
        if BK.move[b] ~= move then return {OK} end   -- (not this move's)
        if s == 'sent' or s == 'reclaiming' then return {'error', 0, string.format('bucket %d was sent already', b)} end
        if s == 'sending' or s == 'fenced' then
            box.begin(RW); M.move.forget(b, move); BK.store(b, 'active')
            BK.commit(); BK.applied(b, 'active', nil, nil)
        end
        return {OK}
    end, true)
end

-- R: give the receive of bucket b up (before tarn_bucket_recv).
function tarn_bucket_recv_abort(b, move, once)
    return BK.move_loop(function()
        local state = BK.state[b]
        if BK.move[b] ~= move then return {OK} end
        if state == 'active' or state == 'installing' then
            return {'error', 0, string.format('bucket %d was taken over already', b)}
        end
        if state ~= 'receiving' and state ~= 'held' and state ~= 'aborting' then return BK.unexpected(b, 'abort') end
        if state ~= 'aborting' then BK.set(b, 'aborting', BK.peer[b], move) end
        box.begin(RW)
        local done = M.move.clear_batch(b, move)
        if done then BK.store(b, nil); M.move.forget(b, move) end
        BK.commit()
        if done then BK.applied(b, nil, nil, nil) end
        return {done and OK or 'more'}
    end, once)
end

function tarn_move_capabilities()
    if M.compatibility.current() ~= 2 or not box.space._tarn_move or
       not box.space._tarn_recv or box.space._tarn_recv.engine ~= 'vinyl' then
        return {'error', 1412, 'Bounded movement storage migration incomplete'}
    end
    local ok, err = pcall(M.move.headroom, 0)
    if not ok then return failure(err) end
    return {OK, 2}
end
function tarn_bucket_progress(b, move)
    M.fresh.barrier(); writable(); BK.fresh()
    local r = box.space._tarn_move:get{b}
    if r == nil or r.move ~= move then return {'error', 1412, 'Movement progress identity differs'} end
    return {OK, r.progress, r.bytes, r.rows, BK.state[b]}
end

-- Membership (see BK.load_members) ------------------------------------------

-- {'ok', ver, shards}: this shard's record of the cluster's shards.
function tarn_members()
    M.fresh.barrier()
    writable()
    BK.fresh()
    return {OK, BK.members.ver or 0, BK.members.shards or {}}
end

-- Record membership `m` ({ver, shards}) if it is newer than this shard's:
-- {'ok', ver} with the version this shard has now. Run on every shard by
-- the SQL server that adds or removes a shard (a job).
function tarn_members_set(m)
    writable()
    if box.is_in_txn() then return {'error', 1210, 'Membership update requires its own transaction'} end
    yield_point('members_set')   -- (tests: a join held while it records the membership)
    BK.fresh()
    local r = BK.locked(function()
        local cur = box.space._tarn_meta:get{'members'}
        local v = cur ~= nil and cur.value.ver or 0
        if (m.ver or 0) <= v then return {OK, v} end
        box.begin(RW)
        box.space._tarn_meta:replace{'members', {ver = m.ver, shards = m.shards}}
        BK.commit()
        BK.load_members()
        BK.ver = BK.ver + 1
        return {OK, m.ver}
    end)
    -- load_members invalidates clock policy/evidence when the version rises.
    -- Reload the confirmed policy/H outside the bucket latch before replying,
    -- including an existing-version retry after an earlier readiness failure.
    -- No peer clock coverage or data barrier is substituted by this reload.
    local ok, ready = pcall(function() return M.clock.load() and M.clock.read_check() == nil end)
    if not ok or not ready then
        return {'error', 1180, string.format('Membership version %s is already recorded and committed; local read readiness '
                .. 'is unavailable. Inspect or resume the membership DDL job before continuing.', tostring(r[2]))}
    end
    return r
end

-- Whether shard `id` may still be needed to finish a transaction here:
-- {'ok', n}, conservatively counting in-flight promises and distinct local
-- PREPARED/STAGING transactions whose local/decision/participant scope names
-- it. A durable row can overlap its still-returning in-flight call; only
-- zero versus nonzero matters. Removal asks every shard after draining ACKs.
function tarn_shard_records(id)
    M.fresh.barrier()
    writable()
    local n = BK.prep[id] or 0
    local seen = {}
    for _, p in box.space._tarn_part.index.state:pairs({'prepared'}, {iterator = 'EQ'}) do
        if BK.depends_on(p.parts, p.dshard, id) then n = n + 1; seen[p.txid] = true end
    end
    for _, r in box.space._tarn_txn.index.status:pairs({'staging'}, {iterator = 'EQ'}) do
        if not seen[r.txid] and BK.depends_on(r.parts, M.cfg.shard_id, id) then n = n + 1 end
    end
    if id == M.cfg.shard_id then
        n = n + M.lazy.obligations()
    end
    return {OK, n}
end

-- Rebalance (issue #25) -------------------------------------------------------

-- The load of the buckets this shard owns (see BK.load): {'ok', secs,
-- {{bucket, reads, writes, bytes written}, ...}} over the last `secs`
-- seconds.
function tarn_bucket_stats()
    writable()
    BK.fresh()
    BK.load_rotate()
    local L, out = BK.load, {}
    local c, p = L.cur, L.prev
    for b = 1, L.n do
        local st = BK.state[b]
        if st == 'active' or st == 'sending' or st == 'fenced' then
            local r, w, by = c.r[b], c.w[b], c.b[b]
            if p ~= nil then r, w, by = r + p.r[b], w + p.w[b], by + p.b[b] end
            if r > 0 or w > 0 then out[#out + 1] = {b, r, w, by} end
        end
    end
    return {OK, L.prev_secs + (fiber.clock() - L.t0), out}
end

-- The size of each bucket this shard owns that has rows: {'ok', {{bucket,
-- rows, bytes}, ...}}, from a scan of the bucket_id index of every table
-- (it yields). The rebalancer reads it once, and again only after a while:
-- a bucket's size moves with it.
function BK.owns(st) return st == 'active' or st == 'sending' or st == 'fenced' end

function tarn_bucket_sizes()
    writable()
    BK.fresh()
    local sizes, n = {}, 0
    for _, sid in ipairs(BK.spaces()) do
        local sp = box.space[sid]
        local idx = sp ~= nil and sp.index.bucket_id
        if idx then
            local f = idx.parts[1].fieldno
            for _, t in idx:pairs() do
                local x = sizes[t[f]]
                if x == nil then
                    x = {0, 0}
                    sizes[t[f]] = x
                end
                x[1], x[2] = x[1] + 1, x[2] + t:bsize()
                n = n + 1
                if n % 1000 == 0 then fiber.yield() end
            end
        end
    end
    BK.fresh()
    local out = {}
    for b, x in pairs(sizes) do
        if BK.owns(BK.state[b]) then out[#out + 1] = {b, x[1], x[2]} end
    end
    table.sort(out, function(a, b) return a[1] < b[1] end)
    return {OK, out}
end

-- The rebalancer's record, on the first shard ('rebalance' in _tarn_meta;
-- the SQL servers keep its fields; `at` is when it was last written, by
-- this shard's clock): {'ok', record, age in seconds} or {'ok', nil}.
function tarn_rebalance_get()
    M.fresh.barrier()
    writable()
    local t = box.space._tarn_meta:get{'rebalance'}
    if t == nil then return {OK, box.NULL} end
    return {OK, t.value, clock.realtime() - (t.value.at or 0)}
end

-- Replace the record with `rec` if it is the one of owner `owner` at
-- version `ver` (as read), or, with owner nil, if there is none or it has
-- ended (status 'done', 'cancelled' or 'failed'): {'ok', new version}, or
-- {'busy', record}. Its owner, TARN REBALANCE PAUSE, RESUME and CANCEL, and
-- a server taking it over each read it, change it and write it back: the
-- version makes the one that wrote second read it again.
function tarn_rebalance_put(owner, ver, rec)
    writable()
    box.begin(RW)
    local t = box.space._tarn_meta:get{'rebalance'}
    local cur = t ~= nil and t.value or nil
    local mine
    if owner == nil or owner == box.NULL then
        mine = cur == nil or cur.status == 'done' or cur.status == 'cancelled' or cur.status == 'failed'
    else
        mine = cur ~= nil and cur.owner == owner and (cur.ver or 0) == ver
    end
    if not mine then
        box.rollback()
        return {'busy', cur or box.NULL}
    end
    rec.ver = (cur ~= nil and cur.ver or 0) + 1
    rec.at = clock.realtime()
    box.space._tarn_meta:replace{'rebalance', rec}
    box.commit()
    return {OK, rec.ver}
end

-- The definitions of this shard's tables, for a shard that joins: per table
-- its catalog entry and its space as it is (id, engine, format, indexes),
-- and the same of its global index spaces.
function tarn_schema_export()
    M.fresh.barrier()
    writable()
    local function space_of(sp)
        M.fresh.space(sp)
        local idx = {}
        for id, x in pairs(sp.index) do
            if type(id) == 'number' then
                local parts = {}
                for _, pt in ipairs(x.parts) do
                    parts[#parts + 1] = {field = pt.fieldno, type = pt.type, is_nullable = pt.is_nullable,
                                         collation = pt.collation, path = pt.path}
                end
                idx[#idx + 1] = {id = x.id, name = x.name, unique = x.unique, parts = parts}
            end
        end
        -- (the primary index first)
        table.sort(idx, function(a, b) return a.id < b.id end)
        return {id = sp.id, name = sp.name, engine = sp.engine, format = sp:format(), indexes = idx}
    end
    BK.fresh()
    local version, membership = box.info.schema_version, BK.mver
    box.begin{txn_isolation = 'read-confirmed'}
    local ok, out = pcall(function()
        local tables = {}
        for _, t in box.space._tarn_catalog:pairs() do
            local sp = box.space[t.name]
            if sp ~= nil then
                local uix = {}
                for _, u in ipairs(UIX.spaces(sp.id)) do uix[#uix + 1] = space_of(u) end
                tables[#tables + 1] = {name = t.name, def = t.def, space = space_of(sp), uix = uix}
            end
        end
        local meta = M.lazy.export_meta(tables, version)
        if meta ~= nil then table.insert(tables, 1, meta) end
        return tables
    end)
    if box.is_in_txn() then box.rollback() end
    if not ok then return failure(out) end
    writable()
    if version ~= box.info.schema_version or BK.stale or membership ~= BK.mver then
        return {'error', 1412, 'Schema or membership changed during export'}
    end
    return {OK, out}
end

-- Make the tables of `export` (tarn_schema_export of another shard) here,
-- with the same space ids, formats and indexes: {'ok', n made}. Run again (a
-- join that stopped is run again), it makes what is missing. Refused when
-- this shard has other tables, or rows in these: it is no new shard.
function tarn_schema_import(export, token)
    writable()
    local valid, tables, lazy_meta = pcall(M.lazy.import_envelope, export, token)
    if not valid then return failure(tables) end
    export = tables
    BK.fresh()
    local membership = BK.mver
    yield_point('schema_import')   -- (tests: a join held before the shard has the tables)
    local want = {}
    for _, t in ipairs(export) do want[t.name] = true end
    for _, c in box.space._tarn_catalog:pairs() do
        if not want[c.name] then
            return {'error', 1210, string.format('the shard has table %s, which the cluster has not', c.name)}
        end
    end
    local function refused(d)
        local sp = box.space[d.name]
        if sp == nil then return nil end
        if sp.id ~= d.id then
            return string.format('the shard has space %s with id %d, not %d', d.name, sp.id, d.id)
        end
        if sp.index[0] ~= nil and sp.index[0]:min() ~= nil then
            return string.format('the shard has rows in %s', d.name)
        end
        return nil
    end
    for _, t in ipairs(export) do
        local e = refused(t.space)
        for _, u in ipairs(t.uix or {}) do e = e or refused(u) end
        if e ~= nil then return {'error', 1210, e} end
    end
    local n = 0
    local function make(d)
        if box.space[d.name] == nil then n = n + 1 end
        local sp = box.schema.space.create(d.name, {id = d.id, engine = d.engine, format = d.format,
                                                    is_sync = M.cfg.sync, if_not_exists = true})
        require('tarn_production').readable(sp)
        for _, x in ipairs(d.indexes) do
            sp:create_index(x.name, {id = x.id, type = 'tree', unique = x.unique, parts = x.parts,
                                     if_not_exists = true})
        end
    end
    for _, t in ipairs(export) do
        make(t.space)
        for _, u in ipairs(t.uix or {}) do make(u) end
        M.lazy.import_active(t.def)
    end
    M.lazy.import_retired(lazy_meta)
    if BK.stale or BK.mver ~= membership then return {'error', 1412, 'Membership changed during schema import'} end
    invalidate_key_defs()
    M.stale_fences()
    return {OK, n}
end

function tarn_info()
    BK.fresh()
    local ptx = 0   -- (transactions with row-lock state here)
    for _ in pairs(PTX) do ptx = ptx + 1 end
    local nb = 0
    for _, st in pairs(BK.state) do
        if st == 'active' or st == 'sending' or st == 'fenced' then nb = nb + 1 end
    end
    return {shard_id = M.cfg.shard_id, ro = box.info.ro, stats = M.stats, buckets = nb, bucket_epoch = BK.epoch,
            compatibility = tarn_compatibility(),
            locks = box.space._tarn_locks:len(), lock_index = NLOCK, row_locks = PL_N, plock_txns = ptx,
            ddl_held = DDL_N, prepared = box.space._tarn_part.index.state:count({'prepared'}),
            part_records = box.space._tarn_part:len(), txn_records = box.space._tarn_txn:len(),
            schema_version = box.info.schema_version or 0, vinyl = M.vinyl.stats(), clock = M.clock.status(),
            movement = M.move.info(),
            recovery = M.recovery_info(),
            native = BK.ns ~= nil and {ready = BK.ns.ready, served = tonumber(BK.ns.served),
                                       to_lua = tonumber(BK.ns.to_lua), writes = tonumber(BK.ns.w_served),
                                       writes_to_lua = tonumber(BK.ns.w_to_lua),
                                       commits = tonumber(BK.ns.c_served),
                                       commits_to_lua = tonumber(BK.ns.c_to_lua),
                                       validations = tonumber(BK.ns.v_served),
                                       validations_to_lua = tonumber(BK.ns.v_to_lua),
                                       fallbacks = BK.ns_fallbacks()} or false}
end

-------------------------------------------------------------------------------

-- Users and spaces, created by the writable node; replicas get them by
-- replication. Every step is idempotent and writes nothing when its object
-- exists.
local function setup_schema()
    M.compatibility.check()
    if not M.cfg.production then
        box.schema.user.create(M.cfg.user, {password = M.cfg.password, if_not_exists = true})
        box.schema.user.grant(M.cfg.user, 'super', nil, nil, {if_not_exists = true})
    end
    ensure_schema()
    M.kv.register()
    if M.cfg.native then
        for _, f in ipairs({'tarn_storage.ts_state', 'tarn_storage.ts_select', 'tarn_storage.ts_autocommit',
                            'tarn_storage.ts_commit_local', 'tarn_storage.ts_validate'}) do
            box.schema.func.create(f, {language = 'C', setuid = M.cfg.production ~= nil, if_not_exists = true})
        end
    end
    if M.cfg.production then require('tarn_production').install(M.cfg.production, BK.production_functions, M.cfg.native) end
    if box.space._tarn_meta:get{'shard_id'} == nil then
        box.space._tarn_meta:replace{'shard_id', M.cfg.shard_id}
    end
    migrate_legacy_job()
    M.engine.fresh()
    BK.ns_init()
end

-- Run setup_schema in the background whenever this node is writable, until
-- it succeeds: a leadership change, or a write that times out waiting for
-- its quorum while the shard bootstraps, must neither stop the process (an
-- error in init would) nor leave the schema half made (the next leader
-- finishes it).
local setup_fiber
local function setup_when_writable()
    if box.info.ro or setup_fiber ~= nil then return end
    setup_fiber = fiber.create(function()
        fiber.name('tarn_schema')
        while not box.info.ro do
            local ok, err = pcall(setup_schema)
            if ok then break end
            log.warn('tarn: creating the schema: %s; trying again', tostring(err))
            fiber.sleep(1)
        end
        setup_fiber = nil
    end)
end

function M.init(cfg)
    M.compatibility.check()
    M.compat_ready = false
    M.clock.stop()
    M.clock_sampler_close()
    M.clock.invalidate('configuration reload')
    M.engine.invalidate(true)
    M.lazy.quota_invalidate()
    M.vinyl.reset()
    for k, v in pairs(cfg or {}) do M.cfg[k] = v end
    assert(M.cfg.lock_barrier == 'queue' or M.cfg.lock_barrier == 'owner' or M.cfg.lock_barrier == 'auto',
           'lock_barrier must be queue, owner or auto, not ' .. tostring(M.cfg.lock_barrier))
    M.phases.enable(M.cfg.rc_phases)
    M.move.limits() -- validate on every replica, before setup or admission
    BK.ns_status = BK.ns ~= nil and 'ready' or (M.cfg.native and 'pending' or 'disabled')
    pcall(BK.term_mark)   -- (no stream yet: else lk_reload makes it)
    if not M.cfg.sync and not box.info.ro then
        setup_schema()          -- a single instance: before it serves requests
    else
        setup_when_writable()   -- a replicated shard: see above
    end
    box.space._space:on_replace(function() invalidate_key_defs() end)
    -- The lock index is maintained only while this instance is the leader;
    -- any election state change makes it stale (rebuilt before next use).
    box.ctl.on_election(function()
        M.clock.invalidate('election changed')
        LK_STALE = true; FENCE_STALE = true
        M.vinyl.reset()
        M.engine.invalidate(true)
        pcall(BK.term_mark)   -- (else lk_reload makes it)
        M.lazy.invalidate()
        M.lazy.quota_invalidate()
        pl_fresh(); BK.reset()
    end)
    -- A watch delivers its current value once after registration, and may
    -- also report non-role status changes. Neither revokes a policy that
    -- init just loaded. Actual RO transitions still invalidate immediately.
    M.clock_seen_ro = box.info.ro
    box.watch('box.status', function()
        local ro = box.info.ro
        if ro ~= M.clock_seen_ro then
            M.clock_seen_ro = ro
            M.clock.invalidate('read-only state changed')
        end
        LK_STALE = true; FENCE_STALE = true
        M.vinyl.reset()
        M.engine.invalidate(true)
        M.lazy.invalidate()
        M.lazy.quota_invalidate()
        pl_fresh(); BK.reset()
        setup_when_writable()
    end)
    box.space._index:on_replace(function() invalidate_key_defs() end)
    box.session.on_disconnect(pl_on_disconnect)
    M.clock.load()
    M.clock.start()
    M.start_recovery()
    M.start_election_watchdog()
    M.lazy.start()
    PG.watch_heap()
    rawset(_G, 'tarn', M)
    M.compat_ready = true
    return M
end

function tarn_compatibility()
    return M.compatibility.report(M.cfg, BK.NS_LAYOUT, BK.ns_status, M.compat_ready)
end

-- Clock samples cover configured logical shards, current joined shards and
-- every configured local replica. Refusing an unreachable required peer is
-- deliberately conservative; agreement is not proof of common-mode time.
function BK.clock_peers()
    local groups, by_id = {}, {}
    local function add(shard, uri)
        if type(shard) ~= 'number' or type(uri) ~= 'string' or uri == '' then return end
        local g = by_id[shard]
        if not g then
            g = {id = 'shard:' .. shard, shard = shard, uris = {}, seen = {}}
            by_id[shard], groups[#groups + 1] = g, g
        end
        if not g.seen[uri] then g.uris[#g.uris + 1], g.seen[uri] = uri, true end
    end
    for shard, uris in pairs(M.cfg.peers) do
        shard = tonumber(shard)
        if shard and BK.member_state(shard) ~= 'removed' then
            for _, uri in ipairs(uris) do add(shard, uri) end
        end
    end
    for _, member in ipairs(BK.members.shards or {}) do
        if member.state ~= 'removed' then for _, uri in ipairs(member.replicas or {}) do add(member.id, uri) end end
    end
    local replicas = M.cfg.production and M.cfg.production.replicas or box.cfg.replication
    if type(replicas) == 'table' then for _, uri in ipairs(replicas) do add(M.cfg.shard_id, uri) end
    elseif type(replicas) == 'string' then add(M.cfg.shard_id, replicas) end
    local listen = M.cfg.production and M.cfg.production.public_uri or box.cfg.listen
    if type(listen) == 'table' then for _, uri in ipairs(listen) do add(M.cfg.shard_id, uri) end
    elseif type(listen) == 'string' then add(M.cfg.shard_id, listen) end
    table.sort(groups, function(x, y) return x.shard < y.shard end)
    return groups
end
function BK.clock_required()
    local ids = {}; for _, g in ipairs(BK.clock_peers()) do ids[#ids + 1] = g.id end
    return ids
end

-- Raw diagnostics stay callable while health is UNKNOWN. A sampler uses the
-- separate role-certified endpoint; ro=false alone is never a certificate.
function tarn_clock_probe()
    local p = M.clock.probe()
    if not PG.heap_available() then p.local_ok, p.ro = false, true; p.shard_id = M.cfg.shard_id; return p end
    p.shard_id, p.ro, p.term, p.uuid = M.cfg.shard_id, box.info.ro, box.info.election.term, tostring(box.info.uuid)
    return p
end
function tarn_clock_certify(timeout)
    if not PG.heap_available() then error(box.error.new{code = 1041, reason = 'Clock certification unavailable under heap pressure'}) end
    if type(timeout) ~= 'number' or timeout ~= timeout or timeout <= 0 or timeout > 1 then
        error(box.error.new{code = 1210, reason = 'Invalid clock certificate timeout'})
    end
    M.fresh.barrier(timeout, true)
    writable()
    local p = tarn_clock_probe(); p.role_proved = true
    return p
end
function tarn_clock_status() return M.clock.status() end
-- The phases of READ COMMITTED transactions counted since the last reset
-- (tarn.cfg.rc_phases; lua/tarn_phases.lua): {'ok', {phase = {calls,
-- seconds, bytes}, probe_bytes = n}}. `reset` starts the counters again.
function tarn_rc_phases(reset) return {OK, M.phases.report(reset == true)} end
function tarn_clock_test_time(wall, mono) return M.clock.test_time(wall, mono) end
-- Code capability only: never a leader/clock/data freshness certificate.
BK.production_functions = {
        'tarn_analyze',
        'tarn_compatibility',
        'tarn_abort',
        'tarn_alter_abort',
        'tarn_alter_apply',
        'tarn_alter_build',
        'tarn_alter_prepare',
        'tarn_apply',
        'tarn_autocommit',
        'tarn_bucket_delta',
        'tarn_bucket_fence',
        'tarn_bucket_hold',
        'tarn_bucket_init',
        'tarn_move_capabilities',
        'tarn_bucket_progress',
        'tarn_bucket_recv',
        'tarn_bucket_recv_abort',
        'tarn_bucket_recv_begin',
        'tarn_bucket_recv_clear',
        'tarn_bucket_recv_rows',
        'tarn_bucket_rows',
        'tarn_bucket_send',
        'tarn_bucket_send_abort',
        'tarn_bucket_send_begin',
        'tarn_bucket_sizes',
        'tarn_bucket_stats',
        'tarn_buckets',
        'tarn_catalog',
        'tarn_catalog_version',
        'tarn_clock_certify',
        'tarn_clock_probe',
        'tarn_clock_status',
        'tarn_commit_local',
        'tarn_commit_rc',
        'tarn_count',
        'tarn_counter_alloc',
        'tarn_counter_bump',
        'tarn_create_abort',
        'tarn_create_apply',
        'tarn_create_prepare',
        'tarn_create_table',
        'tarn_db_create',
        'tarn_db_drop',
        'tarn_db_list',
        'tarn_ddl_begin',
        'tarn_ddl_end',
        'tarn_ddl_job',
        'tarn_ddl_touch',
        'tarn_drop_abort',
        'tarn_drop_apply',
        'tarn_drop_prepare',
        'tarn_drop_table',
        'tarn_engine_capabilities',
        'tarn_engine_counter_alias',
        'tarn_engine_decision',
        'tarn_engine_durable_capabilities',
        'tarn_engine_rebuild_aux_capabilities',
        'tarn_engine_rebuild_capabilities',
        'tarn_engine_rebuild_checks_capabilities',
        'tarn_engine_rebuild_drops_capabilities',
        'tarn_engine_rebuild_format_capabilities',
        'tarn_engine_rebuild_lazy_capabilities',
        'tarn_engine_rebuild_lazy_made_capabilities',
        'tarn_engine_rebuild_rename_capabilities',
        'tarn_estimate',
        'tarn_fence',
        'tarn_info',
        'tarn_job_args',
        'tarn_job_begin',
        'tarn_job_end',
        'tarn_job_phase',
        'tarn_job_touch',
        'tarn_jobs',
        'tarn_lazy_apply',
        'tarn_lazy_bootstrap',
        'tarn_lazy_bootstrap_status',
        'tarn_lazy_capabilities',
        'tarn_lazy_control',
        'tarn_lazy_frontiers',
        'tarn_lazy_gc',
        'tarn_lazy_ready',
        'tarn_lazy_select',
        'tarn_lazy_start',
        'tarn_lazy_stats',
        'tarn_lock',
        'tarn_lock_range',
        'tarn_lock_victim',
        'tarn_lock_waits',
        'tarn_members',
        'tarn_members_set',
        'tarn_part_status',
        'tarn_part_statuses',
        'tarn_prepare',
        'tarn_read_contract',
        'tarn_rebalance_get',
        'tarn_rebalance_put',
        'tarn_reduce',
        'tarn_schema_export',
        'tarn_schema_import',
        'tarn_select',
        'tarn_select_join',
        'tarn_select_projected',
        'tarn_select_keys',
        'tarn_shard_records',
        'tarn_truncate',
        'tarn_truncate_abort',
        'tarn_truncate_apply',
        'tarn_truncate_prepare',
        'tarn_txn_cas',
        'tarn_txn_status',
        'tarn_txn_statuses',
        'tarn_uix_backfill_page',
        'tarn_uix_building_capabilities',
        'tarn_uix_building_copy_capabilities',
        'tarn_uix_fill',
        'tarn_unlock',
        'tarn_validate',
        'tarn_vinyl_stats',
        'tarn_role',
        'tarn_peer_vclock',
        'tarn_deployment_status',
}
function tarn_role() return box.info.ro end
-- A replica's answer to a round of the owner barrier (lua/tarn_fresh.lua),
-- read once the request has arrived: a quorum of them covers every write
-- that a quorum acknowledged before the round began.
function tarn_peer_vclock()
    return {uuid = box.info.uuid, replicaset = box.info.replicaset.uuid, vclock = box.info.vclock}
end
function tarn_deployment_status()
    local p = M.cfg.production
    local rf = p and #p.replicas or (type(box.cfg.replication) == 'table' and #box.cfg.replication or 1)
    local st = M.clock.status()
    local ready = st.read_ready == true and st.state == 'healthy' and st.certified_until ~= nil and clock.monotonic() <= st.certified_until
    return {p ~= nil and require('tarn_production').valid(BK.production_functions, M.cfg.native), box.cfg.wal_mode, rf, box.info.synchro.quorum,
        p and p.failure_domain or 'development', tostring(box.info.uuid), M.cfg.shard_id,
        ready, box.cfg.election_fencing_mode == 'strict', box.info.ro, tostring(box.info.replicaset.uuid)}
end
function tarn_read_contract() return {'strong_reads', 1} end

M.clock_sampler, M.clock_sampler_close = require('tarn_clock').sampler{
    cfg = M.cfg, peers = BK.clock_peers, probe = function() return M.clock.probe() end,
}
M.clock = require('tarn_clock').new{
    cfg = M.cfg, required_peers = BK.clock_required, certifier = M.clock_sampler, publish = BK.ns_sync,
    can_run = PG.heap_available,
    can_install = function()
        -- Called inside the clock loader's own read-confirmed transaction.
        -- The shard marker confirms completion of initial schema setup.
        -- Its historical presence alone does not prove current join readiness.
        local meta = box.space._tarn_meta
        return meta ~= nil and meta:get{'shard_id'} ~= nil
               and (not M.cfg.sync or replicas_follow())
    end,
}
M.fresh.set_clock(M.clock)

M.vinyl = require('tarn_vinyl').new{cfg = M.cfg, key_def = index_key_def}
M.lazy = require('tarn_lazy').new{
    cfg = M.cfg, bk = BK, rw = RW, failure = failure, commit_failure = commit_failure, writable = writable,
    plain_stream = function()
        local id = ffi.C.box_txn_id()
        if M.fresh.ok(id) == 1 then return tostring(ffi.cast('uint64_t', id)) end
    end,
    inflight_begin = inflight_begin, inflight_writes = inflight_writes, inflight_end = inflight_end,
    atomic = atomic, hook = yield_point, exclude = BK.ns_lazy, call = on_shard,
    quota_mark = function()
        BK.quota_cut_valid = false
        BK.quota_lua_cutoff = INFLIGHT_SEQ
        BK.quota_native_cutoff = BK.ns ~= nil and BK.ns.commit_seq or nil
        BK.quota_cut_valid = true
    end,
    quota_cut = function()
        if not BK.quota_cut_valid then return false end
        for seq in pairs(INFLIGHT) do if seq <= BK.quota_lua_cutoff then return false end end
        local mark = BK.quota_native_cutoff
        return mark == nil or BK.ns == nil or BK.ns.oldest_inflight > mark
    end,
}
M.move = require('tarn_move').new{cfg = M.cfg, bk = BK, shard_uris = shard_uris}
M.engine = require('tarn_engine').new{
    cfg = M.cfg, bk = BK, writable = writable, failure = failure, atomic = atomic,
    key_def = index_key_def, serial = UIX.serial_sid, drain = drain, wait_commits = wait_commits,
    check_value = check_value,
    lazy = M.lazy, create_space = create_space, create_index = build_native_index,
    lazy_start = function(...) return UIX.lazy_start(...) end,
    uix_spaces = UIX.spaces, uix_prefix = UIX.prefix, call = on_shard, hook = yield_point,
    uix_conflicts = function(ids) return UIX.conflicts_left(ids) end,
    doom = doom_readers, exclude = BK.ns_engine, invalidate_defs = invalidate_key_defs,
    refresh = function() M.stale_fences(); fence_fresh() end,
    mark = function() return {lua = INFLIGHT_SEQ, native = BK.ns ~= nil and BK.ns.commit_seq or nil} end,
    cut = function(mark)
        for seq in pairs(INFLIGHT) do if seq <= mark.lua then return false end end
        return mark.native == nil or BK.ns == nil or BK.ns.oldest_inflight > mark.native
    end,
}
tarn_lock = M.engine.rpc_errors(tarn_lock, pl_failed)
tarn_lock_range = M.engine.rpc_errors(tarn_lock_range, pl_failed)
tarn_estimate = M.engine.rpc_errors(tarn_estimate)
tarn_analyze = M.engine.rpc_errors(tarn_analyze)
function tarn_engine_capabilities() return {'ok', 1} end
-- A same-engine rebuild through the engine copy (lua/tarn_engine.lua): the
-- SQL server uses it for an ALTER's new indexes only when every replica
-- answers, so that a node from before it never meets the descriptor.
function tarn_engine_rebuild_capabilities() return {'ok', 1} end
-- A rebuild that also changes the stored layout: the replacement takes the
-- ALTER's format and the copy pads rows (a.format, a.pad). A node that
-- answers only the call above would copy the old layout.
function tarn_engine_rebuild_format_capabilities() return {'ok', 1} end
-- A rebuild of a table with global unique indexes, which keeps their spaces
-- (rebuild = 'aux'). A node that answers only the calls above refuses it.
function tarn_engine_rebuild_aux_capabilities() return {'ok', 1} end
-- A rebuild of a table with lazy indexes, which keeps their generations
-- (rebuild = 'lazy'). A node that answers only the calls above refuses it,
-- ABORT included, which would otherwise retire them.
function tarn_engine_rebuild_lazy_capabilities() return {'ok', 1} end
-- A rebuild that also makes lazy indexes (a.lazy_made), built online
-- against the old space and published with the kept ones. A node that
-- answers only the calls above refuses the job before its copy begins.
function tarn_engine_rebuild_lazy_made_capabilities() return {'ok', 1} end
-- A rebuild that checks rows (a.checks other than 'indexed': a narrower
-- type, NOT NULL), as it writes them to the replacement. A node that
-- answers only the calls above refuses such a job before its copy begins.
function tarn_engine_rebuild_checks_capabilities() return {'ok', 1} end
-- A rebuild that drops global or lazy indexes of its table (a.uix_drop,
-- a.lazy_drop, issue #184), which publication retires and cleanup drops,
-- as an engine change does its table's. A node that answers only the calls
-- above refuses such a job before its copy begins; its ABORT retires none.
function tarn_engine_rebuild_drops_capabilities() return {'ok', 1} end
-- A copy that keeps its capture durably too (engine_change.durable, issue
-- #184): every leader must note its writes there. The SQL server asks for
-- it only when every replica answers.
function tarn_engine_durable_capabilities() return {'ok', 1} end
-- A rebuild that also renames the table (issue #292): it publishes the copy
-- under the new name. The SQL server copies such a change only when every
-- replica answers; storage from before refuses it.
function tarn_engine_rebuild_rename_capabilities() return {'ok', 1} end
-- Building global indexes (issue #292): ALTER steps with a.building and
-- a.uix_check, catalog entries with def.building, and the fence pair that
-- says a write maintains building indexes. The SQL server builds a global
-- index online only when every replica answers.
function tarn_uix_building_capabilities() return {'ok', 1} end
-- (and copies the table for the step that makes them enforcing: the engine
-- copy's PREPARE checks their conflicts, a.uix_check)
function tarn_uix_building_copy_capabilities() return {'ok', 1} end
function tarn_engine_decision(name, old_id, new_id, ver, gen)
    M.fresh.barrier()
    return M.engine.decision(name, old_id, new_id, ver, gen)
end
function tarn_engine_counter_alias(old_id, new_id) return M.engine.counter_alias(old_id, new_id) end
-- The online build of an ALTER's new lazy indexes (issue #184): store their
-- descriptors and targets, then, behind a short fence that drains the
-- table's commits in flight and its prepared transactions, capture the
-- table's writes for them (L.capture_start). The baseline scan
-- (tarn_lazy_bootstrap) then runs while writes go on, before PREPARE, which
-- only finds it done. A write planned without the new incarnations either
-- finished before this returns or is refused by the fence: the second drain
-- covers one that planned while the capture's commit was in flight, and a
-- lost in-memory fence (tla/LazyBaseline.tla, BugScanBeforeCapture,
-- BugNoPrepareDrain). {'ok'} or {'ok', 'applied'}; 1846 when the change is
-- not eligible (an index on a column it adds or changes, a backfill, an
-- engine change): the coordinator then builds behind PREPARE's fence; 1205
-- while a bucket of the shard moves, or when the table does not drain.
function UIX.lazy_start(name, a, gen)
    writable()
    local sp = alter_space(name, a)
    if sp == nil then return {'error', 1146, "Table '" .. name .. "' doesn't exist"} end
    local cur = catalog_ver(sp.name)
    if cur >= a.ver then return {OK, 'applied'} end
    -- No new incarnation, or its scan is done already: the caller takes the
    -- incarnations for its own (a takeover), whose later steps take only
    -- their owner's (L.bootstrap, L.ready).
    if type(a.def) == 'table' and not M.lazy.needs_scan(a.def) then
        M.lazy.prepare(a.def, gen)
        return {OK}
    end
    if a.materialize == true or type(a.def) ~= 'table' or not M.lazy.online_eligible(sp, a.def) then
        return {'error', 1846, 'This change builds its lazy indexes behind the ALTER fence'}
    end
    BK.fresh()
    for b, state in pairs(BK.state) do
        if state ~= 'active' and state ~= 'sent' then
            return {'timeout', 1205, string.format('A lazy index build waits for the move of bucket %d', b)}
        end
    end
    M.lazy.prepare(a.def, gen)
    local started = M.lazy.capturing(a.def)
    fence_fresh()
    local raised = (FENCE[sp.id] or 0) < a.ver
    if raised then FENCE[sp.id] = a.ver; BK.ns_fence(sp.id) end
    local function lower(res)
        if raised and FENCE[sp.id] == a.ver then FENCE[sp.id] = cur > 0 and cur or nil; BK.ns_fence(sp.id) end
        return res
    end
    local deadline = clock.monotonic() + (a.timeout or 50)
    if not started then
        if not drain(sp.id, deadline) then
            M.stats.lock_timeouts = M.stats.lock_timeouts + 1
            return lower({'timeout', 1205, LOCK_TIMEOUT_MSG})
        end
        local ok, err = pcall(function()
            box.begin(RW)
            M.lazy.capture_start(a.def, gen)
            box.commit()
        end)
        if box.is_in_txn() then box.rollback() end
        -- A registry rebuilt while the commit was in flight did not see it.
        M.lazy.invalidate()
        -- A leader change that rolled the marker back: the coordinator
        -- starts again (1213), as for a local commit. A replica that
        -- stopped leading while the start drained wrote nothing: the start
        -- goes to the new leader (reraise_readonly), its fence lowered here.
        if not ok then
            lower()
            reraise_readonly(err)
            return commit_failure(err)
        end
        yield_point('lazy_capture_start')
    end
    -- Also when a start that turned capture on did not return: a write
    -- planned before then may still be in flight.
    if not drain(sp.id, deadline) then
        M.stats.lock_timeouts = M.stats.lock_timeouts + 1
        return lower({'timeout', 1205, LOCK_TIMEOUT_MSG})
    end
    -- A move that began before capture did must end before the scan does;
    -- no move begins now (tarn_bucket_send_begin, tarn_bucket_recv_begin).
    BK.fresh()
    for b, state in pairs(BK.state) do
        if state ~= 'active' and state ~= 'sent' then
            return lower({'timeout', 1205, string.format('A lazy index build waits for the move of bucket %d', b)})
        end
    end
    return lower({OK})
end
function tarn_lazy_start(name, a, gen)
    a.ver = a.ver or a.def.ver or 0
    -- An engine change builds its lazy indexes behind its fence (1846); a
    -- copy that makes some builds them online against the old space.
    if type(a.engine_change) == 'table' then return M.engine.run('lazy_start', name, a, gen) end
    return UIX.alter_serial(UIX.lazy_start, 'lazy_start', name, a, gen)
end
function tarn_lazy_bootstrap(name, a, gen)
    a.ver = a.ver or a.def.ver or 0
    if type(a.engine_change) == 'table' then return M.engine.run('bootstrap', name, a, gen) end
    return UIX.alter_serial(M.lazy.bootstrap, 'bootstrap', name, a, gen)
end
function tarn_lazy_bootstrap_status(name, a, gen)
    M.fresh.barrier()
    return M.lazy.bootstrap_status(name, a, gen)
end
function tarn_lazy_ready(name, a, gen)
    a.ver = a.ver or a.def.ver or 0
    if type(a.engine_change) == 'table' then return M.engine.run('ready', name, a, gen) end
    return UIX.alter_serial(M.lazy.ready, 'ready', name, a, gen)
end
function tarn_lazy_capabilities() return M.lazy.capabilities() end
function tarn_lazy_apply(assignments, route) return M.lazy.apply(assignments, route) end
function tarn_lazy_frontiers(buckets, route)
    M.fresh.barrier()
    return M.lazy.frontiers(buckets, route)
end
function tarn_lazy_select(gen, key, iterator, limit, after, route)
    return M.lazy.select(gen, key, iterator, limit, after, route)
end
function tarn_lazy_gc(gen, bucket, route) return M.lazy.gc(gen, bucket, route) end
function tarn_lazy_stats() return M.lazy.stats() end
function tarn_lazy_control(action, arg) return M.lazy.control(action, arg) end
function tarn_vinyl_stats() return {OK, M.vinyl.stats()} end

-- Private adapter callbacks retain the ordinary strong point path. The
-- public KV functions expose neither its raw/stream knobs nor control RPCs.
M.kv = require('tarn_kv').new{
    cfg = M.cfg, fresh = M.fresh,
    prepare = function()
        M.fresh.barrier()
        lk_fresh(); fence_fresh(); BK.fresh()
    end,
    point = function(sid, key, bucket)
        return tarn_select(sid, 0, key, 'EQ', 1, nil, nil, true, nil, false, nil, bucket)
    end,
    -- between: a check between two points of one request, which leaves
    -- the control spaces to the checks when the request begins and ends.
    guard = function(sid, ver, between)
        writable()
        M.fresh.clock_check()
        if not between then M.fresh.controls() end
        if LK_STALE or FENCE_STALE or BK.stale then
            error(box.error.new{code = box.error.TRANSACTION_CONFLICT,
                                reason = 'Strong KV metadata became stale during the read'})
        end
        local stale = stale_definition({sid, ver}, true)
        if stale or DDL_HELD[sid] ~= nil then
            error({kv_v1 = true, kind = 'schema_changed', domain = 'contract', code = 1412,
                   message = 'Table definition is fenced; explicitly open a new table handle'}, 0)
        end
        return DDL_GEN
    end,
    topology = function()
        if BK.stale then error('Strong KV bucket metadata is stale') end
        local report = BK.bucket_report()
        if report[1] ~= OK then error('Strong KV bucket report is unavailable') end
        local members = BK.members.shards or {}
        if #members == 0 then
            members = {}
            for id, replicas in pairs(M.cfg.peers) do
                members[#members + 1] = {id = tonumber(id), replicas = replicas, state = 'active'}
            end
            table.sort(members, function(a, b) return a.id < b.id end)
        end
        return {shard_id = M.cfg.shard_id, count = report[2], epoch = BK.epoch, mver = BK.mver,
                owned = report[4] or {}, others = report[5] or {}, members = members}
    end,
}
rawset(_G, 'tarn_kv_v1', {meta = M.kv.meta, get = M.kv.get, get_many = M.kv.get_many})

return M
