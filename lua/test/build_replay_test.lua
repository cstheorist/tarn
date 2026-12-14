-- A node replays its WAL past two index builds of one vinyl table (issue
-- #331). While it builds a vinyl index, the leader of a replicated shard lets
-- one synchronous transaction into the queue at a time (issue #254). A build
-- that commits while a write waits for its quorum waits for room in the
-- queue; the write's CONFIRM releases it, but its row keeps the flag that
-- makes it wait for the queue, and follows that CONFIRM in the WAL. The
-- replay held it in the queue until the next CONFIRM, and the table's next
-- index, written before that, waited for it for good. Each build is now
-- followed by a synchronous write, whose CONFIRM ends that wait.
--
--   build_replay_test.lua DIR write|recover barrier|no-barrier
--
-- Stage write: one node with synchronous spaces builds two indexes of an
-- empty vinyl table, the first while a write waits for a quorum the shard
-- lacks (raising replication_synchro_quorum above the replica set keeps it
-- waiting), the second right after. Stage recover: the node restarts on
-- that WAL. With the barrier, box.cfg returns with both indexes; without it
-- (no-barrier, a control), the replay stops.
local fiber, fio, json, ffi = require('fiber'), require('fio'), require('json'), require('ffi')
local here = debug.getinfo(1, 'S').source:sub(2):match('(.*/)') or './'
package.path = here .. '../?.lua;' .. package.path
local dir, stage, control = assert(arg[1]), assert(arg[2]), assert(arg[3])
assert(control == 'barrier' or control == 'no-barrier', control)
fio.mktree(dir)
pcall(ffi.cdef, 'void _exit(int);')
local passed, failed = 0, 0
local function check(label, yes, extra)
    if yes then passed = passed + 1; print('  ok   ' .. label)
    else failed = failed + 1; print('  FAIL ' .. label .. ' ' .. json.encode(extra)) end
    io.stdout:flush()
end
local function finish()
    print(string.format('%d passed, %d failed', passed, failed))
    io.stdout:flush()
    ffi.C._exit(failed == 0 and 0 or 1)
end
local function cfg()
    box.cfg{work_dir = dir, memtx_use_mvcc_engine = true, memtx_memory = 128 * 1024 * 1024,
            vinyl_memory = 32 * 1024 * 1024, vinyl_cache = 0, wal_mode = 'write', checkpoint_interval = 0,
            replication_synchro_quorum = 1, replication_synchro_timeout = 1000, election_mode = 'off',
            txn_isolation = 'read-confirmed', log_level = 3}
end
local WRITTEN = dir .. '/written'
local NAME = 'test.build_replay'

if stage == 'write' then
    cfg()
    box.ctl.promote()
    -- Only the builds are under test: the module is not initialized, which
    -- would go on creating its own spaces in the background meanwhile. A
    -- build's barrier writes _tarn_meta.
    local tarn = require('tarn')
    tarn.cfg.sync = true
    box.schema.space.create('_tarn_meta', {is_sync = true, format = {{'key', 'string'},
                                                                     {'value', 'any', is_nullable = true}}})
    box.space._tarn_meta:create_index('pk', {parts = {'key'}})
    if control == 'no-barrier' then tarn.build_barrier = function() end end
    -- (The quorum check before each build counts no replicas here.)
    tarn.quorum_view = function() return {replication = {}, ro = box.info.ro, quorum = 1} end
    local v = box.schema.space.create(NAME, {engine = 'vinyl', is_sync = true})
    v:create_index('primary', {parts = {{1, 'unsigned'}}})
    local m = box.schema.space.create(NAME .. '_write', {is_sync = true})
    m:create_index('primary', {parts = {{1, 'unsigned'}}})
    local reached = false
    box.space._index:on_replace(function(_, new)
        if new ~= nil and new[1] == v.id and new[3] == 'a' then reached = true end
    end)

    box.cfg{replication_synchro_quorum = 2}
    local writer = fiber.new(function() m:replace{1} end)
    writer:set_joinable(true)
    local deadline = fiber.clock() + 5
    while box.info.synchro.queue.len == 0 and fiber.clock() < deadline do fiber.sleep(0.01) end
    check('a write waits for its quorum', box.info.synchro.queue.len == 1)

    -- Two indexes in a row, as an ALTER or the engine copy builds them.
    local built = {}
    local builder = fiber.new(function()
        built.a = {pcall(tarn.build_native_index, v, 'a', {parts = {{2, 'unsigned', is_nullable = true}},
                                                           unique = false})}
        built.b = {pcall(tarn.build_native_index, v, 'b', {parts = {{3, 'unsigned', is_nullable = true}},
                                                           unique = false})}
    end)
    builder:set_joinable(true)
    deadline = fiber.clock() + 5
    while not reached and fiber.clock() < deadline do fiber.sleep(0.01) end
    -- (From its DDL statement on, the build does not yield until it commits.)
    fiber.sleep(0.1)
    check('the first build commits behind the waiting write', reached and built.a == nil, built)
    box.cfg{replication_synchro_quorum = 1}
    writer:join()
    builder:join()
    check('both builds commit once the write is confirmed',
          built.a[1] == true and built.b[1] == true and v.index.a ~= nil and v.index.b ~= nil
          and m:get{1} ~= nil, built)
    if failed == 0 then
        local f = fio.open(WRITTEN, {'O_CREAT', 'O_WRONLY'}, tonumber('644', 8))
        f:close()
    end
    finish()
elseif stage == 'recover' then
    check('the write stage ran', fio.path.exists(WRITTEN))
    if failed > 0 then finish() end
    -- (Runs while box.cfg replays: it yields where it waits.)
    fiber.create(function()
        fiber.sleep(5)
        check(control == 'barrier' and 'the replay finishes' or
              'without the barrier, the replay stops at the second index (control)', control == 'no-barrier')
        finish()
    end)
    cfg()
    check(control == 'barrier' and 'the replay finishes' or
          'without the barrier, the replay stops at the second index (control)', control == 'barrier',
          'the control replayed its WAL: the WAL lacks the stale flag, or Tarantool no longer holds it')
    local v = box.space[NAME]
    check('... with both indexes', v ~= nil and v.index.a ~= nil and v.index.b ~= nil)
    finish()
end
error('unknown stage ' .. stage)
