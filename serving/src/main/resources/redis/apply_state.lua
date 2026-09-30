-- Applies one SessionState to lb:{sessionKey}:state. Runs behind marker.lua, which lists KEYS and
-- defines guardRun.
--
-- ARGV[1] runId of the state, epoch millis
-- ARGV[2] version of the state
-- ARGV[3] JSON body of the state
-- ARGV[4] TTL to set on the session's keys, in milliseconds
--
-- Returns one of NEW_RUN, APPLIED, REFUSED. A higher version is written; an equal version only when
-- the body differs.
local stateKey = KEYS[4]

local version = tonumber(ARGV[2])
local json = ARGV[3]
local ttlMillis = ARGV[4]

local function writeState()
	redis.call('HSET', stateKey, 'ver', ARGV[2], 'json', json)
end

local run = guardRun(ARGV[1])
if run == 'NEW_RUN' then
	writeState()
	refreshTtl(ttlMillis)
	return 'NEW_RUN'
end
if run == 'REFUSED' then
	return 'REFUSED'
end

local stored = redis.call('HMGET', stateKey, 'ver', 'json')
local storedVersion = stored[1] and tonumber(stored[1]) or nil

if storedVersion == nil or version > storedVersion or (version == storedVersion and stored[2] ~= json) then
	writeState()
	refreshTtl(ttlMillis)
	return 'APPLIED'
end

return 'REFUSED'
