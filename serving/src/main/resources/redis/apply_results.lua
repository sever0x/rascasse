-- Applies one SessionResults to lb:{sessionKey}:results. Runs behind marker.lua, which lists KEYS and
-- defines guardRun.
--
-- ARGV[1] runId of the results, epoch millis
-- ARGV[2] version of the results
-- ARGV[3] JSON body of the results
-- ARGV[4] TTL to set on the session's keys, in milliseconds
--
-- Returns one of NEW_RUN, APPLIED, REFUSED. A higher version is written; an equal version only when
-- the body differs.
local resultsKey = KEYS[5]

local version = tonumber(ARGV[2])
local json = ARGV[3]
local ttlMillis = ARGV[4]

local function writeResults()
	redis.call('HSET', resultsKey, 'ver', ARGV[2], 'json', json)
end

local run = guardRun(ARGV[1])
if run == 'NEW_RUN' then
	writeResults()
	refreshTtl(ttlMillis)
	return 'NEW_RUN'
end
if run == 'REFUSED' then
	return 'REFUSED'
end

local stored = redis.call('HMGET', resultsKey, 'ver', 'json')
local storedVersion = stored[1] and tonumber(stored[1]) or nil

if storedVersion == nil or version > storedVersion or (version == storedVersion and stored[2] ~= json) then
	writeResults()
	refreshTtl(ttlMillis)
	return 'APPLIED'
end

return 'REFUSED'
