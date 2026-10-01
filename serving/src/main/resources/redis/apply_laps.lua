-- Applies one LapProgress. Runs behind marker.lua, which lists KEYS and defines guardRun.
--
-- ARGV[1] driverNumber
-- ARGV[2] runId of the progress, epoch millis
-- ARGV[3] version of the progress
-- ARGV[4] JSON body of the progress
-- ARGV[5] TTL to set on the session's keys, in milliseconds
--
-- Returns one of NEW_RUN, APPLIED, REFUSED. A higher version is written; an equal version only when
-- the body differs.
local lapsKey = KEYS[7]
local verKey = KEYS[8]

local driverNumber = ARGV[1]
local version = tonumber(ARGV[3])
local json = ARGV[4]
local ttlMillis = ARGV[5]

local function writeLaps()
	redis.call('HSET', lapsKey, driverNumber, json)
	redis.call('HSET', verKey, driverNumber, version)
end

local run = guardRun(ARGV[2])
if run == 'NEW_RUN' then
	writeLaps()
	refreshTtl(ttlMillis)
	return 'NEW_RUN'
end
if run == 'REFUSED' then
	return 'REFUSED'
end

local storedVersionRaw = redis.call('HGET', verKey, driverNumber)
local storedVersion = storedVersionRaw and tonumber(storedVersionRaw) or nil
local storedJson = redis.call('HGET', lapsKey, driverNumber)

if storedVersion == nil or version > storedVersion or (version == storedVersion and storedJson ~= json) then
	writeLaps()
	refreshTtl(ttlMillis)
	return 'APPLIED'
end

return 'REFUSED'
