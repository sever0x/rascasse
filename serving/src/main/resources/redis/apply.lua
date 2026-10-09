-- Applies one EnrichedRow. Runs behind marker.lua, which lists KEYS and defines guardRun.
--
-- ARGV[1] driverNumber
-- ARGV[2] runId of the row, epoch millis
-- ARGV[3] version of the row
-- ARGV[4] JSON body of the row
-- ARGV[5] TTL to set on the session's keys, in milliseconds
--
-- Returns one of NEW_RUN, APPLIED, REFUSED.
local hashKey = KEYS[1]
local verKey = KEYS[2]

local driverNumber = ARGV[1]
local version = tonumber(ARGV[3])
local json = ARGV[4]
local ttlMillis = ARGV[5]

local function writeRow()
	redis.call('HSET', hashKey, driverNumber, json)
	redis.call('HSET', verKey, driverNumber, version)
end

local run = guardRun(ARGV[2])
if run == 'NEW_RUN' then
	writeRow()
	refreshTtl(ttlMillis)
	return 'NEW_RUN'
end
if run == 'REFUSED' then
	return 'REFUSED'
end

local storedVersionRaw = redis.call('HGET', verKey, driverNumber)
local storedVersion = storedVersionRaw and tonumber(storedVersionRaw) or nil
local storedJson = redis.call('HGET', hashKey, driverNumber)

if storedVersion == nil or version > storedVersion or (version == storedVersion and storedJson ~= json) then
	writeRow()
	refreshTtl(ttlMillis)
	return 'APPLIED'
end

return 'REFUSED'
