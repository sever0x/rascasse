-- KEYS[1] lb:{sessionKey}       hash: driverNumber -> JSON EnrichedRow
-- KEYS[2] lb:{sessionKey}:ver   hash: driverNumber -> version
-- KEYS[3] lb:{sessionKey}:run   string: runId of the current run, epoch millis
--
-- ARGV[1] driverNumber
-- ARGV[2] runId of the row, epoch millis
-- ARGV[3] version of the row
-- ARGV[4] JSON body of the row
-- ARGV[5] TTL to set on all three keys, in milliseconds
--
-- Returns one of NEW_RUN, APPLIED, REFUSED. All comparisons are numeric (tonumber): a marker of
-- "999" must lose to a row carrying "1000", which a string compare would get backwards.
local hashKey = KEYS[1]
local verKey = KEYS[2]
local markerKey = KEYS[3]

local driverNumber = ARGV[1]
local runId = tonumber(ARGV[2])
local version = tonumber(ARGV[3])
local json = ARGV[4]
local ttlMillis = ARGV[5]

local function refreshTtl()
	redis.call('PEXPIRE', hashKey, ttlMillis)
	redis.call('PEXPIRE', verKey, ttlMillis)
	redis.call('PEXPIRE', markerKey, ttlMillis)
end

local function writeRow()
	redis.call('HSET', hashKey, driverNumber, json)
	redis.call('HSET', verKey, driverNumber, version)
end

local markerRaw = redis.call('GET', markerKey)
local marker = markerRaw and tonumber(markerRaw) or nil

if marker == nil or runId > marker then
	redis.call('DEL', hashKey)
	redis.call('DEL', verKey)
	-- ARGV[2] verbatim, not the Lua number runId: tostring on a double uses %.14g, which is exact
	-- for today's 13-digit millisecond values only by luck and would round a wider one silently.
	redis.call('SET', markerKey, ARGV[2])
	writeRow()
	refreshTtl()
	return 'NEW_RUN'
end

if runId < marker then
	return 'REFUSED'
end

local storedVersionRaw = redis.call('HGET', verKey, driverNumber)
local storedVersion = storedVersionRaw and tonumber(storedVersionRaw) or nil
local storedJson = redis.call('HGET', hashKey, driverNumber)

if storedVersion == nil or version > storedVersion or (version == storedVersion and storedJson ~= json) then
	writeRow()
	refreshTtl()
	return 'APPLIED'
end

return 'REFUSED'
