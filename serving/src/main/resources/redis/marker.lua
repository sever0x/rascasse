-- The run guard shared by every script on a session's keys. The stores put this text in front of
-- each script when they load it, so the check lives in this one file. It defines locals and
-- functions only; nothing here runs until the script after it calls them.
--
-- KEYS[1] lb:{sessionKey}          hash: driverNumber -> JSON EnrichedRow
-- KEYS[2] lb:{sessionKey}:ver      hash: driverNumber -> version
-- KEYS[3] lb:{sessionKey}:run      string: runId of the current run, epoch millis
-- KEYS[4] lb:{sessionKey}:state    hash: ver, json -> SessionState
-- KEYS[5] lb:{sessionKey}:results  hash: ver, json -> SessionResults
-- KEYS[6] lb:{sessionKey}:feed     zset: eventTime epoch millis -> JSON FeedEvent
-- KEYS[7] lb:{sessionKey}:laps     hash: driverNumber -> JSON LapProgress
-- KEYS[8] lb:{sessionKey}:laps:ver hash: driverNumber -> version
--
-- All run comparisons are numeric (tonumber): a marker of "999" must lose to a run of "1000",
-- which a string compare would get backwards.
-- A caller with fewer keys would wipe only the data keys it named and leave the rest of the old run
-- beside the new one, so the call fails before anything is read or written.
assert(#KEYS == 8, 'session scripts take eight keys, got ' .. #KEYS)

local markerKey = KEYS[3]
local dataKeys = { KEYS[1], KEYS[2], KEYS[4], KEYS[5], KEYS[6], KEYS[7], KEYS[8] }

local function wipeData()
	for _, key in ipairs(dataKeys) do
		redis.call('DEL', key)
	end
end

-- PEXPIRE on a key that does not exist is a no-op, so this touches only the keys the session has.
-- It runs after every write: SET and DEL leave a key with no TTL.
local function refreshTtl(ttlMillis)
	redis.call('PEXPIRE', markerKey, ttlMillis)
	for _, key in ipairs(dataKeys) do
		redis.call('PEXPIRE', key, ttlMillis)
	end
end

-- Compares a record's runId with the marker. Returns 'NEW_RUN' after it wiped all seven data keys
-- and raised the marker, 'REFUSED' for an older run, or nil for the current run. After 'NEW_RUN'
-- the caller writes its record and calls refreshTtl, which gives the marker its TTL back.
local function guardRun(runIdText)
	local runId = tonumber(runIdText)
	local markerRaw = redis.call('GET', markerKey)
	local marker = markerRaw and tonumber(markerRaw) or nil

	if marker == nil or runId > marker then
		wipeData()
		-- runIdText verbatim, not the Lua number runId: tostring on a double uses %.14g, which is
		-- exact for today's 13-digit millisecond values only by luck and would round a wider one.
		redis.call('SET', markerKey, runIdText)
		return 'NEW_RUN'
	end

	if runId < marker then
		return 'REFUSED'
	end

	return nil
end
