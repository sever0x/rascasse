-- Adds one FeedEvent to lb:{sessionKey}:feed. Runs behind marker.lua, which lists KEYS and defines
-- guardRun.
--
-- ARGV[1] runId of the event, epoch millis
-- ARGV[2] eventTime of the event, epoch millis - the score
-- ARGV[3] JSON body of the event - the member
-- ARGV[4] the most events the feed keeps
-- ARGV[5] TTL to set on the session's keys, in milliseconds
--
-- Returns one of NEW_RUN, APPLIED, REFUSED. An event does not change after it appears, and a repeat
-- carries the same JSON, so ZADD NX of the same member is the whole deduplication.
local feedKey = KEYS[6]

local member = ARGV[3]
local cap = tonumber(ARGV[4])
local ttlMillis = ARGV[5]

local run = guardRun(ARGV[1])
if run == 'NEW_RUN' then
	redis.call('ZADD', feedKey, 'NX', ARGV[2], member)
	refreshTtl(ttlMillis)
	return 'NEW_RUN'
end
if run == 'REFUSED' then
	return 'REFUSED'
end

if redis.call('ZADD', feedKey, 'NX', ARGV[2], member) == 0 then
	return 'REFUSED'
end

-- Keeps the cap newest events by score. An event older than all of them goes at once, and it is
-- not reported as written.
redis.call('ZREMRANGEBYRANK', feedKey, 0, -(cap + 1))
refreshTtl(ttlMillis)
if not redis.call('ZSCORE', feedKey, member) then
	return 'REFUSED'
end

return 'APPLIED'
