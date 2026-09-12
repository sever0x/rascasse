-- KEYS[1] lb:{sessionKey}       hash: driverNumber -> JSON EnrichedRow
-- KEYS[2] lb:{sessionKey}:ver   hash: driverNumber -> version
-- KEYS[3] lb:{sessionKey}:run   string: runId of the current run, epoch millis
--
-- Drops every row of the session and raises the marker by one, so a straggler of the run just
-- reset - carrying the old runId - is refused by apply.lua rather than repopulating the table.
-- KEEPTTL leaves the marker's remaining TTL alone: a reset is not new traffic on this session.
local hashKey = KEYS[1]
local verKey = KEYS[2]
local markerKey = KEYS[3]

redis.call('DEL', hashKey)
redis.call('DEL', verKey)

local markerRaw = redis.call('GET', markerKey)
if markerRaw then
	-- string.format('%d', ...), not the bare Lua number: SET would otherwise print it with
	-- tostring's %.14g, exact for today's millisecond values only by luck of their width.
	redis.call('SET', markerKey, string.format('%d', tonumber(markerRaw) + 1), 'KEEPTTL')
end

return 'OK'
