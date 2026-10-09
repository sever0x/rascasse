-- Drops the session's seven data keys and raises the marker by one. Runs behind marker.lua, which
-- lists KEYS and defines wipeData.
--
-- A straggler of the run just reset - carrying the old runId - is then refused by every apply
-- script rather than repopulating the session. KEEPTTL leaves the marker's remaining TTL alone: a
-- reset is not new traffic on this session.
wipeData()

local markerRaw = redis.call('GET', markerKey)
if markerRaw then
	-- string.format('%d', ...), not the bare Lua number: SET would otherwise print it with
	-- tostring's %.14g, exact for today's millisecond values only by luck of their width.
	redis.call('SET', markerKey, string.format('%d', tonumber(markerRaw) + 1), 'KEEPTTL')
end

return 'OK'
