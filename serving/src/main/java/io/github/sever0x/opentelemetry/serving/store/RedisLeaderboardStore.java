package io.github.sever0x.opentelemetry.serving.store;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * The rows on Redis: a row hash and a version hash per session, under the run marker the session's
 * other keys share. Two Lua scripts, {@code apply.lua} and {@code reset.lua}, make a compare-and-write
 * one atomic step - two clients racing to apply the same driver can never leave a lower version
 * stored. Both run behind {@code marker.lua} and get all eight keys of the session: the first row of a
 * newer run wipes the state, the results and the feed of the older run along with its rows.
 *
 * <p>Every key carries a 24-hour TTL, refreshed on every write. {@code apply} raises it fresh;
 * {@code reset} leaves it alone, since a reset is not new traffic on the session.
 */
@Repository
public class RedisLeaderboardStore implements LeaderboardStore {

	private final StringRedisTemplate redisTemplate;

	private final JsonMapper jsonMapper = JsonMapper.builder().findAndAddModules().build();

	private final DefaultRedisScript<String> applyScript = SessionScripts.withMarker("redis/apply.lua");

	private final DefaultRedisScript<String> resetScript = SessionScripts.withMarker("redis/reset.lua");

	public RedisLeaderboardStore(StringRedisTemplate redisTemplate) {
		this.redisTemplate = redisTemplate;
	}

	@Override
	public ApplyResult apply(EnrichedRow row) {
		String json = jsonMapper.writeValueAsString(row);
		String result = redisTemplate.execute(applyScript, SessionKeys.all(row.sessionKey()),
				String.valueOf(row.driverNumber()),
				String.valueOf(row.runId().toEpochMilli()),
				String.valueOf(row.version()),
				json,
				String.valueOf(SessionKeys.TTL.toMillis()));
		if (result == null) {
			throw new IllegalStateException(
					"apply.lua returned no result for session " + row.sessionKey() + " driver " + row.driverNumber());
		}
		return ApplyResult.valueOf(result);
	}

	@Override
	public List<EnrichedRow> snapshot(long sessionKey) {
		HashOperations<String, String, String> rows = redisTemplate.opsForHash();
		Map<String, String> raw = rows.entries(SessionKeys.rows(sessionKey));
		return raw.values().stream()
				.map(json -> jsonMapper.readValue(json, EnrichedRow.class))
				.sorted(Comparator.comparing(EnrichedRow::position, Comparator.nullsLast(Comparator.naturalOrder()))
						.thenComparing(EnrichedRow::driverNumber))
				.toList();
	}

	@Override
	public void resetSession(long sessionKey) {
		redisTemplate.execute(resetScript, SessionKeys.all(sessionKey));
	}
}
