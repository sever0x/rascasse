package io.github.sever0x.opentelemetry.serving.store;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * The read-model on Redis: three keys per session (a row hash, a version hash, a run marker) and
 * two Lua scripts, {@code apply.lua} and {@code reset.lua}, that make a compare-and-write one atomic
 * step - two clients racing to apply the same driver can never leave a lower version stored.
 *
 * <p>All three keys carry a 24-hour TTL, refreshed on every write. {@code apply} raises it fresh;
 * {@code reset} leaves it alone, since a reset is not new traffic on the session.
 */
@Repository
public class RedisLeaderboardStore implements LeaderboardStore {

	private static final Duration TTL = Duration.ofHours(24);

	private final StringRedisTemplate redisTemplate;

	private final JsonMapper jsonMapper = JsonMapper.builder().findAndAddModules().build();

	private final DefaultRedisScript<String> applyScript = script("redis/apply.lua");

	private final DefaultRedisScript<String> resetScript = script("redis/reset.lua");

	public RedisLeaderboardStore(StringRedisTemplate redisTemplate) {
		this.redisTemplate = redisTemplate;
	}

	private static DefaultRedisScript<String> script(String location) {
		DefaultRedisScript<String> script = new DefaultRedisScript<>();
		script.setLocation(new ClassPathResource(location));
		script.setResultType(String.class);
		return script;
	}

	@Override
	public ApplyResult apply(EnrichedRow row) {
		String json = jsonMapper.writeValueAsString(row);
		String result = redisTemplate.execute(applyScript, keysFor(row.sessionKey()),
				String.valueOf(row.driverNumber()),
				String.valueOf(row.runId().toEpochMilli()),
				String.valueOf(row.version()),
				json,
				String.valueOf(TTL.toMillis()));
		if (result == null) {
			throw new IllegalStateException(
					"apply.lua returned no result for session " + row.sessionKey() + " driver " + row.driverNumber());
		}
		return ApplyResult.valueOf(result);
	}

	@Override
	public List<EnrichedRow> snapshot(long sessionKey) {
		HashOperations<String, String, String> rows = redisTemplate.opsForHash();
		Map<String, String> raw = rows.entries(hashKey(sessionKey));
		return raw.values().stream()
				.map(json -> jsonMapper.readValue(json, EnrichedRow.class))
				.sorted(Comparator.comparing(EnrichedRow::position, Comparator.nullsLast(Comparator.naturalOrder()))
						.thenComparing(EnrichedRow::driverNumber))
				.toList();
	}

	@Override
	public void resetSession(long sessionKey) {
		redisTemplate.execute(resetScript, keysFor(sessionKey));
	}

	private static List<String> keysFor(long sessionKey) {
		return List.of(hashKey(sessionKey), verKey(sessionKey), markerKey(sessionKey));
	}

	private static String hashKey(long sessionKey) {
		return "lb:" + sessionKey;
	}

	private static String verKey(long sessionKey) {
		return "lb:" + sessionKey + ":ver";
	}

	private static String markerKey(long sessionKey) {
		return "lb:" + sessionKey + ":run";
	}
}
