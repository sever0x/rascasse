package io.github.sever0x.opentelemetry.serving.store;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * The session read-model on Redis: {@code lb:{k}:state} and {@code lb:{k}:results} are hashes of
 * {@code ver} and {@code json}, {@code lb:{k}:feed} is a sorted set scored by event time in epoch
 * milliseconds. {@code lb:{k}:laps} and {@code lb:{k}:laps:ver} hold each driver's open lap and its
 * version, the way the rows are held. Each write is one Lua script behind {@code marker.lua}, the same run guard the rows
 * use.
 *
 * <p>The feed has no version: an event does not change after it appears, and a repeat carries the
 * same JSON, so {@code ZADD NX} of the same member is the whole deduplication. The JSON is this
 * store's own serialization of the record, so it depends on the record's values and field order,
 * not on the bytes the processor sent.
 */
@Repository
public class RedisSessionStore implements SessionStore {

	static final int FEED_CAP = 1000;

	private static final String JSON_FIELD = "json";

	private final StringRedisTemplate redisTemplate;

	private final JsonMapper jsonMapper = JsonMapper.builder().findAndAddModules().build();

	private final DefaultRedisScript<String> stateScript = SessionScripts.withMarker("redis/apply_state.lua");

	private final DefaultRedisScript<String> resultsScript = SessionScripts.withMarker("redis/apply_results.lua");

	private final DefaultRedisScript<String> feedScript = SessionScripts.withMarker("redis/apply_feed.lua");

	private final DefaultRedisScript<String> lapsScript = SessionScripts.withMarker("redis/apply_laps.lua");

	public RedisSessionStore(StringRedisTemplate redisTemplate) {
		this.redisTemplate = redisTemplate;
	}

	@Override
	public ApplyResult applyState(SessionState state) {
		return run(stateScript, "apply_state.lua", state.sessionKey(),
				String.valueOf(state.runId().toEpochMilli()),
				String.valueOf(state.version()),
				jsonMapper.writeValueAsString(state),
				String.valueOf(SessionKeys.TTL.toMillis()));
	}

	@Override
	public ApplyResult applyResults(SessionResults results) {
		return run(resultsScript, "apply_results.lua", results.sessionKey(),
				String.valueOf(results.runId().toEpochMilli()),
				String.valueOf(results.version()),
				jsonMapper.writeValueAsString(results),
				String.valueOf(SessionKeys.TTL.toMillis()));
	}

	@Override
	public ApplyResult applyFeedEvent(FeedEvent event) {
		return run(feedScript, "apply_feed.lua", event.sessionKey(),
				String.valueOf(event.runId().toEpochMilli()),
				String.valueOf(event.eventTime().toEpochMilli()),
				jsonMapper.writeValueAsString(event),
				String.valueOf(FEED_CAP),
				String.valueOf(SessionKeys.TTL.toMillis()));
	}

	@Override
	public ApplyResult applyLaps(LapProgress progress) {
		return run(lapsScript, "apply_laps.lua", progress.sessionKey(),
				String.valueOf(progress.driverNumber()),
				String.valueOf(progress.runId().toEpochMilli()),
				String.valueOf(progress.version()),
				jsonMapper.writeValueAsString(progress),
				String.valueOf(SessionKeys.TTL.toMillis()));
	}

	@Override
	public List<LapProgress> laps(long sessionKey) {
		return redisTemplate.<String, String>opsForHash().values(SessionKeys.laps(sessionKey)).stream()
				.map(json -> jsonMapper.readValue(json, LapProgress.class))
				.toList();
	}

	@Override
	public List<FeedEvent> feedSnapshot(long sessionKey, int limit) {
		if (limit <= 0) {
			return List.of();
		}
		Set<String> members = redisTemplate.opsForZSet().range(SessionKeys.feed(sessionKey), -limit, -1);
		if (members == null) {
			return List.of();
		}
		return members.stream()
				.map(json -> jsonMapper.readValue(json, FeedEvent.class))
				.toList();
	}

	@Override
	public Optional<SessionState> state(long sessionKey) {
		return read(SessionKeys.state(sessionKey)).map(json -> jsonMapper.readValue(json, SessionState.class));
	}

	@Override
	public Optional<SessionResults> results(long sessionKey) {
		return read(SessionKeys.results(sessionKey)).map(json -> jsonMapper.readValue(json, SessionResults.class));
	}

	@Override
	public Optional<Instant> run(long sessionKey) {
		return Optional.ofNullable(redisTemplate.opsForValue().get(SessionKeys.marker(sessionKey)))
				.map(marker -> Instant.ofEpochMilli(Long.parseLong(marker)));
	}

	private Optional<String> read(String key) {
		return Optional.ofNullable(redisTemplate.<String, String>opsForHash().get(key, JSON_FIELD));
	}

	private ApplyResult run(DefaultRedisScript<String> script, String name, long sessionKey, Object... args) {
		String result = redisTemplate.execute(script, SessionKeys.all(sessionKey), args);
		if (result == null) {
			throw new IllegalStateException(name + " returned no result for session " + sessionKey);
		}
		return ApplyResult.valueOf(result);
	}
}
