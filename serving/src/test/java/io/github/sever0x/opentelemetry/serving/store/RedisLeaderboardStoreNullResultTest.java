package io.github.sever0x.opentelemetry.serving.store;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code null} script result must not reach {@link ApplyResult#valueOf}: that throws a bare
 * {@code NullPointerException} with no session or driver in it, and the caller
 * ({@code EnrichedListener}, under {@code KafkaErrorHandlerConfig}'s unlimited retry) would then
 * stall the partition on an exception nobody can trace back to a row.
 */
class RedisLeaderboardStoreNullResultTest {

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	@Test
	void applyFailsWithASessionAndDriverInTheMessageWhenTheScriptReturnsNoResult() {
		StringRedisTemplate redisTemplate = new StringRedisTemplate() {
			@Override
			public <T> T execute(RedisScript<T> script, List<String> keys, Object... args) {
				return null;
			}
		};
		RedisLeaderboardStore store = new RedisLeaderboardStore(redisTemplate);
		EnrichedRow row = new EnrichedRow(9094, 44, RUN, 1, RUN,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 0, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);

		assertThatThrownBy(() -> store.apply(row))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("9094")
				.hasMessageContaining("44");
	}
}
