package io.github.sever0x.opentelemetry.serving.store;

import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.FeedKind;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A {@code null} script result fails with the script and the session in the message, as for rows. */
class RedisSessionStoreNullResultTest {

	private static final Instant RUN = Instant.parse("2026-09-30T09:00:00Z");

	@Test
	void applyFeedEventFailsWithTheSessionInTheMessageWhenTheScriptReturnsNoResult() {
		StringRedisTemplate redisTemplate = new StringRedisTemplate() {
			@Override
			public <T> T execute(RedisScript<T> script, List<String> keys, Object... args) {
				return null;
			}
		};
		RedisSessionStore store = new RedisSessionStore(redisTemplate);
		FeedEvent event = new FeedEvent(9094, RUN, "a", RUN, FeedKind.OTHER, null, List.of(), null, null, null,
				null, null, null, null);

		assertThatThrownBy(() -> store.applyFeedEvent(event))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("apply_feed.lua")
				.hasMessageContaining("9094");
	}
}
