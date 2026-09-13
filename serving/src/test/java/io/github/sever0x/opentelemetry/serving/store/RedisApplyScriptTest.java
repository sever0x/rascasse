package io.github.sever0x.opentelemetry.serving.store;

import com.redis.testcontainers.RedisContainer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The two Lua scripts on a real Redis, called directly with the arguments {@code RedisLeaderboardStore}
 * sends - not through the store, so a defect in the store cannot hide a defect in the script.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
		"spring.kafka.listener.auto-startup=false",
		"serving.bucket=test-bucket"
})
class RedisApplyScriptTest {

	@Container
	@ServiceConnection
	static RedisContainer redis = new RedisContainer(DockerImageName.parse("redis:7.4-alpine"));

	private static final String TTL_MILLIS = String.valueOf(Duration.ofHours(24).toMillis());

	private static final AtomicLong SESSION_SEQUENCE = new AtomicLong(500_000);

	@Autowired
	StringRedisTemplate redisTemplate;

	private DefaultRedisScript<String> applyScript;

	private DefaultRedisScript<String> resetScript;

	@BeforeEach
	void loadScripts() {
		applyScript = script("redis/apply.lua");
		resetScript = script("redis/reset.lua");
	}

	private static DefaultRedisScript<String> script(String location) {
		DefaultRedisScript<String> script = new DefaultRedisScript<>();
		script.setLocation(new ClassPathResource(location));
		script.setResultType(String.class);
		return script;
	}

	private String apply(long sessionKey, int driverNumber, long runIdMillis, long version, String json) {
		return redisTemplate.execute(applyScript, keys(sessionKey),
				String.valueOf(driverNumber), String.valueOf(runIdMillis), String.valueOf(version), json, TTL_MILLIS);
	}

	private void reset(long sessionKey) {
		redisTemplate.execute(resetScript, keys(sessionKey));
	}

	private static List<String> keys(long sessionKey) {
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

	private static long nextSession() {
		return SESSION_SEQUENCE.incrementAndGet();
	}

	@Test
	void firstRowOfASessionIsNewRun() {
		long session = nextSession();

		assertThat(apply(session, 1, 1000, 1, "{\"v\":1}")).isEqualTo("NEW_RUN");
		assertThat(redisTemplate.opsForValue().get(markerKey(session))).isEqualTo("1000");
	}

	@Test
	void rowOlderThanTheMarkerIsRefused() {
		long session = nextSession();
		apply(session, 1, 2000, 1, "{\"v\":1}");

		assertThat(apply(session, 1, 1000, 1, "{\"v\":2}")).isEqualTo("REFUSED");
		assertThat(redisTemplate.<String, String>opsForHash().get(hashKey(session), "1")).isEqualTo("{\"v\":1}");
	}

	@Test
	void newerRunWipesRowsAndVersionsAndIsNewRun() {
		long session = nextSession();
		apply(session, 1, 1000, 1, "{\"d\":1}");
		apply(session, 2, 1000, 1, "{\"d\":2}");

		assertThat(apply(session, 1, 2000, 1, "{\"d\":1,\"r\":2}")).isEqualTo("NEW_RUN");
		assertThat(redisTemplate.<String, String>opsForHash().hasKey(hashKey(session), "2")).isFalse();
		assertThat(redisTemplate.<String, String>opsForHash().hasKey(verKey(session), "2")).isFalse();
	}

	@Test
	void higherVersionIsApplied() {
		long session = nextSession();
		apply(session, 1, 1000, 1, "{\"v\":1}");

		assertThat(apply(session, 1, 1000, 2, "{\"v\":2}")).isEqualTo("APPLIED");
		assertThat(redisTemplate.<String, String>opsForHash().get(hashKey(session), "1")).isEqualTo("{\"v\":2}");
	}

	@Test
	void lowerVersionIsRefused() {
		long session = nextSession();
		apply(session, 1, 1000, 5, "{\"v\":5}");

		assertThat(apply(session, 1, 1000, 2, "{\"v\":2}")).isEqualTo("REFUSED");
		assertThat(redisTemplate.<String, String>opsForHash().get(hashKey(session), "1")).isEqualTo("{\"v\":5}");
	}

	@Test
	void equalVersionWithTheSameBodyIsRefused() {
		long session = nextSession();
		apply(session, 1, 1000, 3, "{\"v\":3}");

		assertThat(apply(session, 1, 1000, 3, "{\"v\":3}")).isEqualTo("REFUSED");
	}

	@Test
	void equalVersionWithADifferentBodyIsApplied() {
		long session = nextSession();
		apply(session, 1, 1000, 3, "{\"v\":3}");

		assertThat(apply(session, 1, 1000, 3, "{\"v\":3,\"extra\":true}")).isEqualTo("APPLIED");
		assertThat(redisTemplate.<String, String>opsForHash().get(hashKey(session), "1")).isEqualTo("{\"v\":3,\"extra\":true}");
	}

	/** "1000" sorts before "999" as text; only a numeric compare gets this right. */
	@Test
	void runIdIsComparedAsANumber() {
		long session = nextSession();
		apply(session, 1, 999, 1, "{\"v\":1}");

		assertThat(apply(session, 1, 1000, 1, "{\"v\":2}")).isEqualTo("NEW_RUN");
	}

	@Test
	void allThreeKeysGetATtlOfAboutADay() {
		long session = nextSession();
		apply(session, 1, 1000, 1, "{\"v\":1}");

		long aDayInSeconds = Duration.ofHours(24).toSeconds();
		assertThat(redisTemplate.getExpire(hashKey(session))).isBetween(aDayInSeconds - 60, aDayInSeconds);
		assertThat(redisTemplate.getExpire(verKey(session))).isBetween(aDayInSeconds - 60, aDayInSeconds);
		assertThat(redisTemplate.getExpire(markerKey(session))).isBetween(aDayInSeconds - 60, aDayInSeconds);
	}

	@Test
	void resetKeepsTheTtlOfTheMarker() {
		long session = nextSession();
		apply(session, 1, 1000, 1, "{\"v\":1}");
		Long before = redisTemplate.getExpire(markerKey(session));

		reset(session);

		Long after = redisTemplate.getExpire(markerKey(session));
		assertThat(after).isLessThanOrEqualTo(before).isGreaterThan(before - 5);
	}

	@Test
	void resetKeepsTheMarkerAboveTheOldRun() {
		long session = nextSession();
		apply(session, 1, 1000, 1, "{\"v\":1}");

		reset(session);

		assertThat(apply(session, 1, 1000, 2, "{\"v\":2}")).isEqualTo("REFUSED");
		assertThat(apply(session, 1, 1001, 1, "{\"v\":\"new\"}")).isNotEqualTo("REFUSED");
	}

	@Test
	void twoSessionsDoNotShareTheGuard() {
		long a = nextSession();
		long b = nextSession();
		apply(a, 1, 5000, 1, "{\"s\":\"a\"}");

		assertThat(apply(b, 1, 1000, 1, "{\"s\":\"b\"}")).isEqualTo("NEW_RUN");
	}

	/**
	 * 18 digits exceed a double's exact integer range (~2^53): a script that stores the marker as a
	 * Lua number would round-trip it through {@code tostring}'s {@code %.14g} and hand back something
	 * else, e.g. {@code "1.2345678901235e+17"}. The marker must come back byte for byte.
	 */
	@Test
	void markerIsStoredVerbatimNotAsALuaNumber() {
		long session = nextSession();
		long hugeRunId = 123456789012345678L;

		assertThat(apply(session, 1, hugeRunId, 1, "{\"v\":1}")).isEqualTo("NEW_RUN");
		assertThat(redisTemplate.opsForValue().get(markerKey(session))).isEqualTo(String.valueOf(hugeRunId));
	}
}
