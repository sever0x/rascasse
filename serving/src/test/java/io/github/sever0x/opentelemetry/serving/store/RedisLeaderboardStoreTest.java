package io.github.sever0x.opentelemetry.serving.store;

import com.redis.testcontainers.RedisContainer;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/** The store built on the two scripts: the JSON round trip, the sort, and the reset. */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
		"spring.kafka.listener.auto-startup=false",
		"serving.bucket=test-bucket"
})
class RedisLeaderboardStoreTest {

	@Container
	@ServiceConnection
	static RedisContainer redis = new RedisContainer(DockerImageName.parse("redis:7.4-alpine"));

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	private static final AtomicLong SESSION_SEQUENCE = new AtomicLong(600_000);

	@Autowired
	LeaderboardStore store;

	private static long nextSession() {
		return SESSION_SEQUENCE.incrementAndGet();
	}

	private static EnrichedRow row(long sessionKey, int driverNumber, Integer position, long version) {
		return new EnrichedRow(sessionKey, driverNumber, RUN, version, RUN,
				"C" + driverNumber, null, null, null, position, 0, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);
	}

	@Test
	void snapshotSortsByPositionWithNullsLastThenByDriverNumber() {
		long session = nextSession();
		store.apply(row(session, 44, 2, 1));
		store.apply(row(session, 1, 1, 1));
		store.apply(row(session, 99, null, 1));

		List<EnrichedRow> rows = store.snapshot(session);

		assertThat(rows).extracting(EnrichedRow::driverNumber).containsExactly(1, 44, 99);
	}

	@Test
	void snapshotRoundTripsEveryFieldIncludingNulls() {
		long session = nextSession();
		EnrichedRow full = new EnrichedRow(session, 44, RUN, 3, RUN.plusSeconds(5),
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 1, "+3.201", 12, "1:24.594", "MEDIUM", 8,
				null, null, null, null, null, null, null, null, null, null, null, null);

		store.apply(full);

		assertThat(store.snapshot(session)).containsExactly(full);
	}

	@Test
	void resetSessionEmptiesTheSnapshot() {
		long session = nextSession();
		store.apply(row(session, 1, 1, 1));

		store.resetSession(session);

		assertThat(store.snapshot(session)).isEmpty();
	}

	@Test
	void applyReturnsTheScriptResult() {
		long session = nextSession();

		assertThat(store.apply(row(session, 1, 1, 1))).isEqualTo(ApplyResult.NEW_RUN);
		assertThat(store.apply(row(session, 1, 1, 2))).isEqualTo(ApplyResult.APPLIED);
		assertThat(store.apply(row(session, 1, 1, 1))).isEqualTo(ApplyResult.REFUSED);
	}
}
