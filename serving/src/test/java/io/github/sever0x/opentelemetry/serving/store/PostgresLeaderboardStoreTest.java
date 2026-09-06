package io.github.sever0x.opentelemetry.serving.store;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The two non-obvious properties of the phase-3 read-model, both of which fail <em>silently</em>:
 * a monotonic upsert rejects an out-of-order event by updating zero rows, not by raising anything.
 *
 * <p>Runs against a real Postgres, not H2: {@code ON CONFLICT ... WHERE} is Postgres syntax, and a
 * test green on a dialect nobody runs in production proves nothing. It skips itself where Docker is
 * not up, so the build stays green on a laptop with Docker Desktop closed - which also means a green
 * {@code mvnw test} is not evidence these rules hold. Run it at least once with Docker up.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
		"spring.kafka.listener.auto-startup=false",
		"serving.bucket=test-bucket"
})
class PostgresLeaderboardStoreTest {

	@Container
	@ServiceConnection
	static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

	private static final long SESSION = 9094;

	private static final Instant T0 = Instant.parse("2023-05-28T12:00:00Z");

	/** Two broadcasts of the same session, an hour apart on the wall clock. */
	private static final Instant RUN_1 = Instant.parse("2026-09-06T09:00:00Z");

	private static final Instant RUN_2 = Instant.parse("2026-09-06T10:00:00Z");

	@Autowired
	LeaderboardStore store;

	@Test
	void appliesTheSameEventTwiceWithoutDamage() {
		reset();
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 1, T0, RUN_1));
		store.upsertPosition(new DriverPosition(SESSION, 1, 1, T0, RUN_1));

		assertThat(store.snapshot(SESSION))
				.singleElement()
				.extracting(LeaderboardRow::position, LeaderboardRow::eventTime)
				.containsExactly(1, T0);
	}

	@Test
	void doesNotLetAnOlderEventOverwriteANewerOne() {
		reset();
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 3, T0.plusSeconds(60), RUN_1));
		store.upsertPosition(new DriverPosition(SESSION, 1, 9, T0, RUN_1));

		assertThat(store.snapshot(SESSION))
				.singleElement()
				.extracting(LeaderboardRow::position)
				.isEqualTo(3);
	}

	@Test
	void keepsARosterEntryWithoutAPosition() {
		reset();
		store.upsertIdentity(identity(1, "VER"));
		store.upsertIdentity(identity(44, "HAM"));
		store.upsertPosition(new DriverPosition(SESSION, 44, 1, T0, RUN_1));

		List<LeaderboardRow> rows = store.snapshot(SESSION);

		// Ordered by position with nulls last, so the driver still waiting for a position event is
		// visible - by name - at the bottom rather than missing.
		assertThat(rows).extracting(LeaderboardRow::code).containsExactly("HAM", "VER");
		assertThat(rows.getLast().position()).isNull();
	}

	@Test
	void resetsOnlyItsOwnSession() {
		reset();
		long other = 9095;
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 1, T0, RUN_1));
		store.upsertIdentity(new DriverIdentity(other, 1, "VER", "Max VERSTAPPEN", "Red Bull Racing", "3671C6"));
		store.upsertPosition(new DriverPosition(other, 1, 1, T0, RUN_1));

		store.resetSession(SESSION);

		assertThat(store.snapshot(SESSION)).isEmpty();
		assertThat(store.snapshot(other)).hasSize(1);
		store.resetSession(other);
	}

	/**
	 * A reset lets a second run of the same session play again. Without it every event of the new
	 * broadcast is older than the finishing order left in the table, and the upsert drops all of them.
	 */
	@Test
	void letsASecondRunOfTheSameSessionStartOver() {
		reset();
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 1, T0.plusSeconds(7200), RUN_1));

		store.resetSession(SESSION);
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 12, T0, RUN_2));

		assertThat(store.snapshot(SESSION))
				.singleElement()
				.extracting(LeaderboardRow::position)
				.isEqualTo(12);
	}

	/**
	 * The point of the run epoch: without a reset in between. Every record of the second run is
	 * older by event time than the finishing order the first one left, so on event time alone the
	 * upsert would drop all of them and the table would sit frozen while the broadcast really ran.
	 */
	@Test
	void letsANewerRunOverwriteAFinishingOrderWithoutAReset() {
		reset();
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 1, T0.plusSeconds(7200), RUN_1));

		store.upsertPosition(new DriverPosition(SESSION, 1, 12, T0, RUN_2));

		assertThat(store.snapshot(SESSION))
				.singleElement()
				.extracting(LeaderboardRow::position)
				.isEqualTo(12);
	}

	/** The other direction: a straggler of the previous run must not reach into the current one. */
	@Test
	void doesNotLetAnOlderRunOverwriteANewerOne() {
		reset();
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 5, T0, RUN_2));

		store.upsertPosition(new DriverPosition(SESSION, 1, 18, T0.plusSeconds(7200), RUN_1));

		assertThat(store.snapshot(SESSION))
				.singleElement()
				.extracting(LeaderboardRow::position)
				.isEqualTo(5);
	}

	/**
	 * Records produced before the envelope carried a run id are still in the topics, and the group
	 * reads from earliest. They must count as the oldest possible run - not as an unknown that makes
	 * the comparison NULL, which WHERE reads as false and which would wedge the row for good.
	 */
	@Test
	void treatsARecordWithoutARunIdAsTheOldestRun() {
		reset();
		store.upsertIdentity(identity(1, "VER"));
		store.upsertPosition(new DriverPosition(SESSION, 1, 20, T0.plusSeconds(7200), null));

		store.upsertPosition(new DriverPosition(SESSION, 1, 4, T0, RUN_1));

		assertThat(store.snapshot(SESSION))
				.singleElement()
				.extracting(LeaderboardRow::position)
				.isEqualTo(4);
	}

	private void reset() {
		store.resetSession(SESSION);
	}

	private static DriverIdentity identity(int driverNumber, String code) {
		return new DriverIdentity(SESSION, driverNumber, code, code + " full name", "Team", "3671C6");
	}
}
