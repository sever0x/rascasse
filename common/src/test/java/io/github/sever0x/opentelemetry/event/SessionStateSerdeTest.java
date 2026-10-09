package io.github.sever0x.opentelemetry.event;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.DatabindException;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static io.github.sever0x.opentelemetry.event.ContractJson.MAPPER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The wire shape of {@code session.state}: full and empty, against the hand-written golden files. */
class SessionStateSerdeTest {

	private static final Instant RUN_ID = Instant.parse("2026-09-11T10:00:00.123Z");

	@Test
	void roundTripsAFullState() {
		SessionState state = fullState();

		SessionState read = MAPPER.readValue(MAPPER.writeValueAsString(state), SessionState.class);

		assertThat(read).isEqualTo(state);
		assertThat(read.drivers()).containsOnlyKeys(11);
		assertThat(read.drivers().get(11).bestByPart()).containsOnlyKeys(1);
		ContractJson.assertMatchesGolden(state, "session-state-full.json");
	}

	@Test
	void roundTripsAStateWithNoDriverFacts() {
		SessionState state = minimalState();

		SessionState read = MAPPER.readValue(MAPPER.writeValueAsString(state), SessionState.class);

		assertThat(read).isEqualTo(state);
		assertThat(read.phase()).isEqualTo(SessionPhase.NOT_STARTED);
		assertThat(read.drivers()).isEmpty();
		ContractJson.assertMatchesGolden(state, "session-state-minimal.json");
	}

	@Test
	void roundTripsTheStandingsBefore() {
		SessionState minimal = minimalState();
		SessionState state = new SessionState(minimal.sessionKey(), minimal.runId(), 30, minimal.eventTime(), minimal.phase(),
				null, null, null, null, minimal.trackFlag(), List.of(), null, null, null, List.of(), Map.of(),
				new StandingsBefore(List.of(new StandingsBefore.Driver(1, 1, 119.0), new StandingsBefore.Driver(11, 2, 105.0)),
						List.of(new StandingsBefore.Team("Red Bull Racing", 1, 224.0))));

		SessionState read = MAPPER.readValue(MAPPER.writeValueAsString(state), SessionState.class);

		assertThat(read).isEqualTo(state);
		ContractJson.assertMatchesGolden(state, "session-state-standings-before.json");
	}

	@Test
	void partClockIsNullOutsideQualifying() {
		SessionState read = MAPPER.readValue(ContractJson.golden("session-state-minimal.json"), SessionState.class);

		assertThat(read.qualifyingPart()).isNull();
		assertThat(read.partClock()).isNull();
		assertThat(read.knockoutFrom()).isNull();
		assertThat(read.eliminatedFrom()).isNull();
		assertThat(MAPPER.readTree(MAPPER.writeValueAsString(read)).get("partClock").isNull()).isTrue();
	}

	@Test
	void constructorRejectsANullRunIdOrEventTime() {
		assertThatThrownBy(() -> new SessionState(9094, null, 1, Instant.EPOCH, SessionPhase.NOT_STARTED,
				null, null, null, null, TrackFlag.GREEN, List.of(), null, null, null, List.of(), Map.of(), null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("runId");

		assertThatThrownBy(() -> new SessionState(9094, RUN_ID, 1, null, SessionPhase.NOT_STARTED,
				null, null, null, null, TrackFlag.GREEN, List.of(), null, null, null, List.of(), Map.of(), null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("eventTime");
	}

	@Test
	void deserializationFailsWithoutRunId() {
		String json = """
				{"sessionKey":9094,"version":1,"eventTime":"2023-05-28T12:01:06.820Z",
				"phase":"NOT_STARTED","trackFlag":"GREEN","yellowSectors":[],
				"sessionBestSectors":[],"drivers":{}}""";

		assertThatThrownBy(() -> MAPPER.readValue(json, SessionState.class))
				.isInstanceOf(DatabindException.class);
	}

	/** Qualifying, Q1 after the red flag: the clock runs again and driver 11 holds the only lap. */
	private static SessionState fullState() {
		BestLap lap = new BestLap(11, 1, "1:13.850");
		DriverSessionFacts facts = new DriverSessionFacts(
				lap,
				Map.of(1, lap),
				List.of("19.802", "34.316", "19.732"),
				null,
				List.of(new Penalty(5, Instant.parse("2023-05-27T14:18:31Z"),
						"5 SECOND TIME PENALTY FOR CAR 11 (PER) - CAUSING A COLLISION")),
				true,
				false);
		return new SessionState(9090, RUN_ID, 57, Instant.parse("2023-05-27T14:18:31.250Z"),
				SessionPhase.STARTED,
				1,
				new PartClock(1080, 671.0, Instant.parse("2023-05-27T14:17:00Z")),
				16,
				null,
				TrackFlag.YELLOW,
				List.of(7),
				true,
				new Weather(23.4, 45.1, 52, 1015.2, 1.8, 187, false),
				lap,
				List.of(new BestSector(1, 11, "19.802"), new BestSector(2, 11, "34.316"),
						new BestSector(3, 11, "19.732")),
				Map.of(11, facts),
				null);
	}

	private static SessionState minimalState() {
		return new SessionState(9094, RUN_ID, 1, Instant.parse("2023-05-28T12:01:06.820Z"),
				SessionPhase.NOT_STARTED, null, null, null, null, TrackFlag.GREEN, List.of(),
				null, null, null, List.of(), Map.of(), null);
	}
}
