package io.github.sever0x.opentelemetry.replay;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** The body of GET /replay/{key} is a contract serving parses; check its shape, not just its type. */
class BroadcastStateJsonTest {

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void carriesPhaseLowercaseAndTheDerivedRunningFlag() {
		String json = mapper.writeValueAsString(
				new BroadcastState(BroadcastPhase.RUNNING, Instant.parse("2026-09-06T09:00:00Z"), null, null, 1, false));

		assertThat(json).contains("\"phase\":\"running\"").contains("\"running\":true");
	}

	@Test
	void idleIsTheAbsenceOfABroadcast() {
		String json = mapper.writeValueAsString(BroadcastState.idle());

		assertThat(json).contains("\"phase\":\"idle\"").contains("\"running\":false");
	}

	/** serving runs its clocks off this value, so it has to come back as the same instant, not a number. */
	@Test
	void playheadRoundTripsAsAnInstant() {
		Instant playhead = Instant.parse("2023-05-28T14:57:10.585Z");
		BroadcastState state = new BroadcastState(BroadcastPhase.FINISHED, RUN, RUN.plusSeconds(60), playhead, 25, false);

		String json = mapper.writeValueAsString(state);

		assertThat(json).contains("\"playhead\":\"2023-05-28T14:57:10.585Z\"");
		assertThat(mapper.readValue(json, BroadcastState.class)).isEqualTo(state);
	}

	@Test
	void speedRoundTripsAsAnInt() {
		BroadcastState state = new BroadcastState(BroadcastPhase.RUNNING, RUN, null, RUN, 25, false);

		String json = mapper.writeValueAsString(state);

		assertThat(json).contains("\"speed\":25");
		assertThat(mapper.readValue(json, BroadcastState.class).speed()).isEqualTo(25);
	}

	@Test
	void telemetryRoundTripsAsABoolean() {
		BroadcastState state = new BroadcastState(BroadcastPhase.RUNNING, RUN, null, RUN, 25, true);

		String json = mapper.writeValueAsString(state);

		assertThat(json).contains("\"telemetry\":true");
		assertThat(mapper.readValue(json, BroadcastState.class).telemetry()).isTrue();
	}

	/** Before the first record the run has played nothing; the field is there and says so. */
	@Test
	void playheadIsNullBeforeTheFirstRecord() {
		BroadcastState state = new BroadcastState(BroadcastPhase.RUNNING, RUN, null, null, 25, false);

		String json = mapper.writeValueAsString(state);

		assertThat(json).contains("\"playhead\":null");
		assertThat(mapper.readValue(json, BroadcastState.class)).isEqualTo(state);
	}
}
