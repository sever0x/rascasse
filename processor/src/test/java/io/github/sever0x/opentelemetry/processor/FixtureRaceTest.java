package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The helper must stamp a stint the way replay does, or the topology tests feed the processor a
 * timeline the broadcast never sends.
 */
class FixtureRaceTest {

	private static final long RACE = 9094;
	private static final Instant RUN = Instant.parse("2026-09-12T10:00:00Z");
	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	@Test
	void stintEventTimeMatchesTheNewStintTimeResolverRule() {
		List<RawEvent> stints = FixtureRace.events(RACE, RUN, SESSION_START, false).stream()
				.filter(event -> event.type().equals(StreamType.STINTS.id()))
				.toList();
		List<JsonNode> laps = FixtureRace.read(RACE, "laps");

		RawEvent driverOneSecond = stints.stream()
				.filter(event -> event.driverNumber() == 1 && event.payload().get("stint_number").asInt() == 2)
				.findFirst()
				.orElseThrow();
		assertThat(driverOneSecond.eventTime()).isEqualTo(Instant.parse("2023-05-28T14:15:42.427Z"));

		List<RawEvent> later = stints.stream()
				.filter(event -> event.payload().get("stint_number").asInt() > 1)
				.toList();
		assertThat(later).hasSize(37);
		for (RawEvent stint : later) {
			int outLap = stint.payload().get("lap_start").asInt() + 1;
			JsonNode lap = FixtureRace.lapOf(laps, stint.driverNumber(), outLap).orElseThrow();
			assertThat(stint.eventTime())
					.describedAs("driver %d, stint %d", stint.driverNumber(), stint.payload().get("stint_number").asInt())
					.isEqualTo(OffsetDateTime.parse(lap.get("date_start").asString()).toInstant());
		}
	}
}
