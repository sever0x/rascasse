package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StintTimeResolverTest {

	private static final String LAPS_FILE = "laps.jsonl.gz";
	private static final String STINTS_FILE = "stints.jsonl.gz";
	private static final Instant SESSION_START = Instant.parse("2023-09-17T12:00:00Z");
	private static final long SESSION_KEY = 9165;

	private static final Instant RUN_ID = Instant.parse("2026-09-06T09:00:00Z");

	private final ObjectMapper mapper = new ObjectMapper();
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final StintTimeResolver resolver = new StintTimeResolver(jsonReader);

	@Test
	void derivesStintTimeFromMatchingLapStart() throws IOException {
		stubLaps(
				"""
				{"driver_number":1,"lap_number":1,"date_start":"2023-09-17T13:00:00Z"}""",
				"""
				{"driver_number":1,"lap_number":20,"date_start":"2023-09-17T13:30:00Z"}""");
		stubStints(
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""",
				"""
				{"driver_number":1,"stint_number":2,"lap_start":20}""");

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::type).containsOnly(StreamType.STINTS.id());
		assertThat(events).extracting(RawEvent::driverNumber).containsExactly(1, 1);
		assertThat(events).extracting(RawEvent::eventTime).containsExactly(Instant.parse("2023-09-17T13:00:00Z"), Instant.parse("2023-09-17T13:30:00Z"));
	}

	@Test
	void fallsBackToSessionStartForOutLapAndMissingLap() throws IOException {
		stubLaps(
				// lap 1 is the out-lap: no date_start, so it cannot anchor a stint
				"""
				{"driver_number":1,"lap_number":1,"date_start":null}""",
				"""
				{"driver_number":1,"lap_number":10,"date_start":"2023-09-17T13:20:00Z"}""");
		stubStints(
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""",
				"""
				{"driver_number":1,"stint_number":2,"lap_start":10}""",
				// lap 99 does not exist
				"""
				{"driver_number":1,"stint_number":3,"lap_start":99}""");

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(SESSION_START, SESSION_START, Instant.parse("2023-09-17T13:20:00Z"));
	}

	@Test
	void resultIsSortedByEventTime() throws IOException {
		stubLaps(
				"""
				{"driver_number":1,"lap_number":1,"date_start":"2023-09-17T13:00:00Z"}""",
				"""
				{"driver_number":1,"lap_number":30,"date_start":"2023-09-17T14:00:00Z"}""",
				"""
				{"driver_number":1,"lap_number":15,"date_start":"2023-09-17T13:30:00Z"}""");
		// stints intentionally out of time order; resolve() must sort them
		stubStints(
				"""
				{"driver_number":1,"stint_number":3,"lap_start":30}""",
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""",
				"""
				{"driver_number":1,"stint_number":2,"lap_start":15}""");

		List<RawEvent> events = resolver.resolve(stints(), laps(), SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime)
				.containsExactly(
						Instant.parse("2023-09-17T13:00:00Z"),
						Instant.parse("2023-09-17T13:30:00Z"),
						Instant.parse("2023-09-17T14:00:00Z"));
	}

	@Test
	void fallsBackToSessionStartWhenNoLapsStream() throws IOException {
		stubStints(
				"""
				{"driver_number":1,"stint_number":1,"lap_start":1}""");

		List<RawEvent> events = resolver.resolve(stints(), null, SESSION_START, SESSION_KEY, RUN_ID);

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(SESSION_START);
	}

	private void stubLaps(String... lines) throws IOException {
		when(jsonReader.readLines(eq(LAPS_FILE))).thenReturn(toStream(lines));
	}

	private void stubStints(String... lines) throws IOException {
		when(jsonReader.readLines(eq(STINTS_FILE))).thenReturn(toStream(lines));
	}

	private Stream<JsonNode> toStream(String... lines) {
		return Stream.of(lines).map(mapper::readTree);
	}

	private ResolvedStream laps() {
		return new ResolvedStream(StreamType.LAPS, List.of(LAPS_FILE));
	}

	private ResolvedStream stints() {
		return new ResolvedStream(StreamType.STINTS, List.of(STINTS_FILE));
	}
}
