package io.github.sever0x.opentelemetry.replay.reader;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StreamReaderTest {

	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");
	private static final long SESSION_KEY = 9094;

	private final ObjectMapper mapper = new ObjectMapper();
	private final JsonReader jsonReader = mock(JsonReader.class);

	@Test
	void readsChunkFilesAsOneContinuousTape() throws IOException {
		stub("car_data/part-000.jsonl.gz",
				"""
				{"driver_number":1,"date":"2023-05-28T13:00:00Z"}""",
				"""
				{"driver_number":4,"date":"2023-05-28T13:00:01Z"}""");
		stub("car_data/part-001.jsonl.gz",
				"""
				{"driver_number":1,"date":"2023-05-28T13:10:00Z"}""");

		List<RawEvent> events = drain(reader(StreamType.CAR_DATA,
				List.of("car_data/part-000.jsonl.gz", "car_data/part-001.jsonl.gz")));

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(
				Instant.parse("2023-05-28T13:00:00Z"),
				Instant.parse("2023-05-28T13:00:01Z"),
				Instant.parse("2023-05-28T13:10:00Z"));
		assertThat(events).extracting(RawEvent::driverNumber).containsExactly(1, 4, 1);
		assertThat(events).extracting(RawEvent::type).containsOnly(StreamType.CAR_DATA.id());
	}

	@Test
	void fallsBackToSessionStartWhenTheRecordCarriesNoTimestamp() throws IOException {
		// laps.date_start is null on the out-lap - the record still has to take a place on the timeline
		stub("laps.jsonl.gz",
				"""
				{"driver_number":1,"lap_number":1,"date_start":null}""",
				"""
				{"driver_number":1,"lap_number":2,"date_start":"2023-05-28T13:02:00Z"}""");

		List<RawEvent> events = drain(reader(StreamType.LAPS, List.of("laps.jsonl.gz")));

		assertThat(events).extracting(RawEvent::eventTime)
				.containsExactly(SESSION_START, Instant.parse("2023-05-28T13:02:00Z"));
	}

	@Test
	void emitsEveryRecordEvenWhenTheArchiveIsNotSorted() throws IOException {
		// The sort guard reports the violation; it must not drop records or abort a running broadcast.
		stub("position.jsonl.gz",
				"""
				{"driver_number":1,"date":"2023-05-28T13:05:00Z"}""",
				"""
				{"driver_number":4,"date":"2023-05-28T13:01:00Z"}""");

		List<RawEvent> events = drain(reader(StreamType.POSITION, List.of("position.jsonl.gz")));

		assertThat(events).extracting(RawEvent::eventTime).containsExactly(
				Instant.parse("2023-05-28T13:05:00Z"),
				Instant.parse("2023-05-28T13:01:00Z"));
	}

	@Test
	void rejectsAMissingTimelineAnchor() throws IOException {
		stub("position.jsonl.gz",
				"""
				{"driver_number":1,"date":"2023-05-28T13:05:00Z"}""");

		assertThatThrownBy(() -> new StreamReader(
				new ResolvedStream(StreamType.POSITION, List.of("position.jsonl.gz")), jsonReader, null, SESSION_KEY))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("sessionStart");
	}

	private StreamReader reader(StreamType type, List<String> files) {
		return new StreamReader(new ResolvedStream(type, files), jsonReader, SESSION_START, SESSION_KEY);
	}

	private List<RawEvent> drain(StreamReader reader) {
		List<RawEvent> events = new ArrayList<>();
		try (reader) {
			while (reader.hasNext()) {
				assertThat(reader.peekTime()).isEqualTo(reader.peek().eventTime());
				events.add(reader.next());
			}
		}
		return events;
	}

	private void stub(String file, String... lines) throws IOException {
		when(jsonReader.readLines(file)).thenReturn(Stream.of(lines).<JsonNode>map(mapper::readTree));
	}
}
