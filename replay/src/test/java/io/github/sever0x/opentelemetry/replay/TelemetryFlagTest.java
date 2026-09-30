package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.replay.messaging.EventSink;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import io.github.sever0x.opentelemetry.replay.reader.JsonReader;
import io.github.sever0x.opentelemetry.replay.reader.ManifestReader;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedManifest;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedStream;
import io.github.sever0x.opentelemetry.replay.reader.StintTimeResolver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@code replay.telemetry} keeps {@code car_data} and {@code location} off the air. They are about a
 * million records a race and nothing reads them, so off means not sent and not even read.
 */
class TelemetryFlagTest {

	private static final long SESSION = 9094;

	private static final String BUCKET = "test-bucket";

	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	private static final Map<String, String> ARCHIVE = Map.of(
			"position.jsonl.gz", """
					{"driver_number":1,"position":1,"date":"2023-05-28T13:00:00Z"}
					{"driver_number":1,"position":1,"date":"2023-05-28T13:00:02Z"}""",
			"car_data/part-000.jsonl.gz", """
					{"driver_number":1,"speed":290,"date":"2023-05-28T13:00:00.500Z"}
					{"driver_number":1,"speed":291,"date":"2023-05-28T13:00:00.800Z"}""",
			"location/part-000.jsonl.gz", """
					{"driver_number":1,"x":100,"y":200,"z":0,"date":"2023-05-28T13:00:01Z"}""");

	private final ObjectMapper mapper = new ObjectMapper();
	private final ManifestReader manifestReader = mock(ManifestReader.class);
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final ReplayProperties replayProperties = mock(ReplayProperties.class);
	private final SessionIndexReader sessionIndexReader = mock(SessionIndexReader.class);
	private final List<RawEvent> sent = new CopyOnWriteArrayList<>();

	private Orchestrator orchestrator;

	@BeforeEach
	void setUp() throws IOException {
		when(replayProperties.getSpeed()).thenReturn(3_600_000);
		when(replayProperties.getBucket()).thenReturn(BUCKET);
		when(sessionIndexReader.findSession(anyString(), anyLong())).thenReturn(Optional.empty());
		when(sessionIndexReader.findSession(BUCKET, SESSION)).thenReturn(Optional.of(new SessionIndex.Entry(SESSION, 1210, 2023,
				"Monaco", "Monte Carlo", "Monaco Grand Prix", "Race", "Race", SESSION_START.toString(), null,
				"year=2023/meeting=1210/session=9094_race", true)));
		when(manifestReader.readForSession(SESSION)).thenReturn(new ResolvedManifest(SESSION, SESSION_START, List.of(
				new ResolvedStream(StreamType.POSITION, List.of("position.jsonl.gz")),
				new ResolvedStream(StreamType.CAR_DATA, List.of("car_data/part-000.jsonl.gz")),
				new ResolvedStream(StreamType.LOCATION, List.of("location/part-000.jsonl.gz")))));
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> lines(ARCHIVE.get(invocation.<String>getArgument(0))));
		EventSink sink = new EventSink() {
			@Override
			public void send(RawEvent event) {
				sent.add(event);
			}

			@Override
			public void sendTick(BroadcastTick tick) {
			}
		};
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties, new StintTimeResolver(jsonReader), sessionIndexReader);
	}

	@AfterEach
	void tearDown() {
		orchestrator.shutdown();
	}

	@Test
	void telemetryOffExcludesCarDataAndLocationFromTheMerge() throws IOException {
		when(replayProperties.isTelemetry()).thenReturn(false);

		playToTheEnd();

		assertThat(sent).extracting(RawEvent::type).containsExactly("position", "position");
		verify(jsonReader, never()).readLines("car_data/part-000.jsonl.gz");
		verify(jsonReader, never()).readLines("location/part-000.jsonl.gz");
		assertThat(orchestrator.state(SESSION).telemetry()).isFalse();
	}

	@Test
	void telemetryOnIncludesThem() {
		when(replayProperties.isTelemetry()).thenReturn(true);

		playToTheEnd();

		assertThat(sent).extracting(RawEvent::type)
				.containsExactly("position", "car_data", "car_data", "location", "position");
		assertThat(orchestrator.state(SESSION).telemetry()).isTrue();
	}

	private void playToTheEnd() {
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		await().atMost(Duration.ofSeconds(5)).until(() -> orchestrator.state(SESSION).phase() == BroadcastPhase.FINISHED);
	}

	private Stream<JsonNode> lines(String text) {
		return text.lines().map(mapper::readTree);
	}
}
