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
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;

/**
 * {@link Orchestrator#nextRunId} - the rule that keeps two starts of one session from minting the
 * same or a falling run id, whatever the wall clock does between them.
 */
class OrchestratorRunIdTest {

	private static final long SESSION = 9094;

	private static final String BUCKET = "test-bucket";

	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	private static final String TIMELINE = """
			{"driver_number":1,"position":1,"date":"2023-05-28T13:00:00Z"}""";

	private final ObjectMapper mapper = new ObjectMapper();
	private final ManifestReader manifestReader = mock(ManifestReader.class);
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final ReplayProperties replayProperties = mock(ReplayProperties.class);
	private final SessionIndexReader sessionIndexReader = mock(SessionIndexReader.class);
	private final RecordingSink sink = new RecordingSink();

	private Orchestrator orchestrator;

	@BeforeEach
	void setUp() throws IOException {
		when(replayProperties.getSpeed()).thenReturn(3_600_000);
		when(replayProperties.getBucket()).thenReturn(BUCKET);
		when(sessionIndexReader.findSession(anyString(), anyLong())).thenReturn(Optional.empty());
		when(sessionIndexReader.findSession(BUCKET, SESSION)).thenReturn(Optional.of(indexEntry()));
		when(manifestReader.readForSession(SESSION)).thenReturn(new ResolvedManifest(
				SESSION, SESSION_START, List.of(new ResolvedStream(StreamType.POSITION, List.of("position.jsonl.gz")))));
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> lines());
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties, new StintTimeResolver(jsonReader), sessionIndexReader);
	}

	@AfterEach
	void tearDown() {
		orchestrator.shutdown();
	}

	@Test
	void firstRunTakesNowTruncatedToMillis() {
		Instant now = Instant.parse("2026-09-11T10:00:00.123456789Z");

		assertThat(Orchestrator.nextRunId(now, null)).isEqualTo(Instant.parse("2026-09-11T10:00:00.123Z"));
	}

	@Test
	void laterNowWins() {
		Instant previous = Instant.parse("2026-09-11T10:00:00.100Z");
		Instant now = Instant.parse("2026-09-11T10:00:05.000Z");

		assertThat(Orchestrator.nextRunId(now, previous)).isEqualTo(now);
	}

	@Test
	void equalMillisecondGivesPreviousPlusOne() {
		Instant previous = Instant.parse("2026-09-11T10:00:00.500Z");
		Instant now = Instant.parse("2026-09-11T10:00:00.500999Z");

		assertThat(Orchestrator.nextRunId(now, previous)).isEqualTo(previous.plusMillis(1));
	}

	@Test
	void clockSteppedBackGivesPreviousPlusOne() {
		Instant previous = Instant.parse("2026-09-11T10:00:05.000Z");
		Instant now = Instant.parse("2026-09-11T10:00:00.000Z");

		assertThat(Orchestrator.nextRunId(now, previous)).isEqualTo(previous.plusMillis(1));
	}

	/**
	 * Proves {@code start} actually feeds {@code nextRunId} the previous run of the same session, not
	 * just that two calls a wall clock separates land in order. The clock is fixed, so a
	 * {@code start} that passed {@code null} as the previous id would mint the same id twice.
	 */
	@Test
	void secondStartInTheSameMillisecondGetsPreviousPlusOne() {
		Clock fixed = Clock.fixed(Instant.parse("2026-09-11T10:00:00.123456Z"), ZoneOffset.UTC);
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties,
				new StintTimeResolver(jsonReader), sessionIndexReader, fixed);

		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		await().atMost(Duration.ofSeconds(5)).until(() -> orchestrator.state(SESSION).phase() == BroadcastPhase.FINISHED);
		Instant first = orchestrator.state(SESSION).runId();

		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		Instant second = orchestrator.state(SESSION).runId();

		assertThat(first).isEqualTo(Instant.parse("2026-09-11T10:00:00.123Z"));
		assertThat(second).isEqualTo(first.plusMillis(1));
	}

	private static SessionIndex.Entry indexEntry() {
		return new SessionIndex.Entry(SESSION, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Race", "Race", SESSION_START.toString(), null, "year=2023/meeting=1210/session=9094_race", true);
	}

	private Stream<JsonNode> lines() {
		return TIMELINE.lines().map(mapper::readTree);
	}

	private static final class RecordingSink implements EventSink {

		private final List<RawEvent> events = new CopyOnWriteArrayList<>();

		@Override
		public void send(RawEvent event) {
			events.add(event);
		}

		@Override
		public void sendTick(BroadcastTick tick) {
		}

		@Override
		public void flush() {
		}
	}
}
