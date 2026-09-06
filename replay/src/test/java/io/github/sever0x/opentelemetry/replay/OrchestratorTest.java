package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The broadcast lifecycle, which is what a restart stands on. Every property here fails silently
 * without a test: a stop that answers before its thread is gone looks exactly like one that worked.
 */
class OrchestratorTest {

	private static final long SESSION = 9094;

	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	/** The first record, then a gap of an hour at 1x - so the broadcast is asleep when we stop it. */
	private static final String TIMELINE = """
			{"driver_number":1,"position":1,"date":"2023-05-28T13:00:00Z"}
			{"driver_number":1,"position":2,"date":"2023-05-28T14:00:00Z"}""";

	private final ObjectMapper mapper = new ObjectMapper();
	private final ManifestReader manifestReader = mock(ManifestReader.class);
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final ReplayProperties replayProperties = mock(ReplayProperties.class);
	private final RecordingSink sink = new RecordingSink();

	private Orchestrator orchestrator;

	@BeforeEach
	void setUp() throws IOException {
		when(replayProperties.getSpeed()).thenReturn(1);
		when(manifestReader.readForSession(SESSION)).thenReturn(new ResolvedManifest(
				SESSION, SESSION_START, List.of(new ResolvedStream(StreamType.POSITION, List.of("position.jsonl.gz")))));
		// A fresh stream per call: the broadcast reads it once and closes it, and a restart reads it
		// again.
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> lines());
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties, new StintTimeResolver(jsonReader));
	}

	@AfterEach
	void tearDown() {
		orchestrator.shutdown();
	}

	@Test
	void reportsIdleForASessionNobodyHasBroadcast() {
		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.IDLE);
		assertThat(orchestrator.stop(SESSION)).isEqualTo(Orchestrator.StopResult.NOT_RUNNING);
	}

	@Test
	void refusesASecondBroadcastOfASessionAlreadyOnAir() {
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		awaitFirstRecord();

		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.ALREADY_RUNNING);
		assertThat(orchestrator.isRunning(SESSION)).isTrue();
	}

	/**
	 * The property the whole restart path rests on. {@code Future.cancel} returns the moment the task
	 * is marked, long before the thread has unwound, so a stop that answered on that mark would let
	 * the next start run a second broadcast on top of a first one still producing.
	 */
	@Test
	void stopDoesNotAnswerUntilTheBroadcastHasReallyEnded() {
		orchestrator.start(SESSION);
		awaitFirstRecord();

		assertThat(orchestrator.stop(SESSION)).isEqualTo(Orchestrator.StopResult.STOPPED);

		int deliveredWhenStopReturned = sink.events.size();
		assertThat(orchestrator.isRunning(SESSION)).isFalse();
		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);
		assertThat(sink.flushes).isPositive();
		// Nothing is writing any more: no thread survived the answer to add a record after it.
		await().during(Duration.ofMillis(300))
				.atMost(Duration.ofSeconds(1))
				.until(() -> sink.events.size() == deliveredWhenStopReturned);
	}

	@Test
	void aStopAndAStartGiveOneWriterAndANewerRunId() {
		orchestrator.start(SESSION);
		awaitFirstRecord();
		Instant firstRun = orchestrator.state(SESSION).runId();

		orchestrator.stop(SESSION);
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);

		Instant secondRun = orchestrator.state(SESSION).runId();
		assertThat(secondRun).isAfterOrEqualTo(firstRun);
		await().atMost(Duration.ofSeconds(2))
				.until(() -> sink.events.stream().anyMatch(event -> secondRun.equals(event.runId())));
	}

	/** Every record of a run carries the id of that run, so a reader can order two runs. */
	@Test
	void stampsEveryRecordWithTheIdOfItsRun() {
		orchestrator.start(SESSION);
		awaitFirstRecord();

		Instant runId = orchestrator.state(SESSION).runId();
		assertThat(sink.events).isNotEmpty().allMatch(event -> runId.equals(event.runId()));
	}

	@Test
	void reportsFinishedWhenTheTimelineRunsOut() {
		when(replayProperties.getSpeed()).thenReturn(3_600_000);
		orchestrator.start(SESSION);

		await().atMost(Duration.ofSeconds(5))
				.until(() -> orchestrator.state(SESSION).phase() == BroadcastPhase.FINISHED);
		assertThat(sink.events).hasSize(2);
	}

	private void awaitFirstRecord() {
		await().atMost(Duration.ofSeconds(5)).until(() -> !sink.events.isEmpty());
	}

	private Stream<JsonNode> lines() {
		return TIMELINE.lines().map(mapper::readTree);
	}

	private static final class RecordingSink implements EventSink {

		private final List<RawEvent> events = new CopyOnWriteArrayList<>();

		private volatile int flushes;

		@Override
		public void send(RawEvent event) {
			events.add(event);
		}

		@Override
		public void flush() {
			flushes++;
		}
	}
}
