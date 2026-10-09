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

import java.lang.reflect.Field;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The window between reading the lock and answering on it. A stop reads the entry, then works on
 * that local reference; if the run it read ends on its own and a second start takes its place in
 * between, the answer describes a run that is over while another one is on air. A caller that reads
 * that answer as success clears its read-model and lets the foreign run fill it.
 *
 * <p>The swap is made from the test thread, in the gap, rather than by a second thread racing for
 * it: the window is two adjacent statements, so a racing test would pass by luck rather than by
 * construction. Everything else is the real {@code stop} on a real broadcast.
 */
class OrchestratorStopStartRaceTest {

	private static final long SESSION = 9094;

	private static final String BUCKET = "test-bucket";

	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	/** The first record, then a gap of an hour at 1x - so a run that is not stopped stays on air. */
	private static final String TIMELINE = """
			{"driver_number":1,"position":1,"date":"2023-05-28T13:00:00Z"}
			{"driver_number":1,"position":2,"date":"2023-05-28T14:00:00Z"}""";

	private final ObjectMapper mapper = new ObjectMapper();
	private final ManifestReader manifestReader = mock(ManifestReader.class);
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final ReplayProperties replayProperties = mock(ReplayProperties.class);
	private final SessionIndexReader sessionIndexReader = mock(SessionIndexReader.class);
	private final GateSink sink = new GateSink();

	private Orchestrator orchestrator;

	@BeforeEach
	void setUp() throws java.io.IOException {
		when(replayProperties.getSpeed()).thenReturn(1);
		when(replayProperties.getBucket()).thenReturn(BUCKET);
		when(sessionIndexReader.findSession(anyString(), anyLong())).thenReturn(Optional.empty());
		when(sessionIndexReader.findSession(BUCKET, SESSION)).thenReturn(Optional.of(entry(SESSION)));
		when(manifestReader.readForSession(eq(SESSION))).thenReturn(new ResolvedManifest(
				SESSION, SESSION_START, List.of(new ResolvedStream(StreamType.POSITION, List.of("position.jsonl.gz")))));
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> lines());
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties, new StintTimeResolver(jsonReader), sessionIndexReader);
	}

	@AfterEach
	void tearDown() {
		sink.open = true;
		orchestrator.shutdown();
	}

	@Test
	void refusesToCallASessionStoppedWhileASecondRunOfItIsOnAir() throws Exception {
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		await().atMost(Duration.ofSeconds(5)).until(() -> sink.holding);
		Object firstRun = lockEntry();

		AtomicReference<Orchestrator.StopResult> answer = new AtomicReference<>();
		Thread stopper = new Thread(() -> answer.set(orchestrator.stop(SESSION)), "stopper");
		stopper.start();

		// The sink of the first run sees the interrupt only after cancel, which the stop reaches only
		// after it has read the entry. So the swap below lands in the gap, every time.
		await().atMost(Duration.ofSeconds(5)).until(() -> sink.interrupted);
		lock().remove(String.valueOf(SESSION));
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		Object secondRun = lockEntry();
		assertThat(secondRun).isNotSameAs(firstRun);

		sink.open = true;
		stopper.join(Duration.ofSeconds(20).toMillis());

		assertThat(orchestrator.isRunning(SESSION)).isTrue();
		assertThat(answer.get()).isEqualTo(Orchestrator.StopResult.SUPERSEDED);
	}

	@SuppressWarnings("unchecked")
	private Map<String, Object> lock() throws Exception {
		Field field = Orchestrator.class.getDeclaredField("sessionLock");
		field.setAccessible(true);
		return (Map<String, Object>) field.get(orchestrator);
	}

	private Object lockEntry() throws Exception {
		return lock().get(String.valueOf(SESSION));
	}

	private static SessionIndex.Entry entry(long sessionKey) {
		return new SessionIndex.Entry(sessionKey, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Race", "Race", SESSION_START.toString(), null, "year=2023/meeting=1210/session=9094_race", true);
	}

	private Stream<JsonNode> lines() {
		return TIMELINE.lines().map(mapper::readTree);
	}

	/**
	 * A sink that holds the broadcast thread inside {@code send} until the test opens the gate, and
	 * reports when that thread has been interrupted. The wait is a spin, not a {@code park}: a
	 * blocking wait would answer the interrupt itself and the run would end before the swap.
	 */
	private static final class GateSink implements EventSink {

		private volatile boolean open;
		private volatile boolean holding;
		private volatile boolean interrupted;

		@Override
		public void send(RawEvent event) {
			holding = true;
			while (!open) {
				if (Thread.currentThread().isInterrupted()) {
					interrupted = true;
				}
				Thread.onSpinWait();
			}
		}

		@Override
		public void sendTick(BroadcastTick tick) {
		}

		@Override
		public void flush() {
		}
	}
}
