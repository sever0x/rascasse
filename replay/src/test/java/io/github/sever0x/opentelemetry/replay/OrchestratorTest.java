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
import java.lang.reflect.Field;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The broadcast lifecycle, which is what a restart stands on. Every property here fails silently
 * without a test: a stop that answers before its thread is gone looks exactly like one that worked.
 */
class OrchestratorTest {

	private static final long SESSION = 9094;

	private static final String BUCKET = "test-bucket";

	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	/** The first record, then a gap of an hour at 1x - so the broadcast is asleep when we stop it. */
	private static final String TIMELINE = """
			{"driver_number":1,"position":1,"date":"2023-05-28T13:00:00Z"}
			{"driver_number":1,"position":2,"date":"2023-05-28T14:00:00Z"}""";

	private final ObjectMapper mapper = new ObjectMapper();
	private final ManifestReader manifestReader = mock(ManifestReader.class);
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final ReplayProperties replayProperties = mock(ReplayProperties.class);
	private final SessionIndexReader sessionIndexReader = mock(SessionIndexReader.class);
	private final RecordingSink sink = new RecordingSink();

	private Orchestrator orchestrator;

	@BeforeEach
	void setUp() throws IOException {
		when(replayProperties.getSpeed()).thenReturn(1);
		when(replayProperties.getBucket()).thenReturn(BUCKET);
		when(sessionIndexReader.findSession(anyString(), anyLong())).thenReturn(Optional.empty());
		when(sessionIndexReader.findSession(BUCKET, SESSION)).thenReturn(Optional.of(indexEntry()));
		when(manifestReader.readForSession(SESSION)).thenReturn(new ResolvedManifest(
				SESSION, SESSION_START, List.of(new ResolvedStream(StreamType.POSITION, List.of("position.jsonl.gz")))));
		// A fresh stream per call: the broadcast reads it once and closes it, and a restart reads it
		// again.
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> lines());
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties, new StintTimeResolver(jsonReader), sessionIndexReader);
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
	 * The key is checked before the lock is taken, so a key the archive does not carry leaves nothing
	 * behind. Taking the lock first would leave one entry per key that reached the port, each stuck in
	 * FAILED, and each refusing the session it names for the life of the process.
	 */
	@Test
	void refusesAKeyTheArchiveDoesNotCarryAndLocksNothingForIt() throws Exception {
		for (long key = 1_000_000; key < 1_000_050; key++) {
			assertThat(orchestrator.start(key)).isEqualTo(Orchestrator.StartResult.NOT_FOUND);
		}

		assertThat(sessionLock()).isEmpty();
		assertThat(orchestrator.state(1_000_001).phase()).isEqualTo(BroadcastPhase.IDLE);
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

	/**
	 * The same property when the sink cannot keep up. The deadline is then always in the past and the
	 * loop never sleeps, so a merge that watched the flag only through {@code Thread.sleep} would run
	 * on to the end of the timeline - hours of it - while the caller of {@code stop} sat out the grace
	 * period and got TIMED_OUT. After that the session is refused for good: its phase stays RUNNING.
	 */
	@Test
	void stopsABroadcastThatIsBehindTheWallClockAndNeverSleeps() throws IOException {
		SlowSink slowSink = new SlowSink();
		orchestrator = new Orchestrator(manifestReader, jsonReader, slowSink, replayProperties, new StintTimeResolver(jsonReader), sessionIndexReader);
		// One millisecond of timeline per record against five of sink: 4000 records are 20s of work at
		// 1x, twice the grace period, so a stop that is not seen at once cannot answer in time.
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> denseLines(4000));

		orchestrator.start(SESSION);
		await().atMost(Duration.ofSeconds(5)).until(() -> !slowSink.events.isEmpty());

		Instant asked = Instant.now();
		Orchestrator.StopResult result = orchestrator.stop(SESSION);
		Duration waited = Duration.between(asked, Instant.now());

		assertThat(result).isEqualTo(Orchestrator.StopResult.STOPPED);
		assertThat(waited).isLessThan(Duration.ofSeconds(3));
		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);

		int deliveredWhenStopReturned = slowSink.events.size();
		assertThat(deliveredWhenStopReturned).isLessThan(4000);
		await().during(Duration.ofMillis(300))
				.atMost(Duration.ofSeconds(1))
				.until(() -> slowSink.events.size() == deliveredWhenStopReturned);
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

	@Test
	void refusesToReleaseTheLockOfASessionNobodyIsBroadcasting() {
		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.NOT_RUNNING);

		orchestrator.start(SESSION);
		awaitFirstRecord();
		orchestrator.stop(SESSION);

		// The entry outlives the run, but the run is over, so there is no lock to take away.
		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.NOT_RUNNING);
	}

	/**
	 * The guarantee the operator's release rests on. A run stalled in a read of the archive answers no
	 * interrupt: the read neither observes nor consumes the flag. Releasing its lock frees the session
	 * at once, and the moment the read finally returns, the old thread must send nothing - or two runs
	 * of one session would write, the old one from further along the timeline.
	 */
	@Test
	void aReleasedRunSendsNothingWhenItsReadFinallyReturns() throws IOException {
		Stall stall = new Stall();
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> stallingLines(stall));

		orchestrator.start(SESSION);
		stall.awaitEntered();
		Instant stuckRun = orchestrator.state(SESSION).runId();

		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.RELEASED);
		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.RELEASED);
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		Instant newRun = orchestrator.state(SESSION).runId();
		await().atMost(Duration.ofSeconds(5))
				.until(() -> sink.events.stream().anyMatch(event -> newRun.equals(event.runId())));

		stall.release();

		await().during(Duration.ofMillis(300))
				.atMost(Duration.ofSeconds(2))
				.until(() -> sink.events.stream().noneMatch(event -> stuckRun.equals(event.runId())));
	}

	/**
	 * The release frees the session and leaves the run in the report. An empty lock reads as "never
	 * played" - serving starts a broadcast on exactly that - so a release that removed the entry would
	 * answer the operator with a run nobody asked for, sharing the sink with the one just released.
	 */
	@Test
	void aReleasedRunStaysInTheReportSoNoReaderTakesTheSessionForNeverPlayed() throws Exception {
		Stall stall = new Stall();
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> stallingLines(stall));

		orchestrator.start(SESSION);
		stall.awaitEntered();
		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.RELEASED);

		BroadcastState state = orchestrator.state(SESSION);
		assertThat(state.phase()).isEqualTo(BroadcastPhase.RELEASED);
		assertThat(state.running()).isFalse();
		assertThat(state.finishedAt()).isNotNull();
		assertThat(sessionLock()).isNotEmpty();
		// Released once. The second call has no lock to take away, and the phase of the first stands.
		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.NOT_RUNNING);

		stall.release();
	}

	/**
	 * The release wakes the run it let go. A broadcast between two records sleeps the gap out - an
	 * hour of timeline at 1x - and a thread nobody can reach any more would hold a pool thread for all
	 * of it. The drain is what says the thread came back.
	 */
	@Test
	void aReleasedRunIsWokenOutOfItsPacingSleep() {
		orchestrator.start(SESSION);
		awaitFirstRecord();

		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.RELEASED);

		await().atMost(Duration.ofSeconds(5)).until(() -> sink.flushes > 0);
		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.RELEASED);
	}

	/**
	 * The same guarantee for the static snapshot, which is the costlier half. It has no timeline to
	 * pace it and no check of its own, so a run stalled there would send every remaining roster record
	 * in one go the moment its read returned.
	 */
	@Test
	void aReleasedRunSendsNoMoreOfItsStaticSnapshot() throws IOException {
		Stall stall = new Stall();
		when(manifestReader.readForSession(SESSION)).thenReturn(new ResolvedManifest(SESSION, SESSION_START,
				List.of(new ResolvedStream(StreamType.DRIVERS, List.of("drivers.jsonl.gz")),
						new ResolvedStream(StreamType.POSITION, List.of("position.jsonl.gz")))));
		when(jsonReader.readLines("drivers.jsonl.gz")).thenAnswer(invocation -> stallingLines(stall));
		when(jsonReader.readLines("position.jsonl.gz")).thenAnswer(invocation -> lines());

		orchestrator.start(SESSION);
		stall.awaitEntered();
		Instant stuckRun = orchestrator.state(SESSION).runId();
		// The first roster record went before the read stalled; the other four are what must not go.
		long deliveredBeforeTheStall = sink.events.stream().filter(event -> stuckRun.equals(event.runId())).count();

		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.RELEASED);
		stall.release();

		await().during(Duration.ofMillis(300))
				.atMost(Duration.ofSeconds(2))
				.until(() -> sink.events.stream().filter(event -> stuckRun.equals(event.runId())).count() == deliveredBeforeTheStall);
	}

	/** The lock itself, because "nothing was locked" is the property under test and has no getter. */
	@SuppressWarnings("unchecked")
	private Map<String, Object> sessionLock() throws Exception {
		Field field = Orchestrator.class.getDeclaredField("sessionLock");
		field.setAccessible(true);
		return (Map<String, Object>) field.get(orchestrator);
	}

	private static SessionIndex.Entry indexEntry() {
		return new SessionIndex.Entry(SESSION, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Race", "Race", SESSION_START.toString(), null, "year=2023/meeting=1210/session=9094_race", true);
	}

	private void awaitFirstRecord() {
		await().atMost(Duration.ofSeconds(5)).until(() -> !sink.events.isEmpty());
	}

	private Stream<JsonNode> lines() {
		return TIMELINE.lines().map(mapper::readTree);
	}

	/**
	 * Five records whose second one cannot be read until the stall is released. It stands for a read
	 * of the archive that hangs: the wait spins rather than sleeps, so it answers no interrupt, which
	 * is what {@code Files.newInputStream} does on this platform.
	 */
	private Stream<JsonNode> stallingLines(Stall stall) {
		return IntStream.range(0, 5).mapToObj(i -> {
			if (i == 1) {
				stall.enterOnce();
			}
			return mapper.readTree("{\"driver_number\":1,\"position\":1,\"date\":\"" + SESSION_START.plusMillis(i) + "\"}");
		});
	}

	/** A read that hangs once, and only for the first thread that reaches it. */
	private static final class Stall {

		private final CountDownLatch entered = new CountDownLatch(1);

		private volatile boolean used;
		private volatile boolean released;

		private void enterOnce() {
			if (used) {
				return;
			}
			used = true;
			entered.countDown();
			while (!released) {
				Thread.onSpinWait();
			}
		}

		private void awaitEntered() {
			await().atMost(Duration.ofSeconds(5)).until(() -> entered.getCount() == 0);
		}

		private void release() {
			released = true;
		}
	}

	/** {@code count} records a millisecond apart, so at 1x the pace allows a millisecond per record. */
	private Stream<JsonNode> denseLines(int count) {
		return IntStream.range(0, count)
				.mapToObj(i -> mapper.readTree("{\"driver_number\":1,\"position\":1,\"date\":\"" + SESSION_START.plusMillis(i) + "\"}"));
	}

	private static final class RecordingSink implements EventSink {

		private final List<RawEvent> events = new CopyOnWriteArrayList<>();

		private volatile int flushes;

		@Override
		public void send(RawEvent event) {
			events.add(event);
		}

		@Override
		public void sendTick(BroadcastTick tick) {
		}

		@Override
		public void flush() {
			flushes++;
		}
	}

	/**
	 * A sink slower than the tempo of its timeline. It burns the time on the CPU instead of sleeping:
	 * a sink that slept would answer the interrupt itself and hide what is being tested.
	 */
	private static final class SlowSink implements EventSink {

		private static final long SEND_NANOS = Duration.ofMillis(5).toNanos();

		private final List<RawEvent> events = new CopyOnWriteArrayList<>();

		@Override
		public void send(RawEvent event) {
			events.add(event);
			long until = System.nanoTime() + SEND_NANOS;
			while (System.nanoTime() < until) {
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
