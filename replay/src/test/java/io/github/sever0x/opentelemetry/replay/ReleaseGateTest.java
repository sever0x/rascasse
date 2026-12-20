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
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The results, the grid and the standings give the outcome of the session away, so they leave only
 * after the whole timeline did, and only from a run that reached its end. Each stop path is checked on
 * its own: a gate that misses one of them puts the outcome into Kafka before the race is over.
 */
class ReleaseGateTest {

	private static final long SESSION = 9094;

	private static final String BUCKET = "test-bucket";

	private static final Instant SESSION_START = Instant.parse("2023-05-28T12:55:00Z");

	/** The last record of the timeline below: the third position record. */
	private static final Instant LAST_TIMELINE_RECORD = Instant.parse("2023-05-28T13:05:00Z");

	/** Fast enough that a whole fixture timeline is played without a measurable pause. */
	private static final int FAST = 3_600_000;

	private static final Map<String, String> ARCHIVE = Map.of(
			"drivers.jsonl.gz", """
					{"driver_number":1,"name_acronym":"VER"}
					{"driver_number":14,"name_acronym":"ALO"}""",
			"laps.jsonl.gz", """
					{"driver_number":1,"lap_number":1,"date_start":"2023-05-28T13:00:00Z","lap_duration":90.0}
					{"driver_number":1,"lap_number":2,"date_start":"2023-05-28T13:01:30Z","lap_duration":90.0}
					{"driver_number":1,"lap_number":3,"date_start":"2023-05-28T13:03:00Z","lap_duration":90.0}""",
			"stints.jsonl.gz", """
					{"driver_number":1,"stint_number":1,"lap_start":1,"compound":"MEDIUM","tyre_age_at_start":0}
					{"driver_number":1,"stint_number":2,"lap_start":2,"compound":"HARD","tyre_age_at_start":0}""",
			"position.jsonl.gz", """
					{"driver_number":1,"position":1,"date":"2023-05-28T13:00:10Z"}
					{"driver_number":1,"position":1,"date":"2023-05-28T13:02:00Z"}
					{"driver_number":1,"position":1,"date":"2023-05-28T13:05:00Z"}""",
			"session_result.jsonl.gz", """
					{"driver_number":1,"position":1,"points":25}
					{"driver_number":14,"position":2,"points":18}""",
			"starting_grid.jsonl.gz", """
					{"driver_number":1,"position":1}
					{"driver_number":14,"position":2}""",
			"championship_drivers.jsonl.gz", """
					{"driver_number":1,"points_current":144}
					{"driver_number":14,"points_current":93}""",
			"championship_teams.jsonl.gz", """
					{"team_name":"Red Bull Racing","points_current":249}""");

	/** Every AFTER_TIMELINE record of the fixture: 2 + 2 + 2 + 1. */
	private static final int AFTER_TIMELINE_RECORDS = 7;

	/** The first position record, then an hour at 1x - so the run is asleep inside the timeline. */
	private static final String LONG_TIMELINE = """
			{"driver_number":1,"position":1,"date":"2023-05-28T13:00:10Z"}
			{"driver_number":1,"position":1,"date":"2023-05-28T14:00:10Z"}""";

	private final ObjectMapper mapper = new ObjectMapper();
	private final ManifestReader manifestReader = mock(ManifestReader.class);
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final ReplayProperties replayProperties = mock(ReplayProperties.class);
	private final SessionIndexReader sessionIndexReader = mock(SessionIndexReader.class);
	private final RecordingSink sink = new RecordingSink();

	private Orchestrator orchestrator;

	@BeforeEach
	void setUp() throws IOException {
		when(replayProperties.getSpeed()).thenReturn(FAST);
		when(replayProperties.getBucket()).thenReturn(BUCKET);
		when(sessionIndexReader.findSession(anyString(), anyLong())).thenReturn(Optional.empty());
		when(sessionIndexReader.findSession(BUCKET, SESSION)).thenReturn(Optional.of(indexEntry()));
		manifest(StreamType.DRIVERS, StreamType.LAPS, StreamType.STINTS, StreamType.POSITION,
				StreamType.SESSION_RESULT, StreamType.STARTING_GRID, StreamType.CHAMPIONSHIP_DRIVERS, StreamType.CHAMPIONSHIP_TEAMS);
		// A fresh stream per call: a restart reads every file again.
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> lines(ARCHIVE.get(invocation.<String>getArgument(0))));
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties, new StintTimeResolver(jsonReader), sessionIndexReader);
	}

	@AfterEach
	void tearDown() {
		orchestrator.shutdown();
	}

	@Test
	void afterTimelineFollowsBeforeTimelineAndAllTimeseries() {
		playToTheEnd();

		List<StreamType.Release> order = sink.events.stream().map(event -> StreamType.byId(event.type()).release()).toList();
		assertThat(order.lastIndexOf(StreamType.Release.TIMELINE)).isLessThan(order.indexOf(StreamType.Release.AFTER_TIMELINE));
		assertThat(sink.events).filteredOn(event -> isAfterTimeline(event)).hasSize(AFTER_TIMELINE_RECORDS);
		// The derived stints are part of the timeline the results wait for.
		assertThat(order.lastIndexOf(StreamType.Release.AFTER_TIMELINE)).isEqualTo(order.size() - 1);
		assertThat(sink.events).filteredOn(event -> StreamType.STINTS.id().equals(event.type())).hasSize(2);
	}

	/**
	 * The session start would put the results an hour into the past on the feed and on the clocks of
	 * the dashboard; the wall clock would put them into another day.
	 */
	@Test
	void afterTimelineIsStampedWithTheLastTimelineRecordTime() {
		playToTheEnd();

		assertThat(sink.events).filteredOn(event -> isAfterTimeline(event))
				.hasSize(AFTER_TIMELINE_RECORDS)
				.allMatch(event -> LAST_TIMELINE_RECORD.equals(event.eventTime()));
	}

	@Test
	void stopBeforeTimelineExhaustedSendsNoAfterTimelineRecord() throws Exception {
		playLongTimeline();

		assertThat(orchestrator.stop(SESSION)).isEqualTo(Orchestrator.StopResult.STOPPED);

		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);
		assertThat(sink.events).noneMatch(ReleaseGateTest::isAfterTimeline);
	}

	/**
	 * What closing the context does: {@code shutdownNow} interrupts the thread of the run and sets no
	 * cancellation flag. The merge swallows the interrupt and returns as if the timeline were over, so
	 * the flag alone does not tell a finished run from this one.
	 */
	@Test
	void contextShutdownInterruptsWithoutSettingCancelled() throws Exception {
		playLongTimeline();

		orchestrator.shutdown();

		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);
		assertThat(sink.events).noneMatch(ReleaseGateTest::isAfterTimeline);
	}

	@Test
	void forceReleaseDuringTimelineSendsNoAfterTimelineRecord() throws Exception {
		playLongTimeline();

		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.RELEASED);

		// The drain is the last thing the released thread does.
		await().atMost(Duration.ofSeconds(5)).until(() -> sink.flushes > 0);
		assertThat(sink.events).noneMatch(ReleaseGateTest::isAfterTimeline);
	}

	@Test
	void restartClearsThePreviousRunsAfterTimelineRecord() {
		Instant firstRun = playToTheEnd();
		Instant secondRun = playToTheEnd();

		assertThat(secondRun).isAfter(firstRun);
		assertThat(sink.events).filteredOn(event -> isAfterTimeline(event) && firstRun.equals(event.runId())).hasSize(AFTER_TIMELINE_RECORDS);
		assertThat(sink.events).filteredOn(event -> isAfterTimeline(event) && secondRun.equals(event.runId())).hasSize(AFTER_TIMELINE_RECORDS);
		// The second run's results come after its own timeline, not after the first run's.
		List<RawEvent> second = sink.events.stream().filter(event -> secondRun.equals(event.runId())).toList();
		assertThat(isAfterTimeline(second.getLast())).isTrue();
		assertThat(second.stream().filter(event -> !isAfterTimeline(event)).toList())
				.hasSize(second.size() - AFTER_TIMELINE_RECORDS);
	}

	@Test
	void beforeTimelineStreamsAreUnaffectedByTheGate() {
		playToTheEnd();

		assertThat(sink.events.get(0).type()).isEqualTo(StreamType.DRIVERS.id());
		assertThat(sink.events.get(1).type()).isEqualTo(StreamType.DRIVERS.id());
		assertThat(sink.events).filteredOn(event -> StreamType.DRIVERS.id().equals(event.type()))
				.hasSize(2)
				.allMatch(event -> SESSION_START.equals(event.eventTime()));
	}

	@Test
	void failedRunSendsNoAfterTimelineRecord() throws IOException {
		when(jsonReader.readLines("position.jsonl.gz")).thenAnswer(invocation -> failingLines());

		orchestrator.start(SESSION);

		await().atMost(Duration.ofSeconds(5)).until(() -> orchestrator.state(SESSION).phase() == BroadcastPhase.FAILED);
		assertThat(sink.events).anyMatch(event -> StreamType.POSITION.id().equals(event.type()));
		assertThat(sink.events).noneMatch(ReleaseGateTest::isAfterTimeline);
	}

	/**
	 * No timeline record to stamp the results with, so they take the session start. The manifest lists
	 * the results first on purpose: the gate orders them, not the manifest.
	 */
	@Test
	void emptyTimelineStampsResultsWithSessionStart() throws IOException {
		manifest(StreamType.SESSION_RESULT, StreamType.DRIVERS);

		playToTheEnd();

		assertThat(sink.events).extracting(RawEvent::type)
				.containsExactly("drivers", "drivers", "session_result", "session_result");
		assertThat(sink.events).filteredOn(event -> StreamType.SESSION_RESULT.id().equals(event.type()))
				.hasSize(2)
				.allMatch(event -> SESSION_START.equals(event.eventTime()));
		assertThat(orchestrator.state(SESSION).playhead()).isNull();
	}

	/**
	 * A record the stop refused never went on air, so the clock of the broadcast must not show it. The
	 * refused record is read while the run is stalled, and the stop lands in between.
	 */
	@Test
	void playheadNeverAdvancesPastARecordThatWasRefused() throws IOException {
		Stall stall = new Stall();
		when(jsonReader.readLines("position.jsonl.gz")).thenAnswer(invocation -> stallingLines(stall));
		manifest(StreamType.POSITION);

		orchestrator.start(SESSION);
		stall.awaitEntered();
		assertThat(orchestrator.state(SESSION).playhead()).isEqualTo(SESSION_START);

		assertThat(orchestrator.forceRelease(SESSION)).isEqualTo(Orchestrator.ReleaseResult.RELEASED);
		stall.release();

		await().atMost(Duration.ofSeconds(5)).until(() -> sink.flushes > 0);
		assertThat(sink.events).hasSize(1);
		assertThat(orchestrator.state(SESSION).playhead()).isEqualTo(SESSION_START);
	}

	@Test
	void playheadIsTheLastTimelineRecordWhenTheRunFinishes() {
		playToTheEnd();

		assertThat(orchestrator.state(SESSION).playhead()).isEqualTo(LAST_TIMELINE_RECORD);
	}

	/**
	 * A lap with no {@code date_start} (lap 1 of some drivers in every practice and in qualifying) goes
	 * out stamped with the session start, wherever its file puts it. The clock of the broadcast must
	 * not jump back an hour for it, and the results must not be stamped with it when it comes last.
	 */
	@Test
	void playheadNeverMovesBackForARecordStampedWithTheSessionStart() throws IOException {
		when(jsonReader.readLines("laps.jsonl.gz")).thenAnswer(invocation -> lines("""
				{"driver_number":1,"lap_number":2,"date_start":"2023-05-28T13:06:00Z"}
				{"driver_number":14,"lap_number":1,"date_start":null}"""));
		manifest(StreamType.POSITION, StreamType.LAPS, StreamType.SESSION_RESULT);
		Instant lastTimedRecord = Instant.parse("2023-05-28T13:06:00Z");

		playToTheEnd();

		assertThat(sink.events.get(sink.events.size() - 3).eventTime()).isEqualTo(SESSION_START);
		assertThat(orchestrator.state(SESSION).playhead()).isEqualTo(lastTimedRecord);
		assertThat(sink.events).filteredOn(event -> isAfterTimeline(event))
				.hasSize(2)
				.allMatch(event -> lastTimedRecord.equals(event.eventTime()));
	}

	/**
	 * {@code stop} sets the cancellation flag first and interrupts the thread second. A run that ends
	 * its timeline between the two withholds its results, and must then not report the session as
	 * played to the end: FINISHED is the phase a viewer reads as "results are on the way". The flag is
	 * set here from the sink, on the thread of the run, right after the last timeline record, with no
	 * interrupt - the exact state that window leaves.
	 */
	@Test
	void aRunCancelledAfterItsLastTimelineRecordEndsCancelledNotFinished() {
		sink.onSend = event -> {
			if (LAST_TIMELINE_RECORD.equals(event.eventTime()) && StreamType.POSITION.id().equals(event.type())) {
				setCancelledOfTheRun();
			}
		};

		orchestrator.start(SESSION);

		await().atMost(Duration.ofSeconds(5)).until(() -> !orchestrator.state(SESSION).running());
		assertThat(sink.events).noneMatch(ReleaseGateTest::isAfterTimeline);
		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);
	}

	/**
	 * {@code shutdownNow} landing while the results are on their way: an interrupt with no cancellation
	 * flag, after the gate has let the results through. The interrupt is set here from the sink, on the
	 * thread of the run, right after the first result record - so the rest of the results must stay
	 * unsent, and the run ends CANCELLED.
	 */
	@Test
	void anInterruptDuringTheResultsStopsTheRemainingResults() {
		sink.onSend = event -> {
			if (StreamType.SESSION_RESULT.id().equals(event.type())) {
				Thread.currentThread().interrupt();
			}
		};

		orchestrator.start(SESSION);

		await().atMost(Duration.ofSeconds(5)).until(() -> !orchestrator.state(SESSION).running());
		assertThat(sink.events).filteredOn(ReleaseGateTest::isAfterTimeline).hasSize(1);
		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);
	}

	@Test
	void stateCarriesTheSpeedAndTelemetryTheRunStartedWith() {
		when(replayProperties.isTelemetry()).thenReturn(true);
		playToTheEnd();
		// A change of configuration after the start does not rewrite the run.
		when(replayProperties.getSpeed()).thenReturn(1);
		when(replayProperties.isTelemetry()).thenReturn(false);

		BroadcastState state = orchestrator.state(SESSION);
		assertThat(state.speed()).isEqualTo(FAST);
		assertThat(state.telemetry()).isTrue();
	}

	private Instant playToTheEnd() {
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		Instant runId = orchestrator.state(SESSION).runId();
		await().atMost(Duration.ofSeconds(5)).until(() -> orchestrator.state(SESSION).phase() == BroadcastPhase.FINISHED);
		return runId;
	}

	/** Starts a run at 1x and returns once it is asleep in the hour between its two records. */
	private void playLongTimeline() throws Exception {
		when(replayProperties.getSpeed()).thenReturn(1);
		when(jsonReader.readLines("position.jsonl.gz")).thenAnswer(invocation -> lines(LONG_TIMELINE));
		manifest(StreamType.DRIVERS, StreamType.POSITION, StreamType.SESSION_RESULT, StreamType.CHAMPIONSHIP_DRIVERS);

		orchestrator.start(SESSION);

		assertThat(sink.firstTimelineRecord.await(5, TimeUnit.SECONDS)).isTrue();
		assertThat(orchestrator.isRunning(SESSION)).isTrue();
	}

	/**
	 * The first half of {@code stop}, without the interrupt that follows it.
	 *
	 * <p>{@code start} submits the run from inside {@code sessionLock.compute}, and the map shows the
	 * entry only after {@code compute} returns. A fast run can reach this call first, so the call waits
	 * for the entry.
	 */
	private void setCancelledOfTheRun() {
		try {
			Field lock = Orchestrator.class.getDeclaredField("sessionLock");
			lock.setAccessible(true);
			Map<?, ?> sessionLock = (Map<?, ?>) lock.get(orchestrator);
			Object broadcast = await().atMost(Duration.ofSeconds(5)).pollInterval(Duration.ofMillis(1))
					.until(() -> sessionLock.get(String.valueOf(SESSION)), Objects::nonNull);
			Field cancelled = broadcast.getClass().getDeclaredField("cancelled");
			cancelled.setAccessible(true);
			cancelled.setBoolean(broadcast, true);
		} catch (ReflectiveOperationException e) {
			throw new IllegalStateException(e);
		}
	}

	private void manifest(StreamType... types) throws IOException {
		List<ResolvedStream> streams = Arrays.stream(types)
				.map(type -> new ResolvedStream(type, List.of(type.id() + ".jsonl.gz")))
				.toList();
		when(manifestReader.readForSession(SESSION)).thenReturn(new ResolvedManifest(SESSION, SESSION_START, streams));
	}

	private static boolean isAfterTimeline(RawEvent event) {
		return StreamType.byId(event.type()).release() == StreamType.Release.AFTER_TIMELINE;
	}

	private Stream<JsonNode> lines(String text) {
		return text.lines().map(mapper::readTree);
	}

	/** One position record, then a read of the archive that fails, as a truncated gzip would. */
	private Stream<JsonNode> failingLines() {
		return IntStream.range(0, 3).mapToObj(i -> {
			if (i == 2) {
				throw new UncheckedIOException(new IOException("Unexpected end of ZLIB input stream"));
			}
			return mapper.readTree("{\"driver_number\":1,\"position\":1,\"date\":\"" + SESSION_START.plusSeconds(i) + "\"}");
		});
	}

	/**
	 * Records a millisecond apart. The third one cannot be read until the stall is released, so the run
	 * hangs while it holds the second one, already taken off the merge and not yet sent. The wait
	 * spins, as a read of the archive answers no interrupt.
	 */
	private Stream<JsonNode> stallingLines(Stall stall) {
		return IntStream.range(0, 3).mapToObj(i -> {
			if (i == 2) {
				stall.enterOnce();
			}
			return mapper.readTree("{\"driver_number\":1,\"position\":1,\"date\":\"" + SESSION_START.plusMillis(i) + "\"}");
		});
	}

	private static SessionIndex.Entry indexEntry() {
		return new SessionIndex.Entry(SESSION, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Race", "Race", SESSION_START.toString(), null, "year=2023/meeting=1210/session=9094_race", true);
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

	/** Keeps the order of the sends, and opens a latch on the first record of the timeline. */
	private static final class RecordingSink implements EventSink {

		private final List<RawEvent> events = new CopyOnWriteArrayList<>();
		private final CountDownLatch firstTimelineRecord = new CountDownLatch(1);

		private volatile int flushes;

		/** Runs on the thread of the broadcast, after the record is kept. */
		private volatile Consumer<RawEvent> onSend = event -> { };

		@Override
		public void send(RawEvent event) {
			events.add(event);
			onSend.accept(event);
			if (StreamType.byId(event.type()).release() == StreamType.Release.TIMELINE) {
				firstTimelineRecord.countDown();
			}
		}

		@Override
		public void sendTick(BroadcastTick tick) {
		}

		@Override
		public void flush() {
			flushes++;
		}
	}
}
