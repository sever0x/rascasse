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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The clock of a broadcast on {@code broadcast.clock}: a tick every 250 ms of wall time while the run
 * plays its timeline, carrying where on the timeline the run stands between two records. The wall clock
 * and the sleep are both fakes, and time moves only when the run sleeps or a sink says so, so every
 * tick lands at an exact wall time.
 */
class BroadcastTickTest {

	private static final long SESSION = 9094;

	private static final String BUCKET = "test-bucket";

	private static final Instant SESSION_START = Instant.parse("2023-05-28T12:55:00Z");

	private static final Instant WALL_START = Instant.parse("2026-09-30T10:00:00Z");

	private static final Duration TICK = Duration.ofMillis(250);

	/** Three records: one second, then nine seconds of the session between them. */
	private static final String TIMELINE = """
			{"driver_number":1,"position":1,"date":"2023-05-28T13:00:00Z"}
			{"driver_number":1,"position":2,"date":"2023-05-28T13:00:01Z"}
			{"driver_number":1,"position":1,"date":"2023-05-28T13:00:10Z"}""";

	private static final Instant FIRST_RECORD = Instant.parse("2023-05-28T13:00:00Z");
	private static final Instant SECOND_RECORD = Instant.parse("2023-05-28T13:00:01Z");
	private static final Instant LAST_RECORD = Instant.parse("2023-05-28T13:00:10Z");

	private final ObjectMapper mapper = new ObjectMapper();
	private final ManifestReader manifestReader = mock(ManifestReader.class);
	private final JsonReader jsonReader = mock(JsonReader.class);
	private final ReplayProperties replayProperties = mock(ReplayProperties.class);
	private final SessionIndexReader sessionIndexReader = mock(SessionIndexReader.class);
	private final FakeClock clock = new FakeClock(WALL_START);
	private final FakeSleeper sleeper = new FakeSleeper(clock);
	private final RecordingSink sink = new RecordingSink(clock);

	private final Map<String, String> archive = new HashMap<>(Map.of(
			"drivers.jsonl.gz", """
					{"driver_number":1,"name_acronym":"VER"}""",
			"position.jsonl.gz", TIMELINE,
			"session_result.jsonl.gz", """
					{"driver_number":1,"position":1,"points":25}"""));

	private Orchestrator orchestrator;

	@BeforeEach
	void setUp() throws IOException {
		when(replayProperties.getSpeed()).thenReturn(1);
		when(replayProperties.getBucket()).thenReturn(BUCKET);
		when(sessionIndexReader.findSession(anyString(), anyLong())).thenReturn(Optional.empty());
		when(sessionIndexReader.findSession(BUCKET, SESSION)).thenReturn(Optional.of(indexEntry()));
		manifest(StreamType.DRIVERS, StreamType.POSITION, StreamType.SESSION_RESULT);
		when(jsonReader.readLines(anyString())).thenAnswer(invocation -> lines(archive.get(invocation.<String>getArgument(0))));
		orchestrator = new Orchestrator(manifestReader, jsonReader, sink, replayProperties,
				new StintTimeResolver(jsonReader), sessionIndexReader, clock, sleeper);
	}

	@AfterEach
	void tearDown() {
		sleeper.unblock();
		orchestrator.shutdown();
	}

	/** Ten seconds of wall time at 1x: a tick at the first record, then one every 250 ms, 41 in all. */
	@Test
	void ticksEveryTwoHundredFiftyMillisecondsOfWallTime() {
		playToTheEnd();

		List<Sent> ticks = sink.ticks();
		assertThat(ticks).hasSize(41);
		assertThat(ticks.getFirst().wall()).isEqualTo(WALL_START);
		assertThat(ticks.getLast().wall()).isEqualTo(WALL_START.plusSeconds(10));
		for (int i = 1; i < ticks.size(); i++) {
			assertThat(Duration.between(ticks.get(i - 1).wall(), ticks.get(i).wall())).isEqualTo(TICK);
		}
		assertThat(ticks).allSatisfy(tick -> {
			assertThat(tick.tick().sessionKey()).isEqualTo(SESSION);
			assertThat(tick.tick().runId()).isEqualTo(orchestrator.state(SESSION).runId());
		});
	}

	/**
	 * At 2x a tick moves the playhead on by half a second. Two seconds of wall time into the run the
	 * last record sent is still the one at 13:00:01, and the tick says 13:00:04.
	 */
	@Test
	void tickCarriesTheInterpolatedPlayheadNotTheLastRecordTime() {
		when(replayProperties.getSpeed()).thenReturn(2);

		playToTheEnd();

		List<Sent> ticks = sink.ticks();
		assertThat(ticks).hasSize(21);
		assertThat(ticks).allSatisfy(tick -> assertThat(tick.tick().playhead())
				.isEqualTo(FIRST_RECORD.plus(Duration.between(WALL_START, tick.wall()).multipliedBy(2))));

		Sent atTwoSeconds = ticks.stream().filter(tick -> tick.wall().equals(WALL_START.plusSeconds(2))).findFirst().orElseThrow();
		assertThat(atTwoSeconds.tick().playhead()).isEqualTo(Instant.parse("2023-05-28T13:00:04Z"));
		assertThat(sink.lastRecordBefore(atTwoSeconds).eventTime()).isEqualTo(SECOND_RECORD);
	}

	/**
	 * A stopped run sends no tick. The run is held in its sleep between two records, three ticks out,
	 * and stopped there; the sleeps it was still owed are then let go.
	 */
	@Test
	void noTicksWhenNotRunning() {
		sleeper.blockEverySleep();

		orchestrator.start(SESSION);
		await().atMost(Duration.ofSeconds(5)).until(sleeper::waiting);
		assertThat(sink.ticks()).hasSize(1);
		sleeper.allow(2);
		await().atMost(Duration.ofSeconds(5)).until(() -> sleeper.sleeps.size() == 2 && sleeper.waiting());
		assertThat(sink.ticks()).hasSize(3);

		assertThat(orchestrator.stop(SESSION)).isEqualTo(Orchestrator.StopResult.STOPPED);
		sleeper.unblock();

		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);
		assertThat(sink.ticks()).hasSize(3);
		assertThat(sink.records()).extracting(RawEvent::eventTime).containsExactly(SESSION_START, FIRST_RECORD);
	}

	/** The roster before the timeline and the results after it are sent with no tick among them. */
	@Test
	void noTicksOutsideTheTimeline() {
		playToTheEnd();

		List<Sent> sent = sink.sent;
		assertThat(sink.ticks()).isNotEmpty();
		int firstTick = indexOf(sent, Sent::isTick);
		int lastTick = lastIndexOf(sent, Sent::isTick);
		assertThat(lastIndexOf(sent, s -> is(s, StreamType.DRIVERS))).isLessThan(firstTick);
		assertThat(lastTick).isLessThan(lastIndexOf(sent, s -> is(s, StreamType.POSITION)));
		assertThat(indexOf(sent, s -> is(s, StreamType.SESSION_RESULT))).isGreaterThan(lastTick);
	}

	/**
	 * Nine seconds between two records at 1x. The run sleeps no longer than a tick at a time, and the
	 * gap is filled with ticks: 36 of them, from 1.25 s to 10 s.
	 */
	@Test
	void longSleepBetweenRecordsIsCutIntoTicks() {
		playToTheEnd();

		assertThat(sleeper.sleeps).isNotEmpty().allSatisfy(sleep -> assertThat(sleep).isLessThanOrEqualTo(TICK));

		List<Sent> sent = sink.sent;
		int second = indexOf(sent, s -> !s.isTick() && SECOND_RECORD.equals(s.record().eventTime()));
		int last = indexOf(sent, s -> !s.isTick() && LAST_RECORD.equals(s.record().eventTime()));
		List<Sent> between = sent.subList(second + 1, last);
		assertThat(between).hasSize(36).allMatch(Sent::isTick);
		assertThat(between.getFirst().wall()).isEqualTo(WALL_START.plusMillis(1250));
		assertThat(between.getLast().wall()).isEqualTo(WALL_START.plusSeconds(10));
	}

	/**
	 * The cancellation flag without the interrupt, set in the fourth sleep. The tick that falls due
	 * right after it is refused, as a record would be, and the run ends there.
	 */
	@Test
	void tickRespectsCancelledTheSameWayEmitDoes() {
		sleeper.onSleep = call -> {
			if (call == 4) {
				setCancelledOfTheRun();
			}
		};

		orchestrator.start(SESSION);
		await().atMost(Duration.ofSeconds(5)).until(() -> !orchestrator.state(SESSION).running());

		assertThat(orchestrator.state(SESSION).phase()).isEqualTo(BroadcastPhase.CANCELLED);
		assertThat(sink.ticks()).extracting(Sent::wall)
				.containsExactly(WALL_START, WALL_START.plusMillis(250), WALL_START.plusMillis(500), WALL_START.plusMillis(750));
		assertThat(sink.records()).extracting(RawEvent::eventTime).containsExactly(SESSION_START, FIRST_RECORD);
	}

	/**
	 * A sink that takes 240 ms per record, against records 10 ms apart at 1x: the run is always behind
	 * and never sleeps. A tick then goes out between two records whenever one is due, and two ticks are
	 * still never closer than 250 ms: no more than four in a second.
	 */
	@Test
	void aSinkBehindTheTempoGetsNoMoreThanFourTicksASecond() {
		denseTimeline();

		playToTheEnd();

		List<Sent> ticks = sink.ticks();
		assertThat(ticks).hasSizeGreaterThan(5);
		for (int i = 1; i < ticks.size(); i++) {
			assertThat(Duration.between(ticks.get(i - 1).wall(), ticks.get(i).wall())).isGreaterThanOrEqualTo(TICK);
		}
	}

	/** Behind the tempo, the playhead of a tick waits at the record not sent yet instead of running past it. */
	@Test
	void aTickNeverRunsAheadOfTheNextRecord() {
		denseTimeline();

		playToTheEnd();

		List<Sent> sent = sink.sent;
		assertThat(sink.ticks()).isNotEmpty();
		for (int i = 0; i < sent.size(); i++) {
			if (sent.get(i).isTick()) {
				Instant next = sent.subList(i + 1, sent.size()).stream().filter(s -> !s.isTick()).findFirst().orElseThrow().record().eventTime();
				assertThat(sent.get(i).tick().playhead()).isBeforeOrEqualTo(next);
			}
		}
	}

	/**
	 * A lap with no {@code date_start} goes out stamped with the session start, in the middle of the
	 * timeline. The sink is slow on the lap before it, so a tick falls due while that record is the
	 * next one. The clock of the broadcast does not jump back an hour for it.
	 */
	@Test
	void tickPlayheadNeverMovesBack() throws IOException {
		Instant datedLap = Instant.parse("2023-05-28T13:00:02Z");
		archive.put("laps.jsonl.gz", """
				{"driver_number":1,"lap_number":2,"date_start":"2023-05-28T13:00:02Z"}
				{"driver_number":14,"lap_number":1,"date_start":null}""");
		manifest(StreamType.POSITION, StreamType.LAPS);
		sink.onRecord = event -> {
			if (StreamType.LAPS.id().equals(event.type()) && datedLap.equals(event.eventTime())) {
				clock.advance(Duration.ofMillis(300));
			}
		};

		playToTheEnd();

		List<Instant> times = sink.records().stream().map(RawEvent::eventTime).toList();
		assertThat(times.get(times.indexOf(datedLap) + 1)).isEqualTo(SESSION_START);
		List<Instant> playheads = sink.ticks().stream().map(tick -> tick.tick().playhead()).toList();
		assertThat(playheads).isSorted().contains(datedLap);
		assertThat(playheads.getFirst()).isEqualTo(FIRST_RECORD);
	}

	private void denseTimeline() {
		archive.put("position.jsonl.gz", String.join("\n", IntStream.range(0, 20)
				.mapToObj(i -> "{\"driver_number\":1,\"position\":1,\"date\":\"" + FIRST_RECORD.plusMillis(10L * i) + "\"}")
				.toList()));
		sink.onRecord = event -> clock.advance(Duration.ofMillis(240));
	}

	private void playToTheEnd() {
		assertThat(orchestrator.start(SESSION)).isEqualTo(Orchestrator.StartResult.STARTED);
		await().atMost(Duration.ofSeconds(5)).until(() -> orchestrator.state(SESSION).phase() == BroadcastPhase.FINISHED);
	}

	/**
	 * The first half of {@code stop}, without the interrupt that follows it.
	 *
	 * <p>{@code start} submits the run from inside {@code sessionLock.compute}, and the map shows the
	 * entry only after {@code compute} returns. With a fake sleeper the run can reach this call first,
	 * so the call waits for the entry.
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

	private Stream<JsonNode> lines(String text) {
		return text.lines().map(mapper::readTree);
	}

	private static boolean is(Sent sent, StreamType type) {
		return !sent.isTick() && type.id().equals(sent.record().type());
	}

	private static int indexOf(List<Sent> sent, Predicate<Sent> test) {
		return IntStream.range(0, sent.size()).filter(i -> test.test(sent.get(i))).findFirst().orElseThrow();
	}

	private static int lastIndexOf(List<Sent> sent, Predicate<Sent> test) {
		return IntStream.range(0, sent.size()).filter(i -> test.test(sent.get(i))).reduce((a, b) -> b).orElseThrow();
	}

	private static SessionIndex.Entry indexEntry() {
		return new SessionIndex.Entry(SESSION, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Race", "Race", SESSION_START.toString(), null, "year=2023/meeting=1210/session=9094_race", true);
	}

	/** One send: a record or a tick, and the wall time it left at. */
	private record Sent(Instant wall, RawEvent record, BroadcastTick tick) {

		boolean isTick() {
			return tick != null;
		}
	}

	/** A wall clock that moves only when told to. */
	private static final class FakeClock extends Clock {

		private volatile Instant now;

		private FakeClock(Instant now) {
			this.now = now;
		}

		private synchronized void advance(Duration duration) {
			now = now.plus(duration);
		}

		@Override
		public Instant instant() {
			return now;
		}

		@Override
		public ZoneId getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			throw new UnsupportedOperationException();
		}
	}

	/**
	 * A sleep that moves the fake clock by what was asked, at once. It can be made to wait for a permit
	 * first; that wait answers the interrupt, as a real sleep does.
	 */
	private static final class FakeSleeper implements Orchestrator.Sleeper {

		private final FakeClock clock;
		private final List<Duration> sleeps = new CopyOnWriteArrayList<>();
		private final AtomicInteger calls = new AtomicInteger();
		private final Semaphore permits = new Semaphore(0);

		private volatile boolean blocking;
		private volatile boolean waiting;

		/** Runs on the thread of the run, with the number of the call, before the clock moves. */
		private volatile IntConsumer onSleep = call -> { };

		private FakeSleeper(FakeClock clock) {
			this.clock = clock;
		}

		@Override
		public void sleep(Duration duration) throws InterruptedException {
			onSleep.accept(calls.incrementAndGet());
			if (blocking) {
				waiting = true;
				try {
					permits.acquire();
				} finally {
					waiting = false;
				}
			}
			sleeps.add(duration);
			clock.advance(duration);
		}

		private void blockEverySleep() {
			blocking = true;
		}

		private boolean waiting() {
			return waiting;
		}

		private void allow(int sleeps) {
			permits.release(sleeps);
		}

		private void unblock() {
			blocking = false;
			permits.release(1_000);
		}
	}

	/** Keeps records and ticks in the order they were sent, each with the wall time of its send. */
	private static final class RecordingSink implements EventSink {

		private final FakeClock clock;
		private final List<Sent> sent = new CopyOnWriteArrayList<>();

		/** Runs on the thread of the run, after a record is kept. */
		private volatile Consumer<RawEvent> onRecord = event -> { };

		private RecordingSink(FakeClock clock) {
			this.clock = clock;
		}

		@Override
		public void send(RawEvent event) {
			sent.add(new Sent(clock.instant(), event, null));
			onRecord.accept(event);
		}

		@Override
		public void sendTick(BroadcastTick tick) {
			sent.add(new Sent(clock.instant(), null, tick));
		}

		private List<Sent> ticks() {
			return sent.stream().filter(Sent::isTick).toList();
		}

		private List<RawEvent> records() {
			return sent.stream().filter(s -> !s.isTick()).map(Sent::record).toList();
		}

		private RawEvent lastRecordBefore(Sent tick) {
			List<RawEvent> before = new ArrayList<>();
			for (Sent s : sent) {
				if (s == tick) {
					break;
				}
				if (!s.isTick()) {
					before.add(s.record());
				}
			}
			return before.getLast();
		}
	}
}
