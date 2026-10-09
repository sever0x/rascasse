package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.FeedKind;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.ResultRow;
import io.github.sever0x.opentelemetry.event.ResultStatus;
import io.github.sever0x.opentelemetry.event.SessionPhase;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastState;
import io.github.sever0x.opentelemetry.serving.replay.ReplayLauncher;
import io.github.sever0x.opentelemetry.serving.store.ApplyResult;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import io.github.sever0x.opentelemetry.serving.store.SessionStore;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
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
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The pieces every stream test needs: a clock it moves by hand, a store and a replay it answers for,
 * and a transport that records frames instead of writing them to a socket.
 *
 * <p>No test here waits on real time or a real tick: the scheduler is not involved, and
 * {@link LeaderboardStream#tick()} is called directly.
 */
final class StreamTestSupport {

	static final long SESSION = 9094L;
	static final long OTHER_SESSION = 9090L;
	static final Instant RUN = Instant.parse("2023-05-28T13:00:00Z");
	static final Instant LATER_RUN = Instant.parse("2023-05-28T14:00:00Z");
	static final Instant T0 = Instant.parse("2026-09-12T10:00:00Z");

	private StreamTestSupport() {
	}

	static EnrichedRow row(long sessionKey, int driverNumber, Instant runId, long version, Integer position) {
		return new EnrichedRow(sessionKey, driverNumber, runId, version, runId.plusSeconds(version),
				"VER", "Max Verstappen", "Red Bull Racing", "3671C6", position, 0,
				null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);
	}

	static SessionState state(long sessionKey, Instant runId, long version, TrackFlag flag) {
		return new SessionState(sessionKey, runId, version, runId.plusSeconds(version), SessionPhase.STARTED,
				null, null, null, null, flag, List.of(), null, null, null, List.of(), Map.of(), null);
	}

	static SessionResults results(long sessionKey, Instant runId, long version) {
		ResultRow winner = new ResultRow(1, 1, 78, "1:48:51.980", null, 25.0, null, null, null, ResultStatus.CLASSIFIED);
		return new SessionResults(sessionKey, runId, version, runId.plusSeconds(version), List.of(winner), List.of(),
				List.of(), List.of());
	}

	static FeedEvent feedEvent(long sessionKey, Instant runId, String id, Instant eventTime) {
		return new FeedEvent(sessionKey, runId, id, eventTime, FeedKind.BLUE_FLAG, 12, List.of(20),
				"WAVED BLUE FLAG FOR CAR 20 (MAG)", "BLUE", null, null, null, null, null);
	}

	/** Driver {@code driverNumber} on lap 33 with sector 1 open, or none when {@code sector1} is {@code null}. */
	static LapProgress laps(long sessionKey, int driverNumber, Instant runId, long version, String sector1) {
		return new LapProgress(sessionKey, driverNumber, runId, version, 33, Arrays.asList(sector1, null, null),
				Arrays.asList(sector1 == null ? null : List.of(2049, 2051), null, null));
	}

	static ServingProperties properties() {
		ServingProperties properties = new ServingProperties();
		properties.setBucket("f1-telemetry-raw");
		ServingProperties.Stream stream = properties.getStream();
		stream.setStatusInterval(Duration.ofSeconds(1));
		stream.setPingInterval(Duration.ofSeconds(15));
		stream.setEmitterTimeout(Duration.ofMinutes(30));
		stream.setSchedulerEnabled(false);
		return properties;
	}

	/** A clock the test moves; nothing in these tests sleeps. */
	static final class MutableClock extends Clock {

		private Instant instant = T0;

		@Override
		public ZoneId getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			return this;
		}

		@Override
		public Instant instant() {
			return instant;
		}

		void advance(Duration amount) {
			instant = instant.plus(amount);
		}
	}

	/**
	 * The read-model, rows and session parts both, answering whatever the test put in it. Like the
	 * real store, putting a record in raises the session's run marker to that record's run, and a
	 * reset raises it by one millisecond.
	 */
	static final class FakeStore implements LeaderboardStore, SessionStore {

		private final Map<Long, List<EnrichedRow>> snapshots = new HashMap<>();
		private final Map<Long, SessionState> states = new HashMap<>();
		private final Map<Long, SessionResults> results = new HashMap<>();
		private final Map<Long, List<FeedEvent>> feeds = new HashMap<>();
		private final Map<Long, Instant> markers = new HashMap<>();
		private final Map<Long, List<LapProgress>> laps = new HashMap<>();
		private ApplyResult result = ApplyResult.APPLIED;
		final AtomicInteger snapshotReads = new AtomicInteger();
		final List<Integer> feedLimits = new ArrayList<>();

		@Override
		public ApplyResult apply(EnrichedRow row) {
			return result;
		}

		@Override
		public List<EnrichedRow> snapshot(long sessionKey) {
			snapshotReads.incrementAndGet();
			return snapshots.getOrDefault(sessionKey, List.of());
		}

		@Override
		public void resetSession(long sessionKey) {
			snapshots.remove(sessionKey);
			states.remove(sessionKey);
			results.remove(sessionKey);
			feeds.remove(sessionKey);
			laps.remove(sessionKey);
			markers.computeIfPresent(sessionKey, (key, marker) -> marker.plusMillis(1));
		}

		@Override
		public ApplyResult applyState(SessionState state) {
			return result;
		}

		@Override
		public ApplyResult applyResults(SessionResults results) {
			return result;
		}

		@Override
		public ApplyResult applyFeedEvent(FeedEvent event) {
			return result;
		}

		@Override
		public ApplyResult applyLaps(LapProgress progress) {
			return result;
		}

		@Override
		public List<LapProgress> laps(long sessionKey) {
			return laps.getOrDefault(sessionKey, List.of());
		}

		@Override
		public List<FeedEvent> feedSnapshot(long sessionKey, int limit) {
			feedLimits.add(limit);
			List<FeedEvent> feed = feeds.getOrDefault(sessionKey, List.of());
			return feed.subList(Math.max(0, feed.size() - limit), feed.size());
		}

		@Override
		public Optional<SessionState> state(long sessionKey) {
			return Optional.ofNullable(states.get(sessionKey));
		}

		@Override
		public Optional<SessionResults> results(long sessionKey) {
			return Optional.ofNullable(results.get(sessionKey));
		}

		@Override
		public Optional<Instant> run(long sessionKey) {
			return Optional.ofNullable(markers.get(sessionKey));
		}

		void holds(long sessionKey, EnrichedRow... rows) {
			snapshots.put(sessionKey, List.of(rows));
			for (EnrichedRow row : rows) {
				raiseMarker(sessionKey, row.runId());
			}
		}

		void holds(long sessionKey, SessionState state) {
			states.put(sessionKey, state);
			raiseMarker(sessionKey, state.runId());
		}

		void holds(long sessionKey, SessionResults sessionResults) {
			results.put(sessionKey, sessionResults);
			raiseMarker(sessionKey, sessionResults.runId());
		}

		/** The feed of a session, oldest first, as the store keeps it. */
		void holdsFeed(long sessionKey, List<FeedEvent> feed) {
			feeds.put(sessionKey, List.copyOf(feed));
			feed.forEach(event -> raiseMarker(sessionKey, event.runId()));
		}

		void holdsLaps(long sessionKey, List<LapProgress> held) {
			laps.put(sessionKey, List.copyOf(held));
			held.forEach(progress -> raiseMarker(sessionKey, progress.runId()));
		}

		/** The marker alone, as a reset or a record of a newer run leaves it. */
		void marks(long sessionKey, Instant runId) {
			markers.put(sessionKey, runId);
		}

		private void raiseMarker(long sessionKey, Instant runId) {
			markers.merge(sessionKey, runId, (current, candidate) -> candidate.isAfter(current) ? candidate : current);
		}

		void answers(ApplyResult result) {
			this.result = result;
		}
	}

	/** Replay, answering one phase for every session, and counting any attempt to start a broadcast. */
	static final class FakeLauncher extends ReplayLauncher {

		private Optional<BroadcastState> state = Optional.of(new BroadcastState(BroadcastPhase.RUNNING, RUN, null, null, 25, false));
		final AtomicInteger startAttempts = new AtomicInteger();
		final AtomicInteger stateReads = new AtomicInteger();

		FakeLauncher() {
			super(properties(), Clock.systemUTC());
		}

		@Override
		public Optional<BroadcastState> state(long sessionKey) {
			stateReads.incrementAndGet();
			return state;
		}

		@Override
		public boolean trigger(long sessionKey) {
			startAttempts.incrementAndGet();
			return true;
		}

		@Override
		public boolean start(long sessionKey) {
			startAttempts.incrementAndGet();
			return true;
		}

		void reports(BroadcastPhase phase) {
			state = Optional.of(new BroadcastState(phase, RUN, null, null, 25, false));
		}

		void reports(BroadcastPhase phase, Instant playhead) {
			state = Optional.of(new BroadcastState(phase, RUN, null, playhead, 25, false));
		}

		void reportsWithTelemetry(BroadcastPhase phase, Instant playhead) {
			state = Optional.of(new BroadcastState(phase, RUN, null, playhead, 25, true));
		}

		void unreachable() {
			state = Optional.empty();
		}
	}

	/** Records what would have gone over the wire, one entry per frame, in order. */
	static final class RecordingTransport implements LeaderboardStream.FrameTransport {

		private final List<Frame> frames = new ArrayList<>();
		private final Set<SseEmitter> broken = java.util.concurrent.ConcurrentHashMap.newKeySet();

		/** From now on every send to this connection fails, the way a closed socket does. */
		void breaks(SseEmitter emitter) {
			broken.add(emitter);
		}

		@Override
		public void send(SseEmitter emitter, Set<ResponseBodyEmitter.DataWithMediaType> items) throws IOException {
			if (broken.contains(emitter)) {
				throw new IOException("connection closed");
			}
			StringBuilder text = new StringBuilder();
			Object payload = null;
			for (ResponseBodyEmitter.DataWithMediaType item : items) {
				Object data = item.getData();
				if (data instanceof String string) {
					text.append(string);
				} else {
					payload = data;
				}
			}
			synchronized (frames) {
				frames.add(new Frame(emitter, text.toString(), payload));
			}
		}

		List<Frame> all() {
			synchronized (frames) {
				return List.copyOf(frames);
			}
		}

		List<Frame> of(SseEmitter emitter) {
			return all().stream().filter(frame -> frame.emitter() == emitter).toList();
		}

		List<SnapshotFrame> snapshots(SseEmitter emitter) {
			return of(emitter).stream()
					.map(Frame::payload)
					.filter(SnapshotFrame.class::isInstance)
					.map(SnapshotFrame.class::cast)
					.toList();
		}

		List<DeltaFrame> deltas(SseEmitter emitter) {
			return of(emitter).stream()
					.map(Frame::payload)
					.filter(DeltaFrame.class::isInstance)
					.map(DeltaFrame.class::cast)
					.toList();
		}

		List<StatusFrame> statuses(SseEmitter emitter) {
			return of(emitter).stream()
					.map(Frame::payload)
					.filter(StatusFrame.class::isInstance)
					.map(StatusFrame.class::cast)
					.toList();
		}

		List<SessionFrame> sessionFrames(SseEmitter emitter) {
			return payloads(emitter, SessionFrame.class);
		}

		List<FeedFrame> feedFrames(SseEmitter emitter) {
			return payloads(emitter, FeedFrame.class);
		}

		List<ResultsFrame> resultsFrames(SseEmitter emitter) {
			return payloads(emitter, ResultsFrame.class);
		}

		List<LapsFrame> lapsFrames(SseEmitter emitter) {
			return payloads(emitter, LapsFrame.class);
		}

		/** Every object this connection was sent, in order; keep-alive comments and retry lines left out. */
		List<Object> payloads(SseEmitter emitter) {
			return of(emitter).stream().map(Frame::payload).filter(Objects::nonNull).toList();
		}

		private <T> List<T> payloads(SseEmitter emitter, Class<T> type) {
			return payloads(emitter).stream().filter(type::isInstance).map(type::cast).toList();
		}

		List<Frame> pings(SseEmitter emitter) {
			return of(emitter).stream().filter(frame -> frame.text().contains(":ping")).toList();
		}

		void clear() {
			synchronized (frames) {
				frames.clear();
			}
		}
	}

	/** One recorded frame: which connection it went to, its wire text, and the object it carried. */
	record Frame(SseEmitter emitter, String text, Object payload) {
	}

	/** Runs the test's own action inside the window {@code subscribe} leaves around its read. */
	static final class TestHook implements SnapshotRaceHook {

		Runnable before = () -> {
		};

		Runnable after = () -> {
		};

		@Override
		public void beforeRead(long sessionKey) {
			before.run();
		}

		@Override
		public void afterRead(long sessionKey) {
			after.run();
		}
	}
}
