package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastState;
import io.github.sever0x.opentelemetry.serving.replay.ReplayLauncher;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import io.github.sever0x.opentelemetry.serving.store.SessionStore;
import jakarta.annotation.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Fans one session out to every open SSE connection: a full snapshot when a viewer connects, the
 * changes of every tick after that, and a fresh snapshot to everyone on a run change or a reset. The
 * rows, the session state, the feed, the results and the open laps all go through here, so they share one lock,
 * one tick and one snapshot, and a viewer never sees two of them from different moments.
 *
 * <p>One {@link ReentrantLock} per session guards its subscriber list, its buffer and every send to
 * it - registering, removing, draining the buffer and writing a frame all happen under it. Reading
 * the store and replay's status in {@link #subscribe} happens outside the lock, since both can be
 * slow; the race that leaves open between that read and the read finding its place in the lock is
 * resolved by the {@code ready} flag on {@link Subscriber} - see {@link #subscribe} and
 * {@link #promoteToReady}.
 *
 * <p>A subscriber that has not had its first snapshot yet is never sent a change directly: records
 * applied in that window are merged into its own backlog and delivered right after its snapshot. A
 * run change or a reset clears every backlog and promotes every subscriber, including one still
 * waiting, to ready with a snapshot of its own.
 *
 * <p>The limit of holding the lock across the sends: a client the operating system is slow to accept
 * bytes from delays that session's other frames, and the listeners' calls with them. At four ticks
 * a second that is not a load anyone can feel, but it is the reason a send here is never allowed to
 * wait on anything but the socket. The same goes for the store read in {@link #onNewRun}, which is
 * under the lock on purpose: a stalled Redis stalls that session's fan-out rather than letting a
 * newer change overtake an older snapshot.
 */
@Component
public class LeaderboardStream {

	private static final long RETRY_MILLIS = 1000;

	private final LeaderboardStore store;
	private final SessionStore sessionStore;
	private final ReplayLauncher replayLauncher;
	private final Clock clock;
	private final SnapshotRaceHook hook;
	private final Duration statusInterval;
	private final Duration pingInterval;
	private final long emitterTimeoutMillis;
	private final int feedSnapshotSize;
	private final FrameTransport transport;

	/**
	 * One entry per session anyone has watched. An entry outlives its subscribers and is never
	 * removed: {@link #subscribe} takes the entry before it takes the lock, and a removal between
	 * those two steps would leave the new subscriber holding an entry that no fan-out reaches - a
	 * table on screen that never moves again. An entry costs a lock, an empty list, an empty buffer
	 * and a few timestamps, and there are as many of them as sessions in the archive.
	 */
	private final ConcurrentHashMap<Long, SessionEntry> sessions = new ConcurrentHashMap<>();

	@Autowired
	public LeaderboardStream(LeaderboardStore store, SessionStore sessionStore, ReplayLauncher replayLauncher, Clock clock,
			SnapshotRaceHook hook, ServingProperties properties) {
		this(store, sessionStore, replayLauncher, clock, hook, properties, (emitter, items) -> emitter.send(items));
	}

	LeaderboardStream(LeaderboardStore store, SessionStore sessionStore, ReplayLauncher replayLauncher, Clock clock,
			SnapshotRaceHook hook, ServingProperties properties, FrameTransport transport) {
		this.store = store;
		this.sessionStore = sessionStore;
		this.replayLauncher = replayLauncher;
		this.clock = clock;
		this.hook = hook;
		ServingProperties.Stream streamProperties = properties.getStream();
		this.statusInterval = streamProperties.getStatusInterval();
		this.pingInterval = streamProperties.getPingInterval();
		this.emitterTimeoutMillis = streamProperties.getEmitterTimeout().toMillis();
		this.feedSnapshotSize = streamProperties.getFeedSnapshotSize();
		this.transport = transport;
	}

	/**
	 * Registers a new viewer of a session and returns the emitter to hand back to the controller.
	 *
	 * <p>The subscriber is registered, marked not ready, before the store and replay are read - a
	 * record applied in that window is not lost, because the listeners' calls always find it in the
	 * subscriber list, whether ready or not. Once the read comes back, the lock is taken again: if
	 * nothing made this subscriber ready meanwhile, its snapshot and backlog are sent now; if a run
	 * change or a reset already did, this read is stale and is thrown away rather than overwriting a
	 * newer one.
	 */
	public SseEmitter subscribe(long sessionKey) {
		SseEmitter emitter = new SseEmitter(emitterTimeoutMillis);
		Subscriber subscriber = new Subscriber(emitter);
		SessionEntry entry = sessions.computeIfAbsent(sessionKey, key -> new SessionEntry());

		entry.lock.lock();
		try {
			entry.subscribers.add(subscriber);
		} finally {
			entry.lock.unlock();
		}

		emitter.onCompletion(() -> removeSubscriber(entry, subscriber));
		emitter.onTimeout(() -> removeSubscriber(entry, subscriber));
		emitter.onError(ex -> removeSubscriber(entry, subscriber));

		hook.beforeRead(sessionKey);
		Snapshot snapshot = readSnapshot(sessionKey);
		Reading reading = Reading.of(replayLauncher.state(sessionKey));
		hook.afterRead(sessionKey);

		entry.lock.lock();
		try {
			if (!subscriber.ready) {
				promoteToReady(subscriber, snapshot, reading);
			}
			removeFailed(entry);
		} finally {
			entry.lock.unlock();
		}

		return emitter;
	}

	/**
	 * Buffers one applied row for the next tick. Records for a session nobody is watching are
	 * dropped here and in the four methods after it - there is nowhere for them to go, and the next
	 * viewer reads the store for itself.
	 */
	public void onApplied(EnrichedRow row) {
		withEntry(row.sessionKey(), entry -> entry.buffer.mergeRow(row));
	}

	/**
	 * Buffers one applied session state for the next tick. A state older than one this session
	 * already saw is dropped, so a session frame goes out only when the state moved forward.
	 */
	public void onSessionApplied(SessionState state) {
		withEntry(state.sessionKey(), entry -> {
			if (entry.latestState != null && !isAtLeastAsNew(state.runId(), state.version(),
					entry.latestState.runId(), entry.latestState.version())) {
				return;
			}
			entry.latestState = state;
			entry.buffer.mergeState(state);
		});
	}

	/** Buffers one applied feed event for the next tick; a repeat of an id already buffered is kept once. */
	public void onFeedApplied(FeedEvent event) {
		withEntry(event.sessionKey(), entry -> entry.buffer.addFeedEvent(event));
	}

	/** Buffers applied results for the next tick, by the same rule as {@link #onSessionApplied}. */
	public void onResultsApplied(SessionResults results) {
		withEntry(results.sessionKey(), entry -> {
			if (entry.latestResults != null && !isAtLeastAsNew(results.runId(), results.version(),
					entry.latestResults.runId(), entry.latestResults.version())) {
				return;
			}
			entry.latestResults = results;
			entry.buffer.mergeResults(results);
		});
	}

	/**
	 * Buffers one driver's applied open lap for the next tick. One older than the one this session
	 * already saw for that driver is dropped, by the same rule as {@link #onSessionApplied}.
	 */
	public void onLapsApplied(LapProgress progress) {
		withEntry(progress.sessionKey(), entry -> {
			LapProgress latest = entry.latestLaps.get(progress.driverNumber());
			if (latest != null && !isAtLeastAsNew(progress.runId(), progress.version(), latest.runId(), latest.version())) {
				return;
			}
			entry.latestLaps.put(progress.driverNumber(), progress);
			entry.buffer.mergeLaps(progress);
		});
	}

	/**
	 * A newer run overwrote the session in the store, from whichever of the five listeners saw its
	 * first record. Every buffer and backlog is dropped - they hold records of a run that no longer
	 * exists - and every subscriber gets one fresh snapshot of all five parts, read from the store,
	 * which by now already carries the record that triggered this call.
	 */
	public void onNewRun(long sessionKey) {
		SessionEntry entry = sessions.get(sessionKey);
		if (entry == null) {
			return;
		}
		entry.lock.lock();
		try {
			entry.clearBuffers();
			if (entry.subscribers.isEmpty()) {
				// Nobody is watching, so there is nobody to send a snapshot to and no reason to pay
				// for the read: the next viewer reads the store for itself when it subscribes.
				return;
			}
			Snapshot snapshot = readSnapshot(sessionKey);
			entry.latestState = snapshot.session();
			entry.latestResults = snapshot.results();
			snapshot.laps().forEach(progress -> entry.latestLaps.put(progress.driverNumber(), progress));
			snapshotEveryone(entry, snapshot, Reading.of(replayLauncher.state(sessionKey)));
		} finally {
			entry.lock.unlock();
		}
	}

	/**
	 * The restart path cleared the store; every subscriber gets an empty snapshot and {@code STARTING}
	 * rather than a read of the now-empty store, so a tail of the old run still landing in the buffer
	 * cannot be read back as this session's fresh start. The snapshot names the run marker, which the
	 * reset raised past the old run: the client then drops any late frame of that run.
	 */
	public void onReset(long sessionKey) {
		SessionEntry entry = sessions.get(sessionKey);
		if (entry == null) {
			return;
		}
		entry.lock.lock();
		try {
			entry.clearBuffers();
			Snapshot empty = new Snapshot(sessionStore.run(sessionKey).orElse(null), List.of(), null, List.of(), null, List.of());
			snapshotEveryone(entry, empty, new Reading(BroadcastStatus.STARTING, null, null, null));
		} finally {
			entry.lock.unlock();
		}
	}

	private void snapshotEveryone(SessionEntry entry, Snapshot snapshot, Reading reading) {
		entry.lastReading = reading;
		for (Subscriber subscriber : entry.subscribers) {
			subscriber.pending.clear();
			if (subscriber.ready) {
				sendSnapshotFrame(subscriber, snapshot, reading);
			} else {
				promoteToReady(subscriber, snapshot, reading);
			}
		}
		removeFailed(entry);
	}

	/**
	 * Sends every session's due frames: this tick's changes to ready subscribers (and into the
	 * backlog of anyone still waiting), a status frame to whoever is ready if replay's phase or
	 * playhead changed, and a keep-alive comment on the configured interval. Never asks replay to
	 * start anything - it only ever reads the phase.
	 */
	public void tick() {
		Instant now = clock.instant();
		for (Map.Entry<Long, SessionEntry> sessionEntry : sessions.entrySet()) {
			long sessionKey = sessionEntry.getKey();
			SessionEntry entry = sessionEntry.getValue();
			entry.lock.lock();
			try {
				drainBuffer(entry);
				maybeSendStatus(sessionKey, entry, now);
				maybeSendPing(entry, now);
				removeFailed(entry);
			} finally {
				entry.lock.unlock();
			}
		}
	}

	private void drainBuffer(SessionEntry entry) {
		if (entry.buffer.isEmpty()) {
			return;
		}
		for (Subscriber subscriber : entry.subscribers) {
			if (subscriber.ready) {
				sendChanges(subscriber, entry.buffer);
			} else {
				subscriber.pending.mergeAll(entry.buffer);
			}
		}
		entry.buffer.clear();
	}

	/**
	 * Sends a status frame when the phase or the playhead moved since the last check. The playhead
	 * moves on almost every record, and the browser runs the session clock and the blue-flag timer
	 * from it, so a frame on a phase change alone would give it one playhead per broadcast.
	 */
	private void maybeSendStatus(long sessionKey, SessionEntry entry, Instant now) {
		if (entry.lastStatusCheckAt != null && Duration.between(entry.lastStatusCheckAt, now).compareTo(statusInterval) < 0) {
			return;
		}
		entry.lastStatusCheckAt = now;
		Reading reading = Reading.of(replayLauncher.state(sessionKey));
		boolean changed = entry.lastReading != null && !entry.lastReading.equals(reading);
		entry.lastReading = reading;
		if (!changed) {
			return;
		}
		for (Subscriber subscriber : entry.subscribers) {
			if (subscriber.ready) {
				sendStatusFrame(subscriber, reading);
			}
		}
	}

	private void maybeSendPing(SessionEntry entry, Instant now) {
		if (entry.lastPingAt != null && Duration.between(entry.lastPingAt, now).compareTo(pingInterval) < 0) {
			return;
		}
		entry.lastPingAt = now;
		for (Subscriber subscriber : entry.subscribers) {
			sendPing(subscriber);
		}
	}

	/**
	 * Sends the retry line, the snapshot, the clock, and whatever piled up while waiting, in that
	 * order. The clock goes right after the snapshot because the tick sends a status only on a
	 * change: a viewer of a finished session would otherwise never get a playhead.
	 */
	private void promoteToReady(Subscriber subscriber, Snapshot snapshot, Reading reading) {
		sendRetry(subscriber);
		sendSnapshotFrame(subscriber, snapshot, reading);
		subscriber.ready = true;
		if (!subscriber.pending.isEmpty()) {
			sendChanges(subscriber, subscriber.pending);
			subscriber.pending.clear();
		}
	}

	private Snapshot readSnapshot(long sessionKey) {
		// The marker is read after the parts: a newer run that lands between the two raises it, and
		// the snapshot then names a run newer than some of its parts rather than older.
		List<EnrichedRow> rows = store.snapshot(sessionKey);
		SessionState session = sessionStore.state(sessionKey).orElse(null);
		List<FeedEvent> feed = sessionStore.feedSnapshot(sessionKey, feedSnapshotSize);
		SessionResults results = sessionStore.results(sessionKey).orElse(null);
		List<LapProgress> laps = sessionStore.laps(sessionKey);
		Instant runId = sessionStore.run(sessionKey).orElse(null);
		return new Snapshot(runId, rows, session, feed, results, laps);
	}

	private void sendRetry(Subscriber subscriber) {
		deliver(subscriber, SseEmitter.event().reconnectTime(RETRY_MILLIS));
	}

	private void sendSnapshotFrame(Subscriber subscriber, Snapshot snapshot, Reading reading) {
		long seq = subscriber.nextSeq();
		deliver(subscriber, SseEmitter.event().name("snapshot").data(new SnapshotFrame(seq, snapshot.runId(),
				reading.status(), snapshot.rows(), snapshot.session(), snapshot.feed(), snapshot.results(), snapshot.laps())));
		if (reading.playhead() != null) {
			sendStatusFrame(subscriber, reading);
		}
	}

	/** One frame per kind that changed: rows, then the state, the feed, the results and the open laps. */
	private void sendChanges(Subscriber subscriber, Backlog changes) {
		if (!changes.rows.isEmpty()) {
			List<EnrichedRow> rows = List.copyOf(changes.rows.values());
			long seq = subscriber.nextSeq();
			deliver(subscriber, SseEmitter.event().name("delta").data(new DeltaFrame(seq, newestRun(rows), rows)));
		}
		if (changes.state != null) {
			long seq = subscriber.nextSeq();
			deliver(subscriber, SseEmitter.event().name("session").data(new SessionFrame(seq, changes.state)));
		}
		if (!changes.feed.isEmpty()) {
			List<FeedEvent> events = changes.feed.values().stream()
					.sorted(Comparator.comparing(FeedEvent::eventTime))
					.toList();
			long seq = subscriber.nextSeq();
			deliver(subscriber, SseEmitter.event().name("feed").data(new FeedFrame(seq, newestFeedRun(events), events)));
		}
		if (changes.results != null) {
			long seq = subscriber.nextSeq();
			deliver(subscriber, SseEmitter.event().name("results").data(new ResultsFrame(seq, changes.results)));
		}
		if (!changes.laps.isEmpty()) {
			List<LapProgress> laps = List.copyOf(changes.laps.values());
			Instant runId = laps.stream().map(LapProgress::runId).max(Comparator.naturalOrder()).orElse(null);
			long seq = subscriber.nextSeq();
			deliver(subscriber, SseEmitter.event().name("laps").data(new LapsFrame(seq, runId, laps)));
		}
	}

	/**
	 * The run a frame belongs to: the newest among its records, not the first one. A frame can carry
	 * a straggler of the run before it, and the client decides what to keep by the newest run it has
	 * been told about.
	 */
	@Nullable
	private static Instant newestRun(List<EnrichedRow> rows) {
		return rows.stream().map(EnrichedRow::runId).max(Comparator.naturalOrder()).orElse(null);
	}

	@Nullable
	private static Instant newestFeedRun(List<FeedEvent> events) {
		return events.stream().map(FeedEvent::runId).max(Comparator.naturalOrder()).orElse(null);
	}

	private void sendStatusFrame(Subscriber subscriber, Reading reading) {
		long seq = subscriber.nextSeq();
		deliver(subscriber, SseEmitter.event().name("status")
				.data(new StatusFrame(seq, reading.status(), reading.playhead(), reading.speed(), reading.telemetry())));
	}

	private void sendPing(Subscriber subscriber) {
		deliver(subscriber, SseEmitter.event().comment("ping"));
	}

	private void deliver(Subscriber subscriber, SseEmitter.SseEventBuilder builder) {
		try {
			transport.send(subscriber.emitter, builder.build());
		} catch (IOException | IllegalStateException e) {
			subscriber.failed = true;
		}
	}

	private void withEntry(long sessionKey, Consumer<SessionEntry> action) {
		SessionEntry entry = sessions.get(sessionKey);
		if (entry == null) {
			return;
		}
		entry.lock.lock();
		try {
			action.accept(entry);
		} finally {
			entry.lock.unlock();
		}
	}

	private static void removeFailed(SessionEntry entry) {
		entry.subscribers.removeIf(subscriber -> subscriber.failed);
	}

	/** The session's entry stays behind - see the field's own note on why it is never removed. */
	private static void removeSubscriber(SessionEntry entry, Subscriber subscriber) {
		entry.lock.lock();
		try {
			entry.subscribers.remove(subscriber);
		} finally {
			entry.lock.unlock();
		}
	}

	/** True if {@code (runId, version)} is not older than the current pair; an equal pair counts as newer. */
	private static boolean isAtLeastAsNew(Instant runId, long version, Instant currentRunId, long currentVersion) {
		int runComparison = runId.compareTo(currentRunId);
		if (runComparison != 0) {
			return runComparison > 0;
		}
		return version >= currentVersion;
	}

	/** What one read of the store gives a snapshot. */
	private record Snapshot(@Nullable Instant runId, List<EnrichedRow> rows, @Nullable SessionState session,
			List<FeedEvent> feed, @Nullable SessionResults results, List<LapProgress> laps) {
	}

	/** Replay's answer as a viewer sees it; two equal readings send no status frame. */
	private record Reading(BroadcastStatus status, @Nullable Instant playhead, @Nullable Integer speed,
			@Nullable Boolean telemetry) {

		static Reading of(Optional<BroadcastState> state) {
			BroadcastStatus status = BroadcastStatus.forStream(state);
			return state.map(known -> new Reading(status, known.playhead(), known.speed(), known.telemetry()))
					.orElseGet(() -> new Reading(status, null, null, null));
		}
	}

	/**
	 * Changes waiting to be sent: a session's changes until the next tick, or a subscriber's own
	 * until its snapshot is out. Rows and open laps merge per driver and the state and the results keep the higher
	 * {@code (runId, version)}, an equal pair keeping the later arrival, since the store writes an
	 * equal version when the body differs. Feed events are kept once per id.
	 */
	private static final class Backlog {

		private final Map<Integer, EnrichedRow> rows = new LinkedHashMap<>();
		private final Map<String, FeedEvent> feed = new LinkedHashMap<>();
		private final Map<Integer, LapProgress> laps = new LinkedHashMap<>();
		@Nullable
		private SessionState state;
		@Nullable
		private SessionResults results;

		void mergeRow(EnrichedRow row) {
			EnrichedRow existing = rows.get(row.driverNumber());
			if (existing == null || isAtLeastAsNew(row.runId(), row.version(), existing.runId(), existing.version())) {
				rows.put(row.driverNumber(), row);
			}
		}

		void mergeLaps(LapProgress progress) {
			LapProgress existing = laps.get(progress.driverNumber());
			if (existing == null || isAtLeastAsNew(progress.runId(), progress.version(), existing.runId(), existing.version())) {
				laps.put(progress.driverNumber(), progress);
			}
		}

		void mergeState(SessionState candidate) {
			if (state == null || isAtLeastAsNew(candidate.runId(), candidate.version(), state.runId(), state.version())) {
				state = candidate;
			}
		}

		void mergeResults(SessionResults candidate) {
			if (results == null
					|| isAtLeastAsNew(candidate.runId(), candidate.version(), results.runId(), results.version())) {
				results = candidate;
			}
		}

		void addFeedEvent(FeedEvent event) {
			feed.putIfAbsent(event.id(), event);
		}

		void mergeAll(Backlog other) {
			other.rows.values().forEach(this::mergeRow);
			other.feed.values().forEach(this::addFeedEvent);
			other.laps.values().forEach(this::mergeLaps);
			if (other.state != null) {
				mergeState(other.state);
			}
			if (other.results != null) {
				mergeResults(other.results);
			}
		}

		boolean isEmpty() {
			return rows.isEmpty() && feed.isEmpty() && laps.isEmpty() && state == null && results == null;
		}

		void clear() {
			rows.clear();
			feed.clear();
			laps.clear();
			state = null;
			results = null;
		}
	}

	private static final class SessionEntry {

		private final ReentrantLock lock = new ReentrantLock();
		private final List<Subscriber> subscribers = new ArrayList<>();
		private final Backlog buffer = new Backlog();
		/** The newest state, results and open lap of each driver this session was told about, to drop a late one. */
		private final Map<Integer, LapProgress> latestLaps = new HashMap<>();
		private SessionState latestState;
		private SessionResults latestResults;
		private Reading lastReading;
		private Instant lastStatusCheckAt;
		private Instant lastPingAt;

		void clearBuffers() {
			buffer.clear();
			latestState = null;
			latestResults = null;
			latestLaps.clear();
		}
	}

	private static final class Subscriber {

		private final SseEmitter emitter;
		private final Backlog pending = new Backlog();
		private boolean ready;
		private long seq;
		private boolean failed;

		private Subscriber(SseEmitter emitter) {
			this.emitter = emitter;
		}

		/** The number of the next frame on this connection; every frame takes one. */
		private long nextSeq() {
			long current = seq;
			seq = current + 1;
			return current;
		}
	}

	/**
	 * The one point a test can intercept what would otherwise go out over the network: a built SSE
	 * event as the {@code (String, POJO, String)} triple {@link SseEmitter.SseEventBuilder#build()}
	 * produces. Production hands it straight to the emitter.
	 */
	@FunctionalInterface
	interface FrameTransport {
		void send(SseEmitter emitter, Set<ResponseBodyEmitter.DataWithMediaType> items) throws IOException;
	}
}
