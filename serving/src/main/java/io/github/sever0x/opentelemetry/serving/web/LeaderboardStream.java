package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import io.github.sever0x.opentelemetry.serving.replay.ReplayLauncher;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Fans one session's rows out to every open SSE connection: a full snapshot when a viewer connects,
 * merged deltas every tick after that, and a fresh snapshot to everyone on a run change or a reset.
 *
 * <p>One {@link ReentrantLock} per session guards its subscriber list, its delta buffer and every
 * send to it - registering, removing, draining the buffer and writing a frame all happen under it.
 * Reading the store and replay's status in {@link #subscribe} happens outside the lock, since both
 * can be slow; the race that leaves open between that read and the read finding its place in the
 * lock is resolved by the {@code ready} flag on {@link Subscriber} - see {@link #subscribe} and
 * {@link #promoteToReady}.
 *
 * <p>A subscriber that has not had its first snapshot yet is never sent a delta directly: rows
 * applied in that window are merged into its own backlog and delivered as one delta right after its
 * snapshot. A run change or a reset clears every backlog and promotes every subscriber, including
 * one still waiting, to ready with a snapshot of its own - never a delta.
 *
 * <p>The limit of holding the lock across the sends: a client the operating system is slow to accept
 * bytes from delays that session's other frames, and its {@code onApplied} with them. At four frames
 * a second for twenty rows that is not a load anyone can feel, but it is the reason a send here is
 * never allowed to wait on anything but the socket. The same goes for the store read in
 * {@link #onNewRun}, which is under the lock on purpose: a stalled Redis stalls that session's
 * fan-out rather than letting a newer delta overtake an older snapshot.
 */
@Component
public class LeaderboardStream {

	private static final long RETRY_MILLIS = 1000;

	private final LeaderboardStore store;
	private final ReplayLauncher replayLauncher;
	private final Clock clock;
	private final SnapshotRaceHook hook;
	private final Duration statusInterval;
	private final Duration pingInterval;
	private final long emitterTimeoutMillis;
	private final FrameTransport transport;

	/**
	 * One entry per session anyone has watched. An entry outlives its subscribers and is never
	 * removed: {@link #subscribe} takes the entry before it takes the lock, and a removal between
	 * those two steps would leave the new subscriber holding an entry that no fan-out reaches - a
	 * table on screen that never moves again. An entry costs a lock, an empty list, an empty map and
	 * three timestamps, and there are as many of them as sessions in the archive.
	 */
	private final ConcurrentHashMap<Long, SessionEntry> sessions = new ConcurrentHashMap<>();

	@Autowired
	public LeaderboardStream(LeaderboardStore store, ReplayLauncher replayLauncher, Clock clock,
			SnapshotRaceHook hook, ServingProperties properties) {
		this(store, replayLauncher, clock, hook, properties, (emitter, items) -> emitter.send(items));
	}

	LeaderboardStream(LeaderboardStore store, ReplayLauncher replayLauncher, Clock clock,
			SnapshotRaceHook hook, ServingProperties properties, FrameTransport transport) {
		this.store = store;
		this.replayLauncher = replayLauncher;
		this.clock = clock;
		this.hook = hook;
		ServingProperties.Stream streamProperties = properties.getStream();
		this.statusInterval = streamProperties.getStatusInterval();
		this.pingInterval = streamProperties.getPingInterval();
		this.emitterTimeoutMillis = streamProperties.getEmitterTimeout().toMillis();
		this.transport = transport;
	}

	/**
	 * Registers a new viewer of a session and returns the emitter to hand back to the controller.
	 *
	 * <p>The subscriber is registered, marked not ready, before the store and replay are read - a row
	 * applied in that window is not lost, because {@link #onApplied} always finds it in the subscriber
	 * list, whether ready or not. Once the read comes back, the lock is taken again: if nothing made
	 * this subscriber ready meanwhile, its snapshot and backlog are sent now; if a run change or a
	 * reset already did, this read is stale and is thrown away rather than overwriting a newer one.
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
		List<EnrichedRow> rows = store.snapshot(sessionKey);
		BroadcastStatus status = BroadcastStatus.forStream(replayLauncher.state(sessionKey));
		hook.afterRead(sessionKey);

		entry.lock.lock();
		try {
			if (!subscriber.ready) {
				promoteToReady(subscriber, rows, status);
			}
			removeFailed(entry);
		} finally {
			entry.lock.unlock();
		}

		return emitter;
	}

	/**
	 * Buffers one applied row for the next tick. Rows for a session nobody is watching are dropped -
	 * there is nowhere for them to go and nothing to remember them for.
	 */
	public void onApplied(EnrichedRow row) {
		SessionEntry entry = sessions.get(row.sessionKey());
		if (entry == null) {
			return;
		}
		entry.lock.lock();
		try {
			mergeInto(entry.buffer, row);
		} finally {
			entry.lock.unlock();
		}
	}

	/**
	 * A newer run overwrote the session in the store. Every subscriber's backlog is dropped - it holds
	 * rows of a run that no longer exists - and every subscriber gets a fresh snapshot read from the
	 * store, which by now already carries the row that triggered this call.
	 */
	public void onNewRun(long sessionKey) {
		SessionEntry entry = sessions.get(sessionKey);
		if (entry == null) {
			return;
		}
		entry.lock.lock();
		try {
			entry.buffer.clear();
			if (entry.subscribers.isEmpty()) {
				// Nobody is watching, so there is nobody to send a snapshot to and no reason to pay
				// for the read: the next viewer reads the store for itself when it subscribes.
				return;
			}
			List<EnrichedRow> rows = store.snapshot(sessionKey);
			BroadcastStatus status = BroadcastStatus.forStream(replayLauncher.state(sessionKey));
			snapshotEveryone(entry, rows, status);
		} finally {
			entry.lock.unlock();
		}
	}

	/**
	 * The restart path cleared the store; every subscriber gets an empty snapshot and {@code STARTING}
	 * rather than a read of the now-empty store, so a tail of the old run still landing in the buffer
	 * cannot be read back as this session's fresh start.
	 */
	public void onReset(long sessionKey) {
		SessionEntry entry = sessions.get(sessionKey);
		if (entry == null) {
			return;
		}
		entry.lock.lock();
		try {
			entry.buffer.clear();
			snapshotEveryone(entry, List.of(), BroadcastStatus.STARTING);
		} finally {
			entry.lock.unlock();
		}
	}

	private void snapshotEveryone(SessionEntry entry, List<EnrichedRow> rows, BroadcastStatus status) {
		entry.lastStatus = status;
		for (Subscriber subscriber : entry.subscribers) {
			subscriber.pending.clear();
			if (subscriber.ready) {
				sendSnapshotFrame(subscriber, rows, status);
			} else {
				promoteToReady(subscriber, rows, status);
			}
		}
		removeFailed(entry);
	}

	/**
	 * Sends every session's due frames: this tick's merged deltas to ready subscribers (and into the
	 * backlog of anyone still waiting), a status frame to whoever is ready if replay's phase changed,
	 * and a keep-alive comment on the configured interval. Never asks replay to start anything - it
	 * only ever reads the phase.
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
		List<EnrichedRow> rows = List.copyOf(entry.buffer.values());
		for (Subscriber subscriber : entry.subscribers) {
			if (subscriber.ready) {
				sendDeltaFrame(subscriber, rows);
			} else {
				for (EnrichedRow row : rows) {
					mergeInto(subscriber.pending, row);
				}
			}
		}
		entry.buffer.clear();
	}

	private void maybeSendStatus(long sessionKey, SessionEntry entry, Instant now) {
		if (entry.lastStatusCheckAt != null && Duration.between(entry.lastStatusCheckAt, now).compareTo(statusInterval) < 0) {
			return;
		}
		entry.lastStatusCheckAt = now;
		BroadcastStatus status = BroadcastStatus.forStream(replayLauncher.state(sessionKey));
		boolean changed = entry.lastStatus != null && entry.lastStatus != status;
		entry.lastStatus = status;
		if (!changed) {
			return;
		}
		for (Subscriber subscriber : entry.subscribers) {
			if (subscriber.ready) {
				sendStatusFrame(subscriber, status);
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

	/** Sends the retry line, the snapshot and (if anything piled up while waiting) one delta, in that order. */
	private void promoteToReady(Subscriber subscriber, List<EnrichedRow> rows, BroadcastStatus status) {
		sendRetry(subscriber);
		sendSnapshotFrame(subscriber, rows, status);
		subscriber.ready = true;
		if (!subscriber.pending.isEmpty()) {
			List<EnrichedRow> pendingRows = List.copyOf(subscriber.pending.values());
			subscriber.pending.clear();
			sendDeltaFrame(subscriber, pendingRows);
		}
	}

	private void sendRetry(Subscriber subscriber) {
		deliver(subscriber, SseEmitter.event().reconnectTime(RETRY_MILLIS));
	}

	private void sendSnapshotFrame(Subscriber subscriber, List<EnrichedRow> rows, BroadcastStatus status) {
		long seq = subscriber.seq++;
		deliver(subscriber, SseEmitter.event().name("snapshot").data(new SnapshotFrame(seq, newestRun(rows), status, rows)));
	}

	private void sendDeltaFrame(Subscriber subscriber, List<EnrichedRow> rows) {
		long seq = subscriber.seq++;
		deliver(subscriber, SseEmitter.event().name("delta").data(new DeltaFrame(seq, newestRun(rows), rows)));
	}

	/**
	 * The run the frame belongs to: the newest among its rows, not the first one. A frame can carry a
	 * straggler of the run before it, and the client decides what to keep by the newest run it has
	 * been told about.
	 */
	@Nullable
	private static Instant newestRun(List<EnrichedRow> rows) {
		Instant newest = null;
		for (EnrichedRow row : rows) {
			if (newest == null || row.runId().isAfter(newest)) {
				newest = row.runId();
			}
		}
		return newest;
	}

	private void sendStatusFrame(Subscriber subscriber, BroadcastStatus status) {
		long seq = subscriber.seq++;
		deliver(subscriber, SseEmitter.event().name("status").data(new StatusFrame(seq, status)));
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

	/** Keeps the row with the higher {@code (runId, version)} for a driver; an equal pair keeps the later arrival. */
	private static void mergeInto(Map<Integer, EnrichedRow> target, EnrichedRow row) {
		EnrichedRow existing = target.get(row.driverNumber());
		if (existing == null || isAtLeastAsNew(row, existing)) {
			target.put(row.driverNumber(), row);
		}
	}

	private static boolean isAtLeastAsNew(EnrichedRow candidate, EnrichedRow current) {
		int runComparison = candidate.runId().compareTo(current.runId());
		if (runComparison != 0) {
			return runComparison > 0;
		}
		return candidate.version() >= current.version();
	}

	private static final class SessionEntry {

		private final ReentrantLock lock = new ReentrantLock();
		private final List<Subscriber> subscribers = new ArrayList<>();
		private final Map<Integer, EnrichedRow> buffer = new LinkedHashMap<>();
		private BroadcastStatus lastStatus;
		private Instant lastStatusCheckAt;
		private Instant lastPingAt;
	}

	private static final class Subscriber {

		private final SseEmitter emitter;
		private final Map<Integer, EnrichedRow> pending = new LinkedHashMap<>();
		private boolean ready;
		private long seq;
		private boolean failed;

		private Subscriber(SseEmitter emitter) {
			this.emitter = emitter;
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
