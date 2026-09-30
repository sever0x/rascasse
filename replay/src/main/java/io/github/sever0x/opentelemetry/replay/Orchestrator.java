package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.replay.merge.InMemoryTape;
import io.github.sever0x.opentelemetry.replay.merge.KWayMerger;
import io.github.sever0x.opentelemetry.replay.merge.MergeSource;
import io.github.sever0x.opentelemetry.replay.messaging.EventSink;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import io.github.sever0x.opentelemetry.replay.reader.JsonReader;
import io.github.sever0x.opentelemetry.replay.reader.ManifestReader;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedManifest;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedStream;
import io.github.sever0x.opentelemetry.replay.reader.StintTimeResolver;
import io.github.sever0x.opentelemetry.replay.reader.StreamReader;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Runs one broadcast: resolves the session manifest, merges its streams by event time and feeds the
 * {@link EventSink} at the configured tempo. The entry point takes the session key as an argument
 * rather than reading it off the configuration, because the REST trigger names a different session
 * on every call.
 *
 * <p>It also owns the broadcast lifecycle: one run per session, started, stopped and reported here
 * and nowhere else.
 */
@Component
public class Orchestrator {

	private final Logger LOG = LoggerFactory.getLogger(Orchestrator.class);

	/** How long a stop request waits for a running broadcast to unwind and drain its sink. */
	private static final Duration SHUTDOWN_GRACE = Duration.ofSeconds(10);

	/** The streams {@code replay.telemetry} keeps off the air. */
	private static final Set<StreamType> TELEMETRY = EnumSet.of(StreamType.CAR_DATA, StreamType.LOCATION);

	private final ConcurrentHashMap<String, Broadcast> sessionLock = new ConcurrentHashMap<>();
	private final ExecutorService executorService = Executors.newCachedThreadPool();

	private final ManifestReader manifestReader;
	private final JsonReader jsonReader;
	private final EventSink eventSink;
	private final ReplayProperties replayProperties;
	private final StintTimeResolver stintTimeResolver;
	private final SessionIndexReader sessionIndexReader;
	private final Clock clock;
	private final Sleeper sleeper;

	@Autowired
	public Orchestrator(ManifestReader manifestReader, JsonReader jsonReader, EventSink eventSink, ReplayProperties replayProperties, StintTimeResolver stintTimeResolver, SessionIndexReader sessionIndexReader) {
		this(manifestReader, jsonReader, eventSink, replayProperties, stintTimeResolver, sessionIndexReader, Clock.systemUTC());
	}

	/** Lets a test replace the wall clock {@link #nextRunId} reads, without touching the Spring wiring. */
	Orchestrator(ManifestReader manifestReader, JsonReader jsonReader, EventSink eventSink, ReplayProperties replayProperties, StintTimeResolver stintTimeResolver, SessionIndexReader sessionIndexReader, Clock clock) {
		this(manifestReader, jsonReader, eventSink, replayProperties, stintTimeResolver, sessionIndexReader, clock, Thread::sleep);
	}

	/**
	 * Lets a test replace the wall clock and the sleep the pacing of the timeline runs on. The sleeper
	 * must move the clock by the time it sleeps, as a real sleep does.
	 */
	Orchestrator(ManifestReader manifestReader, JsonReader jsonReader, EventSink eventSink, ReplayProperties replayProperties, StintTimeResolver stintTimeResolver, SessionIndexReader sessionIndexReader, Clock clock, Sleeper sleeper) {
		this.manifestReader = manifestReader;
		this.jsonReader = jsonReader;
		this.eventSink = eventSink;
		this.replayProperties = replayProperties;
		this.stintTimeResolver = stintTimeResolver;
		this.sessionIndexReader = sessionIndexReader;
		this.clock = clock;
		this.sleeper = sleeper;
	}

	/** How the pacing of the timeline waits. {@link Thread#sleep(Duration)} outside of tests. */
	@FunctionalInterface
	interface Sleeper {

		void sleep(Duration duration) throws InterruptedException;
	}

	/** What {@link #start} did, so the REST layer can answer 202, 409 or 404 instead of always 202. */
	public enum StartResult {

		/** The run is submitted and the session is locked to it. */
		STARTED,

		/** This session is already on air; the running broadcast is untouched. */
		ALREADY_RUNNING,

		/** The archive index carries no such session, so nothing was started and nothing locked. */
		NOT_FOUND
	}

	/** What {@link #stop} did. */
	public enum StopResult {

		/** The broadcast is over: its thread has unwound and drained the sink. */
		STOPPED,

		/** Nothing was on air for this session. */
		NOT_RUNNING,

		/** The broadcast did not unwind within the grace period; it may still be producing. */
		TIMED_OUT,

		/**
		 * The run this call stopped is over, but a newer run of the same session took the lock while
		 * this call was waiting. The session is not free, and the caller must not treat it as stopped.
		 */
		SUPERSEDED
	}

	/** What {@link #forceRelease} did. */
	public enum ReleaseResult {

		/** The lock of the stuck run was dropped; the session can be started again. */
		RELEASED,

		/** No run of this session holds the lock, so there was nothing to release. */
		NOT_RUNNING
	}

	/**
	 * Starts the broadcast for {@code sessionKey} on a background thread and returns immediately. One
	 * broadcast per session: a second call while the first is still running is refused.
	 *
	 * <p>The key is checked against the archive first and the lock is taken second, never the other
	 * way round. A key the archive cannot resolve would otherwise hold the lock of that session for
	 * the life of the process: the manifest read fails on the background thread, the phase becomes
	 * FAILED, and only a run of that same session clears it - which is the thing that can no longer
	 * start. The check costs one read of the index blob, and only on the path that starts a run. An
	 * entry not marked complete is still accepted: the loader writes the manifest before the ingest
	 * is over, and playing the part that is there is the caller's decision.
	 *
	 * <p>The identity of the run is minted here by {@link #nextRunId} from the wall clock and the
	 * previous run of the same session. It is stamped on every {@link RawEvent} of the run so a
	 * reader can order two runs of one session against each other. It is only an identity:
	 * {@link #replay} takes its own pacing anchor with the first record, so the setup between the two
	 * calls is not charged against the timeline.
	 */
	public StartResult start(long sessionKey) {
		if (sessionIndexReader.findSession(replayProperties.getBucket(), sessionKey).isEmpty()) {
			LOG.warn("Refused to broadcast session {}: the archive index of bucket {} carries no such session",
					sessionKey, replayProperties.getBucket());
			return StartResult.NOT_FOUND;
		}

		AtomicReference<StartResult> result = new AtomicReference<>();

		sessionLock.compute(String.valueOf(sessionKey), (key, existing) -> {
			if (existing != null && existing.phase == BroadcastPhase.RUNNING) {
				LOG.debug("Session {} is already being replayed, skipping start", key);
				result.set(StartResult.ALREADY_RUNNING);
				return existing;
			}
			Instant previousRunId = existing == null ? null : existing.runId;
			Broadcast broadcast = new Broadcast(nextRunId(Instant.now(clock), previousRunId), replayProperties.getSpeed(), replayProperties.isTelemetry());
			// Assigned before compute returns, so the map can never hand another thread a Broadcast
			// whose task is still null.
			broadcast.task = executorService.submit(() -> run(sessionKey, broadcast));
			result.set(StartResult.STARTED);
			return broadcast;
		});

		return result.get();
	}

	/**
	 * The id of the next run of a session: the wall clock, but never equal to or older than the run
	 * before it.
	 *
	 * <p>{@code now} is truncated to milliseconds because that is the unit a reader compares runs in.
	 * Two starts landing in the same millisecond, or a clock stepped backwards between them, would
	 * otherwise mint the same id twice or a falling one; either lets the older run's records pass as
	 * belonging to the newer one. Truncated {@code now} is used whenever it is strictly newer than
	 * {@code previous}; otherwise the id is {@code previous} plus one millisecond.
	 *
	 * <p>The previous id lives in this process only; after a restart the rule starts again from the
	 * wall clock.
	 */
	static Instant nextRunId(Instant now, @Nullable Instant previous) {
		Instant truncated = now.truncatedTo(ChronoUnit.MILLIS);
		if (previous == null || truncated.isAfter(previous)) {
			return truncated;
		}
		return previous.plusMillis(1);
	}

	/**
	 * Stops the broadcast and waits for it to be really over.
	 *
	 * <p>The wait is the whole point. {@code cancel} only marks the task and delivers an interrupt;
	 * {@code Future.isDone} turns true at that mark, well before the thread has unwound, and
	 * {@code Future.get} on a cancelled task throws at once instead of waiting. Returning early would
	 * let the next {@link #start} run a second broadcast on top of a first one that is still
	 * producing - further along the timeline, and no longer reachable through the map to be cancelled
	 * a second time. So the broadcast counts itself out on its own thread, after draining the sink,
	 * and this waits for that.
	 *
	 * <p>The lock is read once, at the top, and the answer describes that entry and no other. Between
	 * the read and the answer the run can end by itself and a second start can put a newer run in its
	 * place, and STOPPED would then say "the session is free" about a session that is on air. So the
	 * answer is given only if the lock still holds the same run; otherwise it is SUPERSEDED.
	 */
	public StopResult stop(long sessionKey) {
		String key = String.valueOf(sessionKey);
		Broadcast broadcast = sessionLock.get(key);
		if (broadcast == null || broadcast.phase != BroadcastPhase.RUNNING) {
			return StopResult.NOT_RUNNING;
		}
		// Before the interrupt, so a thread that is about to send finds the flag already set. The
		// interrupt alone does not stop this run: a read of the archive neither observes nor consumes
		// it, and drainSink clears it.
		broadcast.cancelled = true;
		broadcast.task.cancel(true);
		try {
			if (broadcast.finished.await(SHUTDOWN_GRACE.toSeconds(), TimeUnit.SECONDS)) {
				return stopped(sessionKey, key, broadcast);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return StopResult.TIMED_OUT;
		}
		// Cancelled before the pool ever ran it: no thread will reach its finally to count it out, so
		// close it here. Safe only after the grace period, by which time the flag has long settled.
		if (broadcast.task.isCancelled() && !broadcast.started) {
			broadcast.finish(BroadcastPhase.CANCELLED);
			return stopped(sessionKey, key, broadcast);
		}
		LOG.warn("Session {} did not stop within {}s; it may still be producing", sessionKey, SHUTDOWN_GRACE.toSeconds());
		return StopResult.TIMED_OUT;
	}

	/**
	 * Says STOPPED only while the lock still holds the run this call stopped. Two runs of one session
	 * are never the same object, so the reference answers it.
	 *
	 * <p>The entry is compared, not removed. It outlives the run on purpose: the phase and the
	 * finishing time it carries are the only record that this session was ever played, and a reader
	 * that saw an empty lock instead would read the session as never played and start it again.
	 */
	private StopResult stopped(long sessionKey, String key, Broadcast broadcast) {
		if (sessionLock.get(key) == broadcast) {
			return StopResult.STOPPED;
		}
		LOG.warn("Session {} was restarted while its stop was waiting; the session is on air again and is not free", sessionKey);
		return StopResult.SUPERSEDED;
	}

	/**
	 * Drops the lock of a run that did not answer a stop, so the session can be started again. This is
	 * the operator's last resort behind a TIMED_OUT, not an automatic step: a read of the archive
	 * answers no interrupt, and only the thread of the run clears the phase, so without this the
	 * session is refused until the process restarts.
	 *
	 * <p>The released run is marked cancelled first, and every record leaves through {@link #emit}, so
	 * a thread that comes back from its read after the release sends at most the record it had already
	 * handed to the sink. What it still does is drain the shared sink.
	 *
	 * <p>The entry is marked RELEASED, not removed. RELEASED is not RUNNING, so the session is free to
	 * start, and the entry still names the run that was let go. An empty lock instead reads as "never
	 * played", and serving starts a broadcast on exactly that reading - so removing the entry would
	 * answer the operator's release with a run nobody asked for, sharing the sink with the one just
	 * released.
	 *
	 * <p>The phase is flipped under the lock of the run, so a run that ended by itself between the map
	 * read and here keeps its own outcome and this answers NOT_RUNNING. That also covers the newer run
	 * a concurrent start may have put in the map: it is a different object, and this one is no longer
	 * RUNNING.
	 */
	public ReleaseResult forceRelease(long sessionKey) {
		Broadcast broadcast = sessionLock.get(String.valueOf(sessionKey));
		if (broadcast == null) {
			return ReleaseResult.NOT_RUNNING;
		}
		// Before the phase, so the flag is already set the moment the session becomes startable: a
		// thread coming back from its read must not send alongside the run that replaces it.
		broadcast.cancelled = true;
		if (!broadcast.release()) {
			LOG.warn("Session {} holds no running broadcast to release; the run ended by itself or a newer one holds the lock", sessionKey);
			return ReleaseResult.NOT_RUNNING;
		}
		// A read of the archive answers no interrupt, but a run merely asleep between two records
		// does, and that sleep is the whole gap in the timeline - minutes of it at 1x.
		broadcast.task.cancel(true);
		LOG.warn("Released the lock of session {} by hand (run {}). The thread of that run may still hold a read of the archive; "
				+ "it shares the sink with whatever starts next", sessionKey, broadcast.runId);
		return ReleaseResult.RELEASED;
	}

	/**
	 * What the broadcast of this session is doing. Reads the same map {@link #start} writes, so the
	 * answer is the real state and not a second copy of it; serving turns it into the status a viewer
	 * sees and into the decision of whether opening the session should start it.
	 */
	public BroadcastState state(long sessionKey) {
		Broadcast broadcast = sessionLock.get(String.valueOf(sessionKey));
		return broadcast == null ? BroadcastState.idle() : broadcast.snapshot();
	}

	/** Whether this session is on air right now. */
	public boolean isRunning(long sessionKey) {
		return state(sessionKey).running();
	}

	/**
	 * The body of one broadcast, and the only place the phase is cleared.
	 *
	 * <p>A cancelled broadcast returns normally rather than throwing: {@link #replay} catches the
	 * interrupt and restores the flag, so the flag - not an exception - is what says how this ended.
	 * Either flag makes the run CANCELLED: {@link #stop} sets the cancellation flag before it
	 * interrupts, and a run that ends its timeline between the two withholds its results. FINISHED
	 * would then name a run whose results never went out.
	 */
	private void run(long sessionKey, Broadcast broadcast) {
		broadcast.started = true;
		BroadcastPhase outcome = BroadcastPhase.FAILED;
		try {
			doReplay(sessionKey, broadcast);
			outcome = broadcast.cancelled || Thread.currentThread().isInterrupted() ? BroadcastPhase.CANCELLED : BroadcastPhase.FINISHED;
		} catch (InterruptedException e) {
			// Thrown by emit and tick, which answer the cancellation flag - this run was stopped even if
			// nothing ever interrupted its thread - and by emitSnapshot on the interrupt flag.
			outcome = BroadcastPhase.CANCELLED;
			LOG.info("Replay of session {} was stopped", sessionKey);
		} catch (Exception e) {
			if (Thread.currentThread().isInterrupted()) {
				outcome = BroadcastPhase.CANCELLED;
				LOG.info("Replay of session {} was stopped", sessionKey);
			} else {
				LOG.error("Replay failed for session {}", sessionKey, e);
			}
		} finally {
			// After the finally of doReplay, so the sink is drained by the time anyone is told the
			// broadcast is over.
			broadcast.finish(outcome);
		}
	}

	/**
	 * Sends the session in three parts: the roster before the timeline, the timeline, and the results
	 * after it.
	 *
	 * <p>The results, the grid and the standings give the outcome away, so they go only from a run that
	 * played its timeline to the end. Two checks say so, and each catches a stop the other misses. The
	 * cancellation flag is set by {@link #stop} and {@link #forceRelease}. The interrupt flag is the only
	 * trace of {@code shutdownNow} when the context closes: it sets no cancellation flag, and
	 * {@link #replay} swallows the interrupt and returns as if the timeline were over. The results are
	 * stamped with the playhead - the latest timeline record sent - so on the feed and on the clocks
	 * they come at the end of the session, not an hour before its start.
	 */
	private void doReplay(long sessionKey, Broadcast broadcast) throws IOException, InterruptedException {
		try {
			ResolvedManifest manifest = manifestReader.readForSession(sessionKey);
			List<ResolvedStream> beforeTimeline = new ArrayList<>();
			List<ResolvedStream> timeseries = new ArrayList<>();
			List<ResolvedStream> derivedTime = new ArrayList<>();
			List<ResolvedStream> afterTimeline = new ArrayList<>();

			for (ResolvedStream stream : manifest.streams()) {
				StreamType type = stream.type();
				if (!broadcast.telemetry && TELEMETRY.contains(type)) {
					continue;
				}
				switch (type.release()) {
					case BEFORE_TIMELINE -> beforeTimeline.add(stream);
					case AFTER_TIMELINE -> afterTimeline.add(stream);
					case TIMELINE -> (type.role() == StreamType.Role.DERIVED_TIME ? derivedTime : timeseries).add(stream);
				}
			}

			emitSnapshot(beforeTimeline, manifest.sessionStart(), manifest, broadcast);
			replay(sessionKey, buildSources(timeseries, derivedTime, manifest, broadcast.runId), broadcast);

			if (broadcast.cancelled || Thread.currentThread().isInterrupted()) {
				LOG.info("Broadcast of session {} was stopped before the end of its timeline; its results stay unsent", sessionKey);
				return;
			}
			Instant playhead = broadcast.playhead;
			emitSnapshot(afterTimeline, playhead != null ? playhead : manifest.sessionStart(), manifest, broadcast);
		} finally {
			// The sink delivers asynchronously, so the broadcast is only really over once its buffer
			// has drained. Runs on the failure path too: whatever did get sent still has to land, and
			// the delivery tally is worth having when a replay dies halfway.
			drainSink(sessionKey);
		}
	}

	/**
	 * Drains the sink at the end of the broadcast, on the failure path too.
	 *
	 * <p>Two things have to hold for that to work. The interrupt flag is cleared first: a stop request
	 * interrupts this thread mid-sleep and {@link #replay} deliberately restores the flag, which would
	 * make {@code KafkaProducer.flush()} throw {@code InterruptException} before draining a single
	 * batch - exactly the moment draining matters most. And the flush must not throw out of a
	 * {@code finally}, or it replaces whatever failure sent us here.
	 */
	private void drainSink(long sessionKey) {
		boolean interrupted = Thread.interrupted();
		try {
			eventSink.flush();
		} catch (Exception e) {
			LOG.error("Failed to drain the sink for session {}", sessionKey, e);
		} finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}

	/**
	 * Build the merge sources: a lazy {@link StreamReader} per TIMESERIES stream plus, for each
	 * DERIVED_TIME stream (only {@code stints}), an {@link InMemoryTape} whose event time is derived by
	 * joining with {@code laps} ({@link StintTimeResolver}). Both roles share one merge so a tire change
	 * surfaces on the timeline interleaved with position/car_data.
	 */
	private List<MergeSource> buildSources(List<ResolvedStream> timeseries, List<ResolvedStream> derivedTime, ResolvedManifest manifest, Instant runId) {
		List<MergeSource> sources = new ArrayList<>();
		for (ResolvedStream stream : timeseries) {
			sources.add(new StreamReader(stream, jsonReader, manifest.sessionStart(), manifest.sessionKey(), runId));
		}
		ResolvedStream laps = findStream(timeseries, StreamType.LAPS);
		for (ResolvedStream stream : derivedTime) {
			List<RawEvent> events = stintTimeResolver.resolve(stream, laps, manifest.sessionStart(), manifest.sessionKey(), runId);
			sources.add(new InMemoryTape(events));
		}
		return sources;
	}

	/**
	 * Stops the broadcast when the context closes. The pool threads are non-daemon - they are what
	 * keeps the service alive after {@link ReplayRunner} hands off - so without an explicit shutdown a
	 * stop request would wait on a replay that has hours of timeline left.
	 *
	 * <p>{@code shutdownNow} only interrupts, it does not wait, and a replay spends most of its time in
	 * work that does not answer an interrupt at once (reading a blob, handing a record to the sink). So
	 * we give the tasks a moment to unwind and drain: Spring destroys the {@code KafkaTemplate} of the
	 * sink right after this returns, and a send still in flight then would fail with "Producer closed".
	 */
	@PreDestroy
	void shutdown() {
		executorService.shutdownNow();
		try {
			if (!executorService.awaitTermination(SHUTDOWN_GRACE.toSeconds(), TimeUnit.SECONDS)) {
				LOG.warn("Replay did not stop within {}s of the shutdown request; closing anyway", SHUTDOWN_GRACE.toSeconds());
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	@Nullable
	private ResolvedStream findStream(List<ResolvedStream> streams, StreamType type) {
		for (ResolvedStream stream : streams) {
			if (stream.type() == type) {
				return stream;
			}
		}
		return null;
	}

	/**
	 * Sends streams with no event time of their own - the roster before the timeline, the results after
	 * it - once, every record stamped with {@code stamp}. Two runs of one session send the same records
	 * with the same stamp, so the run id is the only thing that tells their snapshots apart.
	 *
	 * <p>The records are walked with an iterator and not with {@code forEach}, because {@link #emit}
	 * ends the snapshot by throwing and a lambda cannot. This loop has no timeline to pace it, so a
	 * stop that is not seen here sends the whole remainder of the snapshot.
	 *
	 * <p>Each record also checks the interrupt flag, which {@link #emit} does not read. It is the only
	 * trace of {@code shutdownNow}, and one that lands after the gate let the results through would
	 * otherwise send all of them from a run that ends CANCELLED.
	 */
	private void emitSnapshot(List<ResolvedStream> streams, Instant stamp, ResolvedManifest manifest, Broadcast broadcast) throws IOException, InterruptedException {
		for (ResolvedStream stream : streams) {
			for (String file : stream.files()) {
				try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
					for (Iterator<JsonNode> nodes = lines.iterator(); nodes.hasNext(); ) {
						if (Thread.currentThread().isInterrupted()) {
							throw new InterruptedException("interrupted");
						}
						emit(broadcast, RawEvent.of(manifest.sessionKey(), broadcast.runId, stream.type(), stamp, nodes.next()));
					}
				}
			}
		}
	}

	/**
	 * The one way a record leaves a broadcast. Both send sites go through it, so a run that was stopped
	 * sends no further record, whatever its thread was blocked in when the stop arrived.
	 *
	 * <p>The flag is read before the send and not inside it, so a thread already handing a record to
	 * the sink - a Kafka producer with a full buffer blocks there - finishes that one record after the
	 * stop was answered. Every record after it is refused.
	 *
	 * <p>The interrupt flag cannot carry this on its own. A read of the archive is uninterruptible
	 * here, so a thread stalled in one comes back holding a record it has already taken off the merge
	 * and sends it after the stop was answered; {@link #drainSink} clears the flag; and a second
	 * {@code cancel} delivers no interrupt once the task has left its NEW state. The flag on the run
	 * is set once and never cleared, so it survives all three.
	 */
	private void emit(Broadcast broadcast, RawEvent event) throws InterruptedException {
		if (broadcast.cancelled) {
			throw new InterruptedException("stop requested");
		}
		eventSink.send(event);
	}

	/**
	 * Sends the clock of the broadcast. The same check as {@link #emit}, for the same reasons: a tick
	 * of a stopped run would tell a reader downstream the run is still playing.
	 */
	private void tick(Broadcast broadcast, BroadcastTick tick) throws InterruptedException {
		if (broadcast.cancelled) {
			throw new InterruptedException("stop requested");
		}
		eventSink.sendTick(tick);
	}

	/**
	 * K-way merge the time-ordered sources (TIMESERIES + derived stints) into a single stream and emit
	 * it, holding the original tempo (scaled by {@code replay.speed}).
	 *
	 * <p>The pacing anchor is taken here, with the first record, and not in {@link #start}: between the
	 * two the thread reads the manifest and sends the static snapshot, and every millisecond of that
	 * would otherwise be charged against the timeline. At {@code replay.speed=25} half a second of
	 * setup is twelve seconds of race emitted back to back with no sleep at all.
	 *
	 * <p>The playhead of the run moves after {@link #emit} returned, never before: a record the stop
	 * refused did not go on air, and the clock of the broadcast must not show it. It never moves back:
	 * a record with no time of its own (lap 1 of some drivers in practice and qualifying has no
	 * {@code date_start}) goes out stamped with the session start, wherever its file puts it.
	 *
	 * <p>The loop checks the interrupt flag itself. The sleep is not a reliable check: a sink slower
	 * than the tempo leaves the deadline in the past on every record, no sleep happens, and a stop
	 * request would then be seen only when the timeline runs out - hours later.
	 */
	private void replay(long sessionKey, List<MergeSource> sources, Broadcast broadcast) {
		Tempo tempo = null;
		try (KWayMerger merger = new KWayMerger(sources)) {
			while (merger.hasNext()) {
				if (broadcast.cancelled || Thread.currentThread().isInterrupted()) {
					throw new InterruptedException("stop requested");
				}
				var rawEvent = merger.next();
				if (tempo == null) {
					tempo = new Tempo(broadcast.speed, rawEvent.eventTime(), clock.instant());
				}
				waitFor(sessionKey, rawEvent.eventTime(), tempo, broadcast);
				emit(broadcast, rawEvent);
				broadcast.advancePlayhead(rawEvent.eventTime());
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			LOG.warn("Replay timeseries interrupted", e);
		}
	}

	/**
	 * Waits until the record of {@code eventTime} is due, and sends a tick of the broadcast clock
	 * whenever one falls due on the way. The sleep is cut into pieces no longer than the tick interval:
	 * at 1x two records can be minutes apart, and the clock downstream must not stop for that long.
	 *
	 * <p>A tick is also sent when no sleep is left - a run behind its tempo still sends one every
	 * interval, between two records.
	 */
	private void waitFor(long sessionKey, Instant eventTime, Tempo tempo, Broadcast broadcast) throws InterruptedException {
		Instant deadline = tempo.deadline(eventTime);
		while (true) {
			Instant now = clock.instant();
			if (tempo.tickDue(now)) {
				tick(broadcast, new BroadcastTick(sessionKey, broadcast.runId, tempo.tick(now, eventTime)));
			}
			if (Duration.between(now, deadline).toMillis() <= 0) {
				return;
			}
			sleeper.sleep(tempo.nextSleep(now, deadline));
		}
	}

	/**
	 * One broadcast of one session. The phase is set when the run is submitted and cleared by the
	 * thread of the run - or, for a run that no longer answers, by {@link #forceRelease} - so "on air"
	 * answers the real state of that thread rather than the bookkeeping of its task.
	 */
	private static final class Broadcast {

		/** The id of the run, minted by {@link Orchestrator#nextRunId}; stamped on every record of it. */
		private final Instant runId;

		/** {@code replay.speed} and {@code replay.telemetry} at the start; the run keeps them to its end. */
		private final int speed;
		private final boolean telemetry;

		/** Opened by {@link #finish} once the sink has drained - what a stop request waits on. */
		private final CountDownLatch finished = new CountDownLatch(1);

		private volatile Future<?> task;
		private volatile boolean started;

		/**
		 * Set by {@link #stop} and {@link #forceRelease}, never cleared, and read by {@link #emit}
		 * before every record. It is what tells a thread that comes back from an uninterruptible read
		 * that its run is over.
		 */
		private volatile boolean cancelled;

		private volatile BroadcastPhase phase = BroadcastPhase.RUNNING;
		private volatile Instant finishedAt;

		/**
		 * The latest event time among the timeline records the sink took. Written by the thread of the
		 * run only, so the read and the write in {@link #advancePlayhead} need no lock.
		 */
		@Nullable
		private volatile Instant playhead;

		private Broadcast(Instant runId, int speed, boolean telemetry) {
			this.runId = runId;
			this.speed = speed;
			this.telemetry = telemetry;
		}

		/**
		 * Records how the broadcast ended, once. The guard makes a second call a no-op, which is what
		 * lets {@code stop} close out a task the pool never started without racing the pool, and what
		 * keeps a released run from overwriting the phase the operator's release left behind.
		 */
		private synchronized void finish(BroadcastPhase outcome) {
			if (phase != BroadcastPhase.RUNNING) {
				return;
			}
			finishedAt = Instant.now();
			phase = outcome;
			finished.countDown();
		}

		/**
		 * Takes the session away from this run, once. {@code finishedAt} is then the moment the lock
		 * was let go, which is the last thing anyone knows about the run.
		 *
		 * <p>The latch stays shut on purpose. The run may still be alive, and a stop waiting on it must
		 * not be told the thread is gone and the sink drained; it waits out its grace period and
		 * answers TIMED_OUT, which is what really happened.
		 *
		 * @return {@code false} if this run no longer holds the session - it ended by itself, or the
		 *         lock was released already
		 */
		private synchronized boolean release() {
			if (phase != BroadcastPhase.RUNNING) {
				return false;
			}
			finishedAt = Instant.now();
			phase = BroadcastPhase.RELEASED;
			return true;
		}

		private void advancePlayhead(Instant eventTime) {
			Instant current = playhead;
			if (current == null || eventTime.isAfter(current)) {
				playhead = eventTime;
			}
		}

		private BroadcastState snapshot() {
			return new BroadcastState(phase, runId, finishedAt, playhead, speed, telemetry);
		}
	}
}
