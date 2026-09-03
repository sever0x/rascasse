package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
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
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

/**
 * Runs one broadcast: resolves the session's manifest, merges its streams by event time and feeds the
 * {@link EventSink} at the configured tempo. Started by {@code ReplayRunner} on boot today, by the
 * REST trigger of phase 3 later - which is why the entry point takes the session key as an argument
 * rather than reading it back off the configuration.
 */
@Component
public class Orchestrator {

	private final Logger LOG = LoggerFactory.getLogger(Orchestrator.class);

	private final ConcurrentHashMap<String, Future<Void>> sessionLock = new ConcurrentHashMap<>();
	private final ExecutorService executorService = Executors.newCachedThreadPool();

	private final ManifestReader manifestReader;
	private final JsonReader jsonReader;
	private final EventSink eventSink;
	private final ReplayProperties replayProperties;
	private final StintTimeResolver stintTimeResolver;

	public Orchestrator(ManifestReader manifestReader, JsonReader jsonReader, EventSink eventSink, ReplayProperties replayProperties, StintTimeResolver stintTimeResolver) {
		this.manifestReader = manifestReader;
		this.jsonReader = jsonReader;
		this.eventSink = eventSink;
		this.replayProperties = replayProperties;
		this.stintTimeResolver = stintTimeResolver;
	}

	/**
	 * Starts the broadcast for {@code sessionKey} on a background thread and returns immediately. One
	 * broadcast per session (ADR-0010): a second call while the first is still running is ignored.
	 */
	public void start(long sessionKey) {
		Instant wallStart = Instant.now();

		sessionLock.compute(String.valueOf(sessionKey), (key, existingFuture) -> {
			if (existingFuture != null && !existingFuture.isDone()) {
				LOG.debug("Session {} is already being replayed, skipping start", key);
				return existingFuture;
			}
			return executorService.submit(() -> {
				try {
					doReplay(sessionKey, wallStart);
				} catch (Exception e) {
					LOG.error("Replay failed for session {}", key, e);
				}
				return null;
			});
		});
	}

	private void doReplay(long sessionKey, Instant wallStart) throws IOException {
		try {
			ResolvedManifest manifest = manifestReader.readForSession(sessionKey);
			Map<StreamType.Role, List<ResolvedStream>> streams = new HashMap<>();

			for (ResolvedStream stream : manifest.streams()) {
				List<ResolvedStream> streamList = streams.getOrDefault(stream.type().role(), new ArrayList<>());
				streamList.add(stream);
				streams.put(stream.type().role(), streamList);
			}

			List<ResolvedStream> timeseries = streams.getOrDefault(StreamType.Role.TIMESERIES, List.of());
			List<ResolvedStream> derivedTime = streams.getOrDefault(StreamType.Role.DERIVED_TIME, List.of());

			emitStaticSnapshot(streams.getOrDefault(StreamType.Role.STATIC, List.of()), manifest);
			replay(buildSources(timeseries, derivedTime, manifest), wallStart);
		} finally {
			// The sink delivers asynchronously, so the broadcast is only really over once its buffer
			// has drained. Runs on the failure path too: whatever did get sent still has to land, and
			// the delivery tally is worth having when a replay dies halfway.
			eventSink.flush();
		}
	}

	/**
	 * Build the merge sources: a lazy {@link StreamReader} per TIMESERIES stream plus, for each
	 * DERIVED_TIME stream (only {@code stints}), an {@link InMemoryTape} whose event time is derived by
	 * joining with {@code laps} ({@link StintTimeResolver}). Both roles share one merge so a tire change
	 * surfaces on the timeline interleaved with position/car_data.
	 */
	private List<MergeSource> buildSources(List<ResolvedStream> timeseries, List<ResolvedStream> derivedTime, ResolvedManifest manifest) {
		List<MergeSource> sources = new ArrayList<>();
		for (ResolvedStream stream : timeseries) {
			sources.add(new StreamReader(stream, jsonReader, manifest.sessionStart(), manifest.sessionKey()));
		}
		ResolvedStream laps = findStream(timeseries, StreamType.LAPS);
		for (ResolvedStream stream : derivedTime) {
			List<RawEvent> events = stintTimeResolver.resolve(stream, laps, manifest.sessionStart(), manifest.sessionKey());
			sources.add(new InMemoryTape(events));
		}
		return sources;
	}

	/**
	 * Stops the broadcast when the context closes. The pool's threads are non-daemon - they are what
	 * keeps this CommandLineRunner-driven service alive after {@link #run} returns - so without an
	 * explicit shutdown a stop request would wait on a replay that has hours of timeline left.
	 */
	@PreDestroy
	void shutdown() {
		executorService.shutdownNow();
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
	 * Fire STATIC streams (drivers, results, ...) once before the broadcast - they carry no event time.
	 */
	private void emitStaticSnapshot(List<ResolvedStream> staticStreams, ResolvedManifest manifest) throws IOException {
		for (ResolvedStream stream : staticStreams) {
			for (String file : stream.files()) {
				try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
					lines.forEach(node -> eventSink.send(RawEvent.of(manifest.sessionKey(), stream.type(), manifest.sessionStart(), node)));
				}
			}
		}
	}

	/**
	 * K-way merge the time-ordered sources (TIMESERIES + derived stints) into a single stream and emit
	 * it, holding the original tempo (scaled by {@code replay.speed}).
	 */
	private void replay(List<MergeSource> sources, Instant wallStart) {
		int speed = replayProperties.getSpeed();
		Instant eventStart = null;
		try (KWayMerger merger = new KWayMerger(sources)) {
			while (merger.hasNext()) {
				var rawEvent = merger.next();
				if (eventStart == null) {
					eventStart = rawEvent.eventTime();
				} else {
					long elapsedWallNs = Duration.between(eventStart, rawEvent.eventTime()).toNanos() / speed;
					Instant deadline = wallStart.plusNanos(elapsedWallNs);
					long sleepMillis = Duration.between(Instant.now(), deadline).toMillis();
					if (sleepMillis > 0) {
						Thread.sleep(sleepMillis);
					}
				}
				eventSink.send(rawEvent);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			LOG.warn("Replay timeseries interrupted", e);
		}
	}

}
