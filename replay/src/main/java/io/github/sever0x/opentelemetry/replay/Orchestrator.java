package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.replay.merge.KWayMerger;
import io.github.sever0x.opentelemetry.replay.messaging.EventSink;
import io.github.sever0x.opentelemetry.replay.properties.ReplayProperties;
import io.github.sever0x.opentelemetry.replay.reader.JsonReader;
import io.github.sever0x.opentelemetry.replay.reader.ManifestReader;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedManifest;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedStream;
import io.github.sever0x.opentelemetry.replay.reader.StreamReader;
import jakarta.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

@Component
public class Orchestrator implements CommandLineRunner {

	private final Logger LOG = LoggerFactory.getLogger(Orchestrator.class);

	private final ManifestReader manifestReader;
	private final JsonReader jsonReader;
	private final EventSink eventSink;
	private final ReplayProperties replayProperties;

	public Orchestrator(ManifestReader manifestReader, JsonReader jsonReader, EventSink eventSink, ReplayProperties replayProperties) {
		this.manifestReader = manifestReader;
		this.jsonReader = jsonReader;
		this.eventSink = eventSink;
		this.replayProperties = replayProperties;
	}

	@Override
	public void run(String... args) throws Exception {
		ResolvedManifest manifest = manifestReader.readForSession();
		Map<StreamType.Role, List<ResolvedStream>> streams = new HashMap<>();

		for (ResolvedStream stream : manifest.streams()) {
			List<ResolvedStream> streamList = streams.getOrDefault(stream.type().role(), new ArrayList<>());
			streamList.add(stream);
			streams.put(stream.type().role(), streamList);
		}

		emitStaticSnapshot(streams.getOrDefault(StreamType.Role.STATIC, List.of()), manifest);
		replayTimeseries(streams.getOrDefault(StreamType.Role.TIMESERIES, List.of()), manifest);
		// TODO DERIVED_TIME (stints): join with laps to derive event time, then feed into the merge.
	}

	/**
	 * Fire STATIC streams (drivers, results, ...) once before the broadcast - they carry no event time.
	 */
	private void emitStaticSnapshot(List<ResolvedStream> staticStreams, ResolvedManifest manifest) throws IOException {
		for (ResolvedStream stream : staticStreams) {
			for (String file : stream.files()) {
				try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
					lines.forEach(node -> eventSink.send(new RawEvent(stream.type(), getDriverNumber(stream.type(), node), manifest.sessionStart(), node)));
				}
			}
		}
	}

	/**
	 * K-way merge the TIMESERIES streams into a single time-ordered stream and emit it.
	 */
	private void replayTimeseries(List<ResolvedStream> timeseries, ResolvedManifest manifest) {
		List<StreamReader> readers = new ArrayList<>();
		for (ResolvedStream stream : timeseries) {
			readers.add(new StreamReader(stream, jsonReader, manifest.sessionStart()));
		}
		Instant prevTime = null;
		try (KWayMerger merger = new KWayMerger(readers)) {
			while (merger.hasNext()) {
				var rawEvent = merger.next();
				if (prevTime != null) {
					long sleepTime = Duration.between(prevTime, rawEvent.getTime()).toMillis() / replayProperties.getSpeed();
					if (sleepTime > 0) {
						Thread.sleep(sleepTime);
					}
				}
				eventSink.send(rawEvent);
				prevTime = rawEvent.getTime();
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			LOG.warn("Replay timeseries interrupted", e);
		}
	}

	@Nullable
	private String getDriverNumber(StreamType type, JsonNode node) {
		JsonNode value = node.get(type.partitionKey().field());
		return value != null && !value.isNull() ? value.asString() : null;
	}

}
