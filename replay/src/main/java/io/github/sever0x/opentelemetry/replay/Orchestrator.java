package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.replay.merge.KWayMerger;
import io.github.sever0x.opentelemetry.replay.messaging.EventSink;
import io.github.sever0x.opentelemetry.replay.reader.JsonReader;
import io.github.sever0x.opentelemetry.replay.reader.ManifestReader;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedManifest;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedStream;
import io.github.sever0x.opentelemetry.replay.reader.StreamReader;
import jakarta.annotation.Nullable;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

@Component
public class Orchestrator implements CommandLineRunner {

	private final ManifestReader manifestReader;

	private final JsonReader jsonReader;

	private final EventSink eventSink;

	public Orchestrator(ManifestReader manifestReader, JsonReader jsonReader, EventSink eventSink) {
		this.manifestReader = manifestReader;
		this.jsonReader = jsonReader;
		this.eventSink = eventSink;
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

	/** Fire STATIC streams (drivers, results, ...) once before the broadcast - they carry no event time. */
	private void emitStaticSnapshot(List<ResolvedStream> staticStreams, ResolvedManifest manifest) throws IOException {
		for (ResolvedStream stream : staticStreams) {
			for (String file : stream.files()) {
				try (Stream<JsonNode> lines = jsonReader.readLines(file)) {
					lines.forEach(node -> eventSink.send(new RawEvent(stream.type(), getDriverNumber(stream.type(), node), manifest.sessionStart(), node)));
				}
			}
		}
	}

	/** K-way merge the TIMESERIES streams into a single time-ordered stream and emit it. */
	private void replayTimeseries(List<ResolvedStream> timeseries, ResolvedManifest manifest) {
		List<StreamReader> readers = new ArrayList<>();
		for (ResolvedStream stream : timeseries) {
			readers.add(new StreamReader(stream, jsonReader, manifest.sessionStart()));
		}
		try (KWayMerger merger = new KWayMerger(readers)) {
			while (merger.hasNext()) {
				// TODO ReplayClock: sleep until the planned wall-clock time before sending.
				eventSink.send(merger.next());
			}
		}
	}

	@Nullable
	private String getDriverNumber(StreamType type, JsonNode node) {
		JsonNode value = node.get(type.partitionKey().field());
		return value != null && !value.isNull() ? value.asString() : null;
	}

}
