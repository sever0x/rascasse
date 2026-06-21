package io.github.sever0x.opentelemetry.replay;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.replay.messaging.EventSink;
import io.github.sever0x.opentelemetry.replay.reader.JsonReader;
import io.github.sever0x.opentelemetry.replay.reader.ManifestReader;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedManifest;
import io.github.sever0x.opentelemetry.replay.reader.ResolvedStream;
import jakarta.annotation.Nullable;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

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

		for (ResolvedStream stream : streams.get(StreamType.Role.STATIC)) {
			for (String file : stream.files()) {
				try(Stream<JsonNode> lines = jsonReader.readLines(file)) {
					lines.forEach(node -> eventSink.send(new io.github.sever0x.opentelemetry.event.RawEvent(stream.type(), getDriverNumber(stream.type(), node), manifest.sessionStart(), node)));
				}
			}
		}
	}

	@Nullable
	private String getDriverNumber(StreamType type, JsonNode node) {
		JsonNode value = node.get(type.partitionKey().field());
		return value != null && !value.isNull() ? value.asString() : null;
	}
}
