package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.storage.SessionCoordinates;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPInputStream;

/**
 * Writes the championship standings as they stood before each session, from the standings the loader
 * archived, and adds them to the session's manifest. OpenF1 gives one record per driver or team with
 * the values before ({@code *_start}) and after ({@code *_current}) the session; the derived streams
 * keep the name, {@code position_start} and {@code points_start} only, so replay can send them before
 * the timeline without giving the outcome away.
 *
 * <p>The step reads the archive only. A session without standings - a practice, a qualifying, where the
 * manifest lists the stream with no records - is left as it is. New entries go after the last one,
 * drivers before teams. A rerun gives the same files byte for byte.
 */
@Component
public class ChampionshipBeforeDeriver {

	private static final Logger LOG = LoggerFactory.getLogger(ChampionshipBeforeDeriver.class);

	private static final List<Derived> DERIVED = List.of(
			new Derived(StreamType.CHAMPIONSHIP_DRIVERS, StreamType.CHAMPIONSHIP_DRIVERS_BEFORE, "driver_number"),
			new Derived(StreamType.CHAMPIONSHIP_TEAMS, StreamType.CHAMPIONSHIP_TEAMS_BEFORE, "team_name"));

	private final ArchiveEditor archiveEditor;
	private final TelemetrySerializer serializer;
	private final ObjectMapper objectMapper;

	public ChampionshipBeforeDeriver(ArchiveEditor archiveEditor, TelemetrySerializer serializer, ObjectMapper objectMapper) {
		this.archiveEditor = archiveEditor;
		this.serializer = serializer;
		this.objectMapper = objectMapper;
	}

	/**
	 * Derives the standings before every complete session of the index. A failed read or write is
	 * rethrown: the manifest is written last, so a session the step did not finish keeps its old one.
	 */
	public void derive(String bucket) {
		for (SessionCoordinates session : archiveEditor.completeSessions(bucket)) {
			deriveSession(bucket, session);
		}
	}

	private void deriveSession(String bucket, SessionCoordinates session) {
		ArchiveEditor.Edit edit = archiveEditor.open(bucket, session);
		for (Derived derived : DERIVED) {
			if (edit.records(derived.source()) == 0) {
				continue;
			}
			List<ObjectNode> records = parse(edit.file(derived.source())).stream()
					.map(record -> startValues(record, derived.nameField()))
					.toList();
			edit.put(derived.target(), records.size(), serializer.toJsonlGzip(records));
		}
		if (edit.save()) {
			LOG.info("Derived the standings before session {}", session.sessionKey());
		}
	}

	private ObjectNode startValues(JsonNode record, String nameField) {
		ObjectNode kept = objectMapper.createObjectNode();
		for (String field : List.of(nameField, "position_start", "points_start")) {
			JsonNode value = record.get(field);
			if (value == null) {
				kept.putNull(field);
			} else {
				kept.set(field, value);
			}
		}
		return kept;
	}

	private List<JsonNode> parse(byte[] gzipped) {
		List<JsonNode> records = new ArrayList<>();
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(
				new GZIPInputStream(new ByteArrayInputStream(gzipped)), StandardCharsets.UTF_8))) {
			for (String line = reader.readLine(); line != null; line = reader.readLine()) {
				if (!line.isBlank()) {
					records.add(objectMapper.readTree(line));
				}
			}
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to read the archived standings", e);
		}
		return records;
	}

	/** One stream the step writes, the archived stream it reads, and the field that names a row. */
	private record Derived(StreamType source, StreamType target, String nameField) {
	}
}
