package io.github.sever0x.opentelemetry.data.loader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.MeetingCoordinates;
import io.github.sever0x.opentelemetry.data.storage.SessionCoordinates;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.data.storage.serialization.TelemetrySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.GZIPInputStream;

/**
 * Writes the championship standings as they stood before each session, from the standings the loader
 * archived, and adds them to the session's manifest. OpenF1 gives one record per driver or team with
 * the values before ({@code *_start}) and after ({@code *_current}) the session; the derived streams
 * keep the name, {@code position_start} and {@code points_start} only, so replay can send them before
 * the timeline without giving the outcome away.
 *
 * <p>The step reads the archive only. It walks the complete sessions of the index, not the meetings,
 * because a meeting the loader finished carries a {@code .lock} and the loader skips it; it neither
 * checks nor writes a lock. A session without standings - a practice, a qualifying, where the manifest
 * lists the stream with no records - is left as it is.
 *
 * <p>The manifest is rewritten as a tree, so every field the step does not touch is written back as
 * it was read, {@code ingest.complete} included. A derived entry already present is replaced where it
 * stands; a new one goes after the last entry, drivers before teams. A rerun therefore gives the same
 * files byte for byte. The data file is written before the manifest that names it.
 */
@Component
public class ChampionshipBeforeDeriver {

	private static final Logger LOG = LoggerFactory.getLogger(ChampionshipBeforeDeriver.class);

	private static final String STREAMS = "streams";

	private static final String NAME = "name";

	private static final String FILE = "file";

	private static final List<Derived> DERIVED = List.of(
			new Derived(StreamType.CHAMPIONSHIP_DRIVERS, StreamType.CHAMPIONSHIP_DRIVERS_BEFORE, "driver_number"),
			new Derived(StreamType.CHAMPIONSHIP_TEAMS, StreamType.CHAMPIONSHIP_TEAMS_BEFORE, "team_name"));

	private final BlobStore blobStore;
	private final StorageKeyBuilder storageKeyBuilder;
	private final SessionIndexReader sessionIndexReader;
	private final TelemetrySerializer serializer;
	private final ObjectMapper objectMapper;

	public ChampionshipBeforeDeriver(BlobStore blobStore, StorageKeyBuilder storageKeyBuilder, SessionIndexReader sessionIndexReader,
			TelemetrySerializer serializer, ObjectMapper objectMapper) {
		this.blobStore = blobStore;
		this.storageKeyBuilder = storageKeyBuilder;
		this.sessionIndexReader = sessionIndexReader;
		this.serializer = serializer;
		this.objectMapper = objectMapper;
	}

	/**
	 * Derives the standings before every complete session of the index. A failed read or write is
	 * rethrown: the manifest is written last, so a session the step did not finish keeps its old one.
	 */
	public void derive(String bucket) {
		for (SessionIndex.Entry entry : sessionIndexReader.listCompleteSessions(bucket)) {
			SessionCoordinates session = new SessionCoordinates(
					new MeetingCoordinates(entry.year(), entry.meetingKey(), entry.meetingName()), entry.sessionKey(), entry.sessionName());
			if (!storageKeyBuilder.sessionPrefix(session).equals(entry.path())) {
				LOG.warn("Session {} is indexed at {}, not where its keys point; skipped", entry.sessionKey(), entry.path());
				continue;
			}
			deriveSession(bucket, session);
		}
	}

	private void deriveSession(String bucket, SessionCoordinates session) {
		String manifestKey = storageKeyBuilder.manifestKey(session);
		byte[] original = read(bucket, manifestKey);
		ObjectNode manifest = (ObjectNode) objectMapper.readTree(original);
		ArrayNode streams = (ArrayNode) manifest.get(STREAMS);

		for (Derived derived : DERIVED) {
			JsonNode source = find(streams, derived.source().id());
			// The loader records a stream OpenF1 had no data for with no records and writes no file.
			if (source == null || !source.path(FILE).isString() || source.path("records").asLong() == 0) {
				continue;
			}
			List<ObjectNode> records = readRecords(bucket, storageKeyBuilder.resolve(session, source.get(FILE).asString())).stream()
					.map(record -> startValues(record, derived.nameField()))
					.toList();
			byte[] bytes = serializer.toJsonlGzip(records);
			String file = storageKeyBuilder.simpleFile(derived.target().id());
			blobStore.putObject(bucket, storageKeyBuilder.resolve(session, file), new ByteArrayInputStream(bytes), bytes.length);
			upsert(streams, objectMapper.valueToTree(entry(derived.target(), records.size(), bytes.length, file)));
		}

		byte[] rewritten = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
		if (!Arrays.equals(original, rewritten)) {
			blobStore.putObject(bucket, manifestKey, new ByteArrayInputStream(rewritten), rewritten.length);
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

	private static StreamEntry entry(StreamType type, long records, long sizeBytes, String file) {
		return new StreamEntry(type.id(), type.name(), type.partitionKey().field(), type.timestampField(),
				type.role().name(), records, sizeBytes, file, null);
	}

	private static JsonNode find(ArrayNode streams, String name) {
		for (JsonNode stream : streams) {
			if (name.equals(stream.path(NAME).asString(null))) {
				return stream;
			}
		}
		return null;
	}

	private static void upsert(ArrayNode streams, JsonNode entry) {
		String name = entry.get(NAME).asString();
		for (int i = 0; i < streams.size(); i++) {
			if (name.equals(streams.get(i).path(NAME).asString(null))) {
				streams.set(i, entry);
				return;
			}
		}
		streams.add(entry);
	}

	private List<JsonNode> readRecords(String bucket, String key) {
		List<JsonNode> records = new ArrayList<>();
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(
				new GZIPInputStream(blobStore.getObject(bucket, key)), StandardCharsets.UTF_8))) {
			for (String line = reader.readLine(); line != null; line = reader.readLine()) {
				if (!line.isBlank()) {
					records.add(objectMapper.readTree(line));
				}
			}
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to read " + key, e);
		}
		return records;
	}

	private byte[] read(String bucket, String key) {
		try (InputStream in = blobStore.getObject(bucket, key)) {
			return in.readAllBytes();
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to read " + key, e);
		}
	}

	/** One stream the step writes, the archived stream it reads, and the field that names a row. */
	private record Derived(StreamType source, StreamType target, String nameField) {
	}
}
