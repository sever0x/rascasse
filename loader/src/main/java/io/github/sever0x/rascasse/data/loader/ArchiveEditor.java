package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.storage.BlobStore;
import io.github.sever0x.rascasse.data.storage.MeetingCoordinates;
import io.github.sever0x.rascasse.data.storage.SessionCoordinates;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.index.SessionIndex;
import io.github.sever0x.rascasse.data.storage.index.SessionIndexReader;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Adds or replaces single streams of sessions the loader has finished. The steps that use it walk the
 * complete sessions of the index, not the meetings, because a finished meeting carries a {@code .lock}
 * and the load skips it. No lock is read or written here.
 *
 * <p>The manifest is rewritten as a tree, so every field outside the changed entry is written back as
 * it was read, {@code ingest.complete} included. An entry already present is replaced where it stands;
 * a new one goes after the last. The same change made twice gives the same bytes. Failures are
 * rethrown.
 */
@Component
public class ArchiveEditor {

	private static final Logger LOG = LoggerFactory.getLogger(ArchiveEditor.class);

	private static final String STREAMS = "streams";

	private static final String NAME = "name";

	private final BlobStore blobStore;
	private final StorageKeyBuilder storageKeyBuilder;
	private final SessionIndexReader sessionIndexReader;
	private final ObjectMapper objectMapper;

	public ArchiveEditor(BlobStore blobStore, StorageKeyBuilder storageKeyBuilder, SessionIndexReader sessionIndexReader,
			ObjectMapper objectMapper) {
		this.blobStore = blobStore;
		this.storageKeyBuilder = storageKeyBuilder;
		this.sessionIndexReader = sessionIndexReader;
		this.objectMapper = objectMapper;
	}

	/** The complete sessions of the index, without those the index places where their keys do not point. */
	List<SessionCoordinates> completeSessions(String bucket) {
		List<SessionCoordinates> sessions = new ArrayList<>();
		for (SessionIndex.Entry entry : sessionIndexReader.listCompleteSessions(bucket)) {
			SessionCoordinates session = new SessionCoordinates(
					new MeetingCoordinates(entry.year(), entry.meetingKey(), entry.meetingName()), entry.sessionKey(), entry.sessionName());
			if (storageKeyBuilder.sessionPrefix(session).equals(entry.path())) {
				sessions.add(session);
			} else {
				LOG.warn("Session {} is indexed at {}, not where its keys point; skipped", entry.sessionKey(), entry.path());
			}
		}
		return sessions;
	}

	/** Opens the manifest of a session. Nothing reaches the archive's manifest until {@link Edit#save()}. */
	Edit open(String bucket, SessionCoordinates session) {
		return new Edit(bucket, session);
	}

	/** One session being changed: the data files go out at once, the manifest that names them on save. */
	final class Edit {

		private final String bucket;
		private final SessionCoordinates session;
		private final byte[] original;
		private final ObjectNode manifest;
		private final ArrayNode streams;

		private Edit(String bucket, SessionCoordinates session) {
			this.bucket = bucket;
			this.session = session;
			this.original = read(storageKeyBuilder.manifestKey(session));
			this.manifest = (ObjectNode) objectMapper.readTree(original);
			this.streams = (ArrayNode) manifest.get(STREAMS);
		}

		boolean lists(StreamType type) {
			return find(type) != null;
		}

		/** The records of a stream kept in one file, or 0 if it is not listed or was archived empty. */
		long records(StreamType type) {
			JsonNode entry = find(type);
			// The loader records a stream OpenF1 had no data for with no records and writes no file.
			return entry == null || !entry.path("file").isString() ? 0 : entry.path("records").asLong();
		}

		/** The gzipped file of a stream for which {@link #records} is above 0. */
		byte[] file(StreamType type) {
			return read(storageKeyBuilder.resolve(session, find(type).get("file").asString()));
		}

		void put(StreamType type, long records, byte[] gzipped) {
			String file = storageKeyBuilder.simpleFile(type.id());
			write(storageKeyBuilder.resolve(session, file), gzipped);
			JsonNode entry = objectMapper.valueToTree(new StreamEntry(type.id(), type.name(), type.partitionKey().field(),
					type.timestampField(), type.role().name(), records, gzipped.length, file, null));
			for (int i = 0; i < streams.size(); i++) {
				if (type.id().equals(streams.get(i).path(NAME).asString(null))) {
					streams.set(i, entry);
					return;
				}
			}
			streams.add(entry);
		}

		/** Writes the manifest if it changed, and tells whether it did. */
		boolean save() {
			byte[] rewritten = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
			if (Arrays.equals(original, rewritten)) {
				return false;
			}
			write(storageKeyBuilder.manifestKey(session), rewritten);
			return true;
		}

		private JsonNode find(StreamType type) {
			for (JsonNode stream : streams) {
				if (type.id().equals(stream.path(NAME).asString(null))) {
					return stream;
				}
			}
			return null;
		}

		private byte[] read(String key) {
			try (InputStream in = blobStore.getObject(bucket, key)) {
				return in.readAllBytes();
			} catch (IOException e) {
				throw new UncheckedIOException("Failed to read " + key, e);
			}
		}

		private void write(String key, byte[] bytes) {
			blobStore.putObject(bucket, key, new ByteArrayInputStream(bytes), bytes.length);
		}
	}
}
