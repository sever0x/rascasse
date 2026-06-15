package io.github.sever0x.opentelemetry.data.storage.index;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.util.List;
import java.util.Optional;

/**
 * Reads the {@link SessionIndex} catalogue from the archive. The entry point for replay to turn a
 * bare {@code sessionKey} into an archive path, and for serving to list sessions for the picker.
 *
 * <p>A missing index reads as {@link SessionIndex#empty()} rather than failing, so a fresh archive
 * (or one whose index has not been written yet) is simply seen as "no sessions catalogued".
 */
public class SessionIndexReader {

	private static final Logger LOG = LoggerFactory.getLogger(SessionIndexReader.class);

	private final BlobStore blobStore;
	private final StorageKeyBuilder storageKeyBuilder;
	private final ObjectMapper objectMapper;

	public SessionIndexReader(BlobStore blobStore, StorageKeyBuilder storageKeyBuilder, ObjectMapper objectMapper) {
		this.blobStore = blobStore;
		this.storageKeyBuilder = storageKeyBuilder;
		this.objectMapper = objectMapper;
	}

	/** Full catalogue, or {@link SessionIndex#empty()} if no index has been written / it is unreadable. */
	public SessionIndex read(String bucket) {
		String key = storageKeyBuilder.indexKey();
		if (!blobStore.exists(bucket, key)) {
			return SessionIndex.empty();
		}
		try (InputStream in = blobStore.getObject(bucket, key)) {
			return objectMapper.readValue(in, SessionIndex.class);
		} catch (Exception e) {
			LOG.warn("Could not read session index at {}/{}, treating as empty", bucket, key, e);
			return SessionIndex.empty();
		}
	}

	/** Resolves a session by key - the {@link SessionIndex.Entry#path()} is what replay opens. */
	public Optional<SessionIndex.Entry> findSession(String bucket, long sessionKey) {
		return read(bucket).sessions().stream()
				.filter(s -> s.sessionKey() == sessionKey)
				.findFirst();
	}

	/** Fully-ingested sessions only - what the session picker should offer. */
	public List<SessionIndex.Entry> listCompleteSessions(String bucket) {
		return read(bucket).sessions().stream()
				.filter(SessionIndex.Entry::complete)
				.toList();
	}
}