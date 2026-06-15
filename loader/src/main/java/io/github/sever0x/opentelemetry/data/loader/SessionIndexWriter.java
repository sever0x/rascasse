package io.github.sever0x.opentelemetry.data.loader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Maintains the bucket-level {@code index/sessions.json} catalogue (see {@link SessionIndex}).
 * Called once per session as it completes, so the index stays in step with the archive even across
 * resumed runs.
 *
 * <p>Each call is a read-modify-write keyed by {@code sessionKey}: load the current index, upsert the
 * entry, write it back. This is race-free for a single loader instance (the only writer); concurrent
 * loaders are out of scope.
 */
@Component
public class SessionIndexWriter {

	private final BlobStore blobStore;
	private final StorageKeyBuilder storageKeyBuilder;
	private final SessionIndexReader indexReader;
	private final ObjectMapper objectMapper;

	public SessionIndexWriter(BlobStore blobStore, StorageKeyBuilder storageKeyBuilder, SessionIndexReader indexReader, ObjectMapper objectMapper) {
		this.blobStore = blobStore;
		this.storageKeyBuilder = storageKeyBuilder;
		this.indexReader = indexReader;
		this.objectMapper = objectMapper;
	}

	public void upsert(String bucket, SessionIndex.Entry entry) {
		Map<Long, SessionIndex.Entry> byKey = new LinkedHashMap<>();
		indexReader.read(bucket).sessions().forEach(s -> byKey.put(s.sessionKey(), s));
		byKey.put(entry.sessionKey(), entry);

		List<SessionIndex.Entry> sessions = byKey.values().stream()
				.sorted(Comparator.comparingInt(SessionIndex.Entry::year)
						.thenComparingLong(SessionIndex.Entry::meetingKey)
						.thenComparingLong(SessionIndex.Entry::sessionKey))
				.toList();

		SessionIndex updated = new SessionIndex(SessionIndex.CURRENT_VERSION, Instant.now().toString(), sessions);
		byte[] bytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(updated);
		blobStore.putObject(bucket, storageKeyBuilder.indexKey(), new ByteArrayInputStream(bytes), bytes.length);
	}
}