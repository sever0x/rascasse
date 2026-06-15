package io.github.sever0x.opentelemetry.data.loader;

import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * (Re)builds the bucket-level {@code index/sessions.json} catalogue (see {@link SessionIndex}) by
 * scanning the session manifests already on disk - no API calls. Run once at the end of every
 * {@code load()}, so the index always reflects the full archive, self-heals if deleted, and drops
 * entries for sessions no longer present. A full rebuild is O(sessions), unlike a per-session
 * read-modify-write which is O(sessions^2) over a full year.
 *
 * <p>The manifest is the source of truth; this index is a derived cache keyed for fast lookup.
 */
@Component
public class SessionIndexWriter {

	private static final Logger LOG = LoggerFactory.getLogger(SessionIndexWriter.class);

	private static final String MANIFEST_SUFFIX = "/_manifest.json";

	private final BlobStore blobStore;
	private final StorageKeyBuilder storageKeyBuilder;
	private final ObjectMapper objectMapper;

	public SessionIndexWriter(BlobStore blobStore, StorageKeyBuilder storageKeyBuilder, ObjectMapper objectMapper) {
		this.blobStore = blobStore;
		this.storageKeyBuilder = storageKeyBuilder;
		this.objectMapper = objectMapper;
	}

	/** Scans every session manifest under the data partitions and writes a complete, sorted index. */
	public void reindex(String bucket) {
		List<SessionIndex.Entry> entries = new ArrayList<>();
		for (String key : blobStore.list(bucket, "year=")) {
			if (!key.endsWith(MANIFEST_SUFFIX)) {
				continue;
			}
			SessionManifest manifest = readManifest(bucket, key);
			if (manifest == null || manifest.session() == null) {
				continue;
			}
			String path = key.substring(0, key.length() - MANIFEST_SUFFIX.length());
			entries.add(toEntry(manifest, path));
		}

		entries.sort(Comparator.comparingInt(SessionIndex.Entry::year)
				.thenComparingLong(SessionIndex.Entry::meetingKey)
				.thenComparingLong(SessionIndex.Entry::sessionKey));

		SessionIndex index = new SessionIndex(SessionIndex.CURRENT_VERSION, Instant.now().toString(), entries);
		byte[] bytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(index);
		blobStore.putObject(bucket, storageKeyBuilder.indexKey(), new ByteArrayInputStream(bytes), bytes.length);
		LOG.info("Reindexed {} session(s) into {}", entries.size(), storageKeyBuilder.indexKey());
	}

	private SessionManifest readManifest(String bucket, String manifestKey) {
		try (InputStream in = blobStore.getObject(bucket, manifestKey)) {
			return objectMapper.readValue(in, SessionManifest.class);
		} catch (Exception e) {
			LOG.warn("Skipping unreadable manifest {}/{} during reindex", bucket, manifestKey, e);
			return null;
		}
	}

	private SessionIndex.Entry toEntry(SessionManifest manifest, String path) {
		var info = manifest.session();
		// Carry the real checkpoint flag: a manifest is rewritten with complete=false mid-ingest, so
		// the picker can hide partially-ingested sessions while replay can still resolve their path.
		boolean complete = manifest.ingest() != null && manifest.ingest().complete();
		return new SessionIndex.Entry(
				info.sessionKey(), info.meetingKey(), info.year(),
				info.country(), info.circuit(), info.meetingName(),
				info.sessionName(), info.sessionType(),
				info.dateStart(), info.dateEnd(), path, complete);
	}
}
