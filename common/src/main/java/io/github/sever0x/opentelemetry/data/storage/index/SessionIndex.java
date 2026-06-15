package io.github.sever0x.opentelemetry.data.storage.index;

import java.util.List;

/**
 * Bucket-level catalogue of ingested sessions, written by the loader to {@code index/sessions.json}
 * (see {@code StorageKeyBuilder.indexKey()}). A small, single-file cache that lets downstream services
 * answer two questions without scanning the archive or opening every {@code _manifest.json}:
 * <ul>
 *   <li><b>Resolve</b> a {@code sessionKey} to its archive location - replay needs the full path
 *       (year + meeting + slugs), which a bare key cannot reconstruct on its own.</li>
 *   <li><b>List</b> available sessions with human-readable labels for the session picker.</li>
 * </ul>
 *
 * <p>This index is a <b>derived cache, not the source of truth</b>: the authority on a single session
 * is its {@code _manifest.json} (which carries {@code ingest.complete}). If the index drifts from the
 * archive it can be rebuilt by scanning manifests; losing it costs no data.
 *
 * <p>Each {@link Entry#path} is stored <b>explicitly</b> rather than rebuilt from coordinates, so a
 * change to the key/slug scheme does not break resolution of already-indexed sessions.
 */
public record SessionIndex(
		int indexVersion,
		String updatedAt,
		List<Entry> sessions
) {
	public static final int CURRENT_VERSION = 1;

	public static SessionIndex empty() {
		return new SessionIndex(CURRENT_VERSION, null, List.of());
	}

	public record Entry(
			long sessionKey,
			long meetingKey,
			int year,
			String country,
			String circuit,
			String meetingName,
			String sessionName,
			String sessionType,
			String dateStart,
			String dateEnd,
			String path,        // session prefix relative to the bucket, e.g. "year=2023/meeting=.../session=..."
			boolean complete    // mirrors the session manifest's ingest.complete
	) {}
}
