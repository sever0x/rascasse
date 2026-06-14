package io.github.sever0x.opentelemetry.data.storage.manifest;

import java.util.List;

/**
 * Session-level archive descriptor and resume checkpoint, written last (with {@code ingest.complete=true})
 * to signal a session is fully ingested. Carries enough metadata for downstream services to list, label
 * and replay a session without opening any data file:
 * <ul>
 *   <li>{@link SessionInfo} - human-readable names + planned start/end for the session picker.</li>
 *   <li>{@link TimeRange} - the actual first/last event time across time-series streams.</li>
 *   <li>{@link StreamEntry} - per-stream keying / timestamp / role contract and file layout
 *       (one {@code file} for simple streams, a {@code chunks} list for the heavy ones).</li>
 * </ul>
 * File paths are stored relative to the session directory; the full blob key is the session prefix
 * (see {@code StorageKeyBuilder}) joined with the relative path.
 */
public record SessionManifest(
		int manifestVersion,
		SessionInfo session,
		IngestInfo ingest,
		TimeRange timeRange,
		List<StreamEntry> streams
) {
	public static final int CURRENT_VERSION = 1;

	public record SessionInfo(
			long sessionKey,
			long meetingKey,
			int year,
			String country,
			String circuit,
			String meetingName,
			String sessionName,
			String sessionType,
			String dateStart,
			String dateEnd
	) {}

	public record IngestInfo(
			String source,
			String fetchedAt,
			boolean complete
	) {}

	/** Actual event-time bounds across all time-series streams; fields are null until known. */
	public record TimeRange(
			String first,
			String last
	) {}

	public record StreamEntry(
			String name,            // StreamType.id(), e.g. "car_data"
			String type,            // StreamType.name(), e.g. "CAR_DATA"
			String partitionKey,    // "driver_number" | "session_key"
			String timestampField,  // "date" | "date_start" | null
			String role,            // "TIMESERIES" | "DERIVED_TIME" | "STATIC"
			long records,
			long sizeBytes,
			String file,            // relative path for simple streams; null when chunked
			List<Chunk> chunks      // for chunked streams; null/empty for simple
	) {
		public record Chunk(
				String file,        // relative path, e.g. "car_data/part-000.jsonl.gz"
				long records,
				long sizeBytes,
				String from,        // window lower bound (inclusive)
				String to           // window upper bound (exclusive)
		) {}
	}
}
