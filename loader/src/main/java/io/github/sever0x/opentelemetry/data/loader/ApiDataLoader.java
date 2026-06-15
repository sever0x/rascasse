package io.github.sever0x.opentelemetry.data.loader;

import io.github.sever0x.opentelemetry.data.loader.api.ApiRetriever;
import io.github.sever0x.opentelemetry.data.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.data.loader.api.model.Session;
import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.MeetingCoordinates;
import io.github.sever0x.opentelemetry.data.storage.SessionCoordinates;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.IngestInfo;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.SessionInfo;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.StreamEntry.Chunk;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest.TimeRange;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.data.storage.serialization.TelemetrySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Supplier;

@Component
public class ApiDataLoader {

	private final Logger LOG = LoggerFactory.getLogger(ApiDataLoader.class);

	private static final String SOURCE = "api.openf1.org/v1";

	private final ApiRetriever apiRetriever;

	private final BlobStore blobStore;

	private final TelemetrySerializer telemetrySerializer;

	private final StorageKeyBuilder storageKeyBuilder;

	private final ObjectMapper objectMapper;

	private final IngestionProperties ingestionProperties;

	private final SessionIndexWriter sessionIndexWriter;

	public ApiDataLoader(ApiRetriever apiRetriever, BlobStore blobStore, TelemetrySerializer telemetrySerializer, StorageKeyBuilder storageKeyBuilder, ObjectMapper objectMapper, IngestionProperties ingestionProperties, SessionIndexWriter sessionIndexWriter) {
		this.apiRetriever = apiRetriever;
		this.blobStore = blobStore;
		this.telemetrySerializer = telemetrySerializer;
		this.storageKeyBuilder = storageKeyBuilder;
		this.objectMapper = objectMapper;
		this.ingestionProperties = ingestionProperties;
		this.sessionIndexWriter = sessionIndexWriter;
	}

	public void load() {
		Long meetingKey = ingestionProperties.getMeetingKey();
		boolean singleMeeting = meetingKey != null;

		// Two lock levels: the bucket-root lock means the *whole year* is ingested (full runs
		// short-circuit on it before any API call), and each meeting carries its own lock
		// (checked in ingestMeeting), so completed meetings are skipped in either mode.
		if (!singleMeeting && blobStore.exists(ingestionProperties.getBucket(), storageKeyBuilder.bucketLockKey())) {
			LOG.info("Bucket '{}' already fully ingested (.lock present) - nothing to do", ingestionProperties.getBucket());
			return;
		}

		List<Meeting> meetings = singleMeeting ? apiRetriever.getMeetingByKey(meetingKey) : apiRetriever.getMeetings();
		if (singleMeeting && meetings.isEmpty()) {
			LOG.warn("No meeting found for meetingKey={} in year 2023 - nothing to do", meetingKey);
			return;
		}
		LOG.info("Starting ingestion: {} meeting(s) found{}", meetings.size(), singleMeeting ? " (filtered to meetingKey=" + meetingKey + ")" : "");
		int failed = 0;
		for (Meeting meeting : meetings) {
			failed += ingestMeeting(meeting);
		}

		if (failed > 0) {
			LOG.warn("Ingestion finished with {} failed session(s) - rerun to resume", failed);
		} else if (singleMeeting) {
			// The meeting's own lock was written in ingestMeeting; the bucket-root lock stays off
			// because the rest of the year is still missing and must remain loadable.
			LOG.info("Ingestion finished for meetingKey={}", meetingKey);
		} else {
			writeLock(storageKeyBuilder.bucketLockKey());
			LOG.info("Ingestion finished - bucket locked");
		}
	}

	private int ingestMeeting(Meeting meeting) {
		String lockKey = storageKeyBuilder.meetingLockKey(meetingCoords(meeting));
		if (blobStore.exists(ingestionProperties.getBucket(), lockKey)) {
			LOG.info("Meeting meetingKey={} '{}' - skipped, already fully ingested (.lock present)", meeting.meetingKey(), meeting.meetingName());
			return 0;
		}

		List<Session> sessions = apiRetriever.getSessionsByMeeting(meeting.meetingKey());
		LOG.info("Meeting meetingKey={} '{}' - {} session(s)", meeting.meetingKey(), meeting.meetingName(), sessions.size());
		int failed = 0;
		for (Session session : sessions) {
			try {
				ingestSession(meeting, session);
			} catch (Exception e) {
				// Leave the session manifest marked incomplete so the next run resumes it
				// from the checkpoint instead of aborting the whole ingestion.
				LOG.error("Session sessionKey={} '{}' failed - will resume on next run", session.sessionKey(), session.sessionName(), e);
				failed++;
			}
		}

		if (failed == 0) {
			writeLock(lockKey);
			LOG.info("Meeting meetingKey={} '{}' complete - locked", meeting.meetingKey(), meeting.meetingName());
		}
		return failed;
	}

	private void ingestSession(Meeting meeting, Session session) {
		// The manifest doubles as the resume checkpoint: it lists every stream already persisted
		// (chunked streams carry the parts done so far) and carries an ingest.complete flag.
		// We load it, skip whatever it already covers, and append as we go.
		SessionManifest existing = loadExistingManifest(meeting, session);
		if (existing != null && existing.ingest() != null && existing.ingest().complete()) {
			LOG.info("Session sessionKey={} '{}' - skipped, already complete", session.sessionKey(), session.sessionName());
			// Re-affirm the catalogue entry so the index self-heals if it was deleted or lost.
			indexSession(meeting, session, existing.session());
			return;
		}

		// Keyed by StreamType.id(); insertion order preserved for a stable manifest layout.
		Map<String, StreamEntry> streams = new LinkedHashMap<>();
		if (existing != null && existing.streams() != null) {
			existing.streams().forEach(s -> streams.put(s.name(), s));
		}
		TimeRangeTracker timeRange = new TimeRangeTracker();
		if (existing != null && existing.timeRange() != null) {
			timeRange.seed(existing.timeRange().first(), existing.timeRange().last());
		}

		String verb = streams.isEmpty() ? "ingesting" : "resuming (" + streams.size() + " streams done)";
		LOG.info("Session sessionKey={} '{}' ({}) - {}...", session.sessionKey(), session.sessionName(), session.sessionType(), verb);

		Long sk = session.sessionKey();
		ingestSimple(meeting, session, StreamType.DRIVERS, () -> apiRetriever.getDriversBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.WEATHER, () -> apiRetriever.getWeatherBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.STINTS, () -> apiRetriever.getStintsBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.RACE_CONTROL, () -> apiRetriever.getRaceControlMessagesBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.POSITION, () -> apiRetriever.getPositionHistoryBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.INTERVALS, () -> apiRetriever.getIntervalHistoryBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.LAPS, () -> apiRetriever.getLapsBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.PIT, () -> apiRetriever.getPitStopsBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.STARTING_GRID, () -> apiRetriever.getStartingGridBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.SESSION_RESULT, () -> apiRetriever.getSessionResultBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.TEAM_RADIO, () -> apiRetriever.getTeamRadioMessagesBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.OVERTAKES, () -> apiRetriever.getOvertakesBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.CHAMPIONSHIP_DRIVERS, () -> apiRetriever.getChampionshipDriverStandingsBySession(sk), streams, timeRange);
		ingestSimple(meeting, session, StreamType.CHAMPIONSHIP_TEAMS, () -> apiRetriever.getChampionshipTeamStandingsBySession(sk), streams, timeRange);

		ingestChunked(meeting, session, StreamType.CAR_DATA,
				(from, to) -> apiRetriever.getCarDataBySessionWindow(sk, from, to), streams, timeRange);
		ingestChunked(meeting, session, StreamType.LOCATION,
				(from, to) -> apiRetriever.getLocationBySessionWindow(sk, from, to), streams, timeRange);

		writeManifest(meeting, session, streams, timeRange, true);
		indexSession(meeting, session, sessionInfo(meeting, session));

		long totalRecords = streams.values().stream().mapToLong(StreamEntry::records).sum();
		long totalBytes = streams.values().stream().mapToLong(StreamEntry::sizeBytes).sum();
		LOG.info("Session sessionKey={} done: {} streams, {} records, {}", session.sessionKey(), streams.size(), totalRecords, formatSize(totalBytes));
	}

	private void ingestSimple(Meeting meeting, Session session, StreamType type, Supplier<List<?>> fetcher,
	                          Map<String, StreamEntry> streams, TimeRangeTracker timeRange) {
		if (streams.containsKey(type.id())) {
			LOG.info("  {}: skipped, already ingested", type.id());
			return;
		}

		LOG.info("  fetching {}...", type.id());
		List<?> records = fetcher.get();
		String file = storageKeyBuilder.simpleFile(type.id());
		if (records.isEmpty()) {
			// Checkpoint the empty result too (no blob written): otherwise every resume
			// re-fetches all "no data" endpoints, wasting the 30 req/min budget.
			recordStream(meeting, session, simpleEntry(type, 0, 0, file), streams, timeRange);
			LOG.info("  {}: no data", type.id());
			return;
		}
		updateTimeRange(records, type, timeRange);
		byte[] bytes = telemetrySerializer.toJsonlGzip(records);
		blobStore.putObject(ingestionProperties.getBucket(), storageKeyBuilder.resolve(coords(meeting, session), file), new ByteArrayInputStream(bytes), bytes.length);
		recordStream(meeting, session, simpleEntry(type, records.size(), bytes.length, file), streams, timeRange);
		LOG.info("  {}: {} records, {}", type.id(), records.size(), formatSize(bytes.length));
	}

	/**
	 * Splits the session timeline into fixed {@code part-duration-minutes} parts and fetches each
	 * via {@code window-duration-minutes} sub-windows. Part boundaries are derived purely from the
	 * session start, so a part's storage key is deterministic and reproducible across runs - that is
	 * what makes resuming possible: a part already listed in the manifest is skipped wholesale, along
	 * with its API calls.
	 */
	private <T> void ingestChunked(Meeting meeting, Session session, StreamType type,
	                               BiFunction<OffsetDateTime, OffsetDateTime, List<T>> fetcher,
	                               Map<String, StreamEntry> streams, TimeRangeTracker timeRange) {
		StreamEntry existing = streams.get(type.id());
		List<Chunk> chunks = existing != null && existing.chunks() != null ? new ArrayList<>(existing.chunks()) : new ArrayList<>();
		Set<String> doneChunkFiles = new HashSet<>();
		chunks.forEach(c -> doneChunkFiles.add(c.file()));

		var partStart = session.dateStart();
		var partIndex = 0;

		while (partStart.isBefore(session.dateEnd())) {
			var partEnd = partStart.plusMinutes(ingestionProperties.getPartDurationMinutes());
			if (partEnd.isAfter(session.dateEnd())) {
				partEnd = session.dateEnd();
			}

			String file = storageKeyBuilder.partFile(type.id(), partIndex);
			if (doneChunkFiles.contains(file)) {
				LOG.info("  {}/part-{}: skipped, already ingested", type.id(), "%03d".formatted(partIndex));
				partStart = partEnd;
				partIndex++;
				continue;
			}

			var records = new ArrayList<T>();
			var windowStart = partStart;
			while (windowStart.isBefore(partEnd)) {
				var windowEnd = windowStart.plusMinutes(ingestionProperties.getWindowDurationMinutes());
				if (windowEnd.isAfter(partEnd)) {
					windowEnd = partEnd;
				}
				records.addAll(fetcher.apply(windowStart, windowEnd));
				windowStart = windowEnd;
			}

			updateTimeRange(records, type, timeRange);
			byte[] bytes = telemetrySerializer.toJsonlGzip(records);
			blobStore.putObject(ingestionProperties.getBucket(), storageKeyBuilder.resolve(coords(meeting, session), file), new ByteArrayInputStream(bytes), bytes.length);
			chunks.add(new Chunk(file, records.size(), bytes.length, partStart.toString(), partEnd.toString()));
			recordStream(meeting, session, chunkedEntry(type, chunks), streams, timeRange);
			LOG.info("  {}/part-{}: {} records, {}", type.id(), "%03d".formatted(partIndex), records.size(), formatSize(bytes.length));

			partStart = partEnd;
			partIndex++;
		}

		// A degenerate session (dateStart >= dateEnd) yields no parts; still record an empty entry
		// so the stream is represented and resume does not retry it.
		if (!streams.containsKey(type.id())) {
			recordStream(meeting, session, chunkedEntry(type, chunks), streams, timeRange);
		}
	}

	private StreamEntry simpleEntry(StreamType type, long records, long sizeBytes, String file) {
		return new StreamEntry(type.id(), type.name(), type.partitionKey().field(), type.timestampField(),
				type.role().name(), records, sizeBytes, file, null);
	}

	private StreamEntry chunkedEntry(StreamType type, List<Chunk> chunks) {
		long totalRecords = chunks.stream().mapToLong(Chunk::records).sum();
		long totalBytes = chunks.stream().mapToLong(Chunk::sizeBytes).sum();
		return new StreamEntry(type.id(), type.name(), type.partitionKey().field(), type.timestampField(),
				type.role().name(), totalRecords, totalBytes, null, List.copyOf(chunks));
	}

	/**
	 * Upserts a stream entry and immediately re-persists the manifest, so the on-disk checkpoint always
	 * reflects what has actually been written. A crash between a blob write and this call only costs
	 * re-fetching that single stream (or chunk) on the next run.
	 */
	private void recordStream(Meeting meeting, Session session, StreamEntry entry, Map<String, StreamEntry> streams, TimeRangeTracker timeRange) {
		streams.put(entry.name(), entry);
		writeManifest(meeting, session, streams, timeRange, false);
	}

	/** Widens the session-level event-time bounds with the timestamps of a freshly fetched batch. */
	private void updateTimeRange(List<?> records, StreamType type, TimeRangeTracker timeRange) {
		if (type.timestampField() == null) {
			return;
		}
		for (Object record : records) {
			timeRange.accept(readTimestamp(record, type.timestampField()));
		}
	}

	/** Reads a timestamp field generically via a Map view, so it works for any record shape and Jackson version. */
	private Instant readTimestamp(Object record, String field) {
		Map<?, ?> map = objectMapper.convertValue(record, Map.class);
		Object value = map.get(field);
		if (value == null) {
			return null;
		}
		try {
			return OffsetDateTime.parse(value.toString()).toInstant();
		} catch (RuntimeException e) {
			return null;
		}
	}

	private SessionManifest loadExistingManifest(Meeting meeting, Session session) {
		String key = storageKeyBuilder.manifestKey(coords(meeting, session));
		if (!blobStore.exists(ingestionProperties.getBucket(), key)) {
			return null;
		}
		try (InputStream in = blobStore.getObject(ingestionProperties.getBucket(), key)) {
			return objectMapper.readValue(in, SessionManifest.class);
		} catch (Exception e) {
			LOG.warn("Could not read existing manifest for sessionKey={}, starting fresh", session.sessionKey(), e);
			return null;
		}
	}

	private void writeManifest(Meeting meeting, Session session, Map<String, StreamEntry> streams, TimeRangeTracker timeRange, boolean complete) {
		SessionManifest manifest = new SessionManifest(
				SessionManifest.CURRENT_VERSION,
				sessionInfo(meeting, session),
				new IngestInfo(SOURCE, Instant.now().toString(), complete),
				new TimeRange(timeRange.firstString(), timeRange.lastString()),
				List.copyOf(streams.values()));
		byte[] bytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
		String key = storageKeyBuilder.manifestKey(coords(meeting, session));
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
	}

	/** Upserts the session into the bucket-level catalogue, storing the resolved archive path explicitly. */
	private void indexSession(Meeting meeting, Session session, SessionInfo info) {
		String path = storageKeyBuilder.sessionPrefix(coords(meeting, session));
		SessionIndex.Entry entry = new SessionIndex.Entry(
				info.sessionKey(), info.meetingKey(), info.year(),
				info.country(), info.circuit(), info.meetingName(),
				info.sessionName(), info.sessionType(),
				info.dateStart(), info.dateEnd(), path, true);
		sessionIndexWriter.upsert(ingestionProperties.getBucket(), entry);
	}

	private SessionInfo sessionInfo(Meeting meeting, Session session) {
		return new SessionInfo(
				session.sessionKey(),
				meeting.meetingKey(),
				meeting.year(),
				session.countryName(),
				session.circuitShortName(),
				meeting.meetingName(),
				session.sessionName(),
				session.sessionType(),
				session.dateStart() != null ? session.dateStart().toString() : null,
				session.dateEnd() != null ? session.dateEnd().toString() : null);
	}

	private void writeLock(String key) {
		byte[] bytes = Instant.now().toString().getBytes(StandardCharsets.UTF_8);
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
	}

	private String formatSize(long bytes) {
		return "%.1f MB".formatted(bytes / (1024.0 * 1024.0));
	}

	/** Adapts the loader's OpenF1 DTOs into the source-agnostic coordinates {@link StorageKeyBuilder} expects. */
	private static SessionCoordinates coords(Meeting meeting, Session session) {
		return new SessionCoordinates(meetingCoords(meeting), session.sessionKey(), session.sessionName());
	}

	private static MeetingCoordinates meetingCoords(Meeting meeting) {
		return new MeetingCoordinates(meeting.year(), meeting.meetingKey(), meeting.meetingName());
	}

	/** Accumulates the min/max event time seen across time-series streams; null timestamps are ignored. */
	private static final class TimeRangeTracker {
		private Instant first;
		private Instant last;

		void seed(String first, String last) {
			this.first = parse(first);
			this.last = parse(last);
		}

		void accept(Instant t) {
			if (t == null) {
				return;
			}
			if (first == null || t.isBefore(first)) {
				first = t;
			}
			if (last == null || t.isAfter(last)) {
				last = t;
			}
		}

		String firstString() {
			return first != null ? first.toString() : null;
		}

		String lastString() {
			return last != null ? last.toString() : null;
		}

		private static Instant parse(String s) {
			if (s == null) {
				return null;
			}
			try {
				return OffsetDateTime.parse(s).toInstant();
			} catch (RuntimeException e) {
				return null;
			}
		}
	}
}
