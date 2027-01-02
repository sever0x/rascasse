package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.ApiRetriever;
import io.github.sever0x.rascasse.data.loader.api.model.Meeting;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.BlobStore;
import io.github.sever0x.rascasse.data.storage.MeetingCoordinates;
import io.github.sever0x.rascasse.data.storage.SessionCoordinates;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.IngestInfo;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.SessionInfo;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.StreamEntry;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.StreamEntry.Chunk;
import io.github.sever0x.rascasse.data.storage.manifest.SessionManifest.TimeRange;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

@Component
public class ApiDataLoader {

	private final Logger LOG = LoggerFactory.getLogger(ApiDataLoader.class);

	private static final String SOURCE = "api.openf1.org/v1";

	/**
	 * The streams kept in one file each, in ingestion order. Each takes one request, except the starting
	 * grid, which {@link #ingestGrid} may copy or leave out. The manifest lists its
	 * entries in this order too, except a stream that only a later run could fetch: that one goes last.
	 * The {@code championship_*_before} streams are absent because no endpoint serves them.
	 */
	private static final List<StreamType> SIMPLE_STREAMS = List.of(
			StreamType.SESSIONS,
			StreamType.DRIVERS,
			StreamType.WEATHER,
			StreamType.STINTS,
			StreamType.RACE_CONTROL,
			StreamType.POSITION,
			StreamType.INTERVALS,
			StreamType.LAPS,
			StreamType.PIT,
			StreamType.STARTING_GRID,
			StreamType.SESSION_RESULT,
			StreamType.TEAM_RADIO,
			StreamType.OVERTAKES,
			StreamType.CHAMPIONSHIP_DRIVERS,
			StreamType.CHAMPIONSHIP_TEAMS);

	/** The heavy streams, fetched window by window after all the others. */
	private static final List<StreamType> CHUNKED_STREAMS = List.of(StreamType.CAR_DATA, StreamType.LOCATION);

	/**
	 * The sessions OpenF1 always publishes a result for. An empty one means "not yet", however long ago
	 * the session ended, so it is not checkpointed and the session stays incomplete.
	 */
	private static final Set<String> SESSIONS_WITH_A_RESULT = Set.of("Race", "Sprint", "Qualifying", "Sprint Qualifying");

	private final ApiRetriever apiRetriever;

	private final BlobStore blobStore;

	private final TelemetrySerializer telemetrySerializer;

	private final StorageKeyBuilder storageKeyBuilder;

	private final ObjectMapper objectMapper;

	private final IngestionProperties ingestionProperties;

	private final SessionIndexWriter sessionIndexWriter;

	private final Clock clock;

	public ApiDataLoader(ApiRetriever apiRetriever, BlobStore blobStore, TelemetrySerializer telemetrySerializer, StorageKeyBuilder storageKeyBuilder, ObjectMapper objectMapper, IngestionProperties ingestionProperties, SessionIndexWriter sessionIndexWriter, Clock clock) {
		this.apiRetriever = apiRetriever;
		this.blobStore = blobStore;
		this.telemetrySerializer = telemetrySerializer;
		this.storageKeyBuilder = storageKeyBuilder;
		this.objectMapper = objectMapper;
		this.ingestionProperties = ingestionProperties;
		this.sessionIndexWriter = sessionIndexWriter;
		this.clock = clock;
	}

	public void load() {
		// Always rebuild the session catalogue from whatever is on disk, on every run - even the
		// short-circuit paths below. This keeps the index in step with the archive (heals a deleted
		// index, picks up meetings skipped via their .lock) regardless of how this run exits.
		try {
			ingest();
		} finally {
			sessionIndexWriter.reindex(ingestionProperties.getBucket());
		}
	}

	private void ingest() {
		int year = ingestionProperties.getYear();
		boolean wholeYear = ingestionProperties.getMeetingKeys().isEmpty();

		// Two lock levels: the year lock means every meeting of the year is ingested (whole-year runs
		// short-circuit on it before any API call), and each meeting carries its own lock
		// (checked in ingestMeeting), so completed meetings are skipped in either mode.
		if (wholeYear && blobStore.exists(ingestionProperties.getBucket(), storageKeyBuilder.yearLockKey(year))) {
			LOG.info("Year {} already fully ingested (.lock present) - nothing to do", year);
			return;
		}

		List<Meeting> meetings = selectMeetings(year, apiRetriever.getMeetings(year));
		if (meetings.isEmpty()) {
			LOG.warn("No meeting to ingest in year {} - nothing to do", year);
			return;
		}
		LOG.info("Starting ingestion of year {}: {} meeting(s)", year, meetings.size());
		int failed = 0;
		for (Meeting meeting : meetings) {
			failed += ingestMeeting(meeting);
		}

		if (failed > 0) {
			LOG.warn("Ingestion finished with {} failed session(s) - rerun to resume", failed);
		} else {
			LOG.info("Ingestion finished for year {}", year);
		}
		// A run over listed meetings has not looked at the rest of the year, so it never closes it.
		if (wholeYear && meetings.stream().allMatch(this::isLocked)) {
			writeLock(storageKeyBuilder.yearLockKey(year));
			LOG.info("Year {} complete - locked", year);
		}
	}

	/**
	 * Keeps the meetings this run is to ingest: the listed ones, or all of them, without the cancelled.
	 *
	 * @throws IllegalStateException if a listed key is not a meeting of the year, so that a typo stops the
	 *                               run and does not pass for a finished one
	 */
	private List<Meeting> selectMeetings(int year, List<Meeting> meetings) {
		List<Long> wanted = ingestionProperties.getMeetingKeys();
		Set<Long> known = meetings.stream().map(Meeting::meetingKey).collect(Collectors.toSet());
		List<Long> unknown = wanted.stream().filter(key -> !known.contains(key)).toList();
		if (!unknown.isEmpty()) {
			throw new IllegalStateException("ingestion.meeting-keys %s: no such meeting in year %d".formatted(unknown, year));
		}

		List<Meeting> selected = new ArrayList<>();
		for (Meeting meeting : meetings) {
			if (!wanted.isEmpty() && !wanted.contains(meeting.meetingKey())) {
				continue;
			}
			if (Boolean.TRUE.equals(meeting.isCancelled())) {
				LOG.info("Meeting meetingKey={} '{}' - skipped: cancelled", meeting.meetingKey(), meeting.meetingName());
				continue;
			}
			selected.add(meeting);
		}
		return selected;
	}

	private boolean isLocked(Meeting meeting) {
		return blobStore.exists(ingestionProperties.getBucket(), storageKeyBuilder.meetingLockKey(meetingCoords(meeting)));
	}

	private int ingestMeeting(Meeting meeting) {
		if (isLocked(meeting)) {
			LOG.info("Meeting meetingKey={} '{}' - skipped, already fully ingested (.lock present)", meeting.meetingKey(), meeting.meetingName());
			return 0;
		}

		List<Session> sessions = apiRetriever.getSessionsByMeeting(ingestionProperties.getYear(), meeting.meetingKey());
		if (sessions.isEmpty()) {
			// "No data" today says nothing about tomorrow, so the meeting must stay open.
			LOG.warn("Meeting meetingKey={} '{}' - no sessions listed, left unlocked", meeting.meetingKey(), meeting.meetingName());
			return 0;
		}
		List<Session> selected = selectSessions(sessions);
		LOG.info("Meeting meetingKey={} '{}' - {} session(s)", meeting.meetingKey(), meeting.meetingName(), selected.size());
		int failed = 0;
		// Not over yet, or still without a result. They have not failed, but the lock would hide them from
		// every later run.
		int pending = 0;
		for (Session session : selected) {
			if (!isSettled(session)) {
				pending++;
				continue;
			}
			try {
				if (!ingestSession(meeting, session, sessions)) {
					pending++;
				}
			} catch (Exception e) {
				// Leave the session manifest marked incomplete so the next run resumes it
				// from the checkpoint instead of aborting the whole ingestion.
				LOG.error("Session sessionKey={} '{}' failed - will resume on next run", session.sessionKey(), session.sessionName(), e);
				failed++;
			}
		}

		if (failed == 0 && pending == 0) {
			writeLock(storageKeyBuilder.meetingLockKey(meetingCoords(meeting)));
			LOG.info("Meeting meetingKey={} '{}' complete - locked", meeting.meetingKey(), meeting.meetingName());
		} else {
			LOG.info("Meeting meetingKey={} '{}' left unlocked: {} session(s) failed, {} not ready to archive",
					meeting.meetingKey(), meeting.meetingName(), failed, pending);
		}
		return failed;
	}

	/**
	 * Keeps the sessions of a meeting that the archive is to hold, in the order they took place. Neither
	 * the order of the API answer nor that of the session keys follows the dates.
	 */
	private List<Session> selectSessions(List<Session> sessions) {
		List<Session> selected = new ArrayList<>();
		for (Session session : sessions) {
			if (Boolean.TRUE.equals(session.isCancelled())) {
				logSkipped(session, "cancelled");
			} else if (session.sessionName() == null || !ingestionProperties.getSessionNames().contains(session.sessionName())) {
				logSkipped(session, "not in session-names");
			} else {
				selected.add(session);
			}
		}
		selected.sort(Comparator.comparing(Session::dateStart, Comparator.nullsLast(Comparator.naturalOrder())));
		return selected;
	}

	/** Tells whether the session ended long enough ago for OpenF1 to have its final data. */
	private boolean isSettled(Session session) {
		if (session.dateEnd() == null) {
			logSkipped(session, "no end time");
			return false;
		}
		Instant settledAt = session.dateEnd().toInstant().plus(ingestionProperties.getSettleTime());
		if (settledAt.isAfter(clock.instant())) {
			logSkipped(session, "not settled until " + settledAt);
			return false;
		}
		return true;
	}

	private void logSkipped(Session session, String reason) {
		LOG.info("Session sessionKey={} '{}' - skipped: {}", session.sessionKey(), session.sessionName(), reason);
	}

	/** Returns whether the session is complete in the archive when the method ends. */
	private boolean ingestSession(Meeting meeting, Session session, List<Session> allOfMeeting) {
		// The manifest doubles as the resume checkpoint: it lists every stream already persisted
		// (chunked streams carry the parts done so far) and carries an ingest.complete flag.
		// We load it, skip whatever it already covers, and append as we go.
		SessionManifest existing = loadExistingManifest(meeting, session);
		if (existing != null && existing.ingest() != null && existing.ingest().complete()) {
			LOG.info("Session sessionKey={} '{}' - skipped, already complete", session.sessionKey(), session.sessionName());
			return true;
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

		for (StreamType type : SIMPLE_STREAMS) {
			if (type == StreamType.STARTING_GRID) {
				ingestGrid(meeting, session, allOfMeeting, streams, timeRange);
			} else {
				ingestSimple(meeting, session, type, session.sessionKey(), streams, timeRange);
			}
		}
		for (StreamType type : CHUNKED_STREAMS) {
			ingestChunked(meeting, session, type, streams, timeRange);
		}

		if (!streams.containsKey(StreamType.SESSION_RESULT.id())) {
			LOG.warn("Session sessionKey={} '{}' has no result yet - left incomplete, the next run asks for it again",
					session.sessionKey(), session.sessionName());
			return false;
		}
		writeManifest(meeting, session, streams, timeRange, true);

		long totalRecords = streams.values().stream().mapToLong(StreamEntry::records).sum();
		long totalBytes = streams.values().stream().mapToLong(StreamEntry::sizeBytes).sum();
		LOG.info("Session sessionKey={} done: {} streams, {} records, {}", session.sessionKey(), streams.size(), totalRecords, formatSize(totalBytes));
		return true;
	}

	/**
	 * Archives the starting grid. A qualifying has its own; a race and a sprint take that of the
	 * qualifying that set it, from the archive if it is there. {@code allOfMeeting} holds the sessions the
	 * run does not ingest too, since the qualifying can be one of them. Any other session has no grid, and
	 * its manifest does not list the stream. The records keep the {@code session_key} of the qualifying.
	 */
	private void ingestGrid(Meeting meeting, Session session, List<Session> allOfMeeting,
	                        Map<String, StreamEntry> streams, TimeRangeTracker timeRange) {
		StreamType type = StreamType.STARTING_GRID;
		String source = ingestionProperties.getGridSource().get(session.sessionName());
		if (source == null) {
			if (ingestionProperties.getGridSource().containsValue(session.sessionName())) {
				ingestSimple(meeting, session, type, session.sessionKey(), streams, timeRange);
			}
			return;
		}
		if (streams.containsKey(type.id())) {
			LOG.info("  {}: skipped, already ingested", type.id());
			return;
		}

		Optional<Session> qualifying = GridSource.find(allOfMeeting, source);
		String file = storageKeyBuilder.simpleFile(type.id());
		if (qualifying.isEmpty()) {
			LOG.warn("Session sessionKey={} '{}' has no {} in its meeting - archived without a starting grid",
					session.sessionKey(), session.sessionName(), source);
			recordStream(meeting, session, simpleEntry(type, 0, 0, file), streams, timeRange);
			return;
		}
		SessionManifest sourceManifest = loadExistingManifest(meeting, qualifying.get());
		StreamEntry archived = sourceManifest == null || sourceManifest.streams() == null ? null : sourceManifest.streams().stream()
				.filter(entry -> type.id().equals(entry.name()) && entry.records() > 0)
				.findFirst().orElse(null);
		if (archived == null) {
			ingestSimple(meeting, session, type, qualifying.get().sessionKey(), streams, timeRange);
			if (streams.get(type.id()).records() == 0) {
				LOG.warn("Session sessionKey={} '{}' archived without a starting grid: none for session {}. A run with "
						+ "loader.backfill.race-grid=true asks again", session.sessionKey(), session.sessionName(), qualifying.get().sessionKey());
			}
			return;
		}
		byte[] bytes = read(storageKeyBuilder.resolve(coords(meeting, qualifying.get()), archived.file()));
		blobStore.putObject(ingestionProperties.getBucket(), storageKeyBuilder.resolve(coords(meeting, session), file), new ByteArrayInputStream(bytes), bytes.length);
		recordStream(meeting, session, simpleEntry(type, archived.records(), bytes.length, file), streams, timeRange);
		LOG.info("  {}: {} records, copied from session {}", type.id(), archived.records(), qualifying.get().sessionKey());
	}

	/** {@code sourceKey} is the session the API is asked for: the session itself, except for a race grid. */
	private void ingestSimple(Meeting meeting, Session session, StreamType type, long sourceKey,
	                          Map<String, StreamEntry> streams, TimeRangeTracker timeRange) {
		if (streams.containsKey(type.id())) {
			LOG.info("  {}: skipped, already ingested", type.id());
			return;
		}

		LOG.info("  fetching {}...", type.id());
		List<JsonNode> records = sortByEventTime(apiRetriever.fetch(type, sourceKey), type);
		String file = storageKeyBuilder.simpleFile(type.id());
		if (records.isEmpty() && isStillToCome(session, type, streams)) {
			LOG.info("  {}: no data yet, the next run asks again", type.id());
			return;
		}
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
	 * Tells whether an empty answer means "not yet" and not "never". It does for the result of a session
	 * that always gets one, and for the standings after a race or a sprint while that result is missing.
	 */
	private static boolean isStillToCome(Session session, StreamType type, Map<String, StreamEntry> streams) {
		return switch (type) {
			case SESSION_RESULT -> SESSIONS_WITH_A_RESULT.contains(session.sessionName());
			case CHAMPIONSHIP_DRIVERS, CHAMPIONSHIP_TEAMS -> !streams.containsKey(StreamType.SESSION_RESULT.id())
					&& ("Race".equals(session.sessionName()) || "Sprint".equals(session.sessionName()));
			default -> false;
		};
	}

	/**
	 * Splits the session timeline into fixed {@code part-duration-minutes} parts and fetches each
	 * via {@code window-duration-minutes} sub-windows. Part boundaries are derived purely from the
	 * session start, so a part's storage key is deterministic and reproducible across runs - that is
	 * what makes resuming possible: a part already listed in the manifest is skipped wholesale, along
	 * with its API calls.
	 */
	private void ingestChunked(Meeting meeting, Session session, StreamType type,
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

			var fetched = new ArrayList<JsonNode>();
			var windowStart = partStart;
			while (windowStart.isBefore(partEnd)) {
				var windowEnd = windowStart.plusMinutes(ingestionProperties.getWindowDurationMinutes());
				if (windowEnd.isAfter(partEnd)) {
					windowEnd = partEnd;
				}
				fetched.addAll(apiRetriever.fetchWindow(type, session.sessionKey(), windowStart, windowEnd));
				windowStart = windowEnd;
			}

			// Parts cover windows that do not overlap, so sorting inside each part sorts the stream.
			List<JsonNode> records = sortByEventTime(fetched, type);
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

	/**
	 * Puts the records of a stream in event-time order, which is what replay's merge relies on. The API
	 * does not guarantee it: in 2026 {@code race_control} sends a record stamped to the second after a
	 * later one of the same second.
	 *
	 * <p>The sort is stable. Records without a time go first, because replay places them at the session
	 * start. A stream without a timestamp field keeps the order of the API.
	 */
	private static List<JsonNode> sortByEventTime(List<JsonNode> records, StreamType type) {
		String field = type.timestampField();
		if (field == null) {
			return records;
		}
		// The time is parsed once per record, not once per comparison: a car_data part holds ~45 000.
		return records.stream()
				.map(record -> new TimedRecord(readTimestamp(record, field), record))
				.sorted(Comparator.comparing(TimedRecord::time, Comparator.nullsFirst(Comparator.naturalOrder())))
				.map(TimedRecord::record)
				.toList();
	}

	/** Widens the session-level event-time bounds with the timestamps of a freshly fetched batch. */
	private void updateTimeRange(List<JsonNode> records, StreamType type, TimeRangeTracker timeRange) {
		if (type.timestampField() == null) {
			return;
		}
		for (JsonNode record : records) {
			timeRange.accept(readTimestamp(record, type.timestampField()));
		}
	}

	/** Returns {@code null} when the record carries no time, or one that cannot be parsed. */
	private static Instant readTimestamp(JsonNode record, String field) {
		JsonNode value = record.get(field);
		if (value == null || value.isNull()) {
			return null;
		}
		try {
			return OffsetDateTime.parse(value.asString()).toInstant();
		} catch (RuntimeException e) {
			return null;
		}
	}

	private byte[] read(String key) {
		try (InputStream in = blobStore.getObject(ingestionProperties.getBucket(), key)) {
			return in.readAllBytes();
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to read " + key, e);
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
				new IngestInfo(SOURCE, clock.instant().toString(), complete),
				new TimeRange(timeRange.firstString(), timeRange.lastString()),
				List.copyOf(streams.values()));
		byte[] bytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
		String key = storageKeyBuilder.manifestKey(coords(meeting, session));
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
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
		byte[] bytes = clock.instant().toString().getBytes(StandardCharsets.UTF_8);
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

	private record TimedRecord(Instant time, JsonNode record) {}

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
