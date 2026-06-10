package io.github.sever0x.opentelemetry.data.loader;

import io.github.sever0x.opentelemetry.data.loader.api.ApiRetriever;
import io.github.sever0x.opentelemetry.data.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.data.loader.api.model.Session;
import io.github.sever0x.opentelemetry.data.storage.BlobStore;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.data.storage.properties.IngestionProperties;
import io.github.sever0x.opentelemetry.data.storage.serialization.TelemetrySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Supplier;

@Component
public class ApiDataLoader {

	private final Logger LOG = LoggerFactory.getLogger(ApiDataLoader.class);

	private final ApiRetriever apiRetriever;

	private final BlobStore blobStore;

	private final TelemetrySerializer telemetrySerializer;

	private final StorageKeyBuilder storageKeyBuilder;

	private final ObjectMapper objectMapper;

	private final IngestionProperties ingestionProperties;

	public ApiDataLoader(ApiRetriever apiRetriever, BlobStore blobStore, TelemetrySerializer telemetrySerializer, StorageKeyBuilder storageKeyBuilder, ObjectMapper objectMapper, IngestionProperties ingestionProperties) {
		this.apiRetriever = apiRetriever;
		this.blobStore = blobStore;
		this.telemetrySerializer = telemetrySerializer;
		this.storageKeyBuilder = storageKeyBuilder;
		this.objectMapper = objectMapper;
		this.ingestionProperties = ingestionProperties;
	}

	public void load() {
		List<Meeting> meetings = apiRetriever.getMeetings();
		LOG.info("Starting ingestion: {} meetings found", meetings.size());
		for (Meeting meeting : meetings) {
			ingestMeeting(meeting);
		}
		LOG.info("Ingestion finished");
	}

	private void ingestMeeting(Meeting meeting) {
		List<Session> sessions = apiRetriever.getSessionsByMeeting(meeting.meetingKey());
		LOG.info("Meeting meetingKey={} '{}' - {} session(s)", meeting.meetingKey(), meeting.meetingName(), sessions.size());
		for (Session session : sessions) {
			ingestSession(meeting, session);
		}
	}

	private void ingestSession(Meeting meeting, Session session) {
		if (blobStore.exists(ingestionProperties.getBucket(), storageKeyBuilder.lockKey(meeting, session))) {
			LOG.info("Session sessionKey={} '{}' - skipped, already ingested (.lock present)", session.sessionKey(), session.sessionName());
			return;
		}

		LOG.info("Session sessionKey={} '{}' ({}) - ingesting...", session.sessionKey(), session.sessionName(), session.sessionType());
		var fileEntries = new ArrayList<SessionManifest.FileEntry>();
		ingestSimple(meeting, session, "drivers", () -> apiRetriever.getDriversBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "weather", () -> apiRetriever.getWeatherBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "stints", () -> apiRetriever.getStintsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "race_control", () -> apiRetriever.getRaceControlMessagesBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "position", () -> apiRetriever.getPositionHistoryBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "intervals", () -> apiRetriever.getIntervalHistoryBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "laps", () -> apiRetriever.getLapsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "pit", () -> apiRetriever.getPitStopsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "starting_grid", () -> apiRetriever.getStartingGridBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "session_result", () -> apiRetriever.getSessionResultBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "team_radio", () -> apiRetriever.getTeamRadioMessagesBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "overtakes", () -> apiRetriever.getOvertakesBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "championship_drivers", () -> apiRetriever.getChampionshipDriverStandingsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "championship_teams", () -> apiRetriever.getChampionshipTeamStandingsBySession(session.sessionKey()), fileEntries);

		ingestChunked(meeting, session, "car_data",
				(from, to) -> apiRetriever.getCarDataBySessionWindow(session.sessionKey(), from, to),
				fileEntries);
		ingestChunked(meeting, session, "location",
				(from, to) -> apiRetriever.getLocationBySessionWindow(session.sessionKey(), from, to),
				fileEntries);

		writeManifest(meeting, session, fileEntries);
		writeLockFile(meeting, session);

		long totalRecords = fileEntries.stream().mapToLong(SessionManifest.FileEntry::recordCount).sum();
		long totalBytes = fileEntries.stream().mapToLong(SessionManifest.FileEntry::sizeBytes).sum();
		LOG.info("Session sessionKey={} done: {} files, {} records, {}", session.sessionKey(), fileEntries.size(), totalRecords, formatSize(totalBytes));
	}

	private String formatSize(long bytes) {
		return "%.1f MB".formatted(bytes / (1024.0 * 1024.0));
	}

	private <T> void ingestChunked(Meeting meeting, Session session, String dir,
	                                BiFunction<OffsetDateTime, OffsetDateTime, List<T>> fetcher,
	                                List<SessionManifest.FileEntry> out) {
		var windowStart = session.dateStart();
		var accumulator = new ArrayList<T>();
		var partIndex = 0;

		while (windowStart.isBefore(session.dateEnd())) {
			var windowEnd = windowStart.plusMinutes(ingestionProperties.getWindowDurationMinutes());
			if (windowEnd.isAfter(session.dateEnd())) {
				windowEnd = session.dateEnd();
			}

			LOG.info("  {}: fetching window [{} -> {})...", dir, windowStart, windowEnd);
			List<T> records = fetcher.apply(windowStart, windowEnd);
			accumulator.addAll(records);
			LOG.info("  {}: window returned {} records (accumulated {})", dir, records.size(), accumulator.size());

			byte[] bytes = telemetrySerializer.toJsonlGzip(accumulator);
			if (bytes.length >= ingestionProperties.getPartSizeBytes()) {
				writePart(meeting, session, dir, partIndex, accumulator, bytes, out);
				accumulator.clear();
				partIndex++;
			}

			windowStart = windowEnd;
		}

		if (!accumulator.isEmpty()) {
			byte[] bytes = telemetrySerializer.toJsonlGzip(accumulator);
			writePart(meeting, session, dir, partIndex, accumulator, bytes, out);
		}
	}

	private void writePart(Meeting meeting, Session session, String dir, int partIndex, List<?> records, byte[] bytes, List<SessionManifest.FileEntry> out) {
		try {
			String key = storageKeyBuilder.partKey(meeting, session, dir, partIndex);
			blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
			out.add(new SessionManifest.FileEntry(key, records.size(), bytes.length));
			LOG.info("  {}/part-{}: {} records, {}", dir, "%03d".formatted(partIndex), records.size(), formatSize(bytes.length));
		} catch (Exception e) {
			LOG.error("Failed to ingest chunked dir={} part={}", dir, partIndex, e);
		}
	}

	private void ingestSimple(Meeting meeting, Session session, String endpoint, Supplier<List<?>> fetcher, List<SessionManifest.FileEntry> out) {
		LOG.info("  fetching {}...", endpoint);
		List<?> records = fetcher.get();
		if (records.isEmpty()) {
			LOG.info("  {}: no data", endpoint);
			return;
		}
		try {
			byte[] bytes = telemetrySerializer.toJsonlGzip(records);
			String key = storageKeyBuilder.simpleKey(meeting, session, endpoint);
			blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
			out.add(new SessionManifest.FileEntry(key, records.size(), bytes.length));
			LOG.info("  {}: {} records, {}", endpoint, records.size(), formatSize(bytes.length));
		} catch (Exception e) {
			LOG.error("Failed to ingest endpoint={}", endpoint, e);
		}
	}

	private void writeManifest(Meeting meeting, Session session, List<SessionManifest.FileEntry> fileEntries) {
		SessionManifest manifest = new SessionManifest(meeting.year(), meeting.meetingKey(), session.sessionKey(), session.sessionType(), Instant.now().toString(), fileEntries);
		byte[] bytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
		String key = storageKeyBuilder.manifestKey(meeting, session);
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
	}

	private void writeLockFile(Meeting meeting, Session session) {
		byte[] bytes = Instant.now().toString().getBytes(StandardCharsets.UTF_8);
		String key = storageKeyBuilder.lockKey(meeting, session);
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
	}
}