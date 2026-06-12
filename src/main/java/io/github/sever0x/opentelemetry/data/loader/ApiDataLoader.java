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
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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
		String lockKey = storageKeyBuilder.meetingLockKey(meeting);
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
		// The manifest doubles as the resume checkpoint: it lists every part/file already
		// persisted and carries a 'complete' flag. We load it, skip whatever it already
		// covers, and append as we go.
		SessionManifest existing = loadExistingManifest(meeting, session);
		if (existing != null && existing.complete()) {
			LOG.info("Session sessionKey={} '{}' - skipped, already complete", session.sessionKey(), session.sessionName());
			return;
		}

		List<SessionManifest.FileEntry> fileEntries = existing != null ? new ArrayList<>(existing.files()) : new ArrayList<>();
		Set<String> doneKeys = new HashSet<>();
		fileEntries.forEach(entry -> doneKeys.add(entry.key()));

		String verb = doneKeys.isEmpty() ? "ingesting" : "resuming (" + doneKeys.size() + " files done)";
		LOG.info("Session sessionKey={} '{}' ({}) - {}...", session.sessionKey(), session.sessionName(), session.sessionType(), verb);

		ingestSimple(meeting, session, "drivers", () -> apiRetriever.getDriversBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "weather", () -> apiRetriever.getWeatherBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "stints", () -> apiRetriever.getStintsBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "race_control", () -> apiRetriever.getRaceControlMessagesBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "position", () -> apiRetriever.getPositionHistoryBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "intervals", () -> apiRetriever.getIntervalHistoryBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "laps", () -> apiRetriever.getLapsBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "pit", () -> apiRetriever.getPitStopsBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "starting_grid", () -> apiRetriever.getStartingGridBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "session_result", () -> apiRetriever.getSessionResultBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "team_radio", () -> apiRetriever.getTeamRadioMessagesBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "overtakes", () -> apiRetriever.getOvertakesBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "championship_drivers", () -> apiRetriever.getChampionshipDriverStandingsBySession(session.sessionKey()), fileEntries, doneKeys);
		ingestSimple(meeting, session, "championship_teams", () -> apiRetriever.getChampionshipTeamStandingsBySession(session.sessionKey()), fileEntries, doneKeys);

		ingestChunked(meeting, session, "car_data",
				(from, to) -> apiRetriever.getCarDataBySessionWindow(session.sessionKey(), from, to),
				fileEntries, doneKeys);
		ingestChunked(meeting, session, "location",
				(from, to) -> apiRetriever.getLocationBySessionWindow(session.sessionKey(), from, to),
				fileEntries, doneKeys);

		writeManifest(meeting, session, fileEntries, true);

		long totalRecords = fileEntries.stream().mapToLong(SessionManifest.FileEntry::recordCount).sum();
		long totalBytes = fileEntries.stream().mapToLong(SessionManifest.FileEntry::sizeBytes).sum();
		LOG.info("Session sessionKey={} done: {} files, {} records, {}", session.sessionKey(), fileEntries.size(), totalRecords, formatSize(totalBytes));
	}

	/**
	 * Splits the session timeline into fixed {@code part-duration-minutes} parts and fetches each
	 * via {@code window-duration-minutes} sub-windows. Part boundaries are derived purely from the
	 * session start, so a part's storage key is deterministic and reproducible across runs - that is
	 * what makes resuming possible: a part already listed in the manifest is skipped wholesale, along
	 * with its API calls.
	 */
	private <T> void ingestChunked(Meeting meeting, Session session, String dir,
	                               BiFunction<OffsetDateTime, OffsetDateTime, List<T>> fetcher,
	                               List<SessionManifest.FileEntry> out, Set<String> doneKeys) {
		var partStart = session.dateStart();
		var partIndex = 0;

		while (partStart.isBefore(session.dateEnd())) {
			var partEnd = partStart.plusMinutes(ingestionProperties.getPartDurationMinutes());
			if (partEnd.isAfter(session.dateEnd())) {
				partEnd = session.dateEnd();
			}

			String key = storageKeyBuilder.partKey(meeting, session, dir, partIndex);
			if (doneKeys.contains(key)) {
				LOG.info("  {}/part-{}: skipped, already ingested", dir, "%03d".formatted(partIndex));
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

			byte[] bytes = telemetrySerializer.toJsonlGzip(records);
			blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
			recordEntry(meeting, session, new SessionManifest.FileEntry(key, records.size(), bytes.length), out, doneKeys);
			LOG.info("  {}/part-{}: {} records, {}", dir, "%03d".formatted(partIndex), records.size(), formatSize(bytes.length));

			partStart = partEnd;
			partIndex++;
		}
	}

	private void ingestSimple(Meeting meeting, Session session, String endpoint, Supplier<List<?>> fetcher, List<SessionManifest.FileEntry> out, Set<String> doneKeys) {
		String key = storageKeyBuilder.simpleKey(meeting, session, endpoint);
		if (doneKeys.contains(key)) {
			LOG.info("  {}: skipped, already ingested", endpoint);
			return;
		}

		LOG.info("  fetching {}...", endpoint);
		List<?> records = fetcher.get();
		if (records.isEmpty()) {
			// Checkpoint the empty result too (no blob written): otherwise every resume
			// re-fetches all "no data" endpoints, wasting the 30 req/min budget.
			recordEntry(meeting, session, new SessionManifest.FileEntry(key, 0, 0), out, doneKeys);
			LOG.info("  {}: no data", endpoint);
			return;
		}
		byte[] bytes = telemetrySerializer.toJsonlGzip(records);
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
		recordEntry(meeting, session, new SessionManifest.FileEntry(key, records.size(), bytes.length), out, doneKeys);
		LOG.info("  {}: {} records, {}", endpoint, records.size(), formatSize(bytes.length));
	}

	/**
	 * Appends an entry and immediately re-persists the manifest, so the on-disk checkpoint always
	 * reflects what has actually been written. A crash between the part write and this call only
	 * costs re-fetching that single part on the next run.
	 */
	private void recordEntry(Meeting meeting, Session session, SessionManifest.FileEntry entry, List<SessionManifest.FileEntry> out, Set<String> doneKeys) {
		out.add(entry);
		doneKeys.add(entry.key());
		writeManifest(meeting, session, out, false);
	}

	private SessionManifest loadExistingManifest(Meeting meeting, Session session) {
		String key = storageKeyBuilder.manifestKey(meeting, session);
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

	private void writeManifest(Meeting meeting, Session session, List<SessionManifest.FileEntry> fileEntries, boolean complete) {
		SessionManifest manifest = new SessionManifest(meeting.year(), meeting.meetingKey(), session.sessionKey(), session.sessionType(), Instant.now().toString(), complete, fileEntries);
		byte[] bytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
		String key = storageKeyBuilder.manifestKey(meeting, session);
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
	}

	private void writeLock(String key) {
		byte[] bytes = Instant.now().toString().getBytes(StandardCharsets.UTF_8);
		blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
	}

	private String formatSize(long bytes) {
		return "%.1f MB".formatted(bytes / (1024.0 * 1024.0));
	}
}