package io.github.sever0x.opentelemetry.loader;

import io.github.sever0x.opentelemetry.loader.api.ApiRetriever;
import io.github.sever0x.opentelemetry.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.loader.api.model.Session;
import io.github.sever0x.opentelemetry.storage.BlobStore;
import io.github.sever0x.opentelemetry.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.storage.manifest.SessionManifest;
import io.github.sever0x.opentelemetry.storage.properties.IngestionProperties;
import io.github.sever0x.opentelemetry.storage.serialization.TelemetrySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;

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
		for (Meeting meeting : apiRetriever.getMeetings()) {
			ingestMeeting(meeting);
		}
	}

	private void ingestMeeting(Meeting meeting) {
		for (Session session : apiRetriever.getSessionsByMeeting(meeting.meetingKey())) {
			ingestSession(meeting, session);
		}
	}

	private void ingestSession(Meeting meeting, Session session) {
		var fileEntries = new ArrayList<SessionManifest.FileEntry>();
		ingestSimple(meeting, session, "drivers", apiRetriever.getDriversBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "weather", apiRetriever.getWeatherBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "stints", apiRetriever.getStintsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "race_control", apiRetriever.getRaceControlMessagesBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "position", apiRetriever.getPositionHistoryBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "intervals", apiRetriever.getIntervalHistoryBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "laps", apiRetriever.getLapsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "pit", apiRetriever.getPitStopsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "starting_grid", apiRetriever.getStartingGridBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "session_result", apiRetriever.getSessionResultBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "team_radio", apiRetriever.getTeamRadioMessagesBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "overtakes", apiRetriever.getOvertakesBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "championship_drivers", apiRetriever.getChampionshipDriverStandingsBySession(session.sessionKey()), fileEntries);
		ingestSimple(meeting, session, "championship_teams", apiRetriever.getChampionshipTeamStandingsBySession(session.sessionKey()), fileEntries);


	}

	private void ingestChunked(Meeting meeting, Session session, String dir, List<SessionManifest.FileEntry> out) {
		var windowStart = session.dateStart();
		var windowEnd = windowStart.plusMinutes(ingestionProperties.getWindowDurationMinutes());

		while (windowStart.isBefore(session.dateEnd())) {
			// todo
		}
	}

	private void ingestSimple(Meeting meeting, Session session, String endpoint, List<?> records, List<SessionManifest.FileEntry> out) {
		if (records.isEmpty()) {
			return;
		}
		try {
			byte[] bytes = telemetrySerializer.toJsonlGzip(records);
			String key = storageKeyBuilder.simpleKey(meeting, session, endpoint);
			blobStore.putObject(ingestionProperties.getBucket(), key, new ByteArrayInputStream(bytes), bytes.length);
			out.add(new SessionManifest.FileEntry(key, records.size(), bytes.length));
		} catch (Exception e) {
			LOG.error("Failed to ingest endpoint={}", endpoint, e);
		}
	}
}
