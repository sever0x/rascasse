package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.ApiRetriever;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.SessionCoordinates;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.data.storage.serialization.TelemetrySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Optional;

/**
 * Brings an archive written by an older loader up to date: it adds the {@code sessions} stream and the
 * starting grid of races and sprints. A session that already has the records is left alone, so a rerun
 * changes no byte and makes no request for it. An empty answer changes nothing either: the next run asks
 * again.
 */
@Component
public class SessionBackfiller {

	private static final Logger LOG = LoggerFactory.getLogger(SessionBackfiller.class);

	private final ArchiveEditor archiveEditor;
	private final ApiRetriever apiRetriever;
	private final TelemetrySerializer serializer;
	private final IngestionProperties ingestionProperties;

	public SessionBackfiller(ArchiveEditor archiveEditor, ApiRetriever apiRetriever, TelemetrySerializer serializer,
			IngestionProperties ingestionProperties) {
		this.archiveEditor = archiveEditor;
		this.apiRetriever = apiRetriever;
		this.serializer = serializer;
		this.ingestionProperties = ingestionProperties;
	}

	/** Adds the {@code sessions} stream to every complete session without one: one request for each. */
	public void backfillSessions() {
		for (SessionCoordinates session : archiveEditor.completeSessions(ingestionProperties.getBucket())) {
			ArchiveEditor.Edit edit = archiveEditor.open(ingestionProperties.getBucket(), session);
			if (!edit.lists(StreamType.SESSIONS)) {
				store(session, edit, StreamType.SESSIONS, apiRetriever.fetch(StreamType.SESSIONS, session.sessionKey()));
			}
		}
	}

	/**
	 * Gives every complete race and sprint without a grid the grid of the qualifying that set it. The
	 * archive has it under that qualifying; the API is asked only when the qualifying is not archived.
	 */
	public void backfillRaceGrid() {
		List<SessionCoordinates> sessions = archiveEditor.completeSessions(ingestionProperties.getBucket());
		for (SessionCoordinates session : sessions) {
			String source = ingestionProperties.getGridSource().get(session.sessionName());
			if (source == null) {
				continue;
			}
			ArchiveEditor.Edit edit = archiveEditor.open(ingestionProperties.getBucket(), session);
			if (edit.records(StreamType.STARTING_GRID) > 0) {
				continue;
			}
			Optional<ArchiveEditor.Edit> archived = sessions.stream()
					.filter(other -> other.meeting().equals(session.meeting()) && source.equals(other.sessionName()))
					.findFirst()
					.map(other -> archiveEditor.open(ingestionProperties.getBucket(), other))
					.filter(other -> other.records(StreamType.STARTING_GRID) > 0);
			if (archived.isPresent()) {
				edit.put(StreamType.STARTING_GRID, archived.get().records(StreamType.STARTING_GRID),
						archived.get().file(StreamType.STARTING_GRID));
				edit.save();
				LOG.info("Session {}: starting_grid copied from the archived {}", session.sessionKey(), source);
			} else {
				store(session, edit, StreamType.STARTING_GRID, requestGrid(session, source));
			}
		}
	}

	private List<JsonNode> requestGrid(SessionCoordinates session, String source) {
		List<Session> meeting = apiRetriever.getSessionsByMeeting(session.meeting().year(), session.meeting().meetingKey());
		return GridSource.find(meeting, source)
				.map(qualifying -> apiRetriever.fetch(StreamType.STARTING_GRID, qualifying.sessionKey()))
				.orElse(List.of());
	}

	private void store(SessionCoordinates session, ArchiveEditor.Edit edit, StreamType type, List<JsonNode> records) {
		if (records.isEmpty()) {
			LOG.warn("Session {}: no data for {}, left as it was", session.sessionKey(), type.id());
			return;
		}
		edit.put(type, records.size(), serializer.toJsonlGzip(records));
		edit.save();
		LOG.info("Session {}: {} added, {} record(s)", session.sessionKey(), type.id(), records.size());
	}
}
