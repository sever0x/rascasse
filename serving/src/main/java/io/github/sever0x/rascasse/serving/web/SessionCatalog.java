package io.github.sever0x.rascasse.serving.web;

import io.github.sever0x.rascasse.data.storage.index.SessionIndex;
import io.github.sever0x.rascasse.data.storage.index.SessionIndexReader;
import io.github.sever0x.rascasse.serving.properties.ServingProperties;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * The session picker's source. Reads the archive index directly: the list of what can be replayed
 * is a property of the archive, not of the read-model, so it stays available on an empty database.
 */
@Component
public class SessionCatalog {

	private final SessionIndexReader sessionIndexReader;
	private final ServingProperties servingProperties;

	public SessionCatalog(SessionIndexReader sessionIndexReader, ServingProperties servingProperties) {
		this.sessionIndexReader = sessionIndexReader;
		this.servingProperties = servingProperties;
	}

	/** Fully-ingested sessions only - a half-ingested one has no manifest to replay from. */
	public List<SessionSummary> listSessions() {
		return sessionIndexReader.listCompleteSessions(servingProperties.getBucket()).stream()
				.map(this::toSummary)
				.toList();
	}

	/**
	 * Whether a broadcast of this key could work at all. Asked before triggering one: an unknown key
	 * is not a harmless no-op on replay's side, where the manifest read throws and leaves the session
	 * in a phase that is never offered a start again.
	 *
	 * <p>Reads the index blob per call, like {@link #listSessions}, so callers ask only where a
	 * broadcast is about to start - not on the poll of a session already on air.
	 */
	public boolean isReplayable(long sessionKey) {
		return sessionIndexReader.findSession(servingProperties.getBucket(), sessionKey)
				.filter(SessionIndex.Entry::complete)
				.isPresent();
	}

	private SessionSummary toSummary(SessionIndex.Entry entry) {
		return new SessionSummary(entry.sessionKey(), entry.year(), entry.country(), entry.circuit(),
				entry.sessionName(), entry.sessionType(), entry.dateStart(), entry.dateEnd(),
				servingProperties.getSessions().getScheduledLaps()
						.of(entry.sessionKey(), entry.circuit(), entry.sessionName()));
	}
}
