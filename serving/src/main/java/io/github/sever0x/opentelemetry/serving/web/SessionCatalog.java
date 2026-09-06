package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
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
				.map(SessionCatalog::toSummary)
				.toList();
	}

	private static SessionSummary toSummary(SessionIndex.Entry entry) {
		return new SessionSummary(entry.sessionKey(), entry.year(), entry.country(), entry.circuit(),
				entry.sessionName(), entry.dateStart());
	}
}
