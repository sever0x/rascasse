package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.SessionResults;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.List;

public final class ResultsFacts {

	private ResultsFacts() {
	}

	public static SessionResults empty(long sessionKey, Instant runId, Instant eventTime) {
		return new SessionResults(sessionKey, runId, 0L, eventTime, List.of(), List.of(), List.of(), List.of());
	}

	public static SessionResults apply(SessionResults results, StreamType type, JsonNode payload) {
		return results;
	}
}
