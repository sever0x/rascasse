package io.github.sever0x.opentelemetry.serving.web;

import com.fasterxml.jackson.annotation.JsonValue;

/**
 * Why the leaderboard looks the way it does. An empty row list alone means four different things -
 * cold session, replay down, broadcast over, no such session - and the viewer deserves to be told
 * which. The field is also the shape the WebSocket snapshot of phase 4 will carry (ARCHITECTURE
 * §5.6), so adding it now costs nothing and later would break the frontend.
 */
public enum BroadcastStatus {

	/** The broadcast was just triggered; rows will start arriving. */
	STARTING("starting"),

	/** Replay says this session is on air. */
	LIVE("live"),

	/** Rows are there, but the broadcast has ended - the table is frozen on the last order. */
	FINISHED("finished"),

	/** Replay could not be reached; the rows are whatever the read-model already held. */
	UNAVAILABLE("unavailable");

	private final String value;

	BroadcastStatus(String value) {
		this.value = value;
	}

	@JsonValue
	public String value() {
		return value;
	}
}
