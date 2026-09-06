package io.github.sever0x.opentelemetry.serving.web;

import com.fasterxml.jackson.annotation.JsonValue;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;

/**
 * Why the leaderboard looks the way it does. An empty row list alone means four different things -
 * a session never played, replay down, broadcast over, no such session - and the viewer deserves to
 * be told which. The field is also the shape the WebSocket snapshot of phase 4 will carry
 * (ARCHITECTURE §5.6), so adding it now costs nothing and later would break the frontend.
 */
public enum BroadcastStatus {

	/** The broadcast was just triggered; rows will start arriving. */
	STARTING("starting"),

	/** Replay says this session is on air. */
	LIVE("live"),

	/** The broadcast ran to the end of the timeline - the table is frozen on the last order. */
	FINISHED("finished"),

	/** The broadcast was stopped before the end of the timeline. */
	STOPPED("stopped"),

	/** The broadcast ended on an error; the rows are however far it got. */
	FAILED("failed"),

	/** Replay could not be reached; the rows are whatever the read-model already held. */
	UNAVAILABLE("unavailable");

	private final String value;

	BroadcastStatus(String value) {
		this.value = value;
	}

	/**
	 * The phase reported by replay, said in the terms of a viewer. IDLE has no reading of its own:
	 * the controller answers it by starting the broadcast, and the viewer is told STARTING.
	 */
	static BroadcastStatus of(BroadcastPhase phase) {
		return switch (phase) {
			case IDLE -> BroadcastStatus.STARTING;
			case RUNNING -> BroadcastStatus.LIVE;
			case FINISHED -> BroadcastStatus.FINISHED;
			case CANCELLED -> BroadcastStatus.STOPPED;
			case FAILED -> BroadcastStatus.FAILED;
		};
	}

	@JsonValue
	public String value() {
		return value;
	}
}
