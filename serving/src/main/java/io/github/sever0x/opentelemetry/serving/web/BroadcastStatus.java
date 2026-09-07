package io.github.sever0x.opentelemetry.serving.web;

import com.fasterxml.jackson.annotation.JsonValue;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;

/**
 * Why the leaderboard looks the way it does. An empty row list on its own means four different
 * things - a session never played, replay down, the broadcast over, no such session - and this is
 * what tells the viewer which.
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
	 * The phase reported by replay, said in the terms of a viewer.
	 *
	 * <p>IDLE is refused rather than mapped. It is the one phase that makes the controller act, and
	 * what the viewer is then told - STARTING or UNAVAILABLE - depends on whether the trigger reached
	 * replay, which this method cannot know.
	 *
	 * <p>RELEASED reads as STOPPED. The viewer's question is whether the table still fills, and a run
	 * whose lock an operator took away fills it no further; why the broadcast ended is the operator's
	 * business, not the dashboard's.
	 */
	static BroadcastStatus of(BroadcastPhase phase) {
		return switch (phase) {
			case IDLE -> throw new IllegalArgumentException("IDLE is answered by triggering the broadcast, not by a status");
			case RUNNING -> BroadcastStatus.LIVE;
			case FINISHED -> BroadcastStatus.FINISHED;
			case CANCELLED, RELEASED -> BroadcastStatus.STOPPED;
			case FAILED -> BroadcastStatus.FAILED;
		};
	}

	@JsonValue
	public String value() {
		return value;
	}
}
