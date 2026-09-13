package io.github.sever0x.opentelemetry.serving.web;

import com.fasterxml.jackson.annotation.JsonValue;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastState;

import java.util.Optional;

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

	/**
	 * The status carried in a stream frame - a tick's own reading of replay's phase.
	 *
	 * <p>Unlike {@link #of}, IDLE is a real answer here rather than a case to reject: a tick never
	 * triggers a broadcast, so a session nobody has started reads as STOPPED, the same as one that
	 * ran and was stopped by hand.
	 */
	static BroadcastStatus forStream(Optional<BroadcastState> state) {
		if (state.isEmpty()) {
			return UNAVAILABLE;
		}
		BroadcastPhase phase = state.get().phase();
		return phase == BroadcastPhase.IDLE ? STOPPED : of(phase);
	}

	@JsonValue
	public String value() {
		return value;
	}
}
