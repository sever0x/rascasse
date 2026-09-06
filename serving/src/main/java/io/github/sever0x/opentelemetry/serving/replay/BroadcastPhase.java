package io.github.sever0x.opentelemetry.serving.replay;

import com.fasterxml.jackson.annotation.JsonCreator;

/**
 * What replay says the broadcast of a session is doing - the read side of replay's own enum, mapped
 * over REST.
 *
 * <p>{@link #IDLE} against the three terminal phases is the distinction that carries weight: only
 * IDLE means nobody has broadcast this session, and only IDLE makes opening it start one.
 */
public enum BroadcastPhase {

	IDLE,
	RUNNING,
	FINISHED,
	CANCELLED,
	FAILED;

	/**
	 * Replay sends the phase lowercase. An unknown one throws rather than falling back: the caller
	 * already degrades an unreachable replay to a status of its own, and guessing IDLE here would
	 * start a broadcast on the strength of a word this build does not understand.
	 */
	@JsonCreator
	static BroadcastPhase from(String value) {
		for (BroadcastPhase phase : values()) {
			if (phase.name().equalsIgnoreCase(value)) {
				return phase;
			}
		}
		throw new IllegalArgumentException("Unknown broadcast phase: " + value);
	}
}
