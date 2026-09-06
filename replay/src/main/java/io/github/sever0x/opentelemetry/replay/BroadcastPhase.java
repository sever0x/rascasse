package io.github.sever0x.opentelemetry.replay;

import com.fasterxml.jackson.annotation.JsonValue;

/**
 * What a session's broadcast is doing.
 *
 * <p>{@link #IDLE} against the three terminal phases is the distinction that carries weight: only
 * IDLE means nobody has broadcast this session, and a reader decides on that whether opening one
 * should start it. A boolean could not draw it, nor say how a broadcast ended.
 */
public enum BroadcastPhase {

	/** No broadcast of this session in this process. The only phase that is never stored. */
	IDLE("idle"),

	/** On air. Set when the broadcast is submitted, cleared by the broadcast thread itself. */
	RUNNING("running"),

	/** The timeline ran out. */
	FINISHED("finished"),

	/** Stopped on request before the timeline ran out. */
	CANCELLED("cancelled"),

	/** Ended on an error; whatever had been produced up to that point stands. */
	FAILED("failed");

	private final String value;

	BroadcastPhase(String value) {
		this.value = value;
	}

	@JsonValue
	public String value() {
		return value;
	}
}
