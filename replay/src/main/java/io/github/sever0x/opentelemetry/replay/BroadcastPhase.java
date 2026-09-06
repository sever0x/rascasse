package io.github.sever0x.opentelemetry.replay;

import com.fasterxml.jackson.annotation.JsonValue;

/**
 * What a session's broadcast is doing. Replaces the boolean {@code running}, which could not tell a
 * session that was never on air from one whose broadcast ended, and said nothing about how it ended.
 *
 * <p>Serving reads this over REST to decide whether opening a session should start it (ADR-0011),
 * so the distinction between {@link #IDLE} and the three terminal phases is load-bearing, not
 * cosmetic: only IDLE means "nobody has broadcast this yet".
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
