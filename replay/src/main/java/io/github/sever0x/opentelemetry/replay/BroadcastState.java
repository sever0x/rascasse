package io.github.sever0x.opentelemetry.replay;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * The body of {@code GET /replay/{sessionKey}} and the answer {@code Orchestrator} gives about one
 * session.
 *
 * <p>{@code runId} is the id minted when the broadcast started - the same mark every
 * {@code RawEvent} of the run carries, so a reader can line its read-model up against the run that
 * filled it. It is also the moment the broadcast began, which is why there is no separate start
 * field.
 *
 * <p>{@code playhead} is the latest event time among the timeline records the run handed to its sink,
 * and {@code null} until the first one. It moves only after a send went through, so a record the stop
 * refused never shows as played. It stands still between two records and never moves back. {@code speed} and
 * {@code telemetry} are the settings the run started with; a change of configuration does not reach a
 * run already on air. With no run at all ({@link #idle()}) they are {@code 0} and {@code false}.
 *
 * <p>{@code running} rides along because it is what the older status endpoints already read, and one
 * derived boolean is cheaper than a second round-trip for callers that need nothing else.
 */
public record BroadcastState(
		BroadcastPhase phase,
		@Nullable Instant runId,
		@Nullable Instant finishedAt,
		@Nullable Instant playhead,
		int speed,
		boolean telemetry
) {

	public static BroadcastState idle() {
		return new BroadcastState(BroadcastPhase.IDLE, null, null, null, 0, false);
	}

	// Annotated because it is not a record component: Jackson exposes the components of a record and
	// nothing else, so without this the field would quietly leave the body.
	@JsonProperty("running")
	public boolean running() {
		return phase == BroadcastPhase.RUNNING;
	}
}
