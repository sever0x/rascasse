package io.github.sever0x.opentelemetry.processor.state;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * One driver's accumulated state inside one run of a session, held in the {@code driver-state} store.
 * {@link #initial(Instant)} is what a newer {@code runId} resets the key to, so a restarted broadcast
 * starts every field over instead of carrying the previous run's position or roster.
 *
 * <p>{@code positionAnchor} is the first position seen this run (D29's anchor) and {@code positionAt}
 * is the event time of the last applied {@code position} record; neither travels in {@link EnrichedRow}.
 */
public record DriverState(
		Instant runId,
		long version,
		@Nullable Instant eventTime,
		@Nullable String code,
		@Nullable String fullName,
		@Nullable String teamName,
		@Nullable String teamColour,
		@Nullable Integer position,
		@Nullable Integer positionAnchor,
		@Nullable Instant positionAt
) {

	public static DriverState initial(Instant runId) {
		return new DriverState(runId, 0L, null, null, null, null, null, null, null, null);
	}

	/**
	 * Converts to the row shape the topic, REST and SSE contracts carry. Called only once a record has
	 * been applied ({@code version > 0}), so {@code eventTime} is never {@code null} here even though
	 * the field allows it before the first application.
	 */
	public EnrichedRow toRow(DriverKey key) {
		Integer positionDelta = position == null || positionAnchor == null ? null : positionAnchor - position;
		return new EnrichedRow(key.sessionKey(), key.driverNumber(), runId, version, eventTime,
				code, fullName, teamName, teamColour, position, positionDelta,
				null, null, null, null, null);
	}
}
