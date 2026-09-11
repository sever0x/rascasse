package io.github.sever0x.opentelemetry.event;

import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.Objects;

/**
 * One row of the leaderboard: one driver's roster, position and derived fields for one session, as
 * the processor last wrote them.
 *
 * <p>{@code eventTime} is the moment of the record that produced this row, not a position on one
 * ordered timeline: the roster is stamped with the session start, so a row can carry an
 * {@code eventTime} older than one already sent for the same driver.
 *
 * <p>{@code runId} and {@code eventTime} are never {@code null}: the compact constructor rejects
 * them, so a row read without one fails to deserialize rather than reaching the read-model.
 */
public record EnrichedRow(
		long sessionKey,
		int driverNumber,
		Instant runId,
		long version,
		Instant eventTime,
		@Nullable String code,
		@Nullable String fullName,
		@Nullable String teamName,
		@Nullable String teamColour,
		@Nullable Integer position,
		@Nullable Integer positionDelta,
		@Nullable String gapToLeader,
		@Nullable Integer lapNumber,
		@Nullable String lastLap,
		@Nullable String tyre,
		@Nullable Integer tyreAge
) {

	public EnrichedRow {
		Objects.requireNonNull(runId, "runId");
		Objects.requireNonNull(eventTime, "eventTime");
	}
}
