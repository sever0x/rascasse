package io.github.sever0x.opentelemetry.event;

import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;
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
 *
 * <p>The fields from {@code sector1} to {@code stSpeed} describe the lap before {@code lapNumber},
 * like {@code lastLap}. A {@code segments} list holds the OpenF1 mini-sector codes of one sector; a
 * code OpenF1 left {@code null} becomes {@code 0}, the code for no data.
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
		@Nullable Integer tyreAge,
		@Nullable String interval,
		@Nullable String sector1,
		@Nullable String sector2,
		@Nullable String sector3,
		@Nullable List<Integer> segments1,
		@Nullable List<Integer> segments2,
		@Nullable List<Integer> segments3,
		@Nullable Integer i1Speed,
		@Nullable Integer i2Speed,
		@Nullable Integer stSpeed,
		@Nullable Integer pitStops,
		@Nullable Boolean pitOutLap
) {

	public EnrichedRow {
		Objects.requireNonNull(runId, "runId");
		Objects.requireNonNull(eventTime, "eventTime");
		segments1 = segments1 == null ? null : zeroForNull(segments1);
		segments2 = segments2 == null ? null : zeroForNull(segments2);
		segments3 = segments3 == null ? null : zeroForNull(segments3);
	}

	/** A row without the interval, the lap detail and the pit fields: all of them stay {@code null}. */
	public EnrichedRow(long sessionKey, int driverNumber, Instant runId, long version, Instant eventTime,
			@Nullable String code, @Nullable String fullName, @Nullable String teamName,
			@Nullable String teamColour, @Nullable Integer position, @Nullable Integer positionDelta,
			@Nullable String gapToLeader, @Nullable Integer lapNumber, @Nullable String lastLap,
			@Nullable String tyre, @Nullable Integer tyreAge) {
		this(sessionKey, driverNumber, runId, version, eventTime, code, fullName, teamName, teamColour,
				position, positionDelta, gapToLeader, lapNumber, lastLap, tyre, tyreAge,
				null, null, null, null, null, null, null, null, null, null, null, null);
	}

	private static List<Integer> zeroForNull(List<Integer> segments) {
		return segments.stream().map(code -> Objects.requireNonNullElse(code, 0)).toList();
	}
}
