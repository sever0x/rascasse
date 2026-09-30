package io.github.sever0x.opentelemetry.event;

import jakarta.annotation.Nullable;

/**
 * One line of the classification.
 *
 * <p>In a race {@code gap} is {@code +x.xxx}, or the {@code +N LAP(S)} text of OpenF1 as is, and
 * {@code q1..q3} are {@code null}. In qualifying OpenF1 gives the time and the gap as
 * {@code [Q1, Q2, Q3]} arrays: the parts go to {@code q1..q3}, and {@code points} is {@code null}.
 * {@code position} is {@code null} for a driver OpenF1 does not place.
 */
public record ResultRow(
		@Nullable Integer position,
		int driverNumber,
		@Nullable Integer laps,
		@Nullable String time,
		@Nullable String gap,
		@Nullable Double points,
		@Nullable String q1,
		@Nullable String q2,
		@Nullable String q3,
		ResultStatus status
) {
}
