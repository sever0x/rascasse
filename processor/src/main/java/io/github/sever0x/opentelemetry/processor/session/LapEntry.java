package io.github.sever0x.opentelemetry.processor.session;

import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * One lap of one driver as the session history keeps it. Times are whole milliseconds, {@code null}
 * where OpenF1 gives none. {@code part} is the qualifying part whose windows hold {@code dateStart}
 * ({@code 0} for the whole of a session that is not qualifying, {@code null} for a lap that started
 * outside every window); it is set when the lap opens.
 */
public record LapEntry(
		int lapNumber,
		@Nullable Instant dateStart,
		@Nullable Long millis,
		@Nullable Long sector1,
		@Nullable Long sector2,
		@Nullable Long sector3,
		boolean pitOutLap,
		@Nullable Integer part,
		boolean deleted
) {

	/** Whether the lap counts towards a best: not an out-lap, not deleted, and inside a part. */
	boolean counts() {
		return !pitOutLap && !deleted && part != null;
	}

	/** Whether race control's deleted time {@code deletedMillis} names this lap: equal within a millisecond. */
	boolean timed(long deletedMillis) {
		return millis != null && Math.abs(millis - deletedMillis) <= 1;
	}

	LapEntry inPart(@Nullable Integer part) {
		return new LapEntry(lapNumber, dateStart, millis, sector1, sector2, sector3, pitOutLap, part, deleted);
	}

	LapEntry markDeleted() {
		return new LapEntry(lapNumber, dateStart, millis, sector1, sector2, sector3, pitOutLap, part, true);
	}
}
