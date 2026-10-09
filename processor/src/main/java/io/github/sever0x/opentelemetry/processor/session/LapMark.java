package io.github.sever0x.opentelemetry.processor.session;

import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * A time one lap set: a whole lap or one sector of it. {@code dateStart} is when the lap started; of
 * two equal times, the earlier lap holds the best.
 */
public record LapMark(int lapNumber, long millis, @Nullable Instant dateStart) {

	/** Whether this time beats {@code other}: faster, or as fast and set earlier. */
	public boolean beats(@Nullable LapMark other) {
		if (other == null) {
			return true;
		}
		if (millis != other.millis) {
			return millis < other.millis;
		}
		return dateStart != null && other.dateStart != null && dateStart.isBefore(other.dateStart);
	}
}
