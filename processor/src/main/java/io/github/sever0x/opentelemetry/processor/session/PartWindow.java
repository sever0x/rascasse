package io.github.sever0x.opentelemetry.processor.session;

import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * One stretch of a qualifying part while its clock ran: from {@code SESSION STARTED} to the next
 * {@code SESSION ABORTED} or {@code SESSION FINISHED}. {@code to} is {@code null} while the part runs.
 * A red flag splits a part into two windows.
 */
public record PartWindow(Instant from, @Nullable Instant to) {

	/** Whether a lap that started at {@code moment} started inside this window. Both ends count. */
	public boolean holds(Instant moment) {
		return !moment.isBefore(from) && (to == null || !moment.isAfter(to));
	}
}
