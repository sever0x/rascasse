package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.processor.topology.LapReveal.HeldLap;
import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * A value of the {@code lap-progress} store, which holds two kinds of key: the run of the session under
 * {@code "<sessionKey>"}, and one driver's open lap under {@code "<sessionKey>:<driverNumber>"}. The
 * first carries only {@code runId}.
 *
 * <p>A driver value keeps the lap the driver is on, the moment it started, and what was last sent for
 * it: the lap number ({@code 0} before the first send) and how many sectors were open.
 */
public record LapProgressValue(
		Instant runId,
		long version,
		@Nullable HeldLap lap,
		@Nullable Instant dateStart,
		int sentLap,
		int sentOpened
) {

	/** The run a session is on. */
	public static LapProgressValue run(Instant runId) {
		return new LapProgressValue(runId, 0, null, null, 0, 0);
	}
}
