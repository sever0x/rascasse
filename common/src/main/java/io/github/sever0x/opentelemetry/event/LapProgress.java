package io.github.sever0x.opentelemetry.event;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The lap a driver is on, as far as the broadcast has driven it: the sectors whose end the clock of the
 * broadcast has passed. The value on {@code session.laps}, keyed by {@code "<sessionKey>:<driverNumber>"}.
 *
 * <p>{@code sectors} and {@code segments} always hold three entries, one per sector. An entry is
 * {@code null} until its sector opens. A sector opens with all its mini-sectors at once: OpenF1 gives
 * no moment inside a sector. The last sector ends about where the next lap starts; in the archive the
 * record of the next lap comes first, so the last sector reaches the screen with the row of that lap.
 *
 * <p>Ordered by the pair {@code (runId, version)}, like {@link EnrichedRow}. {@code runId} is never
 * {@code null}: the compact constructor rejects it, so a value read without one fails to deserialize.
 */
public record LapProgress(
		long sessionKey,
		int driverNumber,
		Instant runId,
		long version,
		int lapNumber,
		List<String> sectors,
		List<List<Integer>> segments
) {

	public LapProgress {
		Objects.requireNonNull(runId, "runId");
		Objects.requireNonNull(sectors, "sectors");
		Objects.requireNonNull(segments, "segments");
	}
}
