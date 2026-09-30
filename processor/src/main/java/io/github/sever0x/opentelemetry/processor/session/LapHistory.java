package io.github.sever0x.opentelemetry.processor.session;

import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Map;

/**
 * The laps of one driver in one session, as far as the broadcast has opened them, and the deletions
 * race control announced for a lap not opened yet.
 *
 * <p>A {@code laps} record for lap N is stamped with the start of lap N but carries lap N's own time,
 * which the broadcast only knows once lap N ends. So the record is held, and lap N opens - joins
 * {@code laps} - when the record for lap N+1 arrives. A driver's last lap never opens.
 */
public record LapHistory(@Nullable LapEntry held, List<LapEntry> laps, List<Long> pendingDeletions) {

	public LapHistory {
		laps = List.copyOf(laps);
		pendingDeletions = List.copyOf(pendingDeletions);
	}

	public static LapHistory empty() {
		return new LapHistory(null, List.of(), List.of());
	}

	/** This history with the {@code laps} record {@code lap} applied. */
	public LapHistory onLap(JsonNode lap, SessionFacts facts) {
		return this;
	}

	/** This history with race control's deletion of a lap timed {@code deletedMillis} applied. */
	public LapHistory onDeletion(long deletedMillis) {
		return this;
	}

	/** The driver's best lap and sectors in each part, from the opened laps that count. */
	public Map<Integer, PartBest> bests() {
		return Map.of();
	}
}
