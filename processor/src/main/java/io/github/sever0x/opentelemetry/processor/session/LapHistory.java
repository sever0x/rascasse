package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.processor.state.Payloads;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The laps of one driver in one session, as far as the broadcast has opened them, and the deletions
 * race control announced for a lap not opened yet.
 *
 * <p>A {@code laps} record for lap N is stamped with the start of lap N but carries lap N's own time,
 * which the broadcast only knows once lap N ends. So the record is held, and lap N opens - joins
 * {@code laps} - when the record for lap N+1 arrives. A driver's last lap never opens. When a lap is
 * skipped, the held lap is dropped unopened, as the leaderboard row drops it.
 *
 * <p>Race control deletes a lap by its time, and may do so before the lap opens; such a deletion
 * waits in {@code pendingDeletions} until a lap of that time opens. Every method is idempotent on a
 * repeat of the same record.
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
		Integer lapNumber = Payloads.intField(lap, "lap_number");
		if (lapNumber == null || held != null && lapNumber <= held.lapNumber()) {
			return this;
		}
		List<LapEntry> opened = laps;
		List<Long> pending = pendingDeletions;
		if (held != null && held.lapNumber() == lapNumber - 1) {
			LapEntry entry = held.inPart(facts.partOf(held.dateStart()));
			Long deletion = pending.stream().filter(entry::timed).findFirst().orElse(null);
			if (deletion != null) {
				entry = entry.markDeleted();
				pending = new ArrayList<>(pending);
				pending.remove(deletion);
			}
			opened = new ArrayList<>(laps);
			opened.add(entry);
		}
		return new LapHistory(entry(lapNumber, lap), opened, pending);
	}

	private static LapEntry entry(int lapNumber, JsonNode lap) {
		return new LapEntry(lapNumber, SessionPayloads.instant(lap, "date_start"), SessionPayloads.millis(lap, "lap_duration"),
				SessionPayloads.millis(lap, "duration_sector_1"), SessionPayloads.millis(lap, "duration_sector_2"),
				SessionPayloads.millis(lap, "duration_sector_3"), SessionPayloads.flag(lap, "is_pit_out_lap"), null, false);
	}

	/** This history with race control's deletion of a lap timed {@code deletedMillis} applied. */
	public LapHistory onDeletion(long deletedMillis) {
		for (int i = laps.size() - 1; i >= 0; i--) {
			LapEntry lap = laps.get(i);
			if (!lap.deleted() && lap.timed(deletedMillis)) {
				List<LapEntry> marked = new ArrayList<>(laps);
				marked.set(i, lap.markDeleted());
				return new LapHistory(held, marked, pendingDeletions);
			}
		}
		if (pendingDeletions.contains(deletedMillis) || laps.stream().anyMatch(lap -> lap.timed(deletedMillis))) {
			return this;
		}
		List<Long> pending = new ArrayList<>(pendingDeletions);
		pending.add(deletedMillis);
		return new LapHistory(held, laps, pending);
	}

	/** The driver's best lap and sectors in each part, from the opened laps that count. */
	public Map<Integer, PartBest> bests() {
		Map<Integer, PartBest> bests = new TreeMap<>();
		for (LapEntry lap : laps) {
			if (lap.counts()) {
				bests.put(lap.part(), bests.getOrDefault(lap.part(), PartBest.NONE).with(lap));
			}
		}
		return bests;
	}
}
