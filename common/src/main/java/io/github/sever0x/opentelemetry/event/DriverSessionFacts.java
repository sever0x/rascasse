package io.github.sever0x.opentelemetry.event;

import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;

/**
 * What the session knows about one driver beyond the leaderboard row: best laps, penalties and the
 * marks race control gave.
 *
 * <p>{@code best} is the best lap of the current qualifying part, or of the whole session outside
 * qualifying. {@code bestByPart} maps a qualifying part (1 to 3) to its best lap and is empty outside
 * qualifying. {@code bestSectors} holds three times or none. {@code gapToFastest} is the gap of
 * {@code best} to the fastest lap of the part, as {@code +x.xxx}; it is {@code null} for the fastest
 * driver and in a race.
 */
public record DriverSessionFacts(
		@Nullable BestLap best,
		Map<Integer, BestLap> bestByPart,
		List<String> bestSectors,
		@Nullable String gapToFastest,
		List<Penalty> penalties,
		boolean underInvestigation,
		boolean blackAndWhite
) {
}
