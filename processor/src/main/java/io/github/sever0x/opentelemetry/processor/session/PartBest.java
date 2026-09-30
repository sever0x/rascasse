package io.github.sever0x.opentelemetry.processor.session;

import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;

/**
 * A driver's best lap and best sectors within one part of the session. Each sector is its own best,
 * so the three can come from three different laps.
 */
public record PartBest(@Nullable LapMark lap, @Nullable LapMark sector1, @Nullable LapMark sector2, @Nullable LapMark sector3) {

	static final PartBest NONE = new PartBest(null, null, null, null);

	/** Sector {@code index} (1 to 3). */
	@Nullable
	public LapMark sector(int index) {
		return switch (index) {
			case 1 -> sector1;
			case 2 -> sector2;
			case 3 -> sector3;
			default -> null;
		};
	}

	/** The three best sectors, or an empty list while one of them is missing. */
	List<LapMark> sectors() {
		if (sector1 == null || sector2 == null || sector3 == null) {
			return List.of();
		}
		return Arrays.asList(sector1, sector2, sector3);
	}

	/** This best with {@code lap} counted in: its lap time and each sector it has. */
	PartBest with(LapEntry lap) {
		return new PartBest(
				better(this.lap, lap.lapNumber(), lap.millis(), lap),
				better(sector1, lap.lapNumber(), lap.sector1(), lap),
				better(sector2, lap.lapNumber(), lap.sector2(), lap),
				better(sector3, lap.lapNumber(), lap.sector3(), lap));
	}

	@Nullable
	private static LapMark better(@Nullable LapMark held, int lapNumber, @Nullable Long millis, LapEntry lap) {
		if (millis == null) {
			return held;
		}
		LapMark candidate = new LapMark(lapNumber, millis, lap.dateStart());
		return candidate.beats(held) ? candidate : held;
	}
}
