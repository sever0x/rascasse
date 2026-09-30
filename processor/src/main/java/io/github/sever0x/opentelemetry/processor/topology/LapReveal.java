package io.github.sever0x.opentelemetry.processor.topology;

import io.github.sever0x.opentelemetry.processor.state.Payloads;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Locale;

/**
 * Decides what of a held lap the screen may show when the next lap opens.
 *
 * <p>A {@code laps} record is stamped with the start of the lap it opens and carries that lap's own
 * time, sectors, mini-sectors and speed traps. Shown as it arrives, it would put a lap on screen before
 * the lap is driven. So the record is held, and all of it comes out at once on the record of the lap
 * after - never one part earlier than another. It comes out only when the held lap is exactly the one
 * before: after a gap in the numbering it would name the wrong lap, so nothing comes out.
 *
 * <p>A pure function with no store: the row's branch and the session's branch hold their laps in
 * their own state and call it the same way.
 */
public final class LapReveal {

	private LapReveal() {
	}

	/** What of {@code heldLap} the record of {@code currentLapNumber} opens: all of it, or nothing. */
	public static Revealed reveal(@Nullable HeldLap heldLap, int currentLapNumber) {
		if (heldLap == null || heldLap.number() != currentLapNumber - 1) {
			return Revealed.NONE;
		}
		Double duration = heldLap.duration();
		return new Revealed(
				duration == null ? null : lapTime(duration),
				sectorTime(heldLap.sector1()),
				sectorTime(heldLap.sector2()),
				sectorTime(heldLap.sector3()),
				heldLap.segments1(),
				heldLap.segments2(),
				heldLap.segments3(),
				heldLap.i1Speed(),
				heldLap.i2Speed(),
				heldLap.stSpeed());
	}

	/**
	 * Seconds as the timing screen writes a lap: {@code 84.594} is {@code 1:24.594}.
	 *
	 * <p>Rounded to whole milliseconds first, then split. Formatting the seconds as a decimal would
	 * let a value just under a minute round up inside its own field and print {@code 1:60.000}.
	 */
	public static String lapTime(double seconds) {
		long millis = Math.round(seconds * 1000);
		return String.format(Locale.ROOT, "%d:%02d.%03d", millis / 60_000, millis % 60_000 / 1000, millis % 1000);
	}

	/** Seconds as the timing screen writes a sector: {@code 19.76} is {@code 19.760}. */
	@Nullable
	public static String sectorTime(@Nullable Double seconds) {
		if (seconds == null) {
			return null;
		}
		long millis = Math.round(seconds * 1000);
		return String.format(Locale.ROOT, "%d.%03d", millis / 1000, millis % 1000);
	}

	/**
	 * One lap as its {@code laps} record describes it, kept until the next lap opens. Every field but
	 * the number may be {@code null}: OpenF1 leaves the time and the sectors of an interrupted lap empty.
	 */
	public record HeldLap(
			int number,
			@Nullable Double duration,
			@Nullable Double sector1,
			@Nullable Double sector2,
			@Nullable Double sector3,
			@Nullable List<Integer> segments1,
			@Nullable List<Integer> segments2,
			@Nullable List<Integer> segments3,
			@Nullable Integer i1Speed,
			@Nullable Integer i2Speed,
			@Nullable Integer stSpeed
	) {

		/** The lap a {@code laps} payload describes, or {@code null} if it carries no lap number this build can read. */
		@Nullable
		public static HeldLap of(JsonNode payload) {
			Integer number = Payloads.intField(payload, "lap_number");
			if (number == null) {
				return null;
			}
			return new HeldLap(number,
					Payloads.doubleField(payload, "lap_duration"),
					Payloads.doubleField(payload, "duration_sector_1"),
					Payloads.doubleField(payload, "duration_sector_2"),
					Payloads.doubleField(payload, "duration_sector_3"),
					Payloads.intList(payload, "segments_sector_1"),
					Payloads.intList(payload, "segments_sector_2"),
					Payloads.intList(payload, "segments_sector_3"),
					Payloads.intField(payload, "i1_speed"),
					Payloads.intField(payload, "i2_speed"),
					Payloads.intField(payload, "st_speed"));
		}
	}

	/** The previous lap as the row shows it: times as text, mini-sector codes and speeds as OpenF1 sent them. */
	public record Revealed(
			@Nullable String lastLap,
			@Nullable String sector1,
			@Nullable String sector2,
			@Nullable String sector3,
			@Nullable List<Integer> segments1,
			@Nullable List<Integer> segments2,
			@Nullable List<Integer> segments3,
			@Nullable Integer i1Speed,
			@Nullable Integer i2Speed,
			@Nullable Integer stSpeed
	) {

		/** Nothing to show: the first lap, or a held lap that is not the one before. */
		public static final Revealed NONE = new Revealed(null, null, null, null, null, null, null, null, null, null);
	}
}
