package io.github.sever0x.opentelemetry.processor.session;

import java.util.Locale;

/** Writes times the way the contracts carry them: text, to the millisecond. */
final class TimeText {

	private static final long MINUTE = 60_000;
	private static final long HOUR = 60 * MINUTE;

	private TimeText() {
	}

	/** A lap: {@code m:ss.mmm}; an hour or more, as a race time is, {@code h:mm:ss.mmm}. */
	static String lap(long millis) {
		if (millis >= HOUR) {
			return String.format(Locale.ROOT, "%d:%02d:%02d.%03d",
					millis / HOUR, millis % HOUR / MINUTE, millis % MINUTE / 1000, millis % 1000);
		}
		return String.format(Locale.ROOT, "%d:%02d.%03d", millis / MINUTE, millis % MINUTE / 1000, millis % 1000);
	}

	/** A sector: {@code ss.mmm}, seconds unbounded. */
	static String sector(long millis) {
		return String.format(Locale.ROOT, "%d.%03d", millis / 1000, millis % 1000);
	}

	/** A gap behind: {@code +s.mmm}. */
	static String gap(long millis) {
		return "+" + sector(millis);
	}
}
