package io.github.sever0x.opentelemetry.processor.session;

import jakarta.annotation.Nullable;

import java.time.Duration;
import java.util.List;

/**
 * The regulation a qualifying session runs by: how long each part lasts, how many cars each part
 * knocks out, and how many cars start it. The processor reads no archive, so these come from
 * configuration; a season with other rules needs other values, not other code.
 */
public record QualifyingRules(List<Duration> partDurations, List<Integer> knockouts, int cars) {

	/** The 2023 regulation: 18, 15 and 12 minutes, five cars out after Q1 and after Q2, twenty cars. */
	public static final QualifyingRules REGULATION_2023 = new QualifyingRules(
			List.of(Duration.ofMinutes(18), Duration.ofMinutes(15), Duration.ofMinutes(12)), List.of(5, 5), 20);

	public QualifyingRules {
		partDurations = List.copyOf(partDurations);
		knockouts = List.copyOf(knockouts);
	}

	/** The length of part {@code part} (1-based) in seconds, or {@code null} for a part the rules do not know. */
	@Nullable
	public Long durationSeconds(int part) {
		return part >= 1 && part <= partDurations.size() ? partDurations.get(part - 1).toSeconds() : null;
	}

	/**
	 * The first place that is knocked out at the end of part {@code part}: 16 in Q1 and 11 in Q2 under
	 * the 2023 rules. {@code null} for a part that knocks nobody out.
	 */
	@Nullable
	public Integer knockoutFrom(int part) {
		if (part < 1 || part > knockouts.size()) {
			return null;
		}
		int left = cars;
		for (int i = 0; i < part - 1; i++) {
			left -= knockouts.get(i);
		}
		return left - knockouts.get(part - 1) + 1;
	}
}
