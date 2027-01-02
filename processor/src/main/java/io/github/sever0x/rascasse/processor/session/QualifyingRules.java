package io.github.sever0x.rascasse.processor.session;

import jakarta.annotation.Nullable;

import java.time.Duration;
import java.util.List;

/**
 * The regulation a qualifying session runs by: how long each part lasts, how many cars each part
 * knocks out, and how many cars start it. The processor reads no archive, so these come from
 * configuration, one set for each season and session ({@link QualifyingRegulations}).
 */
public record QualifyingRules(List<Duration> partDurations, List<Integer> knockouts, int cars) {

	public QualifyingRules {
		partDurations = partDurations == null ? List.of() : List.copyOf(partDurations);
		knockouts = knockouts == null ? List.of() : List.copyOf(knockouts);
		if (partDurations.isEmpty() || !partDurations.stream().allMatch(Duration::isPositive)) {
			throw new IllegalArgumentException("Every qualifying part needs a length above zero, got " + partDurations);
		}
		if (knockouts.size() != partDurations.size() - 1) {
			throw new IllegalArgumentException("Every part but the last knocks cars out: %d part(s), but knockouts are %s"
					.formatted(partDurations.size(), knockouts));
		}
		if (knockouts.stream().anyMatch(out -> out <= 0) || knockouts.stream().mapToInt(Integer::intValue).sum() >= cars) {
			throw new IllegalArgumentException("Knockouts %s must each be above zero and leave cars of %d".formatted(knockouts, cars));
		}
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
