package io.github.sever0x.rascasse.processor.session;

import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;

/**
 * The qualifying rules of every season, by the year they start to apply and the name of the session.
 * A sprint qualifying is shorter than a qualifying, and a season can change both. The constructor
 * refuses a list that gives no answer or two, so a wrong configuration stops the processor at start.
 */
public record QualifyingRegulations(List<Regulation> regulations) {

	private static final String QUALIFYING = "Qualifying";

	public QualifyingRegulations {
		regulations = regulations == null ? List.of() : List.copyOf(regulations);
		if (regulations.isEmpty()) {
			throw new IllegalArgumentException("At least one qualifying regulation is needed");
		}
		for (int i = 1; i < regulations.size(); i++) {
			if (regulations.get(i).fromYear() <= regulations.get(i - 1).fromYear()) {
				throw new IllegalArgumentException("Qualifying regulations must go up by from-year, but %d follows %d"
						.formatted(regulations.get(i).fromYear(), regulations.get(i - 1).fromYear()));
			}
		}
		if (!regulations.getLast().sessions().containsKey(QUALIFYING)) {
			throw new IllegalArgumentException("The latest qualifying regulation has no rules for '" + QUALIFYING + "'");
		}
	}

	/** The rules of one season and of those after it, until the next entry, by {@code session_name}. */
	public record Regulation(int fromYear, Map<String, QualifyingRules> sessions) {

		public Regulation {
			if (fromYear <= 0) {
				throw new IllegalArgumentException("A qualifying regulation needs a from-year, got " + fromYear);
			}
			sessions = sessions == null ? Map.of() : Map.copyOf(sessions);
		}
	}

	/** The rules of the latest regulation not after {@code year}, or {@code null} if it has none for the session. */
	@Nullable
	public QualifyingRules rulesFor(int year, String sessionName) {
		QualifyingRules rules = null;
		for (Regulation regulation : regulations) {
			if (regulation.fromYear() <= year) {
				rules = regulation.sessions().get(sessionName);
			}
		}
		return rules;
	}

	/** The rules of a session whose year and name are not known: a qualifying of the latest regulation. */
	public QualifyingRules defaultRules() {
		return regulations.getLast().sessions().get(QUALIFYING);
	}
}
