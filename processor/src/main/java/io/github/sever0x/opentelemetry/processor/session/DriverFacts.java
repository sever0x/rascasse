package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.event.Penalty;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * What the session fold holds about one driver: the best of each part, as the driver's
 * {@link LapHistory} last gave it, and the marks race control gave.
 */
public record DriverFacts(Map<Integer, PartBest> bests, List<Penalty> penalties, boolean underInvestigation, boolean blackAndWhite) {

	static final DriverFacts NONE = new DriverFacts(Map.of(), List.of(), false, false);

	public DriverFacts {
		bests = Map.copyOf(bests);
		penalties = List.copyOf(penalties);
	}

	DriverFacts withBests(Map<Integer, PartBest> bests) {
		return new DriverFacts(bests, penalties, underInvestigation, blackAndWhite);
	}

	DriverFacts withPenalty(Penalty penalty) {
		if (penalties.contains(penalty)) {
			return new DriverFacts(bests, penalties, false, blackAndWhite);
		}
		List<Penalty> more = new ArrayList<>(penalties);
		more.add(penalty);
		return new DriverFacts(bests, more, false, blackAndWhite);
	}

	DriverFacts withInvestigation(boolean underInvestigation) {
		return new DriverFacts(bests, penalties, underInvestigation, blackAndWhite);
	}

	DriverFacts withBlackAndWhite() {
		return new DriverFacts(bests, penalties, underInvestigation, true);
	}
}
