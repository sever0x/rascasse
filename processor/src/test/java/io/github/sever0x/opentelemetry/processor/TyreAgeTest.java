package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code stints} gives the compound and the tyre's age at the start of the stint, not a running age,
 * so the age on screen is that number plus the laps driven since - which is why the processor needs
 * {@code laps} as well.
 */
class TyreAgeTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void theAgeGrowsWithEveryLapOfTheStint() {
		stints.pipeInput("16", RawEvents.stints(SESSION_KEY, RUN, 16, RUN.plusSeconds(1), 1, 1, 44, "HARD", 0));
		EnrichedRow fitted = leaderboard.readValue();
		assertThat(fitted.tyre()).isEqualTo("HARD");
		assertThat(fitted.tyreAge()).isZero();

		laps.pipeInput("16", RawEvents.laps(SESSION_KEY, RUN, 16, RUN.plusSeconds(2), 1, 84.0));
		laps.pipeInput("16", RawEvents.laps(SESSION_KEY, RUN, 16, RUN.plusSeconds(90), 2, 83.0));
		laps.pipeInput("16", RawEvents.laps(SESSION_KEY, RUN, 16, RUN.plusSeconds(175), 3, 83.0));

		assertThat(leaderboard.readValuesToList())
				.extracting(EnrichedRow::tyreAge)
				.containsExactly(0, 1, 2);
	}

	@Test
	void aNewStintDropsTheAgeToItsOwnStartingAge() {
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, RUN.plusSeconds(1), 1, 1, 33, "MEDIUM", 0));
		laps.pipeInput("11", RawEvents.laps(SESSION_KEY, RUN, 11, RUN.plusSeconds(2), 1, 84.0));
		laps.pipeInput("11", RawEvents.laps(SESSION_KEY, RUN, 11, RUN.plusSeconds(2000), 34, 84.0));
		assertThat(leaderboard.readValuesToList().getLast().tyreAge()).isEqualTo(33);

		// A used set: the age does not drop to zero, it drops to what this stint started on.
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, RUN.plusSeconds(2001), 3, 34, 78, "MEDIUM", 1));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.tyre()).isEqualTo("MEDIUM");
		assertThat(row.tyreAge()).isEqualTo(1);
	}

	@Test
	void aStintThatArrivesBeforeItsLapShowsItsStartingAge() {
		stints.pipeInput("44", RawEvents.stints(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 1, 1, 44, "SOFT", 2));

		assertThat(leaderboard.readValue().tyreAge()).isEqualTo(2);
	}

	@Test
	void twoStintsOnTheSameLapConvergeOnTheHigherNumberWhicheverArrivesFirst() {
		// Driver 11 of the race has stint 1 (MEDIUM, laps 1-1) and stint 2 (HARD, laps 1-34), both
		// resolved to the same instant, so the order they arrive in is not defined.
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, RUN.plusSeconds(1), 1, 1, 1, "MEDIUM", 0));
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, RUN.plusSeconds(1), 2, 1, 34, "HARD", 0));
		assertThat(leaderboard.readValuesToList().getLast().tyre()).isEqualTo("HARD");

		stints.pipeInput("31", RawEvents.stints(SESSION_KEY, RUN, 31, RUN.plusSeconds(1), 2, 1, 34, "HARD", 0));
		stints.pipeInput("31", RawEvents.stints(SESSION_KEY, RUN, 31, RUN.plusSeconds(1), 1, 1, 1, "MEDIUM", 0));

		assertThat(leaderboard.readValuesToList().getLast().tyre()).isEqualTo("HARD");
	}

	@Test
	void theLapTheDriverWillPitOnNeverReachesTheAge() {
		// lap_end says when the driver pits. Reading it would put the future on screen; the age only
		// ever counts laps already driven.
		stints.pipeInput("16", RawEvents.stints(SESSION_KEY, RUN, 16, RUN.plusSeconds(1), 1, 1, 44, "HARD", 0));
		laps.pipeInput("16", RawEvents.laps(SESSION_KEY, RUN, 16, RUN.plusSeconds(2), 1, 84.0));
		laps.pipeInput("16", RawEvents.laps(SESSION_KEY, RUN, 16, RUN.plusSeconds(90), 2, 83.0));

		assertThat(leaderboard.readValuesToList().getLast().tyreAge()).isEqualTo(1);
	}
}
