package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/**
 * {@code stints} gives the compound and the tyre's age at the start of the stint, not a running age,
 * so the age on screen is that number plus the laps driven since - which is why the processor needs
 * {@code laps} as well.
 */
class TyreAgeTest extends AbstractTopologyTest {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();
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
		// Two stints that cannot be joined to a lap both take the session start, so the order they
		// arrive in is not defined. The pair here is driver 11's first two stints of the race.
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, RUN.plusSeconds(1), 1, 1, 1, "MEDIUM", 0));
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, RUN.plusSeconds(1), 2, 1, 34, "HARD", 0));
		assertThat(leaderboard.readValuesToList().getLast().tyre()).isEqualTo("HARD");

		stints.pipeInput("31", RawEvents.stints(SESSION_KEY, RUN, 31, RUN.plusSeconds(1), 2, 1, 34, "HARD", 0));
		stints.pipeInput("31", RawEvents.stints(SESSION_KEY, RUN, 31, RUN.plusSeconds(1), 1, 1, 1, "MEDIUM", 0));

		assertThat(leaderboard.readValuesToList().getLast().tyre()).isEqualTo("HARD");
	}

	@Test
	void tyreAgeCountsFromTheFirstLapOfTheStint() {
		// Monaco 2023, driver 1: lap 55 is the in-lap, lap 56 the out-lap on intermediates. The stint
		// and the out-lap share an instant, so both arrival orders are played: driver 1 gets the lap
		// first, driver 101 the stint first.
		Instant lap56 = Instant.parse("2023-05-28T14:15:42.427Z");
		for (int driver : new int[] {1, 101}) {
			String key = String.valueOf(driver);
			stints.pipeInput(key, RawEvents.stints(SESSION_KEY, RUN, driver, RUN.plusSeconds(1), 1, 1, 55, "MEDIUM", 0));
			laps.pipeInput(key, RawEvents.laps(SESSION_KEY, RUN, driver, RUN.plusSeconds(2), 1, 84.594));
			laps.pipeInput(key, RawEvents.laps(SESSION_KEY, RUN, driver, Instant.parse("2023-05-28T14:13:31.804Z"), 55, 130.567));
			assertThat(leaderboard.readValuesToList().getLast())
					.extracting(EnrichedRow::lapNumber, EnrichedRow::tyre, EnrichedRow::tyreAge)
					.containsExactly(55, "MEDIUM", 54);

			RawEvent outLap = RawEvents.laps(SESSION_KEY, RUN, driver, lap56, 56, 106.131);
			RawEvent stint = RawEvents.stints(SESSION_KEY, RUN, driver, lap56, 2, 55, 78, "INTERMEDIATE", 0);
			if (driver == 1) {
				laps.pipeInput(key, outLap);
				stints.pipeInput(key, stint);
			} else {
				stints.pipeInput(key, stint);
				laps.pipeInput(key, outLap);
			}
			assertThat(leaderboard.readValuesToList().getLast())
					.describedAs("driver %d", driver)
					.extracting(EnrichedRow::lapNumber, EnrichedRow::tyre, EnrichedRow::tyreAge)
					.containsExactly(56, "INTERMEDIATE", 0);

			laps.pipeInput(key, RawEvents.laps(SESSION_KEY, RUN, driver, Instant.parse("2023-05-28T14:17:28.597Z"), 57, 103.464));
			assertThat(leaderboard.readValue())
					.extracting(EnrichedRow::lapNumber, EnrichedRow::tyre, EnrichedRow::tyreAge)
					.containsExactly(57, "INTERMEDIATE", 1);
		}
	}

	@Test
	void theAgeCountsFromLapStartWhenThatIsTheOutLap() {
		// Abu Dhabi 2026, driver 16: pits on lap 21, and lap_start 22 is the out-lap.
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", 16).put("stint_number", 2).put("lap_start", 22).put("compound", "HARD").put("tyre_age_at_start", 0);
		laps.pipeInput("16", RawEvents.laps(SESSION_KEY, RUN, 16, RUN.plusSeconds(2000), 22, 105.0));
		stints.pipeInput("16", RawEvent.ofStint(SESSION_KEY, RUN, RUN.plusSeconds(2000), payload, 22, true));
		laps.pipeInput("16", RawEvents.laps(SESSION_KEY, RUN, 16, RUN.plusSeconds(2105), 23, 88.0));

		assertThat(leaderboard.readValuesToList())
				.extracting(EnrichedRow::lapNumber, EnrichedRow::tyre, EnrichedRow::tyreAge)
				.containsExactly(tuple(22, null, null), tuple(22, "HARD", 0), tuple(23, "HARD", 1));
	}

	@Test
	void driverElevenTyreAgeAtLapThirtyFiveIsOne() {
		// Monaco 2023, driver 11: stint 1 and stint 2 both have lap_start 1, so lap 2 is the out-lap
		// on hards. Stint 3 has lap_start 34 and a used set, one lap old when fitted.
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:03:03.926Z"), 1, 1, 1, "MEDIUM", 0));
		laps.pipeInput("11", RawEvents.laps(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:03:03.926Z"), 1, 118.53));
		laps.pipeInput("11", RawEvents.laps(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:05:02.455Z"), 2, 79.704));
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:05:02.455Z"), 2, 1, 34, "HARD", 0));
		assertThat(leaderboard.readValuesToList().getLast())
				.extracting(EnrichedRow::lapNumber, EnrichedRow::tyre, EnrichedRow::tyreAge)
				.containsExactly(2, "HARD", 0);

		laps.pipeInput("11", RawEvents.laps(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:47:12.395Z"), 34, 106.451));
		assertThat(leaderboard.readValue().tyreAge()).isEqualTo(32);

		laps.pipeInput("11", RawEvents.laps(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:48:58.877Z"), 35, 79.581));
		stints.pipeInput("11", RawEvents.stints(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:48:58.877Z"), 3, 34, 53, "MEDIUM", 1));
		assertThat(leaderboard.readValuesToList().getLast())
				.extracting(EnrichedRow::lapNumber, EnrichedRow::tyre, EnrichedRow::tyreAge)
				.containsExactly(35, "MEDIUM", 1);

		laps.pipeInput("11", RawEvents.laps(SESSION_KEY, RUN, 11, Instant.parse("2023-05-28T13:50:18.458Z"), 36, 80.0));
		assertThat(leaderboard.readValue().tyreAge()).isEqualTo(2);
	}

	@Test
	void firstStintFormulaIsUnchanged() {
		stints.pipeInput("1", RawEvents.stints(SESSION_KEY, RUN, 1, RUN.plusSeconds(1), 1, 1, 55, "MEDIUM", 0));
		laps.pipeInput("1", RawEvents.laps(SESSION_KEY, RUN, 1, RUN.plusSeconds(2), 1, 84.594));
		laps.pipeInput("1", RawEvents.laps(SESSION_KEY, RUN, 1, RUN.plusSeconds(90), 2, 79.367));
		laps.pipeInput("1", RawEvents.laps(SESSION_KEY, RUN, 1, RUN.plusSeconds(900), 10, 79.0));

		assertThat(leaderboard.readValuesToList())
				.extracting(EnrichedRow::tyreAge)
				.containsExactly(0, 0, 1, 9);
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
