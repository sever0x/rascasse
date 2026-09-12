package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code laps} record is stamped with the start of the lap it opens and carries that lap's
 * duration, so showing it as it arrives would put a lap time on screen about eighty seconds before
 * that lap is driven. The row therefore carries the duration of lap {@code N-1}, and only when the
 * held lap really is the one before.
 */
class LastLapShiftTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void theFirstLapOfADriverShowsNoLapTime() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 1, 84.594));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.lapNumber()).isEqualTo(1);
		assertThat(row.lastLap()).isNull();
	}

	@Test
	void lapTwoShowsTheTimeOfLapOne() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 1, 84.594));
		leaderboard.readValue();

		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(85), 2, 83.101));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.lapNumber()).isEqualTo(2);
		assertThat(row.lastLap()).isEqualTo("1:24.594");
	}

	@Test
	void aHeldLapWithoutADurationShowsNothingRatherThanAnOlderLap() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 1, 84.594));
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(85), 2, null));
		leaderboard.readValuesToList();

		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(170), 3, 83.500));

		// Lap 2 has no time, and lap 1's time belongs to lap 1: printing it next to lap 3 would name
		// the wrong lap.
		assertThat(leaderboard.readValue().lastLap()).isNull();
	}

	@Test
	void aGapInTheLapNumbersShowsNothing() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 5, 84.000));
		leaderboard.readValue();

		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(200), 7, 83.000));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.lapNumber()).isEqualTo(7);
		assertThat(row.lastLap()).isNull();
	}

	@Test
	void aDuplicateLapRecordDoesNotShiftTheHeldLap() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 1, 84.594));
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(85), 2, 83.101));
		leaderboard.readValuesToList();

		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(85), 2, 83.101));

		// Re-delivered, so the row goes out again unchanged: lap 1's time, not lap 2's.
		EnrichedRow row = leaderboard.readValue();
		assertThat(row.lapNumber()).isEqualTo(2);
		assertThat(row.lastLap()).isEqualTo("1:24.594");
	}

	@Test
	void secondsBecomeMinutesSecondsAndMillis() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 1, 59.9));
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(61), 2, 125.0));
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(190), 3, 84.594));
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN, 44, RUN.plusSeconds(280), 4, 60.0));

		assertThat(leaderboard.readValuesToList())
				.extracting(EnrichedRow::lastLap)
				.containsExactly(null, "0:59.900", "2:05.000", "1:24.594");
	}
}
