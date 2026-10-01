package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PerTypeWatermarkTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN_ID = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void duplicatePositionRecordReEmitsTheSameVersion() {
		Instant eventTime = RUN_ID.plusSeconds(60);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, eventTime, 3));
		EnrichedRow first = leaderboard.readValue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, eventTime, 3));
		EnrichedRow duplicate = leaderboard.readValue();

		assertThat(duplicate).isEqualTo(first);
		assertThat(leaderboard.isEmpty()).isTrue();
	}

	@Test
	void olderPositionRecordReEmitsTheSameVersionAndChangesNothing() {
		Instant eventTime = RUN_ID.plusSeconds(60);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, eventTime, 3));
		EnrichedRow first = leaderboard.readValue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(30), 9));
		EnrichedRow older = leaderboard.readValue();

		assertThat(older).isEqualTo(first);
	}

	@Test
	void rejectedRecordDoesNotBumpVersion() {
		Instant recent = RUN_ID.plusSeconds(600);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, recent, 44, recent, 5));
		leaderboard.readValue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(1), 1));

		assertThat(leaderboard.isEmpty()).isTrue();
	}

	@Test
	void identicalRosterRecordReEmitsTheSameVersion() {
		drivers.pipeInput(String.valueOf(SESSION_KEY),
				RawEvents.roster(SESSION_KEY, RUN_ID, 44, RUN_ID, "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2"));
		EnrichedRow first = leaderboard.readValue();

		drivers.pipeInput(String.valueOf(SESSION_KEY),
				RawEvents.roster(SESSION_KEY, RUN_ID, 44, RUN_ID, "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2"));
		EnrichedRow duplicate = leaderboard.readValue();

		assertThat(duplicate).isEqualTo(first);
	}

	@Test
	void recordThatChangesNothingOnAFreshStateEmitsNothing() {
		drivers.pipeInput(String.valueOf(SESSION_KEY), RawEvents.roster(SESSION_KEY, RUN_ID, 44, RUN_ID, null, null, null, null));

		assertThat(leaderboard.isEmpty()).isTrue();
	}

	@Test
	void everyInputRecordEmitsAtMostOneRow() {
		List<EnrichedRow> emitted = new ArrayList<>();
		Instant time = RUN_ID;
		for (int i = 0; i < 25; i++) {
			time = time.plusSeconds(1);
			position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, time, (i % 20) + 1));
			emitted.addAll(leaderboard.readValuesToList());
		}
		for (int i = 0; i < 25; i++) {
			time = time.plusSeconds(1);
			drivers.pipeInput(String.valueOf(SESSION_KEY),
					RawEvents.roster(SESSION_KEY, RUN_ID, 44, time, "HAM", "Lewis Hamilton " + i, "Mercedes", "#27F4D2"));
			emitted.addAll(leaderboard.readValuesToList());
		}

		assertThat(emitted).hasSizeLessThanOrEqualTo(50);
	}
	@Test
	void duplicateOrOlderIntervalsRecordReEmitsTheSameVersion() {
		intervals.pipeInput("44", RawEvents.intervals(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(10), 5.5));
		EnrichedRow first = leaderboard.readValue();

		intervals.pipeInput("44", RawEvents.intervals(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(10), 9.9));
		intervals.pipeInput("44", RawEvents.intervals(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(5), 1.1));

		assertThat(leaderboard.readValuesToList())
				.allSatisfy(row -> {
					assertThat(row.version()).isEqualTo(first.version());
					assertThat(row.gapToLeader()).isEqualTo("+5.500");
				});
	}

	@Test
	void lowerLapNumberReEmitsTheSameVersion() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(10), 5, 84.0));
		EnrichedRow first = leaderboard.readValue();

		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(200), 4, 99.0));

		EnrichedRow reEmitted = leaderboard.readValue();
		assertThat(reEmitted.version()).isEqualTo(first.version());
		assertThat(reEmitted.lapNumber()).isEqualTo(5);
	}

	@Test
	void lowerStintNumberReEmitsTheSameVersion() {
		stints.pipeInput("44", RawEvents.stints(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(10), 2, 20, 40, "HARD", 0));
		EnrichedRow first = leaderboard.readValue();

		stints.pipeInput("44", RawEvents.stints(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(11), 1, 1, 19, "SOFT", 0));

		EnrichedRow reEmitted = leaderboard.readValue();
		assertThat(reEmitted.version()).isEqualTo(first.version());
		assertThat(reEmitted.tyre()).isEqualTo("HARD");
	}

	@Test
	void watermarksAreIndependentPerType() {
		// The lap record is later in event time than the position record that follows it. One shared
		// watermark would refuse the position; each type carries its own.
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(600), 8, 84.0));
		leaderboard.readValue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(60), 4));

		assertThat(leaderboard.readValue().position()).isEqualTo(4);
	}

	@Test
	void epochCheckPrecedesWatermarkCheck() {
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(600), 40, 84.0));
		leaderboard.readValue();

		// Lap 1 of a newer run would be refused by the old run's lap watermark if the epoch were
		// checked second.
		Instant newerRun = RUN_ID.plusSeconds(3600);
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, newerRun, 44, newerRun.plusSeconds(1), 1, 85.0));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.runId()).isEqualTo(newerRun);
		assertThat(row.lapNumber()).isEqualTo(1);
		assertThat(row.version()).isEqualTo(1);
	}
}
