package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class RunEpochTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN_1 = Instant.parse("2023-05-28T13:00:00.000Z");
	private static final Instant RUN_2 = Instant.parse("2023-05-28T14:00:00.000Z");

	@Test
	void newerRunIdResetsTheDriverState() {
		drivers.pipeInput(String.valueOf(SESSION_KEY),
				RawEvents.roster(SESSION_KEY, RUN_1, 44, RUN_1, "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2"));
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_1, 44, RUN_1.plusSeconds(60), 6));
		leaderboard.readValuesToList();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_2, 44, RUN_2.plusSeconds(1), 10));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.runId()).isEqualTo(RUN_2);
		assertThat(row.version()).isEqualTo(1);
		assertThat(row.position()).isEqualTo(10);
		assertThat(row.positionDelta()).isEqualTo(0);
		assertThat(row.code()).isNull();
		assertThat(row.fullName()).isNull();
	}

	@Test
	void olderRunIdIsDroppedWithoutOutput() {
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_2, 44, RUN_2.plusSeconds(1), 5));
		leaderboard.readValue();
		DriverState before = stateStore().get("9094:44");

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_1, 44, RUN_1.plusSeconds(1), 9));

		assertThat(leaderboard.isEmpty()).isTrue();
		assertThat(stateStore().get("9094:44")).isEqualTo(before);
	}

	@Test
	void newRunResetsThePositionMark() {
		Instant lateMark = RUN_1.plusSeconds(600);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_1, 44, lateMark, 5));
		leaderboard.readValue();

		// The new run's own first record has an event time earlier than the old mark, yet it must
		// still be applied: the epoch reset wiped the mark along with everything else.
		Instant earlyInNewRun = RUN_1.plusSeconds(1);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_2, 44, earlyInNewRun, 1));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.position()).isEqualTo(1);
		assertThat(row.version()).isEqualTo(1);
	}
	@Test
	void newRunResetsTyreLastLapAndGap() {
		drivers.pipeInput(String.valueOf(SESSION_KEY),
				RawEvents.roster(SESSION_KEY, RUN_1, 44, RUN_1, "HAM", "Lewis Hamilton", "Mercedes", "6CD3BF"));
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_1, 44, RUN_1.plusSeconds(10), 6));
		intervals.pipeInput("44", RawEvents.intervals(SESSION_KEY, RUN_1, 44, RUN_1.plusSeconds(20), 12.3));
		stints.pipeInput("44", RawEvents.stints(SESSION_KEY, RUN_1, 44, RUN_1.plusSeconds(30), 1, 1, 30, "HARD", 2));
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN_1, 44, RUN_1.plusSeconds(40), 1, 84.0));
		laps.pipeInput("44", RawEvents.laps(SESSION_KEY, RUN_1, 44, RUN_1.plusSeconds(130), 2, 83.0));
		EnrichedRow filled = leaderboard.readValuesToList().getLast();
		assertThat(filled.gapToLeader()).isNotNull();
		assertThat(filled.tyre()).isNotNull();
		assertThat(filled.lastLap()).isNotNull();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_2, 44, RUN_2.plusSeconds(1), 10));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.runId()).isEqualTo(RUN_2);
		assertThat(row.version()).isEqualTo(1);
		assertThat(row.positionDelta()).isZero();
		assertThat(row.gapToLeader()).isNull();
		assertThat(row.lapNumber()).isNull();
		assertThat(row.lastLap()).isNull();
		assertThat(row.tyre()).isNull();
		assertThat(row.tyreAge()).isNull();
	}
}
