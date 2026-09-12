package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Four of the five sessions in the archive carry no {@code intervals} at all - OpenF1 has none for
 * practice or qualifying - so the topology must keep producing rows with that one field empty.
 */
class MissingStreamTest extends AbstractTopologyTest {

	private static final long PRACTICE = 9087;
	private static final Instant RUN = Instant.parse("2023-05-26T11:30:00.000Z");

	@Test
	void rowsStillFlowWhenIntervalsIsSilentAllSession() {
		drivers.pipeInput(String.valueOf(PRACTICE),
				RawEvents.roster(PRACTICE, RUN, 44, RUN, "HAM", "Lewis HAMILTON", "Mercedes", "6CD3BF"));
		position.pipeInput("44", RawEvents.position(PRACTICE, RUN, 44, RUN.plusSeconds(10), 3));
		stints.pipeInput("44", RawEvents.stints(PRACTICE, RUN, 44, RUN.plusSeconds(20), 1, 1, 12, "SOFT", 0));
		laps.pipeInput("44", RawEvents.laps(PRACTICE, RUN, 44, RUN.plusSeconds(30), 1, 84.0));
		laps.pipeInput("44", RawEvents.laps(PRACTICE, RUN, 44, RUN.plusSeconds(120), 2, 83.5));

		EnrichedRow row = leaderboard.readValuesToList().getLast();
		assertThat(row.code()).isEqualTo("HAM");
		assertThat(row.position()).isEqualTo(3);
		assertThat(row.tyre()).isEqualTo("SOFT");
		assertThat(row.tyreAge()).isEqualTo(1);
		assertThat(row.lastLap()).isEqualTo("1:24.000");
		assertThat(row.gapToLeader()).isNull();
	}
}
