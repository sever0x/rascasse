package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code interval} - the gap to the car ahead - arrives in the same three shapes as
 * {@code gap_to_leader}: a number, a "+N LAP(S)" string and null. The row carries it as text by the
 * same rule.
 */
class IntervalShapeTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void numberIsPrefixedWithPlus() {
		intervals.pipeInput("44", RawEvents.intervalsWithInterval(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 27.9, 1.234));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.interval()).isEqualTo("+1.234");
		assertThat(row.gapToLeader()).isEqualTo("+27.9");
	}

	@Test
	void zeroBecomesNull() {
		intervals.pipeInput("44", RawEvents.intervalsWithInterval(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 3.0, 0.0));

		assertThat(leaderboard.readValue().interval()).isNull();
	}

	@Test
	void stringStaysAsIs() {
		intervals.pipeInput("18", RawEvents.intervalsWithInterval(SESSION_KEY, RUN, 18, RUN.plusSeconds(1), 50.0, "+1 LAP"));

		assertThat(leaderboard.readValue().interval()).isEqualTo("+1 LAP");
	}

	@Test
	void nullStaysNull() {
		intervals.pipeInput("44", RawEvents.intervalsWithInterval(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 5.5, null));
		intervals.pipeInput("44", RawEvents.intervalsWithInterval(SESSION_KEY, RUN, 44, RUN.plusSeconds(2), 5.5, 1.2));
		intervals.pipeInput("44", RawEvents.intervalsWithInterval(SESSION_KEY, RUN, 44, RUN.plusSeconds(3), 5.5, null));

		// The last interval the viewer saw is no longer true once a record carries none, so the field
		// is cleared rather than kept.
		assertThat(leaderboard.readValuesToList())
				.extracting(EnrichedRow::interval)
				.containsExactly(null, "+1.2", null);
	}
}
