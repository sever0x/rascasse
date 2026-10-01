package io.github.sever0x.opentelemetry.processor;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code gap_to_leader} arrives as three different things in one race - a number, one of several
 * "+N LAP(S)" strings, and null - so the row carries it as text and never parses it.
 */
class GapToLeaderShapeTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void aNumberIsPrefixedWithAPlus() {
		intervals.pipeInput("44", RawEvents.intervals(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 27.9));

		assertThat(leaderboard.readValue().gapToLeader()).isEqualTo("+27.900");
	}

	@Test
	void theLeadersZeroGapBecomesNull() {
		// The leader carries 0 for the whole race. "+0.0" against the name at the top of the table
		// reads as a gap to itself, so the row says nothing instead.
		intervals.pipeInput("1", RawEvents.intervals(SESSION_KEY, RUN, 1, RUN.plusSeconds(1), 0));

		assertThat(leaderboard.isEmpty()).isTrue();
	}

	@Test
	void aLappedCarKeepsTheStringOpenF1Sent() {
		intervals.pipeInput("18", RawEvents.intervalsLapped(SESSION_KEY, RUN, 18, RUN.plusSeconds(1), "+1 LAP"));
		assertThat(leaderboard.readValue().gapToLeader()).isEqualTo("+1 LAP");

		intervals.pipeInput("20", RawEvents.intervalsLapped(SESSION_KEY, RUN, 20, RUN.plusSeconds(2), "+2 LAPS"));
		assertThat(leaderboard.readValue().gapToLeader()).isEqualTo("+2 LAPS");

		intervals.pipeInput("2", RawEvents.intervalsLapped(SESSION_KEY, RUN, 2, RUN.plusSeconds(3), "+3 LAPS"));
		assertThat(leaderboard.readValue().gapToLeader()).isEqualTo("+3 LAPS");
	}

	@Test
	void aRecordWithoutAGapLeavesTheFieldEmpty() {
		intervals.pipeInput("44", RawEvents.intervals(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 5.5));
		assertThat(leaderboard.readValue().gapToLeader()).isEqualTo("+5.500");

		intervals.pipeInput("44", RawEvents.intervalsWithoutGap(SESSION_KEY, RUN, 44, RUN.plusSeconds(2)));

		// Nothing to show is not the same as nothing changed: the gap the viewer saw is no longer
		// true, so the field is cleared and the row goes out again.
		assertThat(leaderboard.readValue().gapToLeader()).isNull();
	}
}
