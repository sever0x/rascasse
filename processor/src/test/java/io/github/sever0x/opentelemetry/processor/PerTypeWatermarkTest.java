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
}
