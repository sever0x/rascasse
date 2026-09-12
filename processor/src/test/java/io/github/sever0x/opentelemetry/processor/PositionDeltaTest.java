package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class PositionDeltaTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN_ID = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void firstPositionIsTheAnchor() {
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(1), 10));

		assertThat(leaderboard.readValue().positionDelta()).isEqualTo(0);
	}

	@Test
	void deltaIsAnchorMinusPosition() {
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(1), 10));
		leaderboard.readValue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(2), 6));
		EnrichedRow sixth = leaderboard.readValue();
		assertThat(sixth.positionDelta()).isEqualTo(4);

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, RUN_ID.plusSeconds(3), 12));
		EnrichedRow twelfth = leaderboard.readValue();
		assertThat(twelfth.positionDelta()).isEqualTo(-2);
	}
}
