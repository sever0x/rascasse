package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class StoreKeyIsolationTest extends AbstractTopologyTest {

	private static final Instant RUN_ID = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void sameDriverInTwoSessionsKeepsTwoStates() {
		Instant t1 = RUN_ID.plusSeconds(10);
		Instant t2 = RUN_ID.plusSeconds(20);

		position.pipeInput("1", RawEvents.position(9094, RUN_ID, 1, t1, 2));
		position.pipeInput("1", RawEvents.position(9090, RUN_ID, 1, t2, 7));

		EnrichedRow first = leaderboard.readValue();
		EnrichedRow second = leaderboard.readValue();

		assertThat(first.sessionKey()).isEqualTo(9094);
		assertThat(first.position()).isEqualTo(2);
		assertThat(second.sessionKey()).isEqualTo(9090);
		assertThat(second.position()).isEqualTo(7);
	}

	@Test
	void outputKeyIsSessionColonDriver() {
		position.pipeInput("1", RawEvents.position(9094, RUN_ID, 1, RUN_ID.plusSeconds(5), 2));

		assertThat(leaderboard.readKeyValue().key).isEqualTo("9094:1");
	}
}
