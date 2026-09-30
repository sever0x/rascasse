package io.github.sever0x.opentelemetry.event;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static io.github.sever0x.opentelemetry.event.ContractJson.MAPPER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The wire shape of {@code broadcast.clock}, against the golden file. */
class BroadcastTickSerdeTest {

	private static final Instant RUN_ID = Instant.parse("2026-09-11T10:00:00.123Z");

	@Test
	void roundTripsATick() {
		BroadcastTick tick = new BroadcastTick(9094, RUN_ID, Instant.parse("2023-05-28T13:45:37.485Z"));

		assertThat(MAPPER.readValue(MAPPER.writeValueAsString(tick), BroadcastTick.class)).isEqualTo(tick);
		ContractJson.assertMatchesGolden(tick, "broadcast-tick.json");
	}

	@Test
	void constructorRejectsANullRunIdOrPlayhead() {
		assertThatThrownBy(() -> new BroadcastTick(9094, null, Instant.EPOCH))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("runId");

		assertThatThrownBy(() -> new BroadcastTick(9094, RUN_ID, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("playhead");
	}
}
