package io.github.sever0x.opentelemetry.replay;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** The body of GET /replay/{key} is a contract serving parses; check its shape, not just its type. */
class BroadcastStateJsonTest {

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void carriesPhaseLowercaseAndTheDerivedRunningFlag() {
		String json = mapper.writeValueAsString(
				new BroadcastState(BroadcastPhase.RUNNING, Instant.parse("2026-09-06T09:00:00Z"), null));

		assertThat(json).contains("\"phase\":\"running\"").contains("\"running\":true");
	}

	@Test
	void idleIsTheAbsenceOfABroadcast() {
		String json = mapper.writeValueAsString(BroadcastState.idle());

		assertThat(json).contains("\"phase\":\"idle\"").contains("\"running\":false");
	}
}
