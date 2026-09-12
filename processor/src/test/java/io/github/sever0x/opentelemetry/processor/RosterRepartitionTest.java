package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code TopologyTestDriver} runs one partition, so it cannot catch a roster/position
 * co-partitioning mismatch - that is {@code ProcessorTopologyIT}, on the real twenty-partition
 * topics. This only checks that the re-key into {@code roster} still reaches {@code EnrichProcessor}.
 */
class RosterRepartitionTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN_ID = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void sessionKeyedRosterNamesTheRow() {
		drivers.pipeInput(String.valueOf(SESSION_KEY),
				RawEvents.roster(SESSION_KEY, RUN_ID, 44, RUN_ID, "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2"));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.fullName()).isEqualTo("Lewis Hamilton");
	}
}
