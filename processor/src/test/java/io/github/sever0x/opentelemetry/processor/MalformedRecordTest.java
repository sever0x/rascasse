package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A record that deserializes but carries a field this build cannot read must not kill the stream
 * thread. The dead-letter topic does not cover these: it catches deserialization, and these records
 * deserialize. Each test therefore also feeds a good record afterwards - that is what proves the
 * topology is still processing rather than dead.
 */
class MalformedRecordTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void rosterWithoutADriverNumberIsDroppedAndTheTopologySurvives() {
		drivers.pipeInput(String.valueOf(SESSION_KEY), RawEvents.rosterWithoutDriverNumber(SESSION_KEY, RUN, RUN));

		assertThat(leaderboard.isEmpty()).isTrue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 6));
		assertThat(leaderboard.readValue().position()).isEqualTo(6);
	}

	@Test
	void rosterWithANonNumericDriverNumberIsDroppedAndTheTopologySurvives() {
		drivers.pipeInput(String.valueOf(SESSION_KEY), RawEvents.rosterWithRawDriverNumber(SESSION_KEY, RUN, RUN, "P3"));

		assertThat(leaderboard.isEmpty()).isTrue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 6));
		assertThat(leaderboard.readValue().position()).isEqualTo(6);
	}

	@Test
	void positionWithANonNumericPositionKeepsTheLastPositionAndReEmitsIt() {
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN, 44, RUN.plusSeconds(1), 6));
		assertThat(leaderboard.readValue().position()).isEqualTo(6);

		position.pipeInput("44", RawEvents.positionWithRawPosition(SESSION_KEY, RUN, 44, RUN.plusSeconds(2), "P3"));

		// Nothing changed, so the row goes out again unchanged - the rule a record refused by a mark
		// follows too. The malformed value must not overwrite a position the viewer can already see.
		EnrichedRow reEmitted = leaderboard.readValue();
		assertThat(reEmitted.position()).isEqualTo(6);
		assertThat(reEmitted.version()).isEqualTo(1);

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN, 44, RUN.plusSeconds(3), 4));
		EnrichedRow next = leaderboard.readValue();
		assertThat(next.position()).isEqualTo(4);
		assertThat(next.version()).isEqualTo(2);
	}

	@Test
	void recordOfAnUnknownTypeIsDroppedAndTheTopologySurvives() {
		position.pipeInput("44", RawEvents.ofUnknownType(SESSION_KEY, RUN, 44, RUN.plusSeconds(1)));

		assertThat(leaderboard.isEmpty()).isTrue();

		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN, 44, RUN.plusSeconds(2), 6));
		assertThat(leaderboard.readValue().position()).isEqualTo(6);
	}
}
