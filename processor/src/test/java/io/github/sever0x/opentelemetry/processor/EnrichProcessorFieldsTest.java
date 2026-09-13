package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class EnrichProcessorFieldsTest extends AbstractTopologyTest {

	private static final long SESSION_KEY = 9094;
	private static final Instant RUN_ID = Instant.parse("2023-05-28T13:00:00.000Z");

	@Test
	void rosterRecordFillsIdentityFields() {
		drivers.pipeInput(String.valueOf(SESSION_KEY),
				RawEvents.roster(SESSION_KEY, RUN_ID, 44, RUN_ID, "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2"));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.code()).isEqualTo("HAM");
		assertThat(row.fullName()).isEqualTo("Lewis Hamilton");
		assertThat(row.teamName()).isEqualTo("Mercedes");
		assertThat(row.teamColour()).isEqualTo("#27F4D2");
		assertThat(row.version()).isEqualTo(1);
	}

	@Test
	void positionRecordFillsPositionAndZeroDelta() {
		Instant eventTime = RUN_ID.plusSeconds(60);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, eventTime, 3));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.position()).isEqualTo(3);
		assertThat(row.positionDelta()).isEqualTo(0);
		assertThat(row.version()).isEqualTo(1);
	}

	@Test
	void rosterThenPositionGiveOneRowWithBoth() {
		drivers.pipeInput(String.valueOf(SESSION_KEY),
				RawEvents.roster(SESSION_KEY, RUN_ID, 44, RUN_ID, "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2"));
		leaderboard.readValue();

		Instant eventTime = RUN_ID.plusSeconds(60);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, eventTime, 3));

		EnrichedRow row = leaderboard.readValue();
		assertThat(row.code()).isEqualTo("HAM");
		assertThat(row.position()).isEqualTo(3);
		assertThat(row.version()).isEqualTo(2);
	}

	@Test
	void rowCarriesTheEventTimeOfTheEmittingRecord() {
		Instant eventTime = RUN_ID.plusSeconds(60);
		position.pipeInput("44", RawEvents.position(SESSION_KEY, RUN_ID, 44, eventTime, 3));

		assertThat(leaderboard.readValue().eventTime()).isEqualTo(eventTime);
	}
}
