package io.github.sever0x.opentelemetry.event;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The row's wire shape: the field names and order the contract fixes, and {@code Instant} as text. */
class EnrichedRowSerdeTest {

	private static final Instant RUN_ID = Instant.parse("2026-09-11T10:00:00.123Z");

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:00:05.500Z");

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void roundTripsAFullRow() {
		EnrichedRow row = new EnrichedRow(9094, 44, RUN_ID, 3, EVENT_TIME,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 1, "+3.201", 12, "1:24.594", "MEDIUM", 8);

		String json = mapper.writeValueAsString(row);

		assertThat(mapper.readValue(json, EnrichedRow.class)).isEqualTo(row);
	}

	@Test
	void roundTripsARosterOnlyRow() {
		EnrichedRow row = new EnrichedRow(9094, 44, RUN_ID, 1, EVENT_TIME,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", null, null, null, null, null, null, null);

		String json = mapper.writeValueAsString(row);
		EnrichedRow read = mapper.readValue(json, EnrichedRow.class);

		assertThat(read).isEqualTo(row);
		assertThat(read.position()).isNull();
		assertThat(read.positionDelta()).isNull();
		assertThat(read.gapToLeader()).isNull();
		assertThat(read.lapNumber()).isNull();
		assertThat(read.lastLap()).isNull();
		assertThat(read.tyre()).isNull();
		assertThat(read.tyreAge()).isNull();
	}

	@Test
	void writesTheContractFieldNamesInOrder() {
		EnrichedRow row = new EnrichedRow(9094, 44, RUN_ID, 3, EVENT_TIME,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 1, "+3.201", 12, "1:24.594", "MEDIUM", 8);

		JsonNode json = mapper.readTree(mapper.writeValueAsString(row));

		assertThat(json.propertyNames()).containsExactly(
				"sessionKey", "driverNumber", "runId", "version", "eventTime",
				"code", "fullName", "teamName", "teamColour",
				"position", "positionDelta", "gapToLeader", "lapNumber", "lastLap", "tyre", "tyreAge");
		assertThat(json.get("runId").isString()).isTrue();
		assertThat(json.get("runId").asString()).isEqualTo(RUN_ID.toString());
		assertThat(json.get("eventTime").isString()).isTrue();
		assertThat(json.get("eventTime").asString()).isEqualTo(EVENT_TIME.toString());
	}

	@Test
	void constructorRejectsANullRunIdOrEventTime() {
		assertThatThrownBy(() -> new EnrichedRow(9094, 44, null, 1, EVENT_TIME,
				null, null, null, null, null, null, null, null, null, null, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("runId");

		assertThatThrownBy(() -> new EnrichedRow(9094, 44, RUN_ID, 1, null,
				null, null, null, null, null, null, null, null, null, null, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("eventTime");
	}

	@Test
	void deserializationFailsWithoutRunId() {
		String json = """
				{"sessionKey":9094,"driverNumber":44,"version":1,
				"eventTime":"2023-05-28T13:00:05.500Z"}""";

		assertThatThrownBy(() -> mapper.readValue(json, EnrichedRow.class))
				.isInstanceOf(DatabindException.class);
	}
}
