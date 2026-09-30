package io.github.sever0x.opentelemetry.event;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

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
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 1, "+3.201", 12, "1:24.594", "MEDIUM", 8,
				null, null, null, null, null, null, null, null, null, null, null, null);

		String json = mapper.writeValueAsString(row);

		assertThat(mapper.readValue(json, EnrichedRow.class)).isEqualTo(row);
	}

	@Test
	void roundTripsARosterOnlyRow() {
		EnrichedRow row = new EnrichedRow(9094, 44, RUN_ID, 1, EVENT_TIME,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", null, null, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);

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
	void roundTripsTheNewFields() {
		EnrichedRow row = fullRow();

		String json = mapper.writeValueAsString(row);
		EnrichedRow read = mapper.readValue(json, EnrichedRow.class);

		assertThat(read).isEqualTo(row);
		assertThat(read.interval()).isEqualTo("+0.000");
		assertThat(read.segments1()).containsExactly(2064, 2048, 2048, 2048, 2048, 2048);
		assertThat(read.stSpeed()).isEqualTo(250);
		assertThat(read.pitStops()).isEqualTo(1);
		assertThat(read.pitOutLap()).isFalse();
	}

	@Test
	void segmentsListRoundTripsNullElementsAsZero() {
		String json = """
				{"sessionKey":9094,"driverNumber":1,"runId":"2026-09-11T10:00:00.123Z","version":1,
				"eventTime":"2023-05-28T13:00:05.500Z",
				"segments1":[2049,null,2051],"segments2":[null],"segments3":null}""";

		EnrichedRow read = mapper.readValue(json, EnrichedRow.class);

		assertThat(read.segments1()).containsExactly(2049, 0, 2051);
		assertThat(read.segments2()).containsExactly(0);
		assertThat(read.segments3()).isNull();
		assertThat(mapper.readValue(mapper.writeValueAsString(read), EnrichedRow.class)).isEqualTo(read);
	}

	@Test
	void writesTheContractFieldNamesInOrderIncludingTheNewOnes() {
		EnrichedRow row = fullRow();

		JsonNode json = mapper.readTree(mapper.writeValueAsString(row));

		assertThat(json.propertyNames()).containsExactly(
				"sessionKey", "driverNumber", "runId", "version", "eventTime",
				"code", "fullName", "teamName", "teamColour",
				"position", "positionDelta", "gapToLeader", "lapNumber", "lastLap", "tyre", "tyreAge",
				"interval", "sector1", "sector2", "sector3", "segments1", "segments2", "segments3",
				"i1Speed", "i2Speed", "stSpeed", "pitStops", "pitOutLap");
		assertThat(json.get("runId").isString()).isTrue();
		assertThat(json.get("runId").asString()).isEqualTo(RUN_ID.toString());
		assertThat(json.get("eventTime").isString()).isTrue();
		ContractJson.assertMatchesGolden(row, "enriched-row-full.json");
	}

	@Test
	void constructorRejectsANullRunIdOrEventTime() {
		assertThatThrownBy(() -> new EnrichedRow(9094, 44, null, 1, EVENT_TIME,
				null, null, null, null, null, null, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("runId");

		assertThatThrownBy(() -> new EnrichedRow(9094, 44, RUN_ID, 1, null,
				null, null, null, null, null, null, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null))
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

	/** Driver 1 on lap 57, the lap after the stop: the row shows lap 56, the out-lap, in full. */
	private static EnrichedRow fullRow() {
		return new EnrichedRow(9094, 1, RUN_ID, 412, Instant.parse("2023-05-28T14:17:28.558Z"),
				"VER", "Max VERSTAPPEN", "Red Bull Racing", "3671C6", 1, 0, "+0.000", 57, "1:46.131",
				"INTERMEDIATE", 1,
				"+0.000", "30.769", "48.885", "26.477",
				List.of(2064, 2048, 2048, 2048, 2048, 2048),
				List.of(2048, 2048, 2048, 2048, 2048, 2048, 2048, 2048, 2048, 2048),
				List.of(2048, 2048, 2048, 2048, 2048),
				104, 137, 250, 1, false);
	}
}
