package io.github.sever0x.opentelemetry.event;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A record without a run id cannot exist: not built by hand, not read off the wire. */
class RawEventRunIdTest {

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void constructorRejectsANullRunId() {
		assertThatThrownBy(() -> new RawEvent(9094, null, 1, StreamType.POSITION.id(),
				Instant.parse("2023-05-28T13:00:00Z"), mapper.readTree("{}"), null, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("runId");
	}

	@Test
	void deserializationFailsWithoutRunId() {
		String json = """
				{"sessionKey":9094,"driverNumber":1,"type":"position",
				"eventTime":"2023-05-28T13:00:00Z","payload":{"driver_number":1}}""";

		assertThatThrownBy(() -> mapper.readValue(json, RawEvent.class))
				.isInstanceOf(DatabindException.class);
	}
}
