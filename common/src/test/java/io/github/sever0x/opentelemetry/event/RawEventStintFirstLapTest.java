package io.github.sever0x.opentelemetry.event;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** The first lap of a stint and its pit stop travel in the envelope of a stint and take no room in any other record. */
class RawEventStintFirstLapTest {

	private static final Instant RUN = Instant.parse("2023-05-28T13:00:00Z");

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void aStintKeepsItsFirstLapOverTheWire() {
		RawEvent stint = RawEvent.ofStint(9094, RUN, RUN, mapper.readTree("{\"driver_number\":1}"), 56, false);

		RawEvent read = mapper.readValue(mapper.writeValueAsString(stint), RawEvent.class);

		assertThat(read).isEqualTo(stint);
		assertThat(read.driverNumber()).isEqualTo(1);
		assertThat(read.type()).isEqualTo("stints");
		assertThat(read.stintFirstLap()).isEqualTo(56);
		assertThat(read.stintPitStop()).isFalse();
	}

	@Test
	void anyOtherRecordDoesNotCarryTheField() {
		RawEvent position = RawEvent.of(9094, RUN, StreamType.POSITION, RUN, mapper.readTree("{\"driver_number\":1}"));

		String json = mapper.writeValueAsString(position);

		assertThat(json).doesNotContain("stintFirstLap").doesNotContain("stintPitStop");
		assertThat(mapper.readValue(json, RawEvent.class)).isEqualTo(position);
	}
}
