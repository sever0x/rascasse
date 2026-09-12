package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import org.apache.kafka.common.serialization.Serde;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class ProcessorSerdesTest {

	@Test
	void rawEventWithPayloadRoundTrips() {
		Serde<RawEvent> serde = ProcessorSerdes.rawEvent();
		ObjectNode payload = JsonMapper.builder().build().createObjectNode();
		payload.put("driver_number", 44);
		payload.put("position", 3);
		RawEvent event = RawEvent.of(9094, Instant.parse("2023-05-28T13:00:00Z"), StreamType.POSITION,
				Instant.parse("2023-05-28T13:00:05Z"), payload);

		byte[] bytes = serde.serializer().serialize("position.raw", event);

		assertThat(serde.deserializer().deserialize("position.raw", bytes)).isEqualTo(event);
	}

	@Test
	void driverStateRoundTrips() {
		Serde<DriverState> serde = ProcessorSerdes.driverState();
		DriverState state = new DriverState(Instant.parse("2023-05-28T13:00:00Z"), 2,
				Instant.parse("2023-05-28T13:00:05Z"), "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2",
				3, 5, Instant.parse("2023-05-28T13:00:05Z"));

		byte[] bytes = serde.serializer().serialize("driver-state", state);

		assertThat(serde.deserializer().deserialize("driver-state", bytes)).isEqualTo(state);
	}

	@Test
	void enrichedRowRoundTrips() {
		Serde<EnrichedRow> serde = ProcessorSerdes.enrichedRow();
		EnrichedRow row = new EnrichedRow(9094, 44, Instant.parse("2023-05-28T13:00:00Z"), 1,
				Instant.parse("2023-05-28T13:00:05Z"), "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2",
				3, 2, null, null, null, null, null);

		byte[] bytes = serde.serializer().serialize("leaderboard.enriched", row);

		assertThat(serde.deserializer().deserialize("leaderboard.enriched", bytes)).isEqualTo(row);
	}
}
