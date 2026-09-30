package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import io.github.sever0x.opentelemetry.processor.topology.LapReveal;
import org.apache.kafka.common.serialization.Serde;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.List;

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
		Instant runId = Instant.parse("2023-05-28T13:00:00Z");
		Instant eventTime = Instant.parse("2023-05-28T13:00:05Z");
		// Every field filled, including the ones only the changelog ever sees: a serde that drops one
		// of them loses state a restart cannot rebuild.
		DriverState state = DriverState.initial(runId).toBuilder()
				.changedAt(eventTime)
				.code("HAM").fullName("Lewis Hamilton").teamName("Mercedes").teamColour("27F4D2")
				.position(3).positionAnchor(5).positionAt(eventTime)
				.gapToLeader("+1.5").interval("+0.8").intervalsAt(eventTime)
				.lapNumber(12).pitOutLap(false)
				.heldLap(new LapReveal.HeldLap(12, 84.594, 20.1, 40.2, 24.294,
						List.of(2049, 0), List.of(2051), List.of(2064), 200, 180, 290))
				.revealed(new LapReveal.Revealed("1:24.100", "20.000", "40.000", "24.100",
						List.of(2048), List.of(2049), List.of(2048, 2048), 199, 181, 288))
				.stint(2, 10, "HARD", 3)
				.build();

		byte[] bytes = serde.serializer().serialize("driver-state", state);

		assertThat(serde.deserializer().deserialize("driver-state", bytes)).isEqualTo(state);
	}

	@Test
	void enrichedRowRoundTrips() {
		Serde<EnrichedRow> serde = ProcessorSerdes.enrichedRow();
		EnrichedRow row = new EnrichedRow(9094, 44, Instant.parse("2023-05-28T13:00:00Z"), 1,
				Instant.parse("2023-05-28T13:00:05Z"), "HAM", "Lewis Hamilton", "Mercedes", "#27F4D2",
				3, 2, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);

		byte[] bytes = serde.serializer().serialize("leaderboard.enriched", row);

		assertThat(serde.deserializer().deserialize("leaderboard.enriched", bytes)).isEqualTo(row);
	}
}
