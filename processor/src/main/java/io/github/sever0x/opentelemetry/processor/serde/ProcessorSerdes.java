package io.github.sever0x.opentelemetry.processor.serde;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import org.apache.kafka.common.serialization.Serde;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

/**
 * The three JSON serdes the topology reads and writes: {@link RawEvent} off the input topics,
 * {@link DriverState} in the {@code driver-state} changelog, and {@link EnrichedRow} onto
 * {@code leaderboard.enriched}. Each uses the serde's own default {@code JsonMapper} rather than a
 * Boot-configured one, since Kafka Streams builds the topology before the application context finishes
 * wiring beans.
 *
 * <p>{@code noTypeInfo()} and {@code ignoreTypeHeaders()} keep the wire format plain JSON: no
 * {@code __TypeId__} header and no embedded class name, so a record written here reads back the same
 * way a plain {@code JsonNode} consumer or the REST layer would see it.
 */
public final class ProcessorSerdes {

	private ProcessorSerdes() {
	}

	public static Serde<RawEvent> rawEvent() {
		return new JacksonJsonSerde<>(RawEvent.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<DriverState> driverState() {
		return new JacksonJsonSerde<>(DriverState.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<EnrichedRow> enrichedRow() {
		return new JacksonJsonSerde<>(EnrichedRow.class).noTypeInfo().ignoreTypeHeaders();
	}
}
