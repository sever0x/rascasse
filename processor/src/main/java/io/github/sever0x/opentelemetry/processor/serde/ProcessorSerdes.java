package io.github.sever0x.opentelemetry.processor.serde;

import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.processor.session.SessionStoreValue;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import io.github.sever0x.opentelemetry.processor.topology.LapProgressValue;
import org.apache.kafka.common.serialization.Serde;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

/**
 * The JSON serdes the topology reads and writes: {@link RawEvent} off the input topics,
 * {@link DriverState} and {@link SessionStoreValue} in the changelogs of {@code driver-state} and
 * {@code session-state}, {@link SessionResults} in the {@code session-results} changelog and on
 * {@code session.results}, {@link LapProgressValue} in the {@code lap-progress} changelog,
 * {@link BroadcastTick} off {@code broadcast.clock}, and {@link EnrichedRow}, {@link SessionState},
 * {@link FeedEvent} and {@link LapProgress} on their topics. Each uses the serde's own default {@code JsonMapper} rather than a
 * Boot-configured one, since Kafka Streams builds the topology before the application context finishes
 * wiring beans.
 *
 * <p>{@code noTypeInfo()} and {@code ignoreTypeHeaders()} keep the wire format plain JSON: no
 * {@code __TypeId__} header and no embedded class name, so a record written here reads back the same
 * way a plain {@code JsonNode} consumer or the REST layer would see it. Replay's serializer stamps
 * {@code __TypeId__} on each tick; ignoring it reads the tick as {@link BroadcastTick} whatever the
 * header names.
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

	public static Serde<SessionStoreValue> sessionStoreValue() {
		return new JacksonJsonSerde<>(SessionStoreValue.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<SessionState> sessionState() {
		return new JacksonJsonSerde<>(SessionState.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<FeedEvent> feedEvent() {
		return new JacksonJsonSerde<>(FeedEvent.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<SessionResults> sessionResults() {
		return new JacksonJsonSerde<>(SessionResults.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<BroadcastTick> broadcastTick() {
		return new JacksonJsonSerde<>(BroadcastTick.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<LapProgressValue> lapProgressValue() {
		return new JacksonJsonSerde<>(LapProgressValue.class).noTypeInfo().ignoreTypeHeaders();
	}

	public static Serde<LapProgress> lapProgress() {
		return new JacksonJsonSerde<>(LapProgress.class).noTypeInfo().ignoreTypeHeaders();
	}
}
