package io.github.sever0x.opentelemetry.event;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import tools.jackson.databind.JsonNode;

import java.time.Instant;

/**
 * The Kafka contract for one replayed OpenF1 record (DESIGN-phase2-replay §5.1). Lives in {@code common}
 * because the future stream-processor deserializes the very same envelope.
 *
 * <ul>
 *   <li>{@code sessionKey} - the session being replayed; the routing key for SESSION-keyed streams.</li>
 *   <li>{@code driverNumber} - {@code null} for SESSION-keyed streams (weather, race_control, ...);
 *       the routing key for DRIVER-keyed streams.</li>
 *   <li>{@code type} - the {@link StreamType#id()} string ("car_data", "position", ...), so the
 *       processor can branch on event kind without depending on the topic.</li>
 *   <li>{@code eventTime} - the record's moment on the timeline; {@code null} only for STATIC snapshots
 *       fired before the broadcast starts.</li>
 *   <li>{@code payload} - the raw OpenF1 record, as-is.</li>
 * </ul>
 */
public record RawEvent(
		long sessionKey,
		Integer driverNumber,
		String type,
		Instant eventTime,
		JsonNode payload
) {

	/**
	 * Builds an envelope from a raw OpenF1 record, deriving {@code driverNumber} (only for DRIVER-keyed
	 * streams) and the {@code type} id from the {@link StreamType}.
	 */
	public static RawEvent of(long sessionKey, StreamType type, Instant eventTime, JsonNode payload) {
		return new RawEvent(sessionKey, driverNumber(type, payload), type.id(), eventTime, payload);
	}

	private static Integer driverNumber(StreamType type, JsonNode payload) {
		if (type.partitionKey() != StreamType.PartKey.DRIVER) {
			return null;
		}
		JsonNode value = payload.get(StreamType.PartKey.DRIVER.field());
		return value != null && !value.isNull() ? value.asInt() : null;
	}
}
