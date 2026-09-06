package io.github.sever0x.opentelemetry.event;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.time.Instant;

/**
 * The Kafka contract for one replayed OpenF1 record
 *
 * <ul>
 *   <li>{@code sessionKey} - the session being replayed; the routing key for SESSION-keyed streams.</li>
 *   <li>{@code runId} - which broadcast of that session produced the record. See below.</li>
 *   <li>{@code driverNumber} - {@code null} for SESSION-keyed streams (weather, race_control, ...);
 *       the routing key for DRIVER-keyed streams.</li>
 *   <li>{@code type} - the {@link StreamType#id()} string ("car_data", "position", ...), so the
 *       processor can branch on event kind without depending on the topic.</li>
 *   <li>{@code eventTime} - the record's moment on the timeline. STATIC records carry no time of their
 *       own, so the snapshot fired before the broadcast stamps them all with the session start.</li>
 *   <li>{@code payload} - the raw OpenF1 record, as-is.</li>
 * </ul>
 *
 * <p><b>Why the run needs an id.</b> One session can be broadcast more than once, and the second run
 * replays the same timeline from the start. A reader that keeps state per driver - serving's
 * leaderboard - compares event times to reject stale deliveries, and by that rule every record of a
 * new run is "from the past". The pair {@code (runId, eventTime)} restores the order: a later run
 * wins on the first element whatever its event time, so the two runs cannot interleave.
 *
 * <p>It is the broadcast's wall-clock start, not a UUID, because the comparison needs "older/newer"
 * to be defined. That does inherit the weakness of wall clocks: an NTP step backwards during a
 * broadcast would make the next run look older than the one before it.
 *
 * <p>{@code null} for records produced before this field existed. Readers must treat that as the
 * oldest possible run rather than as an unknown - {@code null} propagating into a comparison is how
 * a read-model wedges silently.
 */
public record RawEvent(
		long sessionKey,
		@Nullable Instant runId,
		Integer driverNumber,
		String type,
		Instant eventTime,
		JsonNode payload
) {

	/**
	 * Builds an envelope from a raw OpenF1 record, deriving {@code driverNumber} (only for DRIVER-keyed
	 * streams) and the {@code type} id from the {@link StreamType}.
	 */
	public static RawEvent of(long sessionKey, Instant runId, StreamType type, Instant eventTime, JsonNode payload) {
		return new RawEvent(sessionKey, runId, driverNumber(type, payload), type.id(), eventTime, payload);
	}

	private static Integer driverNumber(StreamType type, JsonNode payload) {
		if (type.partitionKey() != StreamType.PartKey.DRIVER) {
			return null;
		}
		JsonNode value = payload.get(StreamType.PartKey.DRIVER.field());
		return value != null && !value.isNull() ? value.asInt() : null;
	}
}
