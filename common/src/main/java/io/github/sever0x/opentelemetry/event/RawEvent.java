package io.github.sever0x.opentelemetry.event;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.Objects;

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
 * <p><b>Why the run needs an id.</b> One session can be broadcast more than once, and a second run
 * replays the same timeline from the start. A reader that rejects stale deliveries by event time
 * would call every record of that run "from the past". On the pair {@code (runId, eventTime)} a
 * later run wins on the first element whatever its event time, so two runs cannot interleave.
 *
 * <p>It is the broadcast's wall-clock start rather than a UUID, because the comparison needs
 * older and newer to be defined. It inherits what wall clocks are weak at: a step backwards during
 * a broadcast makes the next run look older than the one before it.
 *
 * <p>{@code runId} is never {@code null}: the compact constructor rejects it, and a record read
 * without one fails to deserialize instead of silently comparing as the oldest possible run.
 */
public record RawEvent(
		long sessionKey,
		Instant runId,
		Integer driverNumber,
		String type,
		Instant eventTime,
		JsonNode payload
) {

	public RawEvent {
		Objects.requireNonNull(runId, "runId");
	}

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
