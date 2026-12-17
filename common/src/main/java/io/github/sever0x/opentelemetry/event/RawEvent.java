package io.github.sever0x.opentelemetry.event;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import jakarta.annotation.Nullable;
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
 *   <li>{@code stintFirstLap} - only on {@code stints}: the first lap driven on the stint's tyre. Replay
 *       finds it among the driver's laps, because {@code lap_start} names that lap in most sessions and
 *       the lap before it in others. {@code null}, and absent from the JSON, on every other stream.</li>
 * </ul>
 *
 * <p><b>Why the run needs an id.</b> One session can be broadcast more than once, and a second run
 * replays the same timeline from the start. A reader that rejects stale deliveries by event time
 * alone would call every record of that run "from the past". A reader guards by {@code runId}
 * first: a newer run resets what it holds for the key, an older one is dropped outright, and only
 * within one run does a per-type rule decide whether a record moves its state forward.
 *
 * <p>It is a time rather than a UUID, because the comparison needs older and newer to be defined:
 * the broadcast's start, truncated to milliseconds, and never below the previous run of the same
 * session plus one millisecond. The limit: replay keeps that previous run in memory, so after a
 * replay restart a clock stepped backwards still mints an id older than the last run.
 *
 * <p>{@code runId} is never {@code null}: the compact constructor rejects it, and a record read
 * without one fails to deserialize.
 */
public record RawEvent(
		long sessionKey,
		Instant runId,
		Integer driverNumber,
		String type,
		Instant eventTime,
		JsonNode payload,
		@JsonInclude(JsonInclude.Include.NON_NULL) @Nullable Integer stintFirstLap
) {

	public RawEvent {
		Objects.requireNonNull(runId, "runId");
	}

	/**
	 * Builds an envelope from a raw OpenF1 record, deriving {@code driverNumber} (only for DRIVER-keyed
	 * streams) and the {@code type} id from the {@link StreamType}.
	 */
	public static RawEvent of(long sessionKey, Instant runId, StreamType type, Instant eventTime, JsonNode payload) {
		return new RawEvent(sessionKey, runId, driverNumber(type, payload), type.id(), eventTime, payload, null);
	}

	/** The envelope of a {@code stints} record, with the first lap on its tyre. */
	public static RawEvent ofStint(long sessionKey, Instant runId, Instant eventTime, JsonNode payload, @Nullable Integer stintFirstLap) {
		return new RawEvent(sessionKey, runId, driverNumber(StreamType.STINTS, payload), StreamType.STINTS.id(), eventTime, payload, stintFirstLap);
	}

	private static Integer driverNumber(StreamType type, JsonNode payload) {
		if (type.partitionKey() != StreamType.PartKey.DRIVER) {
			return null;
		}
		JsonNode value = payload.get(StreamType.PartKey.DRIVER.field());
		return value != null && !value.isNull() ? value.asInt() : null;
	}
}
