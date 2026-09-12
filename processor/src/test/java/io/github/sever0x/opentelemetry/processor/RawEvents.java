package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;

/** Builds {@link RawEvent}s for {@code position} and {@code drivers} the way replay produces them. */
final class RawEvents {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();

	private RawEvents() {
	}

	static RawEvent position(long sessionKey, Instant runId, int driverNumber, Instant eventTime, Integer position) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", driverNumber);
		if (position != null) {
			payload.put("position", position);
		}
		payload.put("date", eventTime.toString());
		return RawEvent.of(sessionKey, runId, StreamType.POSITION, eventTime, payload);
	}

	static RawEvent roster(long sessionKey, Instant runId, int driverNumber, Instant eventTime,
			String code, String fullName, String teamName, String teamColour) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", driverNumber);
		putOrNull(payload, "name_acronym", code);
		putOrNull(payload, "full_name", fullName);
		putOrNull(payload, "team_name", teamName);
		putOrNull(payload, "team_colour", teamColour);
		return RawEvent.of(sessionKey, runId, StreamType.DRIVERS, eventTime, payload);
	}

	/** A {@code drivers} record with no driver number at all - the record {@code EnrichProcessor} must drop. */
	static RawEvent rosterWithoutDriverNumber(long sessionKey, Instant runId, Instant eventTime) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("full_name", "Nobody");
		return RawEvent.of(sessionKey, runId, StreamType.DRIVERS, eventTime, payload);
	}

	/**
	 * A {@code drivers} record whose driver number is not a number. OpenF1 has sent strings in numeric
	 * fields, and such a record deserializes: only the topology can refuse it.
	 */
	static RawEvent rosterWithRawDriverNumber(long sessionKey, Instant runId, Instant eventTime, String rawDriverNumber) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", rawDriverNumber);
		payload.put("full_name", "Nobody");
		return RawEvent.of(sessionKey, runId, StreamType.DRIVERS, eventTime, payload);
	}

	/** A {@code position} record whose position is not a number; the envelope still carries the driver. */
	static RawEvent positionWithRawPosition(long sessionKey, Instant runId, int driverNumber, Instant eventTime, String rawPosition) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", driverNumber);
		payload.put("position", rawPosition);
		payload.put("date", eventTime.toString());
		return RawEvent.of(sessionKey, runId, StreamType.POSITION, eventTime, payload);
	}

	/** A record carrying a stream id this build does not know; it deserializes and reaches the processor. */
	static RawEvent ofUnknownType(long sessionKey, Instant runId, int driverNumber, Instant eventTime) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", driverNumber);
		return new RawEvent(sessionKey, runId, driverNumber, "no_such_stream", eventTime, payload);
	}

	private static void putOrNull(ObjectNode payload, String field, String value) {
		if (value != null) {
			payload.put(field, value);
		} else {
			payload.putNull(field);
		}
	}
}
