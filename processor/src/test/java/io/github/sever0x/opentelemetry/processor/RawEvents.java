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
		return new RawEvent(sessionKey, runId, driverNumber, "no_such_stream", eventTime, payload, null, null);
	}

	/** An {@code intervals} record whose gap is a number, as OpenF1 sends it for most of a race. */
	static RawEvent intervals(long sessionKey, Instant runId, int driverNumber, Instant eventTime, double gapToLeader) {
		ObjectNode payload = intervalsPayload(sessionKey, driverNumber, eventTime);
		payload.put("gap_to_leader", gapToLeader);
		return RawEvent.of(sessionKey, runId, StreamType.INTERVALS, eventTime, payload);
	}

	/** An {@code intervals} record whose gap is one of the strings OpenF1 sends for a lapped car. */
	static RawEvent intervalsLapped(long sessionKey, Instant runId, int driverNumber, Instant eventTime, String gapToLeader) {
		ObjectNode payload = intervalsPayload(sessionKey, driverNumber, eventTime);
		payload.put("gap_to_leader", gapToLeader);
		return RawEvent.of(sessionKey, runId, StreamType.INTERVALS, eventTime, payload);
	}

	/** An {@code intervals} record with no gap at all - 66 of the race's 30074 records look like this. */
	static RawEvent intervalsWithoutGap(long sessionKey, Instant runId, int driverNumber, Instant eventTime) {
		ObjectNode payload = intervalsPayload(sessionKey, driverNumber, eventTime);
		payload.putNull("gap_to_leader");
		return RawEvent.of(sessionKey, runId, StreamType.INTERVALS, eventTime, payload);
	}

	/**
	 * An {@code intervals} record with a numeric gap and an interval to the car ahead, which OpenF1
	 * sends as a number, a "+N LAP(S)" string or null, like the gap.
	 */
	static RawEvent intervalsWithInterval(long sessionKey, Instant runId, int driverNumber, Instant eventTime,
			double gapToLeader, Object interval) {
		ObjectNode payload = intervalsPayload(sessionKey, driverNumber, eventTime);
		payload.put("gap_to_leader", gapToLeader);
		switch (interval) {
			case null -> payload.putNull("interval");
			case Double seconds -> payload.put("interval", seconds);
			case String text -> payload.put("interval", text);
			default -> throw new IllegalArgumentException("interval is a Double, a String or null: " + interval);
		}
		return RawEvent.of(sessionKey, runId, StreamType.INTERVALS, eventTime, payload);
	}

	private static ObjectNode intervalsPayload(long sessionKey, int driverNumber, Instant eventTime) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", driverNumber);
		payload.put("date", eventTime.toString());
		return payload;
	}

	/**
	 * A {@code laps} record: stamped with the start of the lap it opens and carrying that same lap's
	 * duration, which is why the processor holds it back by one lap.
	 */
	static RawEvent laps(long sessionKey, Instant runId, int driverNumber, Instant eventTime, int lapNumber, Double lapDuration) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", driverNumber);
		payload.put("lap_number", lapNumber);
		payload.put("date_start", eventTime.toString());
		if (lapDuration != null) {
			payload.put("lap_duration", lapDuration);
		} else {
			payload.putNull("lap_duration");
		}
		return RawEvent.of(sessionKey, runId, StreamType.LAPS, eventTime, payload);
	}

	/**
	 * A {@code stints} record. {@code lap_end} is in the payload on purpose: it says when the driver
	 * will pit, and no field of the row may come from it. {@code lapStart} is the in-lap of a later stint,
	 * as in Monaco 2023, so the first lap on its tyre is the one after.
	 */
	static RawEvent stints(long sessionKey, Instant runId, int driverNumber, Instant eventTime,
			int stintNumber, int lapStart, int lapEnd, String compound, int tyreAgeAtStart) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.put("driver_number", driverNumber);
		payload.put("stint_number", stintNumber);
		payload.put("lap_start", lapStart);
		payload.put("lap_end", lapEnd);
		payload.put("compound", compound);
		payload.put("tyre_age_at_start", tyreAgeAtStart);
		return RawEvent.ofStint(sessionKey, runId, eventTime, payload, stintNumber > 1 ? lapStart + 1 : lapStart,
				stintNumber > 1 ? Boolean.TRUE : null);
	}

	private static void putOrNull(ObjectNode payload, String field, String value) {
		if (value != null) {
			payload.put(field, value);
		} else {
			payload.putNull(field);
		}
	}
}
