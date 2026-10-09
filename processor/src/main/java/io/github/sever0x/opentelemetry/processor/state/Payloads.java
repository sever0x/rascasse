package io.github.sever0x.opentelemetry.processor.state;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Reads fields out of an OpenF1 payload without ever throwing.
 *
 * <p>Every caller in this module runs inside a Kafka Streams processing node, where an exception is
 * handled by {@code processing.exception.handler} - by default by killing the stream thread. A record
 * that deserializes but carries a field this build cannot read is not a reason to stop the broadcast,
 * and the dead-letter topic does not cover it: that path catches deserialization, and such a record
 * deserializes. So a missing field, a null and an unreadable value all read as {@code null} here, and
 * the caller decides what that means.
 *
 * <p>{@code JsonNode.asInt()} is what makes this necessary: on jackson-databind 3.1.5 it coerces a
 * string that spells a number, returns 0 for a null or missing node, and throws
 * {@code JsonNodeException} on anything else.
 */
public final class Payloads {

	private Payloads() {
	}

	/** The field as an {@code int}, or {@code null} if it is absent, null or not a number. */
	@Nullable
	public static Integer intField(JsonNode payload, String field) {
		return intValue(payload.get(field));
	}

	@Nullable
	private static Integer intValue(@Nullable JsonNode value) {
		if (value == null || value.isNull()) {
			return null;
		}
		try {
			return value.isNumber() ? value.asInt() : Integer.parseInt(value.asString().trim());
		} catch (RuntimeException e) {
			return null;
		}
	}

	/** The field as a {@code double}, or {@code null} if it is absent, null or not a number. */
	@Nullable
	public static Double doubleField(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		if (value == null || value.isNull()) {
			return null;
		}
		try {
			return value.isNumber() ? value.doubleValue() : Double.parseDouble(value.asString().trim());
		} catch (RuntimeException e) {
			return null;
		}
	}

	/** The field as text, or {@code null} if it is absent, null or not a single value. */
	@Nullable
	public static String stringField(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		if (value == null || value.isNull() || !value.isValueNode()) {
			return null;
		}
		try {
			return value.asString();
		} catch (RuntimeException e) {
			return null;
		}
	}

	/** The field as an instant, read from OpenF1's ISO offset date-time, or {@code null}. */
	@Nullable
	public static Instant instantField(JsonNode payload, String field) {
		String text = stringField(payload, field);
		if (text == null) {
			return null;
		}
		try {
			return OffsetDateTime.parse(text).toInstant();
		} catch (RuntimeException e) {
			return null;
		}
	}

	/**
	 * The field as a list of {@code int}s, or {@code null} if it is absent, null or not an array. An
	 * element that is null or not a number reads as {@code 0}: in a mini-sector list that is the code
	 * for no data, and OpenF1 leaves single codes empty in most laps of a race.
	 */
	@Nullable
	public static List<Integer> intList(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		if (value == null || !value.isArray()) {
			return null;
		}
		List<Integer> codes = new ArrayList<>(value.size());
		for (JsonNode element : value) {
			codes.add(Objects.requireNonNullElse(intValue(element), 0));
		}
		return List.copyOf(codes);
	}

	/** The field as a {@code boolean}, or {@code null} if it is absent, null or not a boolean. */
	@Nullable
	public static Boolean booleanField(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		if (value == null || !value.isBoolean()) {
			return null;
		}
		return value.booleanValue();
	}

	/**
	 * The driver number of a SESSION-keyed record, which carries it only in the payload, or
	 * {@code null} if this build cannot read one.
	 */
	@Nullable
	public static Integer driverNumber(RawEvent event) {
		return intField(event.payload(), StreamType.PartKey.DRIVER.field());
	}
}
