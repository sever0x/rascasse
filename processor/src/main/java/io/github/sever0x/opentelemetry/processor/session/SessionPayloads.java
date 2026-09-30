package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.processor.state.Payloads;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.time.OffsetDateTime;

/**
 * The payload readers the session folds need beyond {@link Payloads}: a flag, a time, an element of
 * an array. They follow the same rule - a missing, null or unreadable value reads as {@code null},
 * never as an exception - because the folds run inside a Kafka Streams processing node.
 */
final class SessionPayloads {

	private SessionPayloads() {
	}

	/** The field as a boolean: {@code true}, {@code 1} or {@code "true"}; anything else is {@code false}. */
	static boolean flag(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		if (value == null || value.isNull()) {
			return false;
		}
		if (value.isBoolean()) {
			return value.booleanValue();
		}
		if (value.isNumber()) {
			return value.doubleValue() != 0;
		}
		return "true".equalsIgnoreCase(Payloads.stringField(payload, field));
	}

	/** The field as an instant, read from OpenF1's ISO offset date-time, or {@code null}. */
	@Nullable
	static Instant instant(JsonNode payload, String field) {
		String text = Payloads.stringField(payload, field);
		if (text == null) {
			return null;
		}
		try {
			return OffsetDateTime.parse(text).toInstant();
		} catch (RuntimeException e) {
			return null;
		}
	}

	/** The field in seconds, as whole milliseconds, or {@code null}. */
	@Nullable
	static Long millis(JsonNode payload, String field) {
		Double seconds = Payloads.doubleField(payload, field);
		return seconds == null ? null : Math.round(seconds * 1000);
	}

	/**
	 * Element {@code index} of an array field, in seconds, as whole milliseconds. {@code null} when the
	 * field is not an array, is too short, or holds no number there.
	 */
	@Nullable
	static Long millisAt(JsonNode payload, String field, int index) {
		JsonNode array = payload.get(field);
		if (array == null || !array.isArray() || index >= array.size()) {
			return null;
		}
		JsonNode value = array.get(index);
		return value != null && value.isNumber() ? Math.round(value.doubleValue() * 1000) : null;
	}

	/** Whether the field holds an array. */
	static boolean isArray(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		return value != null && value.isArray();
	}
}
