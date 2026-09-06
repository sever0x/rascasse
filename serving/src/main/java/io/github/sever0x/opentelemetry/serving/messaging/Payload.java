package io.github.sever0x.opentelemetry.serving.messaging;

import tools.jackson.databind.JsonNode;

/**
 * Reads fields out of an untouched OpenF1 record. OpenF1 omits and nulls fields freely, and
 * Jackson 3 refuses to coerce a node of the wrong shape - {@code asInt} on {@code "P3"} raises - so
 * every accessor answers {@code null} for all three cases and a listener decides which field it
 * cannot do without.
 *
 * <p>Never throwing is the point. An exception here hands the record back to the container, which
 * retries it until it succeeds, so one unreadable payload would hold its partition for good.
 */
final class Payload {

	private Payload() {
	}

	static Integer intField(JsonNode payload, String field) {
		JsonNode value = present(payload, field);
		if (value == null || !value.isNumber()) {
			return value != null && value.isString() ? parsed(value.stringValue()) : null;
		}
		return value.asInt();
	}

	static String stringField(JsonNode payload, String field) {
		JsonNode value = present(payload, field);
		return value != null && value.isValueNode() ? value.asString() : null;
	}

	private static JsonNode present(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		return value != null && !value.isNull() ? value : null;
	}

	/** OpenF1 has sent numbers as strings before, so a numeric string still counts as a number. */
	private static Integer parsed(String value) {
		try {
			return Integer.valueOf(value.trim());
		} catch (NumberFormatException e) {
			return null;
		}
	}
}
