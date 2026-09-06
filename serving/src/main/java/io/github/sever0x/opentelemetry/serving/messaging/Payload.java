package io.github.sever0x.opentelemetry.serving.messaging;

import tools.jackson.databind.JsonNode;

/**
 * Reads fields out of an untouched OpenF1 record. OpenF1 omits or nulls fields freely, so every
 * accessor answers {@code null} for both cases rather than throwing - a listener decides for itself
 * which field it cannot do without.
 */
final class Payload {

	private Payload() {
	}

	static Integer intField(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		return value != null && !value.isNull() ? value.asInt() : null;
	}

	static String stringField(JsonNode payload, String field) {
		JsonNode value = payload.get(field);
		return value != null && !value.isNull() ? value.asString() : null;
	}
}
