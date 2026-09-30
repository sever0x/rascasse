package io.github.sever0x.opentelemetry.processor.session;

import tools.jackson.databind.JsonNode;

import java.util.List;

public final class RaceControlParser {

	private RaceControlParser() {
	}

	public static ParsedControl parse(JsonNode record) {
		return ParsedControl.other(List.of(), null, "");
	}
}
