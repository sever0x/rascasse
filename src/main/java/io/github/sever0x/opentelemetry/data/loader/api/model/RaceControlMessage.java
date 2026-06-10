package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RaceControlMessage(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("date") String date,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("lap_number") Integer lapNumber,
		@JsonProperty("category") String category,
		@JsonProperty("flag") String flag,
		@JsonProperty("scope") String scope,
		@JsonProperty("sector") Integer sector,
		@JsonProperty("qualifying_phase") String qualifyingPhase,
		@JsonProperty("message") String message
) {
}