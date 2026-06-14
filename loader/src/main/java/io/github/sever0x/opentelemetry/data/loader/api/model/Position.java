package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Position(
		@JsonProperty("date") String date,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("position") Integer position
) {
}