package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Location(
		@JsonProperty("date") String date,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("x") Integer x,
		@JsonProperty("y") Integer y,
		@JsonProperty("z") Integer z
) {
}
