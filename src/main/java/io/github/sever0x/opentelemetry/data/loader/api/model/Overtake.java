package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Overtake(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("date") String date,
		@JsonProperty("overtaking_driver_number") Integer overtakingDriverNumber,
		@JsonProperty("overtaken_driver_number") Integer overtakenDriverNumber,
		@JsonProperty("position") Integer position
) {
}
