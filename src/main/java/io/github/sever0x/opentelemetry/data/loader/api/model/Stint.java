package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Stint(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("stint_number") Integer stintNumber,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("lap_start") Integer lapStart,
		@JsonProperty("lap_end") Integer lapEnd,
		@JsonProperty("compound") String compound,
		@JsonProperty("tyre_age_at_start") Integer tyreAgeAtStart
) {
}