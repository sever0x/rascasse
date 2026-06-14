package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Weather(
		@JsonProperty("date") String date,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("track_temperature") Double trackTemperature,
		@JsonProperty("wind_speed") Double windSpeed,
		@JsonProperty("rainfall") Integer rainfall,
		@JsonProperty("humidity") Integer humidity,
		@JsonProperty("air_temperature") Double airTemperature,
		@JsonProperty("pressure") Double pressure,
		@JsonProperty("wind_direction") Integer windDirection
) {
}