package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ChampionshipDriverStanding(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("position_start") Integer positionStart,
		@JsonProperty("position_current") Integer positionCurrent,
		@JsonProperty("points_start") Double pointsStart,
		@JsonProperty("points_current") Double pointsCurrent
) {
}
