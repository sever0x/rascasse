package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record SessionResult(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("position") Integer position,
		@JsonProperty("number_of_laps") Integer numberOfLaps,
		@JsonProperty("points") Double points,
		@JsonProperty("duration") Double duration,
		@JsonProperty("gap_to_leader") Double gapToLeader,
		@JsonProperty("dnf") Boolean dnf,
		@JsonProperty("dns") Boolean dns,
		@JsonProperty("dsq") Boolean dsq
) {
}
