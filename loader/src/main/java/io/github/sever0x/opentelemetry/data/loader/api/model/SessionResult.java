package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import tools.jackson.databind.JsonNode;

@JsonIgnoreProperties(ignoreUnknown = true)
public record SessionResult(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("position") Integer position,
		@JsonProperty("number_of_laps") Integer numberOfLaps,
		@JsonProperty("points") Double points,
		// Shape depends on the session: a number (race/practice), an array of Q1/Q2/Q3 numbers
		// (qualifying), or null. Kept raw - typed interpretation happens downstream of the archive.
		@JsonProperty("duration") JsonNode duration,
		// A number, a string like "+2 LAPS" for lapped drivers, an array (qualifying), or null.
		@JsonProperty("gap_to_leader") JsonNode gapToLeader,
		@JsonProperty("dnf") Boolean dnf,
		@JsonProperty("dns") Boolean dns,
		@JsonProperty("dsq") Boolean dsq
) {
}
