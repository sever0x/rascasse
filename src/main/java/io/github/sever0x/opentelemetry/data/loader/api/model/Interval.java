package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import tools.jackson.databind.JsonNode;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Interval(
		@JsonProperty("date") String date,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("meeting_key") Long meetingKey,
		// Both gaps are a number for cars on the lead lap, but a string like "+1 LAP" for lapped
		// cars, or null. Kept raw - typed interpretation happens downstream of the archive.
		@JsonProperty("interval") JsonNode interval,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("gap_to_leader") JsonNode gapToLeader
) {
}
