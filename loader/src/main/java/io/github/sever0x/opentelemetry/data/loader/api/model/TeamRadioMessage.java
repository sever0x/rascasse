package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TeamRadioMessage(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("date") String date,
		@JsonProperty("recording_url") String recordingUrl
) {
}
