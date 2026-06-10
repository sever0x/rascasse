package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CarData(
		@JsonProperty("date") String date,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("speed") Integer speed,
		@JsonProperty("rpm") Integer rpm,
		@JsonProperty("n_gear") Integer nGear,
		@JsonProperty("throttle") Integer throttle,
		@JsonProperty("brake") Integer brake,
		@JsonProperty("drs") Integer drs
) {
}
