package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.OffsetDateTime;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Session(
		@JsonProperty("session_key") Long sessionKey,

		@JsonProperty("session_type") String sessionType,

		@JsonProperty("session_name") String sessionName,

		@JsonProperty("date_start") OffsetDateTime dateStart,

		@JsonProperty("date_end") OffsetDateTime dateEnd,

		@JsonProperty("meeting_key") Long meetingKey,

		@JsonProperty("circuit_key") Long circuitKey,

		@JsonProperty("circuit_short_name") String circuitShortName,

		@JsonProperty("country_key") Long countryKey,

		@JsonProperty("country_code") String countryCode,

		@JsonProperty("country_name") String countryName,

		@JsonProperty("location") String location,

		@JsonProperty("gmt_offset") String gmtOffset,

		@JsonProperty("year") Integer year,

		@JsonProperty("is_cancelled") Boolean isCancelled
) {

	@Override
	public String toString() {
		return "Session{" +
		       "sessionKey=" + sessionKey +
		       ", sessionType='" + sessionType + '\'' +
		       ", sessionName='" + sessionName + '\'' +
		       ", dateStart=" + dateStart +
		       ", dateEnd=" + dateEnd +
		       ", meetingKey=" + meetingKey +
		       ", circuitKey=" + circuitKey +
		       ", circuitShortName='" + circuitShortName + '\'' +
		       ", countryKey=" + countryKey +
		       ", countryCode='" + countryCode + '\'' +
		       ", countryName='" + countryName + '\'' +
		       ", location='" + location + '\'' +
		       ", gmtOffset='" + gmtOffset + '\'' +
		       ", year=" + year +
		       ", isCancelled=" + isCancelled +
		       '}';
	}
}
