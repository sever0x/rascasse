package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Driver(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("broadcast_name") String broadcastName,
		@JsonProperty("full_name") String fullName,
		@JsonProperty("name_acronym") String nameAcronym,
		@JsonProperty("team_name") String teamName,
		@JsonProperty("team_colour") String teamColour,
		@JsonProperty("first_name") String firstName,
		@JsonProperty("last_name") String lastName,
		@JsonProperty("headshot_url") String headshotUrl,
		@JsonProperty("country_code") String countryCode
) {
	@Override
	public String toString() {
		return "Driver{" +
		       "meetingKey=" + meetingKey +
		       ", sessionKey=" + sessionKey +
		       ", driverNumber=" + driverNumber +
		       ", broadcastName='" + broadcastName + '\'' +
		       ", fullName='" + fullName + '\'' +
		       ", nameAcronym='" + nameAcronym + '\'' +
		       ", teamName='" + teamName + '\'' +
		       ", teamColour='" + teamColour + '\'' +
		       ", firstName='" + firstName + '\'' +
		       ", lastName='" + lastName + '\'' +
		       ", headshotUrl='" + headshotUrl + '\'' +
		       ", countryCode='" + countryCode + '\'' +
		       '}';
	}
}