package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Meeting(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("meeting_name") String meetingName,
		@JsonProperty("meeting_official_name") String meetingOfficialName,
		@JsonProperty("location") String location,
		@JsonProperty("country_key") Integer countryKey,
		@JsonProperty("country_code") String countryCode,
		@JsonProperty("country_name") String countryName,
		@JsonProperty("country_flag") String countryFlag,
		@JsonProperty("circuit_key") Integer circuitKey,
		@JsonProperty("circuit_short_name") String circuitShortName,
		@JsonProperty("circuit_type") String circuitType,
		@JsonProperty("circuit_info_url") String circuitInfoUrl,
		@JsonProperty("circuit_image") String circuitImage,
		@JsonProperty("gmt_offset") String gmtOffset,
		@JsonProperty("date_start") String dateStart,
		@JsonProperty("date_end") String dateEnd,
		@JsonProperty("year") Integer year,
		@JsonProperty("is_cancelled") Boolean isCancelled
) {
}
