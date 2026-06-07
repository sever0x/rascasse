package io.github.sever0x.opentelemetry.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Meeting(
		@JsonProperty("meeting_key") Long meetingKey,

		@JsonProperty("meeting_name") String meetingName
) {
}
