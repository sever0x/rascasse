package io.github.sever0x.opentelemetry.data.loader.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Lap(
		@JsonProperty("meeting_key") Long meetingKey,
		@JsonProperty("session_key") Long sessionKey,
		@JsonProperty("driver_number") Integer driverNumber,
		@JsonProperty("lap_number") Integer lapNumber,
		@JsonProperty("date_start") String dateStart,
		@JsonProperty("duration_sector_1") Double durationSector1,
		@JsonProperty("duration_sector_2") Double durationSector2,
		@JsonProperty("duration_sector_3") Double durationSector3,
		@JsonProperty("i1_speed") Integer i1Speed,
		@JsonProperty("i2_speed") Integer i2Speed,
		@JsonProperty("is_pit_out_lap") Boolean isPitOutLap,
		@JsonProperty("lap_duration") Double lapDuration,
		@JsonProperty("segments_sector_1") List<Integer> segmentsSector1,
		@JsonProperty("segments_sector_2") List<Integer> segmentsSector2,
		@JsonProperty("segments_sector_3") List<Integer> segmentsSector3,
		@JsonProperty("st_speed") Integer stSpeed
) {
}