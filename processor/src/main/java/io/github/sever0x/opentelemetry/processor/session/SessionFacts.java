package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.event.PartClock;
import io.github.sever0x.opentelemetry.event.SessionPhase;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import io.github.sever0x.opentelemetry.event.Weather;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The session as the fold of race control, weather and the drivers' lap histories has it so far.
 * Every method returns a new value and changes nothing, so the fold can run inside a processing node
 * and its result can be stored whole.
 */
public record SessionFacts(
		SessionPhase phase,
		@Nullable Integer qualifyingPart,
		@Nullable PartClock partClock,
		@Nullable Integer knockoutFrom,
		@Nullable Integer eliminatedFrom,
		TrackFlag baseFlag,
		@Nullable TrackFlag safetyCar,
		Map<Integer, TrackFlag> yellowSectors,
		@Nullable Boolean drsEnabled,
		@Nullable Weather weather,
		boolean race,
		Map<Integer, List<PartWindow>> windows,
		Map<Integer, DriverFacts> drivers
) {

	public SessionFacts {
		yellowSectors = Map.copyOf(yellowSectors);
		windows = Map.copyOf(windows);
		drivers = Map.copyOf(drivers);
	}

	public static SessionFacts initial() {
		return new SessionFacts(SessionPhase.NOT_STARTED, null, null, null, null, TrackFlag.GREEN, null,
				Map.of(), null, null, false, Map.of(), Map.of());
	}

	/** These facts with one race control record applied. A deleted lap is the driver's history's to apply. */
	public SessionFacts onControl(ParsedControl control, Instant at, QualifyingRules rules) {
		return this;
	}

	/** These facts with one weather record applied. */
	public SessionFacts onWeather(JsonNode weather) {
		return this;
	}

	/** These facts with the bests of {@code driverNumber} taken from its history. */
	public SessionFacts withHistory(int driverNumber, LapHistory history) {
		return this;
	}

	/**
	 * The part a lap that started at {@code dateStart} belongs to: {@code 0} outside qualifying, the part
	 * whose windows hold it in qualifying, {@code null} if none does.
	 */
	@Nullable
	public Integer partOf(@Nullable Instant dateStart) {
		return 0;
	}

	/** The contract value for these facts. */
	public SessionState toState(long sessionKey, Instant runId, long version, Instant eventTime) {
		return new SessionState(sessionKey, runId, version, eventTime, phase, qualifyingPart, partClock,
				knockoutFrom, eliminatedFrom, baseFlag, List.of(), drsEnabled, weather, null, List.of(), Map.of());
	}
}
